package io.github.aspen_ddp.amoebas3.cleanup

import com.google.protobuf.{ByteString, InvalidProtocolBufferException}
import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, PartRecord}
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets, StaleWritePath}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, InFlightEntries}
import io.github.aspen_ddp.amoebas3.objects.{BulkDelete, IndexEntries, Rewrite, RootInfo, RootObjects, TreeSlot}
import io.github.aspen_ddp.amoebas3.repack.WaitingList
import io.github.aspen_ddp.amoebas3.tree.HostEntryGone
import io.github.aspen_ddp.amoebas3.uploads.{UploadKeys, UploadRecords}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.{InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, Root, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, DataObjectPointer, Key, KeyValueObjectPointer,
  ObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.collection.immutable.Queue
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** An entry of a gateway's cleanup queue, or of its waiting list, as read: its key (whose first 8 bytes are its due
  * time, `due`), the key's revision, under which only it may be deleted, and its value
  */
final case class QueueEntry(key: Key, revision: ObjectRevision, due: Long, bytes: Array[Byte]):
  /** The key in hexadecimal, for logs */
  def keyText: String = key.bytes.map(b => f"${b & 0xFF}%02x").mkString

/** How a handler's last transaction ends its entry */
enum Finish:
  /** The entry is `q` of the gateway's cleanup queue `from`: the last transaction deletes it there under its revision
    * (the pin), and queues `queue`, each entry with its due time, in the same cleanup queue
    */
  case Remove(from: Int, q: QueueEntry, queue: List[(CleanupEntry, Long)] = Nil)

  /** The entry is handled inside another handler, which ends it: nothing to delete. A last transaction that stages
    * nothing else is not committed
    */
  case Nested

object CleanupHandlers:
  /** A `PurgeInFlight` naming the in-flight tree of another gateway, which this one never touches */
  final case class OtherGateway(gatewayId: UUID)
    extends Exception(s"A PurgeInFlight names the in-flight tree of gateway $gatewayId")

  /** How many part records `freeParts` deletes in one transaction */
  val PartsBatch: Int = 64

  /** How long after its start one handling of a `PurgeTombstone` still begins a group of its keys, once a transaction
    * over all of them has failed. Only looked at between groups. The last group begun may end much later: its keys are
    * read leaf by leaf, each read with a deadline of its own (`readDeadline`), before its transaction (some 20 s
    * until its outcome is unknown). That commonly leaves much of the drainer's `HandlerLimit`, but nothing ensures it
    */
  val PurgeLimit: FiniteDuration = 3.minutes

  /** Anything that does not parse, or sets no case, is `IllegalStateException`: a damaged or newer entry is kept */
  def parse(bytes: Array[Byte]): CleanupEntry =
    val entry =
      try CleanupEntry.parseFrom(bytes)
      catch case e: InvalidProtocolBufferException =>
        throw new IllegalStateException("A cleanup entry does not parse", e)
    if entry.entry.isEmpty then
      throw new IllegalStateException("A cleanup entry has no case set")
    entry

  /** `decode(bytes)`, any failure of which is `IllegalStateException` naming `what` */
  private def decoded[T](what: String, bytes: ByteString)(decode: Array[Byte] => T): T =
    try decode(bytes.toByteArray)
    catch case e: Exception => throw new IllegalStateException(s"A cleanup entry's $what does not decode", e)

/** The handling of each kind of cleanup entry. Every step decides from a fresh read, so a handler interrupted at any
  * point (a crash, a failure, an unknown outcome) is finished by handling the entry again from the start; its last
  * transaction ends the entry (`Finish`). A handler that fails leaves its entry
  */
class CleanupHandlers(gateway: Gateway, buckets: BucketRegistry):
  import CleanupHandlers.*

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Handles `entry`, its last transaction ending it as `finish` says */
  def handle(entry: CleanupEntry, finish: Finish): Future[Unit] =
    Future.delegate:
      entry.entry match
        case CleanupEntry.Entry.FreeData(d) =>
          freeData(d.segments.map(s => decoded("segment", s)(DataObjectPointer(_))).toList, finish)
        case CleanupEntry.Entry.FreeObject(o) =>
          freeObject(decoded("root object", o.rootObject)(KeyValueObjectPointer(_)), finish)
        case CleanupEntry.Entry.FreeReplacedTree(t) =>
          freeReplacedTree(decoded("root object", t.rootObject)(KeyValueObjectPointer(_)), finish)
        case CleanupEntry.Entry.FreeTree(t) =>
          freeAssembly(decoded("root object", t.rootObject)(KeyValueObjectPointer(_)), finish)
        case CleanupEntry.Entry.PurgeInFlight(p) => purgeInFlight(p, finish)
        case CleanupEntry.Entry.PurgeTombstone(p) => purgeTombstone(p, finish)
        case CleanupEntry.Entry.FreeUploadRemainder(r) => freeUploadRemainder(r, finish)
        case CleanupEntry.Entry.FreeBucket(b) => freeBucket(b, finish)
        case CleanupEntry.Entry.Empty => throw new IllegalStateException("A cleanup entry has no case set")

  /** Stages the end of the entry: for `Remove`, the queue entry deleted under its revision and what follows it queued,
    * in one `prepareUpdates`, as both change the tree of the entry's own cleanup queue
    */
  def prepareFinish(finish: Finish)(using Transaction): Future[Unit] = finish match
    case Finish.Remove(from, q, queue) =>
      gateway.cleanupQueue(from, settled = false)
        .prepareUpdates(gateway.queueInserts(queue), Nil, deletesAtRevision = List(q.key -> q.revision))
    case Finish.Nested => Future.unit

  /** Frees the tree of segments in `slot` of `rootObject`, its nodes and, with `segments`, its segments: the seam of a
    * test
    */
  private[cleanup] def freeTree(rootObject: KeyValueObjectPointer, segments: Boolean,
                                slot: TreeSlot = TreeSlot.First): Future[Unit] =
    TreeFrees.freeSegmentTree(client, rootObject, segments, slot)

  /** Frees the KV tree whose encoded root is `root`, each entry handed to `onEntry` first: the seam of a test */
  private[cleanup] def freeRecordedTree(root: Array[Byte], onEntry: (Key, ValueState) => Future[Unit]): Future[Unit] =
    TreeFrees.freeRecordedTree(client, root, gateway.service.readDeadline, onEntry)

  /** `FreeData`: every segment freed, a batch to a transaction; the last batch's transaction ends the entry */
  private def freeData(segments: List[DataObjectPointer], finish: Finish): Future[Unit] =
    val batches = segments.grouped(Frees.Batch).toList
    for
      _ <- Frees.free(client, batches.dropRight(1).flatten)
      _ <- last(finish)(Frees.prepareFree(client, batches.lastOption.getOrElse(Nil)))
    yield ()

  /** `FreeObject`: one reference to the root object is gone. By a settled read of it:
    *  - proven deleted: the entry is ended alone, as the trees were freed before the root object, the part table with
    *    it
    *  - a count of 2 with a rewrite of the data waiting or running: the two references are this entry's and the
    *    rewrite's, so no index entry names the object, and none can again. The rewrite is cancelled
    *    (`cancelRewrite`), and a `FreeObject` due at once takes this entry's place. With `Nested`, as below
    *  - any other count above 1: one transaction lowers it by one, under the count key's revision, and ends the
    *    entry, so the reference is dropped exactly once. With `Nested` nothing makes it once (the caller may run
    *    again), so the count is left, which may leak the data but never frees data in use, and logged as an error
    *  - a count of 1: the trees of both slots, whichever is live, are freed with their segments (the second only if
    *    its key exists), then one transaction frees the root object and the part table, and ends the entry. The count
    *    stays 1 meanwhile, so an interrupted free runs again. First the entry is looked for (`stillQueued`)
    *  - damaged: fails (`RootObjects.read`)
    */
  private def freeObject(rootObject: KeyValueObjectPointer, finish: Finish): Future[Unit] =
    readIfLeft(rootObject).flatMap(dropReference(rootObject, _, finish))

  /** `freeObject` once the root object was read as `read` (`readIfLeft`) */
  private def dropReference(rootObject: KeyValueObjectPointer, read: Option[RootInfo], finish: Finish): Future[Unit] =
    read match
      case None => last(finish)(Future.successful(0))
      case Some(root) if root.count > 1 =>
        (finish, root.rewrite) match
          case (Finish.Remove(from, q, queue), Some(rewrite)) if root.count == 2 =>
            cancelRewrite(rootObject, root, rewrite, from, q, queue)
          case (_: Finish.Remove, _) => last(finish)(lowerCount(rootObject, root))
          case (Finish.Nested, _) =>
            scribe.error(s"Root object ${rootObject.id}, named by an object entry left in a deleted bucket, has " +
              s"the count ${root.count}: it is left as it is, and its data kept")
            Future.unit
      case Some(root) =>
        // Only after the count was read. An entry found first, then handled elsewhere, could itself have lowered the
        // count to the 1 read here, which would be the reference of a live object: its data would be freed
        stillQueued(finish).flatMap: queued =>
          if queued then
            for
              _ <- freeTree(rootObject, segments = true)
              _ <-
                if root.hasSecond then freeTree(rootObject, segments = true, TreeSlot.Second)
                else Future.unit
              _ <- last(finish)(Frees.prepareFree(client, rootObject :: root.partTable.toList))
            yield ()
          else
            Future.unit

  /** `FreeReplacedTree`: a rewrite of the data switched to the second slot, and the entry holds a reference of its own.
    * By a settled read of the root object:
    *  - a count above 1, but the first slot live: `IllegalStateException`, nothing freed. No switch queued the entry
    *  - any other count above 1: the tree in the first slot is freed with its segments, then one transaction lowers the
    *    count by one, under the count key's revision as first read, and ends the entry. The slot's key stays, as an
    *    emptied tree. The old tree is no longer live, so freeing it again, after an interruption, frees nothing in use
    *  - otherwise (a count of 1, or the root object proven deleted) as `freeObject`: the entry holds the last reference
    *
    * Only queued, never handled inside another handler (`Nested`), as no index entry leads to one
    */
  private def freeReplacedTree(rootObject: KeyValueObjectPointer, finish: Finish): Future[Unit] =
    readIfLeft(rootObject).flatMap:
      case Some(root) if root.count > 1 && root.live != TreeSlot.Second =>
        throw new IllegalStateException(s"Root object ${rootObject.id} has no replaced tree to free: its first is live")
      case Some(root) if root.count > 1 =>
        for
          _ <- freeTree(rootObject, segments = true)
          _ <- last(finish)(lowerCount(rootObject, root))
        yield
          scribe.info(s"Freed the tree replaced in root object ${rootObject.id}")
      case read => dropReference(rootObject, read, finish)

  /** What `rootObject` holds (`readRoot`); None if it is proven deleted */
  private def readIfLeft(rootObject: KeyValueObjectPointer): Future[Option[RootInfo]] =
    readRoot(rootObject).map(Some(_)).recover:
      case err: InvalidObject if err.provesDeletion => None

  /** What `rootObject` holds, by a settled read: the seam of a test */
  private[cleanup] def readRoot(rootObject: KeyValueObjectPointer): Future[RootInfo] =
    RootObjects.read(client, rootObject, client.settledReaderBy(gateway.service.readDeadline.fromNow))

  /** Stages the count of `rootObject`, read as `root`, lowered by one under its revision; one write */
  private def lowerCount(rootObject: KeyValueObjectPointer, root: RootInfo)(using Transaction): Future[Int] =
    RootObjects.prepareChangeCount(rootObject, root, -1)
    Future.successful(1)

  /** Cancels the rewrite `rewrite` of `rootObject`, read as `root` with the count 2, for the `FreeObject` entry `q` of
    * the cleanup queue `from`. One transaction lowers the count to 1 and removes the rewrite key
    * (`RootObjects.prepareCancelRewrite`), deletes the waiting list entry, of whichever gateway, under its revision,
    * and replaces `q` by a `FreeObject` due now, which finds the count 1 and frees everything (`queue` is queued too).
    * Every write a rewrite makes requires its entry unchanged, so none commits after this one.
    *
    * It also requires `q`'s revision: if `q` was handled since this handler's caller read it, one of the two references
    * counted is a live object's, and the transaction must not commit. A waiting list entry found absent was removed,
    * with the rewrite key, after the root object was read: `KeyNotAtRevision`, to be handled again
    */
  private def cancelRewrite(rootObject: KeyValueObjectPointer, root: RootInfo, rewrite: Rewrite, from: Int,
                            q: QueueEntry, queue: List[(CleanupEntry, Long)]): Future[Unit] =
    val settled = client.settledReaderBy(gateway.service.readDeadline.fromNow)
    WaitingList.tree(client, rewrite.waitingList, Some(settled)).get(rewrite.key).flatMap:
      case None => Future.failed(KeyNotAtRevision(rewrite.key, rewrite.revision))
      case Some(entry) =>
        val free = CleanupEntry(CleanupEntry.Entry.FreeObject(
          CleanupEntry.FreeObject(ByteString.copyFrom(rootObject.toArray))))
        last(Finish.Remove(from, q, (free -> System.currentTimeMillis()) :: queue)):
          RootObjects.prepareCancelRewrite(rootObject, root, rewrite)
          WaitingList.tree(client, rewrite.waitingList, None)
            .prepareUpdates(Nil, Nil, deletesAtRevision = List(rewrite.key -> entry.revision)).map(_ => 2)

  /** Whether the entry `finish` ends is still in the queue, by a settled read (always, for `Nested`). Asked after a
    * count was read as 1: an entry still there has not dropped its reference, so that 1 is its own. One gone was
    * handled since this handler's caller read it (by another process of this gateway, or by a commit whose outcome was
    * unknown), so the 1 may be the reference of a live object. A seam: tests handle the entry elsewhere here
    */
  private[cleanup] def stillQueued(finish: Finish): Future[Boolean] = finish match
    case Finish.Remove(from, q, _) => gateway.cleanupQueue(from).get(q.key).map(_.isDefined)
    case Finish.Nested => Future.successful(true)

  /** `FreeTree`: the tree freed without its segments, then one transaction frees the root object (if not already
    * freed) and ends the entry. No part table: only a Complete's commit allocates one
    */
  private def freeAssembly(rootObject: KeyValueObjectPointer, finish: Finish): Future[Unit] =
    for
      _ <- freeTree(rootObject, segments = false)
      _ <- last(finish)(Frees.prepareFree(client, List(rootObject)))
    yield ()

  /** `PurgeInFlight`: a settled read of the in-flight key, as the entry may be dropped on what it finds. A tombstone
    * is deleted under its revision (a write through the unsettled tree) in the transaction that ends the entry;
    * anything else (absent, a live entry) ends the entry alone. Of another gateway: `OtherGateway`, the entry left
    */
  private def purgeInFlight(purge: CleanupEntry.PurgeInFlight, finish: Finish): Future[Unit] =
    val owner = decoded("gateway id", purge.gatewayId)(byte2uuid)
    if owner != gateway.id then
      throw OtherGateway(owner)
    val key = InFlightEntries.key(decoded("write id", purge.writeId)(byte2uuid))
    gateway.inFlight().get(key).flatMap: held =>
      val tombstone = held.filter(vs => InFlightEntries.parse(vs.value.bytes).value.isTombstone)
      last(finish):
        tombstone match
          case Some(vs) =>
            gateway.inFlight(settled = false)
              .prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> vs.revision)).map(_ => 1)
          case None => Future.successful(0)

  /** `PurgeTombstone`: a settled read of the bucket's record decides to drop the entry (the bucket is gone, or is
    * another creation), and settled reads of the keys which of them still hold this tombstone (an index tombstone with
    * the entry's `delete_id`, or an `Ended` upload record whose `end_id` is it). Those are deleted through the
    * unsettled tree, each under the revision the read answered, in the transaction that ends the entry: a stale
    * decision fails rather than deletes something newer, and the entry is handled again. Keys with anything else
    * (absent, an object, a later tombstone with its own entry) are left. So is a value that does not parse, which is
    * logged: it must not keep the tombstones beside it. A tree gone (`HostEntryGone`) ends the entry too, once a
    * settled read of the record confirms it: otherwise the write path's read was stale, and the handler fails
    *
    * If that transaction fails, the same one may fail for long: over two leaves of the tree of which each has a stale
    * copy on another store, it gets too few votes until repair reaches one of them, while one over either leaf commits.
    * So the keys are then purged in halves, down to single ones (`split`), each group read again (settled) and
    * committed by itself, whatever becomes of the others. Once every key is purged or found not to be ours, a last
    * transaction ends the entry alone. If some key still fails, or `purgeLimit` has passed, the handler fails, and the
    * next handling finds only the tombstones that are left
    */
  private def purgeTombstone(purge: CleanupEntry.PurgeTombstone, finish: Finish): Future[Unit] =
    val creationId = decoded("creation id", purge.creationId)(byte2uuid)
    val deleteId = decoded("delete id", purge.deleteId)(byte2uuid)
    val keys = purge.keys.map(k => Key(k.toByteArray))
    val deadline = purgeLimit.fromNow
    def tombstoneId(vs: ValueState): Option[UUID] =
      val id =
        if purge.uploads then UploadRecords.parse(vs.value.bytes).value.ended.map(_.endId)
        else IndexEntries.parse(vs.value.bytes).value.tombstone.map(_.deleteId)
      id.map(bytes => byte2uuid(bytes.toByteArray))
    def ours(key: Key, vs: ValueState): Boolean = Try(tombstoneId(vs)) match
      case Success(id) => id.contains(deleteId)
      case Failure(err) =>
        val tree = if purge.uploads then "uploads" else "index"
        scribe.error(s"An entry in the $tree of bucket ${purge.bucket} is damaged, and is not purged: its key is " +
          new String(key.bytes, UTF_8), err)
        false
    def tree(record: BucketRecord, settled: Boolean) =
      if purge.uploads then buckets.uploadsTree(purge.bucket, record, settled, deadlinePerRead = settled)
      else buckets.indexTree(purge.bucket, record, settled, deadlinePerRead = settled)
    /** Those of `keys` that hold our tombstone, in the order given */
    def tombstones(record: BucketRecord, keys: Seq[Key]): Future[List[(Key, ObjectRevision)]] =
      BulkDelete.held(tree(record, settled = true), keys).map: held =>
        keys.toList.flatMap(key => held.get(key).filter(ours(key, _)).map(vs => key -> vs.revision))
    def delete(record: BucketRecord, found: List[(Key, ObjectRevision)], finish: Finish): Future[Unit] =
      last(finish):
        if found.isEmpty then
          Future.successful(0)
        else
          for
            _ <- purging(found.map(_._1))
            _ <- tree(record, settled = false).prepareUpdates(Nil, Nil, deletesAtRevision = found)
          yield found.size
    def halves(keys: Vector[Key]): List[Vector[Key]] = keys.grouped((keys.size + 1) / 2).toList

    /** Purges `groups` one after another, then ends the entry unless a single key failed (`stuck`). `failure` is the
      * latest one. The halves of a group that fails go last, so that every larger group has had its turn when the time
      * runs out
      */
    def split(record: BucketRecord, groups: Queue[Vector[Key]], stuck: Boolean, failure: Throwable): Future[Unit] =
      groups.dequeueOption match
        case None => if stuck then Future.failed(failure) else delete(record, Nil, finish)
        case Some(_) if deadline.isOverdue() => Future.failed(failure)
        case Some((group, others)) =>
          Future.delegate(tombstones(record, group).flatMap(delete(record, _, Finish.Nested))).transformWith:
            case Success(_) => split(record, others, stuck, failure)
            case Failure(gone: HostEntryGone) => Future.failed(gone)
            case Failure(err) if group.size > 1 => split(record, others ++ halves(group), stuck, err)
            case Failure(err) => split(record, others, stuck = true, err)

    inBucket(purge.bucket, creationId, finish): record =>
      tombstones(record, keys).flatMap: found =>
        delete(record, found, finish).recoverWith:
          case err if found.nonEmpty && !err.isInstanceOf[HostEntryGone] =>
            RetryCounters.count("purge.split", err)
            // In the tree's order, so that the keys of a group are neighbours
            val sorted = found.map(_._1).toVector.sorted(using ByteArrayKeyOrdering)
            split(record, Queue.from(halves(sorted)), stuck = false, err)

  /** Called with the tombstones a purge's transaction is about to delete: a seam for tests */
  private[cleanup] def purging(keys: Seq[Key]): Future[Unit] = Future.unit

  /** How long one handling of a purge goes on after a failure: a seam for tests */
  private[cleanup] def purgeLimit: FiniteDuration = PurgeLimit

  /** `FreeBucket`: the uploads tree freed from its recorded root, each part record's data freed whole first
    * (`freePart`, with nothing taken: `BucketDeletionTask` left no part record of a completed upload, whose segments an
    * object, or a copy of it in another bucket, may hold; no object took those of any other upload); then the index
    * tree and the versions tree, each object entry's data (none should be left: the bucket was empty) handled as a
    * DELETE would queue it, except that a root object of a count above 1 is left as it is (`freeObject`), and a delete
    * marker names none; then one transaction frees the state
    * object and the settings object and ends the entry. The trees' nodes go as they are walked, each read settled: a
    * stale node could show an entry already removed, whose data others may hold. Each step reruns after an
    * interruption: a tree whose nodes are deleted reads as empty, and an object proven deleted is skipped. A part
    * record or index entry that does not parse is logged and passed over: the data it names is not known, so it is
    * leaked, and the rest of the bucket freed; and so is a root, state object or settings object pointer that does not
    * decode
    */
  private def freeBucket(b: CleanupEntry.FreeBucket, finish: Finish): Future[Unit] =
    def decodedOrLeaked[T](what: String, bytes: ByteString)(decode: Array[Byte] => T): Option[T] =
      Try(decoded(what, bytes)(decode)) match
        case Success(value) => Some(value)
        case Failure(err) =>
          scribe.error(s"The $what of a deleted bucket is damaged: what it led to is leaked", err)
          None
    def root(bytes: Array[Byte]): Array[Byte] =
      Root(client, bytes)
      bytes
    val uploadsRoot = decodedOrLeaked("uploads root", b.uploadsRoot)(root)
    val indexRoot = decodedOrLeaked("index root", b.indexRoot)(root)
    // A bucket from before there were versions has none: nothing is lost with it
    val versionsRoot =
      if b.versionsRoot.isEmpty then None else decodedOrLeaked("versions root", b.versionsRoot)(root)
    val stateObject = decodedOrLeaked("state object", b.stateObject)(KeyValueObjectPointer(_))
    val settingsObject = decodedOrLeaked("settings object", b.settingsObject)(KeyValueObjectPointer(_))
    def freeUploadsEntry(key: Key, vs: ValueState): Future[Unit] =
      if UploadKeys.isPartKey(key) then
        val part = Try(UploadRecords.parsePart(vs.value.bytes))
        freePart(knownFrees(s"Part ${UploadKeys.partNumberOf(key)} of an upload in a deleted bucket", part,
          taken = false))
      else Future.unit
    /** Of `tree`, the index or the versions tree */
    def freeEntry(tree: String)(key: Key, vs: ValueState): Future[Unit] =
      Try(IndexEntries.parse(vs.value.bytes).value.entry) match
        case Success(Some(entry)) =>
          IndexEntries.dataCleanup(entry).foldLeft(Future.unit): (done, cleanup) =>
            done.flatMap(_ => handle(cleanup, Finish.Nested))
        case Success(None) => Future.unit
        case Failure(err) =>
          scribe.error(s"An entry in the $tree of a deleted bucket is damaged: any data it names is leaked", err)
          Future.unit
    for
      _ <- uploadsRoot.fold(Future.unit)(freeRecordedTree(_, freeUploadsEntry))
      _ <- indexRoot.fold(Future.unit)(freeRecordedTree(_, freeEntry("index tree")))
      _ <- versionsRoot.fold(Future.unit)(freeRecordedTree(_, freeEntry("versions tree")))
      _ <- last(finish)(Frees.prepareFree(client, stateObject.toList ++ settingsObject))
    yield ()

  /** `FreeUploadRemainder`: `taken` decoded (a bit past part 10000 is unparsable), then, in the live bucket of the
    * entry's creation (`inBucket`: otherwise the parts went with the bucket, a completed upload's settled by its
    * deletion and an aborted one's freed by `FreeBucket`), the upload's part records freed (`freeParts`). Its upload
    * record is `Ended`, so no part of it can commit: the walk finds the final set. The last transaction, which leaves
    * no part record, also queues the purge of that `Ended` record, due `IndexEntries.TombstonePurgeDelay` after this
    * handling began: a record purged earlier would hide the parts taken from a deletion of the bucket
    */
  private def freeUploadRemainder(r: CleanupEntry.FreeUploadRemainder, finish: Finish): Future[Unit] =
    val creationId = decoded("creation id", r.creationId)(byte2uuid)
    val uploadId = decoded("upload id", r.uploadId)(byte2uuid)
    val taken = UploadRecords.takenParts(r.taken)
    val endId = decoded("end id", r.endId)(byte2uuid)
    val uploadKey = Key(r.uploadKey.toByteArray)
    inBucket(r.bucket, creationId, finish): record =>
      val ending = finish match
        case Finish.Remove(from, q, queue) =>
          val purge = UploadRecords.purge(r.bucket, record, uploadKey, endId)
          val due = System.currentTimeMillis() + IndexEntries.TombstonePurgeDelay.toMillis
          Finish.Remove(from, q, (purge -> due) :: queue)
        case Finish.Nested => finish
      freeParts(buckets.uploadsTree(r.bucket, record, settled = false), uploadId, taken, ending,
        walk = buckets.uploadsTree(r.bucket, record, deadlinePerRead = true))

  /** Deletes the part records of the upload `uploadId` from `tree` and frees what they hold, `PartsBatch` records at a
    * time, walking them through `walk` (a settled tree decides that none are left). For each batch, first each tree
    * part's tree is freed (its nodes, and its segments unless its part is in `taken`), then one transaction deletes
    * the batch's records under their revisions as read, frees their own objects (a segment part's segment unless
    * taken; a tree part's root object) and, for the last batch, ends the entry (`finish`). A walk gone stale fails a
    * record's delete, failing the call. A part record that does not parse is deleted, its data leaked (`knownFrees`).
    * The rule for each part is `Uploads.partDataCleanup`'s, but for
    * the segments of the parts in `taken`, which the completed object took
    */
  def freeParts(tree: TieredKeyValueList, uploadId: UUID, taken: Set[Int], finish: Finish,
                walk: TieredKeyValueList): Future[Unit] =
    UploadRecords.walkPartsTried(walk, uploadId, 1)(_ > PartsBatch).flatMap: found =>
      val batch = found.take(PartsBatch)
      val isLast = found.size <= PartsBatch
      val frees = batch.map((n, part, _) => knownFrees(s"Part $n of upload $uploadId", part, taken(n)))
      val trees = frees.flatMap(_._1)
      val own = frees.flatMap(_._2)
      val freedTrees = trees.foldLeft(Future.unit):
        case (done, (root, segments)) => done.flatMap(_ => freeTree(root, segments))
      for
        _ <- freedTrees
        _ <- last(if isLast then finish else Finish.Nested):
          for
            freed <- Frees.prepareFree(client, own)
            _ <-
              if batch.isEmpty then Future.unit
              else
                val deletes = batch.toList.map((n, _, revision) => UploadKeys.partKey(uploadId, n) -> revision)
                tree.prepareUpdates(Nil, Nil, deletesAtRevision = deletes)
          yield freed + batch.size
        _ <- if isLast then Future.unit else freeParts(tree, uploadId, taken, finish, walk)
      yield ()

  /** Deletes the part records of the upload `uploadId` from `tree`, walked through the settled `walk`, for a deletion
    * of their bucket: what they hold is queued, due at once, by the transactions that delete them (`PartsBatch` records
    * each, under their revisions as read), so it is freed once, by the drainer, whatever becomes of the caller. Unlike
    * `freeParts` this reads none of the data, so data that is damaged or cannot be read never holds up the bucket: its
    * queue entry is skipped with backoff. Which data goes is `freeParts`'s rule
    */
  def queueParts(tree: TieredKeyValueList, uploadId: UUID, taken: Set[Int], walk: TieredKeyValueList): Future[Unit] =
    UploadRecords.walkPartsTried(walk, uploadId, 1)(_ > PartsBatch).flatMap: found =>
      val batch = found.take(PartsBatch)
      if batch.isEmpty then
        Future.unit
      else
        val now = System.currentTimeMillis()
        val cleanups = batch.toList.flatMap: (n, part, _) =>
          partCleanup(knownFrees(s"Part $n of upload $uploadId", part, taken(n)))
        val deletes = batch.toList.map((n, _, revision) => UploadKeys.partKey(uploadId, n) -> revision)
        for
          _ <- last(Finish.Nested):
            for
              _ <- tree.prepareUpdates(Nil, Nil, deletesAtRevision = deletes)
              _ <- if cleanups.isEmpty then Future.unit else gateway.prepareQueueAll(cleanups.map(_ -> now))
            yield batch.size
          _ <- if found.size <= PartsBatch then Future.unit else queueParts(tree, uploadId, taken, walk)
        yield ()

  /** The cleanup that does what `frees` (of `partFrees`) says */
  private def partCleanup(frees: (Option[(KeyValueObjectPointer, Boolean)], Option[ObjectPointer]))
      : Option[CleanupEntry] =
    frees match
      case (Some((root, true)), _) =>
        Some(CleanupEntry(CleanupEntry.Entry.FreeObject(CleanupEntry.FreeObject(ByteString.copyFrom(root.toArray)))))
      case (Some((root, false)), _) =>
        Some(CleanupEntry(CleanupEntry.Entry.FreeTree(CleanupEntry.FreeTree(ByteString.copyFrom(root.toArray)))))
      case (None, Some(segment)) =>
        Some(CleanupEntry(CleanupEntry.Entry.FreeData(
          CleanupEntry.FreeData(Seq(ByteString.copyFrom(segment.toArray))))))
      case (None, None) => None

  /** What freeing a part record's data takes, its segments kept if `taken` (the completed object took them): a tree
    * part's tree, with whether its segments go, to free first; then the record's own object (a segment part's segment
    * unless taken; a tree part's root object)
    */
  private def partFrees(part: PartRecord, taken: Boolean)
      : (Option[(KeyValueObjectPointer, Boolean)], Option[ObjectPointer]) =
    part.data match
      case PartRecord.Data.Segment(segment) =>
        (None, Option.when(!taken)(DataObjectPointer(segment.toByteArray)))
      case PartRecord.Data.Tree(bytes) =>
        val root = KeyValueObjectPointer(bytes.toByteArray)
        (Some((root, !taken)), Some(root))
      case PartRecord.Data.Empty => (None, None)

  /** `partFrees` of a part record as parsed. Of a damaged one (it, or a pointer in it, does not parse, or its data is
    * missing) nothing: what it names is not known, so it is leaked, which is logged as an error naming `what`
    */
  private def knownFrees(what: String, part: Try[PartRecord], taken: Boolean)
      : (Option[(KeyValueObjectPointer, Boolean)], Option[ObjectPointer]) =
    def checked(p: PartRecord) =
      if p.data.isEmpty && (p.size > 0 || p.md5.isEmpty) then
        throw new IllegalStateException("A part record names no data")
      partFrees(p, taken)
    part.flatMap(p => Try(checked(p))) match
      case Success(frees) => frees
      case Failure(err) =>
        scribe.error(s"$what: its record is damaged, and any data it names is leaked", err)
        (None, None)

  /** Frees a part record's data, as `partFrees` answered it, in transactions of its own, leaving the record */
  private def freePart(frees: (Option[(KeyValueObjectPointer, Boolean)], Option[ObjectPointer])): Future[Unit] =
    val (tree, own) = frees
    for
      _ <- tree.fold(Future.unit)((root, segments) => freeTree(root, segments))
      _ <- Frees.free(client, own.toList)
    yield ()

  /** `work` in the bucket `name`, if it is live and of the creation `creationId`, as a settled read of its record
    * finds it. Otherwise the entry is ended alone: the bucket's own cleanup frees what it held. A tree found gone
    * (`HostEntryGone`) ends the entry too, once `whyGone` confirms the bucket gone or deleting; otherwise the write
    * path's read was stale, and the handler fails (`StaleWritePath`)
    */
  private def inBucket(name: String, creationId: UUID, finish: Finish)
                      (work: BucketRecord => Future[Unit]): Future[Unit] =
    buckets.getUnchecked(name).flatMap:
      case Some(record) if Buckets.creationId(record) == creationId =>
        Future.delegate(work(record)).recoverWith:
          case _: HostEntryGone =>
            buckets.whyGone(name, creationId).flatMap:
              case Some(_) => last(finish)(Future.successful(0))
              case None => Future.failed(StaleWritePath())
      case _ => last(finish)(Future.successful(0))

  /** A handler's last transaction: `stage` (answering how many writes it staged) and `prepareFinish`. Committed
    * unless it holds nothing (nothing staged, and `Nested`), aborted on any failure, which fails the handler: a
    * handler's last transaction is not retried by itself, as the drainer handles the entry again
    */
  private def last(finish: Finish)(stage: Transaction ?=> Future[Int]): Future[Unit] =
    val tx = client.newTransaction()
    given Transaction = tx
    val staged =
      for
        writes <- Future.delegate(stage)
        _ <- prepareFinish(finish)
      yield
        writes > 0 || finish.isInstanceOf[Finish.Remove]
    staged.transformWith:
      case Success(true) => tx.commit().map(_ => ())
      case Success(false) =>
        tx.abort(new IllegalStateException("nothing to commit"))
        Future.unit
      case Failure(err) =>
        tx.abort(err)
        Future.failed(err)
