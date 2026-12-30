package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.ObjectStore.UncertainDelete
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.google.protobuf.ByteString

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success, Try}

object BulkDelete:
  /** The most entries one transaction deletes */
  val MaxBatch = 100

  /** The largest cleanup entry of more than one key or segment: it must fit a node of the queue beside others */
  val MaxCleanupBytes = 4096

  /** How many failures of a batch halve it, and how many of a single key set it aside or give it up */
  private val BatchAttempts = 2
  private val AsideAttempts = 2
  private val ItemAttempts = 5

  /** An object's index entry, sound, as a settled read found it at `revision` */
  final case class Item(key: String, entry: IndexValue.ObjectEntry, revision: ObjectRevision)

  /** `spared`: changed since they were judged, and either gone or no longer wanted. That includes an item which an
    * attempt of unknown outcome deleted, if nothing proves it: an object no longer wanted was written over it, and over
    * every other item of that attempt, before they were read again. `failed`: given up on. `stopped`: `proceed`
    * answered false, and the items not yet deleted were left. If the attempt before it had an unknown outcome, its
    * items may be deleted though they are not counted
    */
  final case class Result(deleted: Int, spared: Int, failed: Vector[String], stopped: Boolean)

  /** What the last attempt of this call was to delete at a key: the object that `writeId` marks, in the bucket that
    * `record` describes. `unchanged`: the entry read now is at the revision it required. `uncertain`: the outcome of
    * an attempt is unknown; it may be an earlier one, of another object, if the policy had the key deleted anew since.
    * `proven`: one of those is known to have committed
    */
  final case class Previous(record: BucketRecord, writeId: UUID, unchanged: Boolean, uncertain: Boolean,
                            proven: Boolean)

  /** What to do with a key read: delete the object there, leave it, or leave it to the caller */
  enum Decision:
    case Delete, Leave, SetAside

  /** What became of a key */
  enum Fate:
    /** Deleted by this call, whatever is at the key now */
    case Deleted
    /** Nothing there, or left there */
    case Spared
    /** Left to the caller. `uncertain`: the first attempt at it whose outcome is unknown, if there was one */
    case SetAside(uncertain: Option[UncertainDelete])
    /** It failed too often */
    case GivenUp
    /** Not settled because of `err`, which also fails the call, unless it is the failed read of a key under
      * `Policy.setsAside`. `uncertain`: the outcome of an attempt at the key is unknown
      */
    case Failed(err: Throwable, uncertain: Boolean)

  /** What a caller of the engine decides. Its methods are called for one batch at a time. Attempts are counted since
    * the batch was last halved
    */
  trait Policy:
    /** The site of `RetryCounters` that failed attempts count under */
    def site: String

    /** The record of the bucket, read for each attempt that reads the keys */
    def record(): Future[BucketRecord]

    /** The index value at `key`. A failure spares the key, and is logged */
    def parse(key: String, bytes: Array[Byte]): IndexValue

    /** What to do with `key`, just read. `entry`: None if the key is absent or holds a tombstone or a delete marker;
      * the decision is then ignored. `previous`: None if no attempt was made at the key. Not called for a key whose
      * value `parse` refuses, or whose read failed under `setsAside`
      */
    def judge(record: BucketRecord, key: String, entry: Option[IndexValue.ObjectEntry],
              previous: Option[Previous]): Decision

    /** Called once per key, unless the call was stopped. Must not throw. `Fate.SetAside` need not follow a
      * `judge` of the key that answered it: a key that fails alone, or whose read failed, is set aside too
      */
    def settled(key: String, fate: Fate): Unit

    /** Stages what every transaction must hold besides */
    def guard(using Transaction): Unit = ()

    /** Asked after each failed attempt: false stops the call */
    def proceed(): Future[Boolean] = Future.successful(true)

    /** How many reads of a batch's keys run at once, each of a run of neighbours */
    def readLanes: Int = 1

    /** Whether a key that fails alone, or whose read fails, is set aside: after 2 attempts. Else given up after 5 */
    def setsAside: Boolean = false

  /** The cleanup of `items` deleted by `deleteId`, with due times: the purges of their tombstones, due
    * `IndexEntries.TombstonePurgeDelay` after `now`, and the frees of their segments and root objects, due `grace`
    * after it. Many keys share a purge and many segments a FreeData, up to `MaxCleanupBytes`; each reference to a root
    * object has a FreeObject of its own, as each lowers its count once
    */
  def cleanup(bucket: String, record: BucketRecord, items: Seq[Item], deleteId: UUID, now: Long,
              grace: FiniteDuration): List[(CleanupEntry, Long)] =
    purges(bucket, record, items.map(_.key), deleteId, now) ++ frees(items.map(_.entry), now, grace)

  /** The purges of `cleanup`, of the tombstones that `deleteId` put at `emptied` */
  def purges(bucket: String, record: BucketRecord, emptied: Seq[String], deleteId: UUID,
             now: Long): List[(CleanupEntry, Long)] =
    val id = idBytes(deleteId)
    cut(emptied.map(key => ByteString.copyFrom(IndexEntries.indexKey(key).bytes))): keys =>
      CleanupEntry(CleanupEntry.Entry.PurgeTombstone(CleanupEntry.PurgeTombstone(
        bucket = bucket,
        creationId = record.creationId,
        keys = keys,
        deleteId = id)))
    .map(_ -> (now + IndexEntries.TombstonePurgeDelay.toMillis))

  /** The frees of `cleanup`, of the data of `entries` */
  def frees(entries: Seq[IndexValue.ObjectEntry], now: Long, grace: FiniteDuration): List[(CleanupEntry, Long)] =
    val (data, others) = entries.flatMap(IndexEntries.dataCleanup).partition(_.entry.isFreeData)
    val segments = cut(data.flatMap(_.getFreeData.segments)): segments =>
      CleanupEntry(CleanupEntry.Entry.FreeData(CleanupEntry.FreeData(segments)))
    (segments ++ others).map(_ -> (now + grace.toMillis))

  /** The entries `entry` makes of `values`, in order, each of as many as `MaxCleanupBytes` allows, at least one */
  private def cut(values: Seq[ByteString])(entry: Seq[ByteString] => CleanupEntry): List[CleanupEntry] =
    values.foldLeft(List.empty[Vector[ByteString]]):
      case (last :: full, value) if entry(last :+ value).serializedSize <= MaxCleanupBytes => (last :+ value) :: full
      case (all, value) => Vector(value) :: all
    .reverse.map(entry)

  /** What `tree` holds at `keys`, those absent left out. Reads each leaf that holds some of them, one after another,
    * so neighbouring keys cost few reads. A key that its leaf lacks costs a descent and a read of that leaf of its own
    */
  private[amoebas3] def held(tree: TieredKeyValueList, keys: Seq[Key])
                            (using ExecutionContext): Future[Map[Key, ValueState]] =
    def next(left: List[Key], found: Map[Key, ValueState]): Future[Map[Key, ValueState]] = left match
      case Nil => Future.successful(found)
      case key :: others =>
        tree.getContainingNode(key).flatMap:
          case None => Future.successful(found)
          case Some(node) =>
            // One not in this node is absent or in another: it is looked for itself
            val (here, elsewhere) = others.partition(node.contains)
            next(elsewhere, found ++ (key :: here).flatMap(k => node.get(k).map(k -> _)))
    next(keys.toList, Map.empty)

  /** The object an attempt is to delete, in the bucket that `record` describes */
  private final case class Target(item: Item, record: BucketRecord):
    def writeId: UUID = IndexEntries.writeId(item.entry)

  /** A key not settled yet. `target`: what attempts at it are to delete, as last judged; None before the first read.
    * `deleteIds`: those of the attempts at it. `uncertain`: the first of them whose outcome is unknown. It is never
    * cleared, as that attempt may commit at any later time
    */
  private final case class Pending(key: String, target: Option[Target] = None,
                                   deleteIds: Set[ByteString] = Set.empty,
                                   uncertain: Option[UncertainDelete] = None):
    def failed(err: Throwable): Fate = Fate.Failed(err, uncertain.isDefined)

  /** Keys to delete together. `read`: they are read and judged before the first attempt */
  private final case class Batch(keys: Vector[Pending], read: Boolean)

  /** What a read found at a key */
  private enum Found:
    case Nothing
    case Tombstone(deleteId: ByteString)
    /** Its value does not parse, which was logged */
    case Damaged
    case Object(item: Item)

  /** How a batch ended: with all of its keys settled, but for those it names here, and any left when it was stopped */
  private enum End:
    case Finished
    case Stopped
    case Halved(halves: List[Batch])
    case Failed(left: Vector[Pending], err: Throwable)

  private def idBytes(deleteId: UUID): ByteString = ByteString.copyFrom(uuid2byte(deleteId))

  /** The policy of `BulkDelete.delete`, which has its contract. It counts what became of the items */
  private final class Judged(described: BucketRecord, wanted: (String, IndexValue.ObjectEntry) => Boolean,
                             guarding: Transaction ?=> Unit, goOn: () => Future[Boolean]) extends Policy:
    @volatile private var counts = Result(0, 0, Vector.empty, stopped = false)

    def result: Result = counts

    def site: String = "object.bulkDelete"

    def record(): Future[BucketRecord] = Future.successful(described)

    def parse(key: String, bytes: Array[Byte]): IndexValue = IndexEntries.parseSound(key, bytes)

    def judge(record: BucketRecord, key: String, entry: Option[IndexValue.ObjectEntry],
              previous: Option[Previous]): Decision =
      if previous.exists(_.unchanged) || entry.exists(wanted(key, _)) then Decision.Delete else Decision.Leave

    def settled(key: String, fate: Fate): Unit =
      counts = fate match
        case Fate.Deleted => counts.copy(deleted = counts.deleted + 1)
        case Fate.Spared => counts.copy(spared = counts.spared + 1)
        case Fate.GivenUp => counts.copy(failed = counts.failed :+ key)
        // The call fails, and its result with it. Nothing is set aside
        case _: Fate.Failed | _: Fate.SetAside => counts

    override def guard(using Transaction): Unit = guarding

    override def proceed(): Future[Boolean] = goOn()

/** Deletes many entries of a bucket's object index: the bulk form of `ObjectStore.delete`. One engine does it, which
  * reports what became of each key, and a `Policy` decides what differs between its callers: `deleteKeys` starts from
  * keys, and `delete`, for background work, from entries already judged. Each entry is deleted only at the revision
  * at which it was judged
  */
class BulkDelete(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore):
  import BulkDelete.*

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Deletes `items` (their keys distinct) of the bucket `bucket`, which `record` describes, in batches of `batch` (at
    * most `MaxBatch`), one after another, as `Engine` says. The first attempt at a batch goes by the items as given,
    * without a read. `guard` stages what every transaction must hold besides.
    *
    * After a failed transaction `proceed` is asked first: false ends the call. Of the keys then read again, one at its
    * revision is tried again, and an object changed since is deleted as it is now if `wanted` says so. Anything else
    * is spared, a damaged entry included, unless it is proven that an attempt deleted the item. A single item is given
    * up on, and logged, after `ItemAttempts`.
    *
    * Fails with the failure of `proceed` or of such a read, and with `BucketRegistry.answeringGone`'s error if a
    * transaction finds the bucket gone; what was deleted before stays so. A read of a bucket that is gone finds
    * nothing, so its items may also count as spared
    */
  def delete(bucket: String, record: BucketRecord, items: Vector[Item], batch: Int = MaxBatch)
            (wanted: (String, IndexValue.ObjectEntry) => Boolean, guard: Transaction ?=> Unit,
             proceed: () => Future[Boolean]): Future[Result] =
    require(batch > 0 && batch <= MaxBatch, s"a batch of $batch")
    val policy = new Judged(record, wanted, guard, proceed)
    val batches = items.grouped(batch).toList.map: some =>
      Batch(some.map(item => Pending(item.key, Some(Target(item, record)))), read = false)
    new Engine(bucket, policy).run(batches).map: finished =>
      policy.result.copy(stopped = !finished)

  /** Deletes what `policy` says of `keys`, distinct and at most `MaxBatch`, of the bucket `bucket`, as one batch, which
    * is read before the first attempt (`Engine`). Completes once every key is settled, or once `policy` stopped it.
    * Fails with the failure of the policy's `record` or `proceed`, of a read unless `setsAside`, and with
    * `BucketRegistry.answeringGone`'s error if a transaction finds the bucket gone; the keys not settled by then are
    * settled as `Failed` first
    */
  private[objects] def deleteKeys(bucket: String, keys: Vector[String], policy: Policy): Future[Unit] =
    require(keys.size <= MaxBatch, s"a batch of ${keys.size}")
    new Engine(bucket, policy).run(List(Batch(keys.map(Pending(_)), read = true))).map(_ => ())

  /** One call's deletion of batches of keys of the bucket `bucket`, one after another.
    *
    * One transaction replaces a batch's entries by tombstones of one delete id, each requiring its entry's revision
    * (the pins), and queues their cleanup (`cleanup`). As for a single delete, the bucket is not guarded; the policy's
    * `guard` stages what every transaction must hold besides.
    *
    * After a failed transaction, whether it aborted or its outcome is unknown, the policy's `proceed` is asked, and the
    * batch's keys are read (settled) and judged again. After `BatchAttempts` failures the batch is halved, and a single
    * key is set aside after `AsideAttempts`, or given up on, and logged, after `ItemAttempts`. The client's retry
    * strategy spaces the attempts.
    *
    * Every attempt has a delete id of its own. So a tombstone tells which attempt wrote it, and as an attempt deletes
    * all of its keys or none, it proves each of them deleted, whatever is there now. And an object written after such
    * an attempt, and deleted by a later one, gets a tombstone that the earlier one's purge, due sooner, leaves alone
    */
  private final class Engine(bucket: String, policy: Policy):
    /** The delete ids of the tombstones read so far: those of this call's among them are of attempts that committed */
    @volatile private var tombstonesSeen = Set.empty[ByteString]

    /** Settles every key of `batches`, in order. Answers false if the policy stopped it. If it fails, every key left
      * was settled as `Failed`
      */
    def run(batches: List[Batch]): Future[Boolean] = batches match
      case Nil => Future.successful(true)
      case batch :: others =>
        attemptAll(batch).flatMap:
          case End.Finished => run(others)
          case End.Stopped => Future.successful(false)
          case End.Halved(halves) => run(halves ::: others)
          case End.Failed(left, err) =>
            (left ++ others.flatMap(_.keys)).foreach(pending => policy.settled(pending.key, pending.failed(err)))
            Future.failed(err)

    /** Attempts at `batch` until it is done, stopped, or has failed too often. Never fails */
    private def attemptAll(batch: Batch): Future[End] =
      @volatile var left = batch.keys
      @volatile var read = batch.read
      @volatile var failures = 0
      @volatile var ended: Option[End] = None

      // `ended` is only acted on by the next attempt, which the retry strategy delays: so what follows this batch, its
      // halves above all, is spaced from the failure too
      def onFailure(err: Throwable): Future[Unit] = err match
        case gone: S3Error => Future.failed(StopRetrying(gone))
        case _ =>
          failures += 1
          read = true
          err match
            case _: TransactionOutcomeUnknown =>
              left = left.map(p => p.copy(uncertain =
                p.uncertain.orElse(p.target.map(target => UncertainDelete(target.record, target.writeId)))))
            case _ => ()
          Future.delegate(policy.proceed()).transform:
            case Failure(e) => Failure(StopRetrying(e))
            case Success(false) =>
              ended = Some(End.Stopped)
              Success(())
            case Success(true) =>
              if left.size > 1 && failures >= BatchAttempts then
                ended = Some(End.Halved(left.grouped((left.size + 1) / 2).toList.map(Batch(_, read = true))))
              else if left.size == 1 && failures >= (if policy.setsAside then AsideAttempts else ItemAttempts) then
                settleFailing(left.head, err)
                left = Vector.empty
                ended = Some(End.Finished)
              Success(())

      /** Reads and judges the keys, if they must be */
      def current(): Future[Unit] =
        if !read then
          Future.unit
        else
          Future.delegate(judged(left)).transform:
            case Failure(e) => Failure(StopRetrying(e))
            case Success(outcomes) =>
              left = outcomes.collect { case Right(pending) => pending }
              read = false
              outcomes.foreach:
                case Left((key, fate)) => policy.settled(key, fate)
                case Right(_) => ()
              Success(())

      def attempt(): Future[End] =
        current().flatMap: _ =>
          if left.isEmpty then
            Future.successful(End.Finished)
          else
            val deleteId = UUID.randomUUID()
            left = left.map(p => p.copy(deleteIds = p.deleteIds + idBytes(deleteId)))
            tombstones(left.flatMap(_.target), deleteId).map: _ =>
              val deleted = left
              left = Vector.empty
              deleted.foreach(pending => policy.settled(pending.key, Fate.Deleted))
              End.Finished

      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting(policy.site)(onFailure)):
        ended.fold(attempt())(Future.successful)
      .recover:
        case err => End.Failed(left, err)

    /** Settles a key that failed too often alone, the last time with `err` */
    private def settleFailing(pending: Pending, err: Throwable): Unit =
      if policy.setsAside then
        policy.settled(pending.key, Fate.SetAside(pending.uncertain))
      else
        scribe.error(s"Object ${pending.key} of bucket $bucket could not be deleted in $ItemAttempts attempts", err)
        policy.settled(pending.key, Fate.GivenUp)

    /** Reads `keys` and judges each: its fate, or what the next attempt is to delete */
    private def judged(keys: Vector[Pending]): Future[Vector[Either[(String, Fate), Pending]]] =
      for
        record <- policy.record()
        (held, unread) <- readAll(buckets.indexTree(bucket, record, deadlinePerRead = true), keys.map(_.key))
      yield
        val found = keys.map: pending =>
          pending -> unread.get(pending.key).toLeft(foundAt(pending, held.get(IndexEntries.indexKey(pending.key))))
        // All of them before any key is judged: one's tombstone tells of the others
        tombstonesSeen ++= found.collect { case (_, Right(Found.Tombstone(deleteId))) => deleteId }
        found.map:
          case (pending, Right(now)) => judgedAs(record, pending, now)
          case (pending, Left(err)) =>
            Left(pending.key -> (
              if proven(pending) then Fate.Deleted
              else if pending.uncertain.isDefined then pending.failed(err)
              else Fate.SetAside(None)))

    /** Whether a tombstone read so far shows that an attempt at the key of `pending` committed */
    private def proven(pending: Pending): Boolean = pending.deleteIds.exists(tombstonesSeen)

    /** What `tree` holds at `keys`, and the failures of those that could not be read, which fail it unless the policy
      * sets such keys aside. The keys are read in `readLanes` runs of neighbours at once
      */
    private def readAll(tree: TieredKeyValueList, keys: Vector[String])
        : Future[(Map[Key, ValueState], Map[String, Throwable])] =
      val size = math.max(1, (keys.size + policy.readLanes - 1) / policy.readLanes)
      val lanes = keys.sortBy(IndexEntries.indexKey)(using ByteArrayKeyOrdering).grouped(size).toVector
      Future.traverse(lanes): lane =>
        Future.delegate(read(tree, lane.map(IndexEntries.indexKey))).map((_, Map.empty[String, Throwable])).recover:
          case err if policy.setsAside =>
            scribe.warn(s"${lane.size} keys of bucket $bucket, from ${lane.head} on, could not be read: each " +
              "is set aside, unless an earlier attempt at it settles it", err)
            (Map.empty[Key, ValueState], lane.map(_ -> err).toMap)
      .map: reads =>
        (reads.flatMap(_._1).toMap, reads.flatMap(_._2).toMap)

    /** What `held`, just read at the key of `pending`, is */
    private def foundAt(pending: Pending, held: Option[ValueState]): Found = held match
      case None => Found.Nothing
      case Some(vs) =>
        pending.target.map(_.item).filter(_.revision == vs.revision) match
          case Some(unchanged) => Found.Object(unchanged)
          case None =>
            Try(policy.parse(pending.key, vs.value.bytes).value) match
              case Success(IndexValue.Value.Tombstone(t)) => Found.Tombstone(t.deleteId)
              case Success(IndexValue.Value.Entry(entry)) => Found.Object(Item(pending.key, entry, vs.revision))
              // No object is there
              case Success(IndexValue.Value.Marker(_) | IndexValue.Value.Empty) => Found.Nothing
              case Failure(err) =>
                scribe.error(s"The index entry of ${pending.key} in bucket $bucket is damaged: it is not deleted", err)
                Found.Damaged

    private def judgedAs(record: BucketRecord, pending: Pending, now: Found): Either[(String, Fate), Pending] =
      val key = pending.key
      val known = proven(pending)

      def decision(item: Option[Item]): Decision =
        val previous = pending.target.map: target =>
          Previous(target.record, target.writeId, unchanged = item.exists(_.revision == target.item.revision),
            uncertain = pending.uncertain.isDefined, proven = known)
        policy.judge(record, key, item.map(_.entry), previous)

      def left(fate: Fate): Either[(String, Fate), Pending] = Left(key -> (if known then Fate.Deleted else fate))

      now match
        case Found.Damaged => left(Fate.Spared)
        case Found.Nothing | Found.Tombstone(_) =>
          decision(None)
          left(Fate.Spared)
        case Found.Object(item) =>
          decision(Some(item)) match
            case Decision.Delete => Right(pending.copy(target = Some(Target(item, record))))
            case Decision.Leave => left(Fate.Spared)
            case Decision.SetAside => left(Fate.SetAside(pending.uncertain))

    /** The transaction of an attempt at `targets`, all in the bucket as one record describes it */
    private def tombstones(targets: Vector[Target], deleteId: UUID): Future[Unit] =
      val record = targets.head.record
      val items = targets.map(_.item)
      client.transact: tx =>
        given Transaction = tx
        buckets.answeringGone(bucket, record):
          policy.guard
          val now = System.currentTimeMillis()
          val value = Value(IndexEntries.tombstone(deleteId, now).toByteArray)
          val inserts = items.toList.map: item =>
            TKVLInsert(IndexEntries.indexKey(item.key), value, requiredRevision = Some(item.revision))
          for
            _ <- objects.indexWriteAll(bucket, record, inserts)
            _ <- gateway.prepareQueueAll(
              cleanup(bucket, record, items, deleteId, now, gateway.config.dataGracePeriod))
            _ <- prepared(items.map(_.key))
          yield ()

  /** The read of a run of neighbouring keys: a seam for tests */
  private[objects] def read(tree: TieredKeyValueList, keys: Seq[Key]): Future[Map[Key, ValueState]] = held(tree, keys)

  /** Called once a batch is staged, before its commit: a seam for tests */
  private[amoebas3] def prepared(keys: Seq[String]): Future[Unit] = Future.unit
