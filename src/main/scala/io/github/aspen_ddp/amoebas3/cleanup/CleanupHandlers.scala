package io.github.aspen_ddp.amoebas3.cleanup

import com.google.protobuf.{ByteString, InvalidProtocolBufferException}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry}
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets, StaleWritePath}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, InFlightEntries}
import io.github.aspen_ddp.amoebas3.objects.IndexEntries
import io.github.aspen_ddp.amoebas3.tree.HostEntryGone
import io.github.aspen_ddp.amoebas3.uploads.UploadRecords
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** An entry of a gateway's cleanup queue as read: its key (whose first 8 bytes are its due time, `due`), the key's
  * revision, under which only it may be deleted, and its value
  */
final case class QueueEntry(key: Key, revision: ObjectRevision, due: Long, bytes: Array[Byte])

/** How a handler's last transaction ends its entry */
enum Finish:
  /** The entry is the queue entry `q`: the last transaction deletes it under its revision (the pin) */
  case Remove(q: QueueEntry)

  /** The entry is handled inside another handler, which ends it: nothing to delete. A last transaction that stages
    * nothing else is not committed
    */
  case Nested

object CleanupHandlers:
  /** A `PurgeInFlight` naming the in-flight tree of another gateway, which this one never touches */
  final case class OtherGateway(gatewayId: UUID)
    extends Exception(s"A PurgeInFlight names the in-flight tree of gateway $gatewayId")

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
          freeRooted(decoded("root object", o.rootObject)(KeyValueObjectPointer(_)), segments = true, finish)
        case CleanupEntry.Entry.FreeTree(t) =>
          freeRooted(decoded("root object", t.rootObject)(KeyValueObjectPointer(_)), segments = false, finish)
        case CleanupEntry.Entry.PurgeInFlight(p) => purgeInFlight(p, finish)
        case CleanupEntry.Entry.PurgeTombstone(p) => purgeTombstone(p, finish)
        case CleanupEntry.Entry.Empty => throw new IllegalStateException("A cleanup entry has no case set")
        case other => throw new NotImplementedError(s"No handler yet for $other")

  /** Stages the end of the entry: for `Remove`, the queue entry deleted under its revision, in one `prepareUpdates` */
  def prepareFinish(finish: Finish)(using Transaction): Future[Unit] = finish match
    case Finish.Remove(q) =>
      gateway.cleanupQueue(settled = false).prepareUpdates(Nil, Nil, deletesAtRevision = List(q.key -> q.revision))
    case Finish.Nested => Future.unit

  /** Frees the tree of segments in `rootObject`, its nodes and, with `segments`, its segments: the seam of a test */
  private[cleanup] def freeTree(rootObject: KeyValueObjectPointer, segments: Boolean): Future[Unit] =
    TreeFrees.freeSegmentTree(client, rootObject, segments)

  /** `FreeData`: every segment freed, a batch to a transaction; the last batch's transaction ends the entry */
  private def freeData(segments: List[DataObjectPointer], finish: Finish): Future[Unit] =
    val batches = segments.grouped(Frees.Batch).toList
    for
      _ <- Frees.free(client, batches.dropRight(1).flatten)
      _ <- last(finish)(Frees.prepareFree(client, batches.lastOption.getOrElse(Nil)))
    yield ()

  /** `FreeObject` (with `segments`) or `FreeTree`: the tree freed, then one transaction frees the root object (if
    * not already freed) and ends the entry
    */
  private def freeRooted(rootObject: KeyValueObjectPointer, segments: Boolean, finish: Finish): Future[Unit] =
    for
      _ <- freeTree(rootObject, segments)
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
    * another creation), and a settled read of the key whether it still holds this tombstone (an index tombstone with
    * the entry's `delete_id`, or an `Ended` upload record whose `end_id` is it). If so, the delete goes through the
    * unsettled tree under the revision the read answered, in the transaction that ends the entry: a stale decision
    * fails rather than deletes something newer, and the entry is handled again. Anything else (absent, an object, a
    * later tombstone with its own entry) ends the entry alone. A tree gone (`HostEntryGone`) ends it too, once a
    * settled read of the record confirms it: otherwise the write path's read was stale, and the handler fails
    */
  private def purgeTombstone(purge: CleanupEntry.PurgeTombstone, finish: Finish): Future[Unit] =
    val creationId = decoded("creation id", purge.creationId)(byte2uuid)
    val deleteId = decoded("delete id", purge.deleteId)(byte2uuid)
    val key = Key(purge.key.toByteArray)
    def ours(vs: ValueState): Boolean =
      if purge.uploads then
        UploadRecords.parse(vs.value.bytes).value.ended.exists(e => byte2uuid(e.endId.toByteArray) == deleteId)
      else
        IndexEntries.parse(vs.value.bytes).value.tombstone.exists(t => byte2uuid(t.deleteId.toByteArray) == deleteId)
    def tree(record: BucketRecord, settled: Boolean) =
      if purge.uploads then buckets.uploadsTree(purge.bucket, record, settled)
      else buckets.indexTree(purge.bucket, record, settled)
    buckets.get(purge.bucket).flatMap:
      case Some(record) if Buckets.creationId(record) == creationId =>
        tree(record, settled = true).get(key).flatMap: held =>
          held.filter(ours) match
            case None => last(finish)(Future.successful(0))
            case Some(vs) =>
              last(finish):
                tree(record, settled = false)
                  .prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> vs.revision)).map(_ => 1)
              .recoverWith:
                case _: HostEntryGone =>
                  buckets.whyGone(purge.bucket, creationId).flatMap:
                    case Some(_) => last(finish)(Future.successful(0))
                    case None => Future.failed(StaleWritePath())
      case _ => last(finish)(Future.successful(0))

  /** A handler's last transaction: `stage` (answering how many writes it staged) and `prepareFinish`. Committed
    * unless it holds nothing (nothing staged, and `Nested`), aborted on any failure, which fails the handler: a
    * handler's transactions are not retried, as the entry is handled again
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
