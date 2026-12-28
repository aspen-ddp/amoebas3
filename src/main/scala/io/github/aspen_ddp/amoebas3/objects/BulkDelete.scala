package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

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

  /** How many failures of a batch halve it, and how many of a single item give it up */
  private val BatchAttempts = 2
  private val ItemAttempts = 5

  /** An object's index entry, sound, as a settled read found it at `revision` */
  final case class Item(key: String, entry: IndexValue.ObjectEntry, revision: ObjectRevision)

  /** `spared`: changed since they were judged, and either gone or no longer wanted. That includes an item which an
    * attempt of unknown outcome deleted, if an object no longer wanted was written over it before it was read again.
    * `failed`: given up on. `stopped`: `proceed` answered false, and the items not yet deleted were left. If the
    * attempt before it had an unknown outcome, its items may be deleted though they are not counted
    */
  final case class Result(deleted: Int, spared: Int, failed: Vector[String], stopped: Boolean)

  /** The cleanup of `items` deleted by `deleteId`, with due times: the purges of their tombstones, due
    * `IndexEntries.TombstonePurgeDelay` after `now`, and the frees of their segments and root objects, due `grace`
    * after it. Many keys share a purge and many segments a FreeData, up to `MaxCleanupBytes`; each reference to a root
    * object has a FreeObject of its own, as each lowers its count once
    */
  def cleanup(bucket: String, record: BucketRecord, items: Seq[Item], deleteId: UUID, now: Long,
              grace: FiniteDuration): List[(CleanupEntry, Long)] =
    val id = ByteString.copyFrom(uuid2byte(deleteId))
    val purges = cut(items.map(item => ByteString.copyFrom(IndexEntries.indexKey(item.key).bytes))): keys =>
      CleanupEntry(CleanupEntry.Entry.PurgeTombstone(CleanupEntry.PurgeTombstone(
        bucket = bucket,
        creationId = record.creationId,
        keys = keys,
        deleteId = id)))
    val (data, others) = items.flatMap(item => IndexEntries.dataCleanup(item.entry)).partition(_.entry.isFreeData)
    val segments = cut(data.flatMap(_.getFreeData.segments)): segments =>
      CleanupEntry(CleanupEntry.Entry.FreeData(CleanupEntry.FreeData(segments)))
    purges.map(_ -> (now + IndexEntries.TombstonePurgeDelay.toMillis)) ++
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

  /** An item and the delete id of its tombstone: the batch's, until it is found changed (`judgedAgain`) */
  private final case class Pending(item: Item, deleteId: UUID)

  /** Items to delete together. `reread`: an attempt at them failed, so they are read again first */
  private final case class Batch(items: Vector[Pending], reread: Boolean)

  /** What became of a batch: how many of its items were deleted and spared, and how it ended */
  private final case class Outcome(deleted: Int, spared: Int, end: End)

  private enum End:
    case Finished
    case Stopped
    /** It failed too often: the items left, and the last failure */
    case Exhausted(left: Vector[Pending], err: Throwable)

/** Deletes many entries of a bucket's object index, given at the revisions they were judged at: the bulk form of
  * `ObjectStore.delete`, for background work. Each entry is deleted only at the revision at which its caller, or
  * `wanted`, judged it
  */
class BulkDelete(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore):
  import BulkDelete.*

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Deletes `items` (their keys distinct) of the bucket `bucket`, which `record` describes, in batches of `batch` (at
    * most `MaxBatch`), one after another.
    *
    * One transaction replaces a batch's entries by tombstones of one delete id, each requiring its entry's revision
    * (the pins), and queues their cleanup (`cleanup`). As for a single delete, the bucket is not guarded; `guard`
    * stages what every transaction must hold besides.
    *
    * After a failed transaction, whether it aborted or its outcome is unknown, `proceed` is asked first: false ends
    * the call. Then the batch's keys are read again (settled). One at its revision is tried again; a tombstone of its
    * own delete id is a deletion that committed; an object changed since is deleted as it is now if `wanted` says
    * so, and anything else is spared, a damaged entry included. After `BatchAttempts` failures the batch is halved, and
    * a single item is given up on, and logged, after `ItemAttempts`. The client's retry strategy spaces the attempts.
    *
    * An object deleted as it is after a change gets a tombstone of a new delete id. An attempt of unknown outcome may
    * have deleted what was there before it, and the purge which that one queued, due earlier, must not find its own
    * delete id in the later tombstone and remove it too soon.
    *
    * Fails with the failure of `proceed` or of such a read, and with `BucketRegistry.answeringGone`'s error if a
    * transaction finds the bucket gone; what was deleted before stays so. A read of a bucket that is gone finds
    * nothing, so its items may also count as spared
    */
  def delete(bucket: String, record: BucketRecord, items: Vector[Item], batch: Int = MaxBatch)
            (wanted: (String, IndexValue.ObjectEntry) => Boolean, guard: Transaction ?=> Unit,
             proceed: () => Future[Boolean]): Future[Result] =
    require(batch > 0 && batch <= MaxBatch, s"a batch of $batch")

    /** The batch's transaction */
    def tombstones(items: Vector[Pending]): Future[Unit] =
      client.transact: tx =>
        given Transaction = tx
        buckets.answeringGone(bucket, record):
          guard
          val now = System.currentTimeMillis()
          val byId = items.groupMap(_.deleteId)(_.item).toList
          val inserts = byId.flatMap: (deleteId, items) =>
            val value = Value(IndexEntries.tombstone(deleteId, now).toByteArray)
            items.map: item =>
              TKVLInsert(IndexEntries.indexKey(item.key), value, requiredRevision = Some(item.revision))
          for
            _ <- objects.indexWriteAll(bucket, record, inserts)
            _ <- gateway.prepareQueueAll(byId.flatMap: (deleteId, items) =>
              cleanup(bucket, record, items, deleteId, now, gateway.config.dataGracePeriod))
            _ <- prepared(items.map(_.item.key))
          yield ()

    /** The items still to delete, as they are now, and how many are deleted already, by their delete ids. Those that
      * changed share a delete id that no attempt has used
      */
    def judgedAgain(items: Vector[Pending]): Future[(Vector[Pending], Int)] =
      val changedId = UUID.randomUUID()
      val tree = buckets.indexTree(bucket, record, deadlinePerRead = true)
      held(tree, items.map(p => IndexEntries.indexKey(p.item.key))).map: found =>
        val now = items.map: pending =>
          val item = pending.item
          found.get(IndexEntries.indexKey(item.key)) match
            case None => None
            case Some(vs) if vs.revision == item.revision => Some(Right(pending))
            case Some(vs) =>
              Try(IndexEntries.parseSound(item.key, vs.value.bytes).value) match
                case Success(IndexValue.Value.Tombstone(t)) =>
                  Option.when(byte2uuid(t.deleteId.toByteArray) == pending.deleteId)(Left(()))
                case Success(IndexValue.Value.Entry(entry)) =>
                  Option.when(wanted(item.key, entry))(
                    Right(Pending(Item(item.key, entry, vs.revision), changedId)))
                case Success(IndexValue.Value.Empty) => None
                case Failure(err) =>
                  scribe.error(s"The index entry of ${item.key} in bucket $bucket is damaged: it is not deleted", err)
                  None
        (now.flatten.collect { case Right(pending) => pending }, now.count(_.contains(Left(()))))

    /** Attempts at `work` until it is done, stopped, or has failed too often */
    def run(work: Batch): Future[Outcome] =
      @volatile var left = work.items
      @volatile var reread = work.reread
      @volatile var deleted = 0
      @volatile var failures = 0
      @volatile var ended: Option[End] = None

      def outcome(e: End): Outcome =
        val open = e match
          case End.Exhausted(items, _) => items.size
          case End.Stopped => left.size
          case End.Finished => 0
        Outcome(deleted, work.items.size - deleted - open, e)

      // `End` is only acted on by the next attempt, which the retry strategy delays: so what follows this batch, its
      // halves above all, is spaced from the failure too
      def onFailure(err: Throwable): Future[Unit] = err match
        case gone: S3Error => Future.failed(StopRetrying(gone))
        case _ =>
          failures += 1
          reread = true
          Future.delegate(proceed()).transform:
            case Failure(e) => Failure(StopRetrying(e))
            case Success(false) =>
              ended = Some(End.Stopped)
              Success(())
            case Success(true) =>
              if failures >= (if left.size > 1 then BatchAttempts else ItemAttempts) then
                ended = Some(End.Exhausted(left, err))
              Success(())

      def current(): Future[Unit] =
        if !reread then
          Future.unit
        else
          Future.delegate(judgedAgain(left)).transform:
            case Failure(e) => Failure(StopRetrying(e))
            case Success((items, committed)) =>
              left = items
              deleted += committed
              reread = false
              Success(())

      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("object.bulkDelete")(onFailure)):
        ended match
          case Some(e) => Future.successful(outcome(e))
          case None =>
            current().flatMap: _ =>
              if left.isEmpty then
                Future.successful(outcome(End.Finished))
              else
                tombstones(left).map: _ =>
                  deleted += left.size
                  outcome(End.Finished)

    def all(batches: List[Batch], done: Result): Future[Result] = batches match
      case Nil => Future.successful(done)
      case work :: others =>
        run(work).flatMap: outcome =>
          val counted = done.copy(deleted = done.deleted + outcome.deleted, spared = done.spared + outcome.spared)
          outcome.end match
            case End.Finished => all(others, counted)
            case End.Stopped => Future.successful(counted.copy(stopped = true))
            case End.Exhausted(Vector(Pending(item, _)), err) =>
              scribe.error(s"Object ${item.key} of bucket $bucket could not be deleted in $ItemAttempts attempts", err)
              all(others, counted.copy(failed = counted.failed :+ item.key))
            case End.Exhausted(left, _) =>
              val halves = left.grouped((left.size + 1) / 2).toList
              all(halves.map(Batch(_, reread = true)) ::: others, counted)

    val batches = items.grouped(batch).toList.map: some =>
      val deleteId = UUID.randomUUID()
      Batch(some.map(Pending(_, deleteId)), reread = false)
    all(batches, Result(0, 0, Vector.empty, stopped = false))

  /** Called once a batch is staged, before its commit: a seam for tests */
  private[amoebas3] def prepared(keys: Seq[String]): Future[Unit] = Future.unit
