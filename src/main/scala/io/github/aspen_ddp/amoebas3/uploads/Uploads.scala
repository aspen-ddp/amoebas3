package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, UploadRecord}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, ObjectStore}
import io.github.aspen_ddp.amoebas3.tree.HostEntryGone
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, KeyNotAtRevision, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyAlreadyExists, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import java.time.Instant
import java.util.UUID
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

object Uploads:
  /** The highest part number S3 allows */
  val MaxPartNumber = 10000

/** The multipart uploads of a service's buckets, in each bucket's uploads tree (`UploadKeys`, `UploadRecords`).
  * Every read of a bucket record, an upload record or a part record is settled.
  *
  * An upload record is `Live` from CreateMultipartUpload until a Complete or an Abort replaces it by its `Ended`
  * tombstone, which names the request that ended it so that the request's retry recognises its commit; the tombstone's
  * purge goes into `gateway`'s cleanup queue, with the `FreeUploadRemainder` that deletes the upload's part records
  */
class Uploads(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore):
  import Uploads.*

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Starts an upload of `r.key`: see `create(r, id)` */
  def create(r: CreateUploadRequest): Future[UploadInfo] = create(r, UploadKeys.newUploadId())

  /** Starts the upload `id` of `r.key`, holding the request's metadata and checksum settings. Fails NoSuchBucket, and
    * OperationAborted while the bucket is being deleted.
    *
    * One transaction holds the bucket live (`prepareGuardLive`) and inserts the `Live` record under DoesNotExist,
    * replay safe because a key is absent only once the replay window of whatever removed it has closed (upload records
    * go only through tombstones). Only this request writes the key, so after TransactionOutcomeUnknown or
    * KeyAlreadyExists a settled read of it decides: present, the attempt committed; absent, it did not
    */
  private[uploads] def create(r: CreateUploadRequest, id: UUID): Future[UploadInfo] =
    val name = r.bucket
    val key = UploadKeys.uploadKey(r.key, id)
    val info = UploadInfo(r.key, UploadKeys.render(id), Instant.ofEpochMilli(System.currentTimeMillis()), r.owner,
      r.metadata, r.checksumAlgorithm, r.checksumType)
    val value = Value(UploadRecords.live(info).toByteArray)
    // The record the latest attempt wrote through: what a retry reads the key through
    @volatile var attempted: Option[BucketRecord] = None

    def attempt(): Future[UploadInfo] = client.transact: tx =>
      given Transaction = tx
      buckets.prepareGuardLive(name).flatMap: record =>
        attempted = Some(record)
        tx.replaySafe("tombstones: a key is absent only after its replay window closed")
        guarded(name, record):
          uploadsWrite(name, record, List(TKVLInsert(key, value, requireDoesNotExist = true)))
        .map(_ => info)

    def recognise(): Future[Option[UploadInfo]] = attempted match
      case None => Future.successful(None)
      case Some(record) => buckets.uploadsTree(name, record).get(key).map(_.map(_ => info))

    retried(recognise)(attempt)

  /** Ends the upload `r` names: see `abort(r, endId)` */
  def abort(r: AbortUploadRequest): Future[Unit] = abort(r, UUID.randomUUID())

  /** Ends the upload, its tombstone marked with `endId`. Fails NoSuchBucket, and NoSuchUpload for an id that is not
    * one, or names no live upload of `r.key`.
    *
    * One transaction replaces the `Live` record, at its revision as read (a pin), by the `Ended` tombstone
    * (`completed = false`), and queues its purge (due after `IndexEntries.TombstonePurgeDelay`) and the upload's
    * `FreeUploadRemainder` with nothing taken (due at once). No bucket guard: an abort adds nothing. After
    * TransactionOutcomeUnknown a settled read recognises the commit: the record `Ended` by `endId`
    */
  private[uploads] def abort(r: AbortUploadRequest, endId: UUID): Future[Unit] =
    val name = r.bucket
    // The record the latest attempt read the upload through
    @volatile var attempted: Option[BucketRecord] = None

    def attempt(): Future[Unit] =
      withBucket(name): record =>
        attempted = Some(record)
        liveUpload(name, record, r.key, r.uploadId).flatMap: (id, _, revision) =>
          client.transact: tx =>
            given Transaction = tx
            val key = UploadKeys.uploadKey(r.key, id)
            val now = System.currentTimeMillis()
            val insert = TKVLInsert(key, Value(UploadRecords.ended(endId, now, completed = false).toByteArray),
              requiredRevision = Some(revision))
            val cleanups = List(
              UploadRecords.purge(name, record, key, endId) -> (now + IndexEntries.TombstonePurgeDelay.toMillis),
              UploadRecords.remainder(name, record, id, Set.empty) -> now)
            guarded(name, record):
              for
                _ <- uploadsWrite(name, record, List(insert))
                _ <- gateway.prepareQueueAll(cleanups)
              yield ()

    def recognise(): Future[Option[Unit]] = (attempted, UploadKeys.parseId(r.uploadId)) match
      case (Some(record), Some(id)) =>
        buckets.uploadsTree(name, record).get(UploadKeys.uploadKey(r.key, id)).map:
          _.map(vs => UploadRecords.parse(vs.value.bytes).value) match
            case Some(UploadRecord.Value.Ended(e)) if byte2uuid(e.endId.toByteArray) == endId => Some(())
            case _ => None
      case _ => Future.successful(None)

    retried(recognise)(attempt)

  /** A page of the upload's parts, in part-number order, from `r.afterPart + 1`: a settled read of the upload record
    * (NoSuchUpload unless `Live`), then a settled walk of its part records, each node read with its own deadline,
    * which takes `r.maxParts + 1` records to know whether the page is truncated. Fails NoSuchBucket, and
    * IllegalStateException for a part record that does not parse
    */
  def listParts(r: ListPartsRequest): Future[ListPartsResult] =
    withBucket(r.bucket): record =>
      liveUpload(r.bucket, record, r.key, r.uploadId).flatMap: (id, info, _) =>
        if r.maxParts <= 0 then
          Future.successful(ListPartsResult(info, Vector.empty, truncated = false))
        else
          val first = math.min(math.max(r.afterPart.getOrElse(0), 0), MaxPartNumber) + 1
          val end = UploadKeys.partsEnd(id)
          val found = ArrayBuffer.empty[PartInfo]
          @volatile var past = false
          // The walk logs and skips a callback's failure, so the callback keeps it for after the walk
          @volatile var unreadable: Option[Throwable] = None

          def visit(key: Key, vs: ValueState): Future[Unit] =
            if ByteArrayKeyOrdering.compare(key, end) >= 0 then
              past = true
            else
              Try(UploadRecords.partInfo(UploadKeys.partNumberOf(key), UploadRecords.parsePart(vs.value.bytes))) match
                case Success(part) => found += part
                case Failure(err) => unreadable = Some(err)
            Future.unit

          val walked = buckets.uploadsTree(r.bucket, record, deadlinePerRead = true).foreachFrom(
            UploadKeys.partKey(id, first), (_, key, vs) => visit(key, vs),
            () => past || unreadable.isDefined || found.size > r.maxParts)
          walked.map: _ =>
            unreadable.foreach(err => throw err)
            ListPartsResult(info, found.take(r.maxParts).toVector, truncated = found.size > r.maxParts)

  /** The live upload `uploadId` of `key` in the bucket `record` describes: its id, what S3 reports of it, and its
    * record's revision (a settled read). NoSuchUpload for an id that is not one, an absent record or an `Ended` one
    */
  private[uploads] def liveUpload(name: String, record: BucketRecord, key: String,
                                  uploadId: String): Future[(UUID, UploadInfo, ObjectRevision)] =
    UploadKeys.parseId(uploadId) match
      case None => Future.failed(S3Error.NoSuchUpload(uploadId))
      case Some(id) =>
        buckets.uploadsTree(name, record).get(UploadKeys.uploadKey(key, id)).map:
          _.map(vs => (UploadRecords.parse(vs.value.bytes).value, vs.revision)) match
            case Some((UploadRecord.Value.Live(live), revision)) => (id, UploadRecords.info(key, id, live), revision)
            case _ => throw S3Error.NoSuchUpload(uploadId)

  /** Stages `inserts` into the uploads tree of the bucket `record` describes. A seam: tests interleave other writes
    * here
    */
  private[uploads] def uploadsWrite(name: String, record: BucketRecord, inserts: List[TKVLInsert])
                                   (using Transaction): Future[Unit] =
    buckets.uploadsTree(name, record, settled = false).prepareUpdates(inserts, Nil)

  /** `f` with the bucket's record (a settled read); NoSuchBucket without one */
  private def withBucket[T](name: String)(f: BucketRecord => Future[T]): Future[T] =
    buckets.get(name).flatMap:
      case None => Future.failed(S3Error.NoSuchBucket(name))
      case Some(record) => f(record)

  /** `write`, a tree found gone (HostEntryGone) answered by `BucketRegistry.whyGone`, or StaleWritePath if the bucket
    * is live (its record was read stale), which tries again
    */
  private def guarded[T](name: String, record: BucketRecord)(write: => Future[T]): Future[T] =
    Future.delegate(write).recoverWith:
      case _: HostEntryGone =>
        buckets.whyGone(name, Buckets.creationId(record)).flatMap: why =>
          Future.failed(why.getOrElse(ObjectStore.StaleWritePath()))

  /** `attempt` until it succeeds, as `Staging`'s: aborts, a write that found its key or tree changed since its read,
    * a collision creating a tree's first node and a live bucket's tree found gone try again. After
    * TransactionOutcomeUnknown or KeyAlreadyExists (the attempt's own insert, replayed), `recognise` comes first: the
    * result of the attempt that committed, or `None` if it did not, and `attempt` runs again. Anything else, a failure
    * of `recognise` included, ends the request
    */
  private def retried[T](recognise: () => Future[Option[T]])(attempt: () => Future[T]): Future[T] =
    // Whether an attempt since the last recognition may have committed
    @volatile var mayHaveCommitted = false

    def onFailure(err: Throwable): Future[Unit] = err match
      case _: TransactionOutcomeUnknown | _: KeyAlreadyExists =>
        mayHaveCommitted = true
        Future.unit
      case _: TransactionAborted | _: ObjectStore.StaleWritePath => Future.unit
      case _: KeyNotAtRevision | _: InitialNodeAlreadyExists => Future.unit
      case _ => Future.failed(StopRetrying(err))

    client.retryStrategy.retryUntilSuccessful(onFailure):
      if mayHaveCommitted then
        recognise().flatMap:
          case Some(result) => Future.successful(result)
          case None =>
            mayHaveCommitted = false
            attempt()
      else
        attempt()
