package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, PartRecord, StagingState, TreeData,
  UploadRecord}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, ObjectStore, SameAllocator, Staging, StagingTarget,
  WriteRetries}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.{BodyTooLarge, ByteStream}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import com.google.protobuf.ByteString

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
        buckets.answeringGone(name, record):
          uploadsWrite(name, record, List(TKVLInsert(key, value, requireDoesNotExist = true)))
        .map(_ => info)

    def recognise(): Future[Option[UploadInfo]] = attempted match
      case None => Future.successful(None)
      case Some(record) => buckets.uploadsTree(name, record).get(key).map(_.map(_ => info))

    WriteRetries.retried(client)(recognise)(attempt)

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
            buckets.answeringGone(name, record):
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

    WriteRetries.retried(client)(recognise)(attempt)

  /** Stores a part of an upload: see `uploadPart(r, writeId)` */
  def uploadPart(r: UploadPartRequest): Future[PartInfo] = uploadPart(r, UUID.randomUUID())

  /** Stores the part `r.partNumber` of the upload `r` names, its record marked with `writeId`, replacing any part of
    * that number. Fails NoSuchBucket, and NoSuchUpload for an id that is not one or names no live upload of `r.key`
    * (settled reads, before the body is read); either cancels the body.
    *
    * A part larger than the bucket's segment size is staged as a large PUT (`Staging`), its commit the part's
    * (`PartTarget`): its record names the root object of its tree of segments. Its retry recognises the commit as a
    * large PUT's does (the Staging key gone), and any failure once the start committed runs Staging's failure
    * transaction, which frees the root object at once.
    *
    * A part of up to one segment is read whole, then its digests awaited (IncompleteBody when their length is not
    * `r.length`), and `Multipart.partChecksum` decides its checksum, or InvalidRequest. Then one transaction, retried
    * as `WriteRetries` says, allocates its segment (none for 0 bytes; parts are never inline) through
    * `FinalSegmentAllocator` and makes the part commit (`partCommit`). An attempt after the first reads the upload
    * record again: an upload ended meanwhile fails NoSuchUpload. After TransactionOutcomeUnknown or KeyAlreadyExists a
    * settled read of the part record decides: this write id, the attempt committed; anything else, the request tries
    * again. Another record means either the attempt did not commit, or it did and another upload of the part number
    * replaced it, queuing its data: either way the part is written again, as the latest upload of its number
    */
  private[uploads] def uploadPart(r: UploadPartRequest, writeId: UUID): Future[PartInfo] =
    val accepted =
      withBucket(r.bucket): record =>
        for
          (id, info, revision) <- liveUpload(r.bucket, record, r.key, r.uploadId)
          size <- objects.segmentSize(record)
        yield
          (record, id, info, revision, size)
    accepted
      .recoverWith:
        case err =>
          r.body.cancel()
          Future.failed(err)
      .flatMap: (record, id, info, revision, size) =>
        if r.length > size then
          val target = PartTarget(r, record, writeId, id, info, revision)
          Staging(objects, gateway, buckets, record, r.body, r.length, r.digests, writeId, size, target).run()
            .map(UploadRecords.partInfo(r.partNumber, _))
        else
          for
            bytes <- ByteStream.readAll(r.body, r.length).recover:
              case _: BodyTooLarge => throw S3Error.IncompleteBody()
            digests <- r.digests
            _ =
              if digests.length != r.length || bytes.length != r.length then
                throw S3Error.IncompleteBody()
            checksum = Multipart.partChecksum(info, digests).fold(err => throw err, identity)
            part <- writePart(r, writeId, id, (record, revision), bytes, digests, checksum)
          yield
            UploadRecords.partInfo(r.partNumber, part)

  /** The transaction of `uploadPart` and its retry. `read` is the bucket record and the upload record's revision of
    * step 1, which the first attempt uses
    */
  private def writePart(r: UploadPartRequest, writeId: UUID, id: UUID, read: (BucketRecord, ObjectRevision),
                        bytes: Array[Byte], digests: BodyDigests, checksum: Option[Checksum]): Future[PartRecord] =
    val name = r.bucket
    val key = UploadKeys.partKey(id, r.partNumber)
    // What the next attempt starts from; after the first, the upload record is read again
    @volatile var known: Option[(BucketRecord, ObjectRevision)] = Some(read)
    // The bucket record the latest attempt wrote through: what a retry reads the part key through
    @volatile var attempted: Option[BucketRecord] = None

    def upload(): Future[(BucketRecord, ObjectRevision)] = known match
      case Some(first) =>
        known = None
        Future.successful(first)
      case None =>
        withBucket(name): record =>
          liveUpload(name, record, r.key, r.uploadId).map((_, _, revision) => (record, revision))

    def attempt(): Future[PartRecord] =
      upload().flatMap: (record, uploadRevision) =>
        client.transact: tx =>
          given Transaction = tx
          for
            data <-
              if bytes.isEmpty then
                Future.successful(PartRecord.Data.Empty)
              else
                for
                  allocator <- objects.dataAllocator(record)
                  finalSegment <- SameAllocator(allocator).allocatorFor(bytes.length)
                  segment <- finalSegment.allocateDataObject(DataBuffer(bytes))
                yield
                  PartRecord.Data.Segment(ByteString.copyFrom(segment.toArray))
            part = PartRecord(
              size = bytes.length.toLong,
              md5 = ByteString.copyFrom(digests.md5),
              checksum = checksum.map(IndexEntries.checksumToProto),
              lastModifiedMillis = System.currentTimeMillis(),
              writeId = ByteString.copyFrom(uuid2byte(writeId)),
              data = data)
            _ = attempted = Some(record)
            _ <- partCommit(name, record, r.key, id, r.partNumber, uploadRevision, part)
          yield
            part

    def recognise(): Future[Option[PartRecord]] = attempted match
      case None => Future.successful(None)
      case Some(record) =>
        buckets.uploadsTree(name, record).get(key).map:
          _.map(vs => UploadRecords.parsePart(vs.value.bytes)).filter(p => byte2uuid(p.writeId.toByteArray) == writeId)

    WriteRetries.retried(client)(recognise)(attempt)

  /** The commit of a part of up to one segment, staged into `tx`, which its caller opened: the bucket held live
    * (`prepareGuardLive`; NoSuchBucket if the name now holds another incarnation than the one `record` describes,
    * whose allocators the part's data came from), the part record written (`preparePartRecord`) and the replaced
    * part's data queued, in the transaction's one `prepareQueueAll`. A staged part's commit is Staging's, which holds
    * the bucket and queues itself, around `PartTarget`
    */
  private[uploads] def partCommit(name: String, record: BucketRecord, key: String, id: UUID, partNumber: Int,
                                  uploadRevision: ObjectRevision, part: PartRecord)
                                 (using tx: Transaction): Future[Unit] =
    buckets.prepareGuardLive(name).flatMap: live =>
      if Buckets.creationId(live) != Buckets.creationId(record) then
        Future.failed(S3Error.NoSuchBucket(name))
      else
        buckets.answeringGone(name, live):
          preparePartRecord(name, live, key, id, partNumber, uploadRevision, part).flatMap:
            case Nil => Future.unit
            case freed => gateway.prepareQueueAll(freed)

  /** Stages into `tx`, in one `prepareUpdates` on the uploads tree of the bucket `live` describes, `part` at
    * `(id, partNumber)` (over a record requiring its revision as read, settled: the pin; at an absent key under
    * DoesNotExist, replay safe: a replay commits only while the guard holds, so while the upload is open, and part
    * records are removed only after it ended) with `guardAtRevision` on the upload record of `key` at
    * `uploadRevision`: a Complete or an Abort that rewrote it fails the commit. Answers the cleanups of the replaced
    * part's data, due after the gateway's `dataGracePeriod`, for the caller to queue
    */
  private def preparePartRecord(name: String, live: BucketRecord, key: String, id: UUID, partNumber: Int,
                                uploadRevision: ObjectRevision, part: PartRecord)
                               (using tx: Transaction): Future[List[(CleanupEntry, Long)]] =
    val partKey = UploadKeys.partKey(id, partNumber)
    for
      held <- buckets.uploadsTree(name, live).get(partKey)
      value = Value(part.toByteArray)
      insert = held match
        case Some(vs) => TKVLInsert(partKey, value, requiredRevision = Some(vs.revision))
        case None =>
          tx.replaySafe("part records: removed only after their upload ended, which the upload record's " +
            "guard excludes")
          TKVLInsert(partKey, value, requireDoesNotExist = true)
      _ <- uploadsWrite(name, live, List(insert), List(UploadKeys.uploadKey(key, id) -> uploadRevision))
    yield
      val due = System.currentTimeMillis() + gateway.config.dataGracePeriod.toMillis
      held.toList.flatMap(vs => partDataCleanup(UploadRecords.parsePart(vs.value.bytes))).map(_ -> due)

  /** A staged part's commit (`Staging`): its record, naming the tree's root object, written as `preparePartRecord`
    * writes it. The first attempt guards the upload record at `uploadRevision`, read before the body; a later one
    * reads it again (settled), so an upload ended meanwhile fails NoSuchUpload. `check` is `Multipart.partChecksum`
    */
  private final class PartTarget(r: UploadPartRequest, record: BucketRecord, writeId: UUID, id: UUID,
                                 info: UploadInfo, uploadRevision: ObjectRevision) extends StagingTarget[PartRecord]:
    // The upload record's revision for the next attempt; after the first, it is read again
    @volatile private var known: Option[ObjectRevision] = Some(uploadRevision)

    def stagingState: StagingState = StagingState(bucket = r.bucket, creationId = record.creationId, key = r.key,
      uploadId = UploadKeys.render(id), partNumber = r.partNumber)

    def check(digests: BodyDigests): Either[S3Error, Unit] = Multipart.partChecksum(info, digests).map(_ => ())

    def prepareCommit(live: BucketRecord, tree: TreeData, digests: BodyDigests, now: Long)
                     (using Transaction): Future[(PartRecord, List[(CleanupEntry, Long)])] =
      val revision = known match
        case Some(first) =>
          known = None
          Future.successful(first)
        case None => liveUpload(r.bucket, live, r.key, r.uploadId).map((_, _, revision) => revision)
      for
        current <- revision
        checksum = Multipart.partChecksum(info, digests).fold(err => throw err, identity)
        part = PartRecord(
          size = r.length,
          md5 = ByteString.copyFrom(digests.md5),
          checksum = checksum.map(IndexEntries.checksumToProto),
          lastModifiedMillis = now,
          writeId = ByteString.copyFrom(uuid2byte(writeId)),
          data = PartRecord.Data.Tree(tree.rootObject))
        freed <- preparePartRecord(r.bucket, live, r.key, id, r.partNumber, current, part)
      yield
        part -> freed

  /** The cleanups that free a part's data: FreeData for a segment, FreeObject for a root object, none for 0 bytes */
  private def partDataCleanup(part: PartRecord): List[CleanupEntry] = part.data match
    case PartRecord.Data.Segment(bytes) =>
      List(CleanupEntry(CleanupEntry.Entry.FreeData(CleanupEntry.FreeData(Seq(bytes)))))
    case PartRecord.Data.Tree(rootObject) =>
      List(CleanupEntry(CleanupEntry.Entry.FreeObject(CleanupEntry.FreeObject(rootObject))))
    case PartRecord.Data.Empty => Nil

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

  /** Stages `inserts` into the uploads tree of the bucket `record` describes, guarding the keys of `guards` at their
    * revisions. A seam: tests interleave other writes here
    */
  private[uploads] def uploadsWrite(name: String, record: BucketRecord, inserts: List[TKVLInsert],
                                    guards: List[(Key, ObjectRevision)] = Nil)(using Transaction): Future[Unit] =
    buckets.uploadsTree(name, record, settled = false).prepareUpdates(inserts, Nil, guardAtRevision = guards)

  /** `f` with the bucket's record (a settled read); NoSuchBucket without one */
  private def withBucket[T](name: String)(f: BucketRecord => Future[T]): Future[T] =
    buckets.get(name).flatMap:
      case None => Future.failed(S3Error.NoSuchBucket(name))
      case Some(record) => f(record)
