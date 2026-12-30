package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketLocks, BucketRegistry}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue, PartRecord, RepackEntry,
  StagingState, UploadRecord}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.{EntryLocks, IndexEntries, ObjectStore, PartTables, SameAllocator,
  StagedRoot, Staging, StagingTarget, WriteRetries}
import io.github.aspen_ddp.amoebas3.tree.EntryRoom
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.{BodyTooLarge, ByteStream}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.{ObjectAllocator, ObjectAllocatorId, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import com.google.protobuf.ByteString

import java.time.Instant
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

object Uploads:
  /** The highest part number S3 allows */
  val MaxPartNumber = 10000

  /** The data of the object a completion makes */
  enum Layout:
    /** No bytes: inline and empty */
    case Empty
    /** One part of one segment: the part's own segment */
    case OneSegment(segment: DataObjectPointer)
    /** A tree of the listed parts' segments, built by an assembly in `rootObject`. With `repack`, the object is to be
      * rewritten into full segments, and the root object already counts the rewrite's reference
      */
    case Assembled(rootObject: KeyValueObjectPointer, repack: Boolean)

  /** What Complete read of the upload `id` in the bucket `record` describes: its info, whether its record may hide a
    * lock (`EntryLocks.mayHideOne`), its record's revision, every part record with its revision, and the library's
    * `Completion` of the request
    */
  private[uploads] final case class CompleteRead(record: BucketRecord, id: UUID, upload: UploadInfo,
                                                 mayHideLock: Boolean, uploadRevision: ObjectRevision,
                                                 parts: Map[Int, (PartRecord, ObjectRevision)],
                                                 completion: Completion)

  /** What an assembly's commit found changed since Complete's read: the upload record or a listed part record. The
    * assembly is abandoned and Complete starts again from its first step
    */
  private final class AssemblyLost extends Exception("The upload or a listed part changed during the assembly")

/** The multipart uploads of a service's buckets, in each bucket's uploads tree (`UploadKeys`, `UploadRecords`).
  * Every read of a bucket record, an upload record or a part record is settled.
  *
  * An upload record is `Live` from CreateMultipartUpload until a Complete or an Abort replaces it by its `Ended`
  * tombstone, which names the request that ended it so that the request's retry recognises its commit. With it
  * goes, into `gateway`'s cleanup queue, the `FreeUploadRemainder` that deletes the upload's part records and then
  * queues the tombstone's purge: the tombstone outlives the part records, as a deletion of the bucket learns from it
  * which parts' segments the completed object took
  */
class Uploads(gateway: Gateway, buckets: BucketRegistry, private[uploads] val objects: ObjectStore):
  import Uploads.*

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Starts an upload of `r.key`: see `create(r, id)` */
  def create(r: CreateUploadRequest): Future[UploadInfo] = create(r, UploadKeys.newUploadId())

  /** Starts the upload `id` of `r.key`, holding the request's metadata, checksum settings, ACL, tags and lock. Fails
    * NoSuchBucket, with `authorize`'s refusal, OperationAborted while the bucket is being deleted, and InvalidRequest
    * for a record too large for the uploads tree (`EntryRoom`). The object's entry, which may be larger, is checked by
    * Complete.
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
      r.metadata, r.checksumAlgorithm, r.checksumType, r.acl, r.tags, r.lock)
    val value = Value(UploadRecords.live(info).toByteArray)
    val check = new AccessCheck(r.authorize)
    // The record the latest attempt wrote through: what a retry reads the key through
    @volatile var attempted: Option[BucketRecord] = None

    def attempt(): Future[UploadInfo] = client.transact: tx =>
      given Transaction = tx
      buckets.prepareGuardLive(name, check).flatMap: record =>
        EntryRoom.checkIn(client, record.uploadsRoot, EntryRoom.UploadKeyBytes, key, value.bytes, None)
          .left.foreach(tooLarge => tx.abortAndThrow(tooLarge))
        attempted = Some(record)
        tx.replaySafe("tombstones: a key is absent only after its replay window closed")
        buckets.answeringGone(name, record):
          uploadsWrite(name, record, List(TKVLInsert(key, value, requireDoesNotExist = true)))
        .map(_ => info)

    def recognise(): Future[Option[UploadInfo]] = attempted match
      case None => Future.successful(None)
      case Some(record) => buckets.uploadsTree(name, record).get(key).map(_.map(_ => info))

    WriteRetries.retried(client, "upload.create")(recognise)(attempt)

  /** Completes the upload `r` names: see `complete(r, endId, writeId)` */
  def complete(r: CompleteUploadRequest): Future[ObjectInfo] = complete(r, UUID.randomUUID(), UUID.randomUUID())

  /** Completes the upload into the object at `r.key`, the upload's tombstone marked with `endId` and the object's
    * entry with `writeId`. Fails NoSuchBucket, with `authorize`'s refusal before the upload is looked at,
    * OperationAborted while the bucket is being deleted, as `WritePrecondition.check` for a precondition false while
    * the upload is live (which leaves the upload and its parts as they were), InvalidRequest for an entry too large
    * for the index (`ObjectStore.stageWrite`), which leaves them too, and as `Multipart.complete` and
    * `Multipart.retried` say.
    *
    *  1. Settled reads of the bucket record and of the upload record
    *  1. An upload absent or `Ended`: the object at the key, if it is the one these parts produced, answers the
    *     request (`Multipart.retried`, a retry of a completion that committed); else NoSuchUpload
    *  1. A settled walk of the upload's part records, keeping each one's revision; `Multipart.complete` gives the
    *     `Completion` or the error
    *  1. The precondition, if any, judged on a settled read of the key (`ObjectStore.checkEarly`), before an assembly
    *     is built for nothing. The commit judges it again, on the value it replaces (`ObjectStore.stageWrite`)
    *  1. The layout (`layoutOf`): empty, or one part of one segment, which the entry names; else an `Assembly`
    *     builds the object's tree from the listed parts' segments
    *  1. One transaction: the bucket held live (`prepareGuardSame`; NoSuchBucket for another incarnation), the
    *     writes of `commitComplete` and one `prepareQueueAll` of its cleanups; for an assembly, its commit's
    *     transaction (`StagedRoot.commit`), which adds the Staging key's delete and the in-flight tombstone
    *
    * Retried as `WriteRetries` says, each attempt from step 1: a part re-uploaded since its read fails the commit
    * (`KeyNotAtRevision`), and the next attempt's `Multipart.complete` answers InvalidPart. After
    * TransactionOutcomeUnknown or KeyAlreadyExists, a settled read of the upload record decides: `Ended` by `endId`,
    * the attempt of the time it has committed and answers what it computed; `Live` at the revision it required, it did
    * not; anything else is answered by step 2.
    *
    * An assembly's commit retries within the assembly, recognised by its Staging key gone (only the commit that also
    * writes the `Ended` record with `endId` removes it). Each of its attempts after the first first checks (settled
    * reads) that the upload record and every listed part record are still at the revisions step 1 read; if not, the
    * assembly is lost: it runs its failure transaction (FreeTree of its tree, none of the parts' segments) and
    * Complete starts again from step 1, which answers as step 2 does (an upload another request ended), InvalidPart
    * (a part re-uploaded), or assembles again. Each assembly has a write id of its own in the in-flight tree
    *
    * A precondition found false, early or at the commit (an assembly then runs its failure transaction first), is not
    * the answer yet: a client that timed out may have repeated this request, and the object that fails the condition
    * may be the one its other Complete just made of this upload. So the upload record is read again (settled). Still
    * at the revision step 1 read, no Complete of the upload had committed when the precondition was judged, and its
    * error is the answer; else Complete starts again from step 1, which answers as step 2 does.
    *
    * The info answered has its expiration by the bucket's lifecycle rules (`LifecycleRules.withExpiration`)
    */
  private[uploads] def complete(r: CompleteUploadRequest, endId: UUID, writeId: UUID): Future[ObjectInfo] =
    val name = r.bucket
    val check = new AccessCheck(r.authorize)
    // Whether an assembly made a second attempt of its commit: the first may have ended TransactionOutcomeUnknown
    @volatile var recommitted = false
    // The latest attempt's commit: what a retry recognises it by, and what it answered
    @volatile var attempted: Option[(CompleteRead, ObjectInfo)] = None
    // What each commit answered, by its time, the latest first: each makes a version of its own
    @volatile var answers: List[(Long, ObjectInfo)] = Nil
    // The bucket's record as the latest attempt read it
    @volatile var found: Option[BucketRecord] = None

    // Stages the commit of `read` into the caller's transaction: the bucket held live, then `commitComplete`
    def prepare(read: CompleteRead, layout: Layout, now: Long)
               (using Transaction): Future[StagedRoot.Staged[ObjectInfo]] =
      buckets.prepareGuardSame(name, read.record).flatMap: live =>
        buckets.answeringGone(name, live)(commitComplete(r, live, read, endId, writeId, layout, now))

    def commit(read: CompleteRead, layout: Layout): Future[ObjectInfo] = client.transact: tx =>
      given Transaction = tx
      // Later than the commits before it, even if the clock steps back
      val now = answers.headOption.fold(System.currentTimeMillis())((last, _) =>
        math.max(System.currentTimeMillis(), last + 1))
      for
        staged <- prepare(read, layout, now)
        _ =
          attempted = Some(read -> staged.result)
          answers = (now, staged.result) :: answers
        _ <- gateway.prepareQueueAll(staged.cleanups)
        _ <- completePrepared()
      yield
        staged.result

    def assemble(read: CompleteRead): Future[ObjectInfo] =
      val listed = read.completion.parts.map(p => read.parts(p.partNumber)._1)
      val offsets = listed.scanLeft(0L)(_ + _.size)
      // The first attempt of the commit relies on its requirements; a later one checks what they require first
      @volatile var retry = false
      val assembly = Assembly(this, gateway, name, r.key, read.record, offsets.zip(listed), UUID.randomUUID(), read.id)
      assembly.run: (rootObject, repack, now) =>
        val current =
          if retry then
            recommitted = true
            unchanged(r, read)
          else
            Future.unit
        retry = true
        current.flatMap(_ => prepare(read, Layout.Assembled(rootObject, repack), now))

    def attempt(): Future[ObjectInfo] =
      attempted = None
      withBucket(name, check): record =>
        found = Some(record)
        readCompletion(r, record).flatMap:
          case None => retriedAnswer(r, record)
          case Some(read) =>
            val completed =
              for
                _ <- completeRead()
                _ <- objects.checkEarly(name, record, r.key, r.precondition)
                info <- layoutOf(read) match
                  case Some(layout) => commit(read, layout)
                  case None => assemble(read)
              yield
                info
            completed.recoverWith:
              case _: AssemblyLost => attempt()
              case ObjectStore.ConditionFailed(err) => conditionFailed(read, err)

    // The answer to a condition found false: `err` only if the upload is still as `read` found it
    def conditionFailed(read: CompleteRead, err: S3Error): Future[ObjectInfo] =
      buckets.uploadsTree(name, read.record).get(UploadKeys.uploadKey(r.key, read.id)).flatMap: upload =>
        if upload.exists(_.revision == read.uploadRevision) then
          Future.failed(err)
        else
          attempt()

    def recognise(): Future[Option[ObjectInfo]] = attempted match
      case None => Future.successful(None)
      case Some((read, info)) =>
        buckets.uploadsTree(name, read.record).get(UploadKeys.uploadKey(r.key, read.id)).flatMap:
          _.map(vs => (UploadRecords.parse(vs.value.bytes).value, vs.revision)) match
            case Some((UploadRecord.Value.Ended(e), _)) if byte2uuid(e.endId.toByteArray) == endId =>
              // Any of the commits whose outcome was unknown
              Future.successful(Some(answers.find(_._1 == e.endedMillis).fold(info)(_._2)))
            case Some((UploadRecord.Value.Live(_), revision)) if revision == read.uploadRevision =>
              Future.successful(None)
            case _ => retriedAnswer(r, read.record).map(Some(_))

    AccessCheck.unlessUncertain(recommitted)(WriteRetries.retried(client, "upload.complete")(recognise)(attempt))
      .flatMap: info =>
        found.fold(Future.successful(info))(objects.lifecycle.withExpiration(name, _, info))

  /** Succeeds if the upload record and every part record `read` lists are still at the revisions it read (settled
    * reads); else fails AssemblyLost
    */
  private def unchanged(r: CompleteUploadRequest, read: CompleteRead): Future[Unit] =
    for
      upload <- buckets.uploadsTree(r.bucket, read.record).get(UploadKeys.uploadKey(r.key, read.id))
      parts <- walkParts(r.bucket, read.record, read.id, 1)(_ => false)
    yield
      val revisions = parts.map((n, _, revision) => n -> revision).toMap
      val held = upload.exists(_.revision == read.uploadRevision) && read.completion.parts.forall: p =>
        revisions.get(p.partNumber).contains(read.parts(p.partNumber)._2)
      if !held then
        throw AssemblyLost()

  /** How many segment pointers an assembly sets into its tree per transaction. A seam: tests take several steps */
  private[uploads] def assemblyBatch: Int = 100

  /** Called between Complete's read of the parts and its commit. A seam: tests race other writes here */
  private[uploads] def completeRead(): Future[Unit] = Future.unit

  /** Called once a Complete's commit is staged, before its transaction is sent. A seam: tests fail an attempt here */
  private[uploads] def completePrepared(): Future[Unit] = Future.unit

  /** Steps 1 and 3 of `complete` in the bucket `record` describes: `None` if the upload is absent or `Ended` (or the
    * id is not one), else what was read and the library's `Completion`, or its error. Fails as `requireLockKnown`
    */
  private def readCompletion(r: CompleteUploadRequest, record: BucketRecord): Future[Option[CompleteRead]] =
    UploadKeys.parseId(r.uploadId) match
      case None => Future.successful(None)
      case Some(id) =>
        buckets.uploadsTree(r.bucket, record).get(UploadKeys.uploadKey(r.key, id)).flatMap:
          _.map(vs => (UploadRecords.parse(vs.value.bytes), vs.revision)) match
            case Some((held @ UploadRecord(UploadRecord.Value.Live(live), _), revision)) =>
              val mayHideLock = EntryLocks.mayHideOne(held)
              requireLockKnown(r, record, mayHideLock)
              EntryLocks.logDamage(live.retentionMode, live.retainUntilMillis, live.legalHold,
                s"upload ${r.uploadId} of ${r.key} in bucket ${r.bucket}")
              val upload = UploadRecords.info(r.key, id, live)
              walkParts(r.bucket, record, id, 1)(_ => false).map: found =>
                val parts = found.map((n, part, rev) => n -> (part, rev)).toMap
                val stored = parts.map((n, held) => n -> UploadRecords.partInfo(n, held._1))
                val completion = Multipart.complete(upload, stored, r).fold(err => throw err, identity)
                Some(CompleteRead(record, id, upload, mayHideLock, revision, parts, completion))
            case _ => Future.successful(None)

  /** Fails IllegalStateException, logged, if the upload's record may hide a lock, and the bucket `record` describes has
    * Object Lock: the object would lose it silently
    */
  private def requireLockKnown(r: CompleteUploadRequest, record: BucketRecord, mayHideLock: Boolean): Unit =
    if mayHideLock && BucketLocks.isOn(record) then
      val err = new IllegalStateException(s"The record of upload ${r.uploadId} of ${r.key} in bucket ${r.bucket}, " +
        "which has Object Lock, has fields that are not known, one of which may be the lock it asked for")
      scribe.error(err.getMessage)
      throw err

  /** Step 2 of `complete`: the object at `r.key` (a settled read), if it is the one the request's parts produced and
    * agrees with it (`Multipart.retried`); else NoSuchUpload
    */
  private def retriedAnswer(r: CompleteUploadRequest, record: BucketRecord): Future[ObjectInfo] =
    buckets.indexTree(r.bucket, record).get(IndexEntries.indexKey(r.key)).map: held =>
      val existing = held.map(vs => IndexEntries.parse(vs.value.bytes).value).collect:
        case IndexValue.Value.Entry(entry) => IndexEntries.info(r.key, entry, record)
      existing.flatMap(Multipart.retried(_, r)) match
        case Some(answer) => answer.fold(err => throw err, identity)
        case None => throw S3Error.NoSuchUpload(r.uploadId)

  /** The layout of the object `read` completes to without an assembly: empty, or the segment of its one listed part.
    * `None` if it needs one (`Assembly`)
    */
  private def layoutOf(read: CompleteRead): Option[Layout] =
    val c = read.completion
    if c.size == 0 then
      Some(Layout.Empty)
    else
      c.parts match
        case Vector(only) =>
          read.parts(only.partNumber)._1.data match
            case PartRecord.Data.Segment(bytes) => Some(Layout.OneSegment(DataObjectPointer(bytes.toByteArray)))
            case _ => None
        case _ => None

  /** The commit of a completion, staged into `tx`, which its caller opened and in which it holds the bucket `live`
    * describes (`prepareGuardSame`, the incarnation `read` was read in):
    *  - one `prepareUpdates` on the uploads tree: the `Ended` tombstone (`completed`, `endId`, the listed parts
    *    as taken) at the upload record, requiring its revision as read (the pin), guarding every listed part record at
    *    the revision read
    *  - for an assembled object, its part table (`allocatePartTable`), which the caller names in the root object. Any
    *    other object has one part, whose checksum its entry holds
    *  - for an assembled object to be rewritten, its entry in the waiting list (`enrollRewrite`), which the caller
    *    names in the root object
    *  - the index entry (`IndexEntries.multipartEntry`, data as `layout` says, its lock by the bucket's settings as
    *    `live` has them, `EntryLocks.onWrite`; `ObjectStore.stageWrite`), over an
    *    entry or tombstone requiring the key's revision as a settled read confirmed it, at an absent key under
    *    DoesNotExist (the upload record's pin makes the transaction safe to replay), with what becomes of the version
    *    replaced. The request's precondition false
    *    there aborts the transaction with ConditionFailed, and an entry too large for the index with InvalidRequest
    *
    * Fails as `requireLockKnown` by `live`: Object Lock may have been turned on since `read`.
    *
    * Answers the object's info, the part table, the rewrite and the cleanups for the caller's one
    * `prepareQueueAll`: the `FreeUploadRemainder` taking the listed parts (due at once, `now`), which later queues the
    * tombstone's purge, and those of `stageWrite`, of the data that nothing names any more (due after the gateway's
    * `dataGracePeriod`)
    */
  private[uploads] def commitComplete(r: CompleteUploadRequest, live: BucketRecord, read: CompleteRead, endId: UUID,
                                      writeId: UUID, layout: Layout, now: Long)
                                     (using Transaction): Future[StagedRoot.Staged[ObjectInfo]] =
    requireLockKnown(r, live, read.mayHideLock)
    val name = r.bucket
    val c = read.completion
    val uploadKey = UploadKeys.uploadKey(r.key, read.id)
    val taken = c.parts.map(_.partNumber).toSet
    val ended = TKVLInsert(uploadKey, Value(UploadRecords.ended(endId, now, completed = true, taken).toByteArray),
      requiredRevision = Some(read.uploadRevision))
    val listed = c.parts.toList.map(p => UploadKeys.partKey(read.id, p.partNumber) -> read.parts(p.partNumber)._2)
    val data = layout match
      case Layout.Empty => IndexValue.ObjectEntry.Data.Inline(ByteString.EMPTY)
      case Layout.OneSegment(segment) => IndexValue.ObjectEntry.Data.Segment(ByteString.copyFrom(segment.toArray))
      case Layout.Assembled(rootObject, _) =>
        IndexValue.ObjectEntry.Data.RootObject(ByteString.copyFrom(rootObject.toArray))
    for
      _ <- uploadsWrite(name, live, List(ended), listed)
      table <- layout match
        case Layout.Assembled(_, _) => allocatePartTable(live, c.parts).map(Some(_))
        case _ => Future.successful(None)
      rewrite <- layout match
        case Layout.Assembled(rootObject, true) => enrollRewrite(live, rootObject, c.size, now).map(Some(_))
        case _ => Future.successful(None)
      entry = IndexEntries.multipartEntry(r.key, c, read.upload, writeId, now, data)
      locked = EntryLocks.onWrite(entry, read.upload.lock, live)
      staged <- objects.stageWrite(name, live, r.key, locked, r.precondition)
    yield
      val remainder = UploadRecords.remainder(name, live, read.id, taken, uploadKey, endId) -> now
      StagedRoot.Staged(staged.info, remainder :: staged.cleanups, table, rewrite)

  /** Stages the entry of the object of `size` bytes in `rootObject`, made in the bucket `record` describes, into the
    * gateway's waiting list, due two of its `dataGracePeriod`s after `now`. Answers the list's object and the entry's
    * key, for the root object to name. The insert's `DoesNotExist` is no pin
    */
  private def enrollRewrite(record: BucketRecord, rootObject: KeyValueObjectPointer, size: Long, now: Long)
                           (using Transaction): Future[(KeyValueObjectPointer, Key)] =
    // Two, as an object's FreeObject, which cancels the rewrite, falls due one after its delete or overwrite: that of
    // an object gone within one of its upload thus comes before the rewrite
    val key = Gateway.newKeyDue(now + 2 * gateway.config.dataGracePeriod.toMillis)
    val entry = RepackEntry(ByteString.copyFrom(rootObject.toArray), size, record.indexAllocator, record.dataAllocator)
    gateway.waiting(settled = false)
      .prepareUpdates(List(TKVLInsert(key, Value(entry.toByteArray), requireDoesNotExist = true)), Nil)
      .map(_ => (gateway.waitingList, key))

  /** Allocates the part table of `parts` in the bucket `record` describes: from its index allocator, or from its data
    * allocator if the table is larger than the index allocator's `maxObjectSize`
    */
  private def allocatePartTable(record: BucketRecord, parts: Vector[PartInfo])
                               (using Transaction): Future[DataObjectPointer] =
    val encoded = PartTables.encode(parts)
    for
      index <- indexAllocator(record)
      allocator <-
        if index.maxObjectSize.exists(_ < encoded.length) then objects.dataAllocator(record)
        else Future.successful(index)
      table <- allocator.allocateDataObject(DataBuffer(encoded))
    yield
      table

  /** The index allocator of the bucket `record` describes. A seam: tests cap its `maxObjectSize` */
  private[uploads] def indexAllocator(record: BucketRecord): Future[ObjectAllocator] =
    client.getAllocator(ObjectAllocatorId(record.indexAllocator.toByteArray))

  /** Ends the upload `r` names: see `abort(r, endId)` */
  def abort(r: AbortUploadRequest): Future[Unit] = abort(r, UUID.randomUUID())

  /** Ends the upload, its tombstone marked with `endId`. Fails NoSuchBucket, with `authorize`'s refusal before
    * the upload is looked at, and NoSuchUpload for an id that is not one, or names no live upload of `r.key`.
    *
    * One transaction replaces the `Live` record, at its revision as read (a pin), by the `Ended` tombstone
    * (`completed = false`), and queues the upload's `FreeUploadRemainder` with nothing taken (due at once), which later
    * queues the tombstone's purge. No bucket guard: an abort adds nothing. After
    * TransactionOutcomeUnknown a settled read recognises the commit: the record `Ended` by `endId`
    */
  private[uploads] def abort(r: AbortUploadRequest, endId: UUID): Future[Unit] =
    val name = r.bucket
    val check = new AccessCheck(r.authorize)
    // The record the latest attempt read the upload through
    @volatile var attempted: Option[BucketRecord] = None

    def attempt(): Future[Unit] =
      withBucket(name, check): record =>
        attempted = Some(record)
        liveUpload(name, record, r.key, r.uploadId).flatMap: (id, _, revision) =>
          client.transact: tx =>
            given Transaction = tx
            prepareAbort(name, record, UploadKeys.uploadKey(r.key, id), id, revision, endId)

    def recognise(): Future[Option[Unit]] = (attempted, UploadKeys.parseId(r.uploadId)) match
      case (Some(record), Some(id)) =>
        buckets.uploadsTree(name, record).get(UploadKeys.uploadKey(r.key, id)).map:
          _.map(vs => UploadRecords.parse(vs.value.bytes).value) match
            case Some(UploadRecord.Value.Ended(e)) if byte2uuid(e.endId.toByteArray) == endId => Some(())
            case _ => None
      case _ => Future.successful(None)

    WriteRetries.retried(client, "upload.abort")(recognise)(attempt)

  /** Stages the end, marked `endId`, of the upload `id` whose `Live` record is at `key`, at `revision`: see `abort` */
  private def prepareAbort(name: String, record: BucketRecord, key: Key, id: UUID, revision: ObjectRevision,
                           endId: UUID)(using Transaction): Future[Unit] =
    val now = System.currentTimeMillis()
    val insert = TKVLInsert(key, Value(UploadRecords.ended(endId, now, completed = false).toByteArray),
      requiredRevision = Some(revision))
    val remainder = UploadRecords.remainder(name, record, id, Set.empty, key, endId)
    buckets.answeringGone(name, record):
      for
        _ <- uploadsWrite(name, record, List(insert))
        _ <- gateway.prepareQueue(remainder, now)
      yield ()

  /** Aborts the upload at `key` if its record is still at `revision`; false if not. For background work: one
    * transaction, that of `abort`, which must also hold what `guard` stages. It is not tried again here, as `guard` may
    * never hold any more. After a failure a settled read of the record decides: ended by this call, the attempt
    * committed; still at `revision`, this fails as the attempt did, and may be called again. If that read fails,
    * nothing is known of the upload: StopRetrying of the read's failure. Fails with `BucketRegistry.answeringGone`'s
    * error if the bucket is gone
    */
  private[amoebas3] def abortAt(bucket: String, record: BucketRecord, key: Key, revision: ObjectRevision)
                               (guard: Transaction ?=> Unit): Future[Boolean] =
    val endId = UUID.randomUUID()

    def isOurs(bytes: Array[Byte]): Boolean =
      Try(UploadRecords.parse(bytes).value.ended.exists(e => byte2uuid(e.endId.toByteArray) == endId)).getOrElse(false)

    client.transact: tx =>
      given Transaction = tx
      guard
      prepareAbort(bucket, record, key, UploadKeys.uploadKeyParts(key)._2, revision, endId)
    .map(_ => true)
    .recoverWith:
      case err if !err.isInstanceOf[S3Error] =>
        buckets.uploadsTree(bucket, record).get(key).transform:
          case Success(Some(vs)) if vs.revision == revision => Failure(err)
          case Success(held) => Success(held.exists(vs => isOurs(vs.value.bytes)))
          case Failure(unread) => Failure(StopRetrying(unread))

  /** Stores a part of an upload: see `uploadPart(r, writeId)` */
  def uploadPart(r: UploadPartRequest): Future[PartInfo] = uploadPart(r, UUID.randomUUID())

  /** Stores the part `r.partNumber` of the upload `r` names, its record marked with `writeId`, replacing any part of
    * that number. Fails NoSuchBucket, with `authorize`'s refusal, and NoSuchUpload for an id that is not one or names
    * no live upload of `r.key` (settled reads, before the body is read); each cancels the body.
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
    val check = new AccessCheck(r.authorize)
    val accepted =
      withBucket(r.bucket, check): record =>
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
            part <- writePart(r, check, writeId, id, (record, revision), bytes, digests, checksum)
          yield
            UploadRecords.partInfo(r.partNumber, part)

  /** The transaction of `uploadPart` and its retry. `read` is the bucket record and the upload record's revision of
    * step 1, which the first attempt uses
    */
  private def writePart(r: UploadPartRequest, check: AccessCheck, writeId: UUID, id: UUID,
                        read: (BucketRecord, ObjectRevision), bytes: Array[Byte], digests: BodyDigests,
                        checksum: Option[Checksum]): Future[PartRecord] =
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
        withBucket(name, check): record =>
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

    WriteRetries.retried(client, "upload.part")(recognise)(attempt)

  /** The commit of a part of up to one segment, staged into `tx`, which its caller opened: the bucket held live
    * (`prepareGuardSame`; NoSuchBucket if the name now holds another incarnation than the one `record` describes,
    * whose allocators the part's data came from), the part record written (`preparePartRecord`) and the replaced
    * part's data queued, in the transaction's one `prepareQueueAll`. A staged part's commit is Staging's, which holds
    * the bucket and queues itself, around `PartTarget`
    */
  private[uploads] def partCommit(name: String, record: BucketRecord, key: String, id: UUID, partNumber: Int,
                                  uploadRevision: ObjectRevision, part: PartRecord)
                                 (using tx: Transaction): Future[Unit] =
    buckets.prepareGuardSame(name, record).flatMap: live =>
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

    def prepareCommit(live: BucketRecord, rootObject: KeyValueObjectPointer, digests: BodyDigests, now: Long)
                     (using Transaction): Future[StagedRoot.Staged[PartRecord]] =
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
          data = PartRecord.Data.Tree(ByteString.copyFrom(rootObject.toArray)))
        freed <- preparePartRecord(r.bucket, live, r.key, id, r.partNumber, current, part)
      yield
        StagedRoot.Staged(part, freed)

  /** The cleanups that free a part's data: FreeData for a segment, FreeObject for a root object, none for 0 bytes */
  private def partDataCleanup(part: PartRecord): List[CleanupEntry] = part.data match
    case PartRecord.Data.Segment(bytes) =>
      List(CleanupEntry(CleanupEntry.Entry.FreeData(CleanupEntry.FreeData(Seq(bytes)))))
    case PartRecord.Data.Tree(rootObject) =>
      List(CleanupEntry(CleanupEntry.Entry.FreeObject(CleanupEntry.FreeObject(rootObject))))
    case PartRecord.Data.Empty => Nil

  /** A page of the upload's parts, in part-number order, from `r.afterPart + 1`: a settled read of the upload record
    * (NoSuchUpload unless `Live`), then a settled walk of its part records, each node read with its own deadline,
    * which takes `r.maxParts + 1` records to know whether the page is truncated. Fails NoSuchBucket, with
    * `authorize`'s refusal, and IllegalStateException for a part record that does not parse
    */
  def listParts(r: ListPartsRequest): Future[ListPartsResult] =
    withBucket(r.bucket, new AccessCheck(r.authorize)): record =>
      liveUpload(r.bucket, record, r.key, r.uploadId).flatMap: (id, info, _) =>
        if r.maxParts <= 0 then
          Future.successful(ListPartsResult(info, Vector.empty, truncated = false))
        else
          val first = math.min(math.max(r.afterPart.getOrElse(0), 0), MaxPartNumber) + 1
          walkParts(r.bucket, record, id, first)(_ > r.maxParts).map: found =>
            val parts = found.map((n, part, _) => UploadRecords.partInfo(n, part))
            ListPartsResult(info, parts.take(r.maxParts), truncated = parts.size > r.maxParts)

  /** ListMultipartUploads: a settled read of the bucket record, then a settled walk of the uploads tree's upload
    * records, each node read with its own deadline (`UploadListing`, which leaves out a damaged record).
    * Fails NoSuchBucket, and with `authorize`'s refusal
    */
  def listUploads(r: ListUploadsRequest): Future[ListUploadsResult] =
    withBucket(r.bucket, new AccessCheck(r.authorize)): record =>
      UploadListing.page(buckets.uploadsTree(r.bucket, record, deadlinePerRead = true), r, listWalkStarted)

  /** Told the key each listing walk of an uploads tree starts at. A seam: tests count the walks */
  private[uploads] def listWalkStarted(from: Array[Byte]): Unit = ()

  /** The part records of the upload `id`, in part-number order from `first`, with their revisions: a settled walk,
    * each node read with its own deadline (`UploadRecords.walkParts`)
    */
  private def walkParts(name: String, record: BucketRecord, id: UUID, first: Int)
                       (enough: Int => Boolean): Future[Vector[(Int, PartRecord, ObjectRevision)]] =
    UploadRecords.walkParts(buckets.uploadsTree(name, record, deadlinePerRead = true), id, first)(enough)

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

  /** `f` with the bucket's record (a settled read) once `check` passed it; NoSuchBucket without one */
  private def withBucket[T](name: String, check: AccessCheck)(f: BucketRecord => Future[T]): Future[T] =
    buckets.get(name, check).flatMap(f)
