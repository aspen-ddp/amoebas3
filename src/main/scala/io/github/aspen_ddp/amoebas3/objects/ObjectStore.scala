package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.S3Errors
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSettings, StaleWritePath}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue, StagingState}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.lifecycle.LifecycleRules
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.amoebas3.tree.EntryRoom
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.{BodyTooLarge, ByteStream, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.{ObjectAllocator, ObjectAllocatorId, RangeReadNotSupported, StopRetrying,
  Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, KeyNotAtRevision, TKVLInsert}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyAlreadyExists, KeyValueObjectPointer,
  ObjectRevision, Value}

import com.google.protobuf.ByteString

import java.nio.ByteBuffer
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration
import scala.util.Success

object ObjectStore:
  /** How many runs of neighbouring keys one DeleteObjects reads at once, and how many keys set aside by its batches it
    * deletes at once
    */
  val DeleteConcurrency = 16

  /** What a PUT's or a copy's retry after TransactionOutcomeUnknown finds at its key */
  enum PutRecognition:
    /** The entry this request wrote: its attempt committed */
    case Committed(info: ObjectInfo)
    /** The state the attempt required: it did not commit, and the request tries again */
    case NotCommitted
    /** Anything else: the attempt may have committed and been overwritten, and must not be redone. Also the entry the
      * attempt was to replace, if its ACL or tags were changed meanwhile (`putAcl`, `putTags`, which move its
      * revision)
      */
    case Unknowable

  /** What a delete's retry after TransactionOutcomeUnknown finds at its key */
  enum DeleteRecognition:
    /** The object the attempt was to delete, as it is now: its ACL or tags may have been changed since (`putAcl`,
      * `putTags`, which keep its write id). The attempt may still commit
      */
    case NotCommitted(entry: IndexValue.ObjectEntry, revision: ObjectRevision)
    /** A tombstone or an absent key: the object is gone, by this delete or another */
    case Gone
    /** Another object: the attempt may or may not have committed before it was written */
    case Replaced

  /** An attempt at a delete whose outcome is unknown: the record it went by, and the write id of its object */
  private[objects] final case class UncertainDelete(record: BucketRecord, writeId: UUID)

  /** A write's precondition is false on settled state. `error` is what the request answers unless its caller knows
    * better
    */
  private[amoebas3] final case class ConditionFailed(error: S3Error) extends Exception(error.getMessage)

  /** An object's index entry at `revision`, as a settled read found it through the bucket's `record` */
  private[objects] final case class HeldEntry(record: BucketRecord, entry: IndexValue.ObjectEntry,
                                              revision: ObjectRevision)

  /** One buffer, read-only, then the end */
  private final class BufferStream(buffer: ByteBuffer) extends ByteStream:
    private var served = !buffer.hasRemaining
    private var cancelled = false

    def read(): Future[Option[ByteBuffer]] = synchronized:
      if cancelled then
        Future.failed(StreamAborted("Stream cancelled"))
      else if served then
        Future.successful(None)
      else
        served = true
        Future.successful(Some(buffer))

    def cancel(): Unit = synchronized:
      cancelled = true

/** The objects of a service's buckets: up to `IndexEntries.InlineLimit` bytes in their index entry, up to one segment
  * in one data object (a segment) from the bucket's data allocator, beyond that in segments whose pointers go into a
  * tree kept in a root object (`Staging`), which the copies of the object share (`ObjectCopy`). Every read of a
  * record, a state object, an index entry, a root object or a tree of segments is settled; a segment, written once and
  * never changed, is read ordinarily.
  *
  * Writes go into `gateway`'s cleanup queue: the data of an object replaced, freed after the gateway's
  * `dataGracePeriod` so that a GET which read the old entry can still serve it.
  *
  * What a write, GET and HEAD answer says when the object expires by `lifecycle`, the rules of buckets: by the rules
  * that the bucket's record named as the request read it
  */
class ObjectStore(gateway: Gateway, buckets: BucketRegistry, private[amoebas3] val lifecycle: LifecycleRules):
  import ObjectStore.*

  def this(gateway: Gateway, buckets: BucketRegistry) =
    this(gateway, buckets,
      new LifecycleRules(gateway.service, buckets, new BucketSettings(gateway.service, buckets)))

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Stores the object `request` names, replacing any object or tombstone at its key: see `put(request, writeId)` */
  def put(request: PutObjectRequest): Future[ObjectInfo] = put(request, UUID.randomUUID())

  /** Stores the object, its entry marked with `writeId`. Fails NoSuchBucket, with `authorize`'s refusal, and as
    * `WritePrecondition.check` for a precondition false before the body is read (`checkEarly`); each of these cancels
    * the body. The early check only saves work: the precondition is judged again by each attempt to commit, on the
    * value its transaction requires (`stageEntry`), whose failure commits nothing and is what the PUT answers.
    *
    * An object larger than `segmentSize` is staged across transactions by `Staging`. An object of up to one segment is
    * read whole, then its digests awaited, before the transaction, so a slow client never holds one open. A failed
    * body or digest commits nothing; digests whose length differs from the request's fail IncompleteBody.
    *
    * One transaction holds the bucket live (`prepareGuardLive`), allocates the segment if the object is not inline,
    * and stages the entry (`stageEntry`, one read of the index leaf for a new key): over an entry or a tombstone
    * requiring the key's revision as a settled read confirmed it (a pin), queuing free data for a replaced segment; at
    * an absent key under DoesNotExist, replay safe because a key is absent only once the replay window of whatever
    * deleted it has closed (A1). That absence comes from the unsettled leaf read: if another first PUT of the key
    * committed before that read but no store had applied it yet, the attempt's DoesNotExist is what rejects it, and
    * when its own outcome is Unknown the recognition finds the other write's entry and answers InternalError (a
    * retryable 500). After TransactionOutcomeUnknown the retry reads the key: this write id is the PUT's
    * commit; the state the attempt required means it did not commit; anything else fails InternalError, never the
    * precondition's error, as the attempt may have committed and been overwritten. A tree found gone (HostEntryGone)
    * is answered by `BucketRegistry.whyGone`, and tried again if the bucket is live
    */
  private[objects] def put(request: PutObjectRequest, writeId: UUID): Future[ObjectInfo] =
    val check = new AccessCheck(request.authorize)
    val accepted =
      for
        record <- Future.delegate(buckets.get(request.bucket, check))
        _ <- checkEarly(request.bucket, record, request.key, request.precondition)
        size <- segmentSize(record)
      yield
        (record, size)
    accepted
      .recoverWith:
        case err =>
          request.body.cancel()
          Future.failed(err)
      .flatMap: (record, size) =>
        if request.length > size then
          Staging(this, gateway, buckets, record, request.body, request.length, request.digests, writeId, size,
            IndexTarget(record, request, writeId)).run()
            .flatMap(lifecycle.withExpiration(request.bucket, record, _))
        else
          for
            bytes <- ByteStream.readAll(request.body, request.length).recover:
              case _: BodyTooLarge => throw S3Error.IncompleteBody()
            digests <- request.digests
            _ =
              if digests.length != request.length || bytes.length != request.length then
                throw S3Error.IncompleteBody()
            info <- write(request, check, bytes, digests, writeId)
          yield
            info
      .recoverWith:
        case ConditionFailed(err) => Future.failed(err)

  /** A large PUT's commit (`Staging`): the index entry (naming the root object) written as `write` writes it, but for
    * the replay safety of an absent key, which the Staging key's delete makes unneeded (it pins the transaction); the
    * replaced entry's data queued after the gateway's `dataGracePeriod`. A precondition false at the commit fails it
    * ConditionFailed (`stageEntry`), and Staging runs its failure transaction
    */
  private final class IndexTarget(record: BucketRecord, request: PutObjectRequest, writeId: UUID)
      extends StagingTarget[ObjectInfo]:
    def stagingState: StagingState = StagingState(bucket = request.bucket, creationId = record.creationId,
      key = request.key)

    def check(digests: BodyDigests): Either[S3Error, Unit] = Right(())

    def prepareCommit(live: BucketRecord, rootObject: KeyValueObjectPointer, digests: BodyDigests, now: Long)
                     (using Transaction): Future[StagedRoot.Staged[ObjectInfo]] =
      val name = request.bucket
      val entry = IndexEntries.objectEntry(request.key, request.length, digests, request.owner, request.metadata,
        request.acl, request.tags, writeId, now,
        IndexValue.ObjectEntry.Data.RootObject(ByteString.copyFrom(rootObject.toArray)))
      for
        held <- stageEntry(name, live, request.key, Value(IndexValue().withEntry(entry).toByteArray),
          request.precondition)
      yield
        val freed = dataCleanupOf(request.key, held).map(_ -> (now + gateway.config.dataGracePeriod.toMillis))
        StagedRoot.Staged(IndexEntries.info(request.key, entry), freed)

  /** The transaction of `put` and its retry. Each attempt holds the bucket `check` passes: one recreated since `put`
    * read it is checked again
    */
  private def write(request: PutObjectRequest, check: AccessCheck, bytes: Array[Byte], digests: BodyDigests,
                    writeId: UUID): Future[ObjectInfo] =
    val name = request.bucket
    retriedPut("object.put", name, request.key, writeId): (now, staged) =>
      client.transact: tx =>
        given Transaction = tx
        buckets.prepareGuardLive(name, check).flatMap: record =>
          buckets.answeringGone(name, record):
            for
              data <- content(record, bytes)
              entry = IndexEntries.objectEntry(request.key, request.length, digests, request.owner,
                request.metadata, request.acl, request.tags, writeId, now, data)
              info = IndexEntries.info(request.key, entry)
              held <- stageEntry(name, record, request.key, Value(IndexValue().withEntry(entry).toByteArray),
                request.precondition)
              _ =
                if held.isEmpty then
                  tx.replaySafe("tombstones: a key is absent only after its replay window closed")
                staged(record, held.map(_.revision), info)
              _ <- prepareFreeReplaced(request.key, held)
              _ <- putPrepared()
            yield
              info

  /** Queues the data of the entry `held` at `key`, which the transaction replaces, to be freed after the gateway's
    * `dataGracePeriod`; nothing for an absent key, a tombstone or inline data
    */
  private[objects] def prepareFreeReplaced(key: String, held: Option[ValueState])(using Transaction): Future[Unit] =
    dataCleanupOf(key, held) match
      case Nil => Future.unit
      case cleanups =>
        val due = System.currentTimeMillis() + gateway.config.dataGracePeriod.toMillis
        gateway.prepareQueueAll(cleanups.map(_ -> due))

  /** Runs `attempt`, one transaction that writes the entry marked `writeId` at `key` of the bucket `name`, until it
    * succeeds, under the client's retry strategy, its failures counted at `site`. The attempt is given the time of
    * its entry, later than that of any attempt before it, and calls the function it is given once its entry is
    * staged, with the bucket's record, the key's revision its transaction requires (`None`: absent) and the info of its
    * entry. After TransactionOutcomeUnknown the key is read before another attempt (`recognisedPut`): this write id is
    * the commit, answered with the info of the entry as it is by then, but with the tags the commit wrote (the library
    * judges those a copy answers); the state the attempt required means it did not commit; anything else fails
    * InternalError. A bucket deleted since reads as an absent key, whatever the attempt did, so once an outcome was
    * Unknown a refusal (AccessDenied, of the bucket recreated) is answered ServiceUnavailable. The info answered has
    * its expiration, by the record of the latest attempt
    */
  private[objects] def retriedPut(site: String, name: String, key: String, writeId: UUID)
                                 (attempt: (Long, (BucketRecord, Option[ObjectRevision], ObjectInfo) => Unit)
                                   => Future[ObjectInfo]): Future[ObjectInfo] =
    // The record and the key's revision the latest attempt required, what a retry recognises an uncommitted attempt by,
    // and the info of the entry it staged
    @volatile var attempted: Option[(BucketRecord, Option[ObjectRevision], ObjectInfo)] = None
    // What the attempts that ended TransactionOutcomeUnknown staged, the latest first. Never cleared: one found
    // uncommitted may still commit, and is told from the others by its time, which no change of an entry moves
    @volatile var uncertain: List[ObjectInfo] = Nil
    // The time given to the latest attempt
    @volatile var latest = 0L

    // Cleared as each attempt starts and set only once its entry is staged, so a recognition never uses what an
    // earlier attempt read: an attempt that fails before then never reaches its commit
    def freshAttempt(): Future[ObjectInfo] =
      attempted = None
      // No two alike, even if the clock steps back
      latest = math.max(System.currentTimeMillis(), latest + 1)
      attempt(latest, (record, required, info) => attempted = Some((record, required, info)))

    // Whether an attempt since the last recognition ended TransactionOutcomeUnknown: it may have committed. Not
    // CollisionRetry's flag, which stays set: once a recognition finds the attempt did not commit, later attempts are
    // ordinary ones until another ends Unknown
    @volatile var mayHaveCommitted = false
    // Whether any attempt ended so: never cleared
    @volatile var everUncertain = false

    def asWritten(info: ObjectInfo): ObjectInfo =
      uncertain.find(_.lastModified == info.lastModified).fold(info)(written => info.copy(tags = written.tags))

    /** Aborts and Unknown outcomes try again; so does a write that found the key or the tree changed since its read,
      * or its live bucket's tree gone (a stale read), as an abort would. Anything else ends the request
      */
    def onFailure(err: Throwable): Future[Unit] = err match
      case _: TransactionOutcomeUnknown =>
        mayHaveCommitted = true
        everUncertain = true
        uncertain = attempted.map(_._3).toList ::: uncertain
        Future.unit
      case _: TransactionAborted | _: StaleWritePath => Future.unit
      case _: KeyAlreadyExists | _: KeyNotAtRevision | _: InitialNodeAlreadyExists => Future.unit
      case _ => Future.failed(StopRetrying(err))

    AccessCheck.unlessUncertain(everUncertain):
      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting(site)(onFailure)):
        (mayHaveCommitted, attempted) match
          case (true, Some((record, required, _))) =>
            recognisedPut(name, record, key, writeId, required).flatMap:
              case PutRecognition.Committed(info) => Future.successful(asWritten(info))
              case PutRecognition.NotCommitted =>
                mayHaveCommitted = false
                freshAttempt()
              case PutRecognition.Unknowable => Future.failed(S3Error.InternalError())
          case _ => freshAttempt()
    .flatMap: info =>
      attempted.fold(Future.successful(info))((record, _, _) => lifecycle.withExpiration(name, record, info))

  /** Makes the object `request` names a copy of its source (`CopyObjectRequest`'s contract), as `ObjectCopy.run`
    * says. Fails NotImplemented for a version of the source
    */
  def copy(request: CopyObjectRequest): Future[ObjectInfo] =
    refuseVersion(request.source.versionId):
      new ObjectCopy(this, gateway, buckets).run(request, UUID.randomUUID())

  /** Changes the ACL of the object `request` names, and nothing else of it, as `EntryChanges` says. Answers no version
    * id. Fails NotImplemented for a version
    */
  def putAcl(request: PutObjectAclRequest): Future[Option[String]] =
    refuseVersion(request.versionId):
      new EntryChanges(this, gateway, buckets).putAcl(request).map(_ => None)

  /** Changes the tags of the object `request` names, and nothing else of it, as `EntryChanges` says. Answers no version
    * id. Fails NotImplemented for a version
    */
  def putTags(request: PutObjectTagsRequest): Future[Option[String]] =
    refuseVersion(request.versionId):
      new EntryChanges(this, gateway, buckets).putTags(request).map(_ => None)

  /** Stages `value` at `key` of the bucket `record` describes, replacing whatever is there, and yields the entry it
    * replaces (`None` for an absent key). One read of the index leaf (`indexWrite`, a `Checked` insert) reports what
    * the key holds and stages the matching requirement: its revision, or DoesNotExist. A held entry is then read
    * settled (`confirmHeld`) and must be at the revision the leaf read reported; if not, that read was stale and the
    * transaction is aborted with KeyNotAtRevision, an ordinary retry. So the revision a held entry is replaced at is
    * one a settled read confirmed, which is what recognition after an unknown outcome compares against. An absent
    * key is the exception: its DoesNotExist comes from the unsettled leaf read, so a first PUT of the same key that
    * committed before that read, but that no store had applied yet, is found by recognition after an Unknown outcome
    * as another write's entry, and the PUT answers InternalError (a retryable 500). The old flow answered the same
    * when the other PUT committed between its settled read and its commit; only the commit-to-apply lag is added.
    * Settling absence would remove it at the price of the second read for every new key.
    *
    * `precondition` is judged on the value the entry replaces, a tombstone being no object; false, it aborts the
    * transaction with ConditionFailed. It is never judged false on the unsettled leaf read: over a held key it is
    * judged on the confirmed value, and one that an absent key fails (`IfMatch`) has the absence confirmed first
    * (settled), a key found then being an ordinary retry, KeyNotAtRevision. `IfNoneMatch` at an absent key passes with
    * no further read: DoesNotExist rejects the commit if the leaf read was stale
    *
    * A value too large for the index (`EntryRoom`) aborts the transaction with InvalidRequest, unless it is no larger
    * than the one it replaces. That too is judged on settled values only, after the precondition. Only such a value
    * has the key read before the leaf as well: Aspen refuses one larger than a node as it is staged, and that failure
    * (NodeSizeExceeded) says nothing of what the key holds. Like the precondition's, this refusal may follow an attempt
    * of unknown outcome that recognition did not find committed, but that committed since and was overwritten: it says
    * that this attempt writes nothing, not that no earlier one did
    */
  private[amoebas3] def stageEntry(name: String, record: BucketRecord, key: String, value: Value,
                                   precondition: Option[WritePrecondition] = None)
                                  (using tx: Transaction): Future[Option[ValueState]] =
    val indexKey = IndexEntries.indexKey(key)

    def room(replaced: Option[ValueState]): Either[S3Error, Unit] =
      EntryRoom.checkIn(client, record.indexRoot, EntryRoom.IndexKeyBytes, indexKey, value.bytes,
        replaced.map(_.value.bytes))

    def refuse(held: Option[ValueState]): Unit =
      judge(key, held, precondition).foreach(failed => tx.abortAndThrow(failed))
      room(held).left.foreach(tooLarge => tx.abortAndThrow(tooLarge))

    val fits = room(None).isRight
    val judged = if fits then Future.unit else confirmHeld(name, record, indexKey).map(refuse)
    judged.flatMap(_ => indexWrite(name, record, TKVLInsert(indexKey, value))).flatMap: reported =>
      if fits && reported.isEmpty && precondition.forall(_.check(key, None).isRight) then
        Future.successful(None)
      else
        confirmHeld(name, record, indexKey).map: confirmed =>
          (reported, confirmed) match
            case (Some(read), held) if !held.exists(_.revision == read.revision) =>
              tx.abortAndThrow(KeyNotAtRevision(indexKey, read.revision))
            case (None, Some(held)) =>
              // The leaf read reported no revision to name: the one it missed
              tx.abortAndThrow(KeyNotAtRevision(indexKey, held.revision))
            case (Some(_), _) | (None, None) =>
              refuse(confirmed)
              confirmed

  /** Fails ConditionFailed if `precondition` is false now, from a settled read of `key` in the index of the bucket
    * `record` describes; no read without one. What it finds may change before the write commits: `stageEntry` decides.
    * The tree of a bucket deleted since `record` was read reads empty, so `IfMatch` then fails with NoSuchKey. A PUT
    * answers that, where one without a condition answers NoSuchBucket; a Complete reads the upload again, finds it gone
    * and starts over, which answers NoSuchBucket. Nothing is written either way.
    *
    * A bucket marked deleting keeps its record and trees until its deletion finishes, and may go back to live if it
    * holds an object, so the condition is judged as in a live one: false, its error is the answer; true, the write
    * goes on and, if the mark is still there, fails OperationAborted at its commit (`BucketRegistry.prepareGuardLive`)
    */
  private[amoebas3] def checkEarly(name: String, record: BucketRecord, key: String,
                                   precondition: Option[WritePrecondition]): Future[Unit] =
    if precondition.isEmpty then
      Future.unit
    else
      buckets.indexTree(name, record).get(IndexEntries.indexKey(key)).map: held =>
        judge(key, held, precondition).foreach(failed => throw failed)

  /** The failure of `precondition` on `held`, what a settled read found at `key`: no object if absent or a tombstone,
    * an empty one if damaged
    */
  private def judge(key: String, held: Option[ValueState],
                    precondition: Option[WritePrecondition]): Option[ConditionFailed] =
    precondition.flatMap: condition =>
      val existing = held.flatMap(vs => IndexEntries.parseOrDamaged(key, vs.value.bytes).value.entry)
        .map(IndexEntries.info(key, _))
      condition.check(key, existing).left.toOption.map(ConditionFailed(_))

  /** Stages `insert` into the index of the bucket `record` describes, yielding what the leaf it read held at its key.
    * A seam: tests interleave other writes here
    */
  private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                  (using Transaction): Future[Option[ValueState]] =
    indexWriteAll(name, record, List(insert)).map(_.getOrElse(insert.key, None))

  /** Stages `inserts` into the index of the bucket `record` describes, all of a transaction's, each node written once,
    * yielding what the leaves it read held at their keys
    */
  private[objects] def indexWriteAll(name: String, record: BucketRecord, inserts: List[TKVLInsert])
                                    (using Transaction): Future[Map[Key, Option[ValueState]]] =
    buckets.indexTree(name, record, settled = false).prepareUpdatesReporting(inserts, Nil)

  /** A settled read of `key` in the index of the bucket `record` describes: `stageEntry`'s confirmation of a held
    * key. A seam: tests count it, or write the key before it
    */
  private[amoebas3] def confirmHeld(name: String, record: BucketRecord, key: Key): Future[Option[ValueState]] =
    buckets.indexTree(name, record).get(key)

  /** Called once a PUT's attempt is staged, before its transaction is sent. A seam: tests fail an attempt here */
  private[objects] def putPrepared(): Future[Unit] = Future.unit

  /** Called once a copy's attempt read its source's entry and `selectSource` accepted it, before the source's data or
    * root object is read. A seam: tests change the source here
    */
  private[objects] def copyRead(): Future[Unit] = Future.unit

  /** Called once a copy's attempt is staged, before its transaction is sent. A seam: tests change the source or fail
    * the attempt here
    */
  private[objects] def copyPrepared(): Future[Unit] = Future.unit

  /** Called once a change of an ACL or of tags is staged, before its transaction is sent. A seam: tests change the
    * entry or fail the attempt here
    */
  private[objects] def changePrepared(): Future[Unit] = Future.unit

  /** Called in the prepare of each staged write's failure transaction (`StagedRoot.abandon`). A seam: tests fail
    * the transaction here
    */
  private[amoebas3] def failurePrepared(): Future[Unit] = Future.unit

  /** How long a settled read of metadata may take. A seam: tests shorten it */
  private[objects] def readDeadline: FiniteDuration = gateway.service.readDeadline

  /** The preferred node size of the trees of segments, lowered to what the index allocator allows. A seam: tests
    * reach several tiers with few segments
    */
  private[amoebas3] def segmentTreeNodeSize: Int = Service.TreeNodeSize

  /** Whether the commit of the upload whose root object is `rootObject` committed, from a settled read of its Staging
    * key: `true` if the key is gone (only the commit removes it), `false` if it is still at `required`, the revision
    * the commit required. Any other revision is `IllegalStateException`: nothing else writes the key
    */
  private[objects] def stagingCommitted(rootObject: KeyValueObjectPointer, required: ObjectRevision): Future[Boolean] =
    client.settledReaderBy(readDeadline.fromNow).read(rootObject).map: kvos =>
      kvos.contents.get(RootObjects.StagingKey) match
        case None => true
        case Some(vs) if vs.revision == required => false
        case Some(vs) =>
          throw new IllegalStateException(s"The Staging key of root object ${rootObject.id} is at ${vs.revision}, " +
            s"not at $required")

  /** Called once the transaction that stages the segment at `offset` of a large object committed. A test seam */
  private[objects] def staged(offset: Long): Unit = ()

  /** What a retry finds at `key` of the bucket `record` describes: the entry `writeId` marks; the state an attempt
    * that required `required` (the key's revision, `None` for an absent key) found; or anything else (a settled read)
    */
  private[objects] def recognisedPut(name: String, record: BucketRecord, key: String, writeId: UUID,
                                     required: Option[ObjectRevision]): Future[PutRecognition] =
    buckets.indexTree(name, record).get(IndexEntries.indexKey(key)).map: held =>
      held.map(vs => (IndexEntries.parseOrDamaged(key, vs.value.bytes).value, vs.revision)) match
        case Some((IndexValue.Value.Entry(entry), _)) if IndexEntries.writeId(entry) == writeId =>
          PutRecognition.Committed(IndexEntries.info(key, entry))
        case found if found.map(_._2) == required => PutRecognition.NotCommitted
        case _ => PutRecognition.Unknowable

  /** Deletes the object `request` names: see `delete(request, deleteId)` */
  def delete(request: DeleteObjectRequest): Future[DeleteResult] = delete(request, UUID.randomUUID())

  /** Deletes the object, its tombstone marked with `deleteId`. Fails NotImplemented for a version, NoSuchBucket,
    * with `authorize`'s refusal (ServiceUnavailable once an attempt ended TransactionOutcomeUnknown), and as
    * `DeleteCondition.check` for a condition false on the object, which writes nothing. An absent key or a tombstone is
    * success whatever the condition, with no write. A damaged entry is deleted as an empty object would be, leaking
    * what it named (`IndexEntries.parseOrDamaged`): otherwise nothing could empty its bucket.
    *
    * An object entry is replaced by a tombstone in one transaction, requiring the key's revision as read (settled; a
    * pin), which queues the tombstone's purge (due after `IndexEntries.TombstonePurgeDelay`) and the free data of a
    * segment (due after the gateway's `dataGracePeriod`). The condition is judged on that same read, so on the entry
    * the transaction requires; an entry changed since is read and judged again. No bucket guard: a delete adds nothing,
    * and a tombstone does not make a bucket being deleted non-empty. A tree found gone (HostEntryGone) is answered by
    * `BucketRegistry.whyGone`, and tried again if the bucket is live.
    *
    * An attempt that ended TransactionOutcomeUnknown may still commit after a read found it had not. So from the first
    * one on, every retry goes by the object that attempt was to delete, told by its write id, and never deletes another
    * (`recognisedDelete`). While that object is there, the retry deletes it at the very revision the recognition read:
    * a key read again could hold an object written since. A tombstone or an absent key is success, as the object is
    * gone. Another object is success without a condition, the client's view being that of this delete followed by
    * another request's PUT; with one it fails InternalError, never the condition's error, as whether the object the
    * condition held on was deleted is unknown. A bucket deleted since, or deleted and created again, is success too,
    * where a fresh DELETE would answer NoSuchBucket or go by the new bucket: the object went with its bucket
    */
  private[objects] def delete(request: DeleteObjectRequest, deleteId: UUID): Future[DeleteResult] =
    delete(request, deleteId, new AccessCheck(request.authorize), None)

  /** `delete(request, deleteId)`, going on from an earlier attempt at it: `check` is the request's, and `uncertain`
    * that attempt, if its outcome is unknown. A bucket created again since is then success, but for one that refuses
    * the caller: that is ServiceUnavailable
    */
  private[objects] def delete(request: DeleteObjectRequest, deleteId: UUID, check: AccessCheck,
                              uncertain: Option[UncertainDelete]): Future[DeleteResult] =
    refuseVersion(request.versionId):
      val name = request.bucket
      val key = IndexEntries.indexKey(request.key)
      // The first attempt whose outcome is unknown: never cleared, as it may commit at any later time
      @volatile var mayCommit = uncertain

      /** Deletes `entry`, at `revision`, if the request's condition holds on it */
      def deleteHeld(record: BucketRecord, entry: IndexValue.ObjectEntry, revision: ObjectRevision): Future[Unit] =
        request.condition.map(_.check(IndexEntries.info(request.key, entry))) match
          case Some(Left(err)) => Future.failed(err)
          case _ =>
            tombstone(name, record, request.key, entry, revision, deleteId).recoverWith:
              case err: TransactionOutcomeUnknown =>
                mayCommit = mayCommit.orElse(Some(UncertainDelete(record, IndexEntries.writeId(entry))))
                Future.failed(err)

      def attempt(): Future[Unit] =
        buckets.get(name, check).flatMap: record =>
          buckets.answeringGone(name, record):
            buckets.indexTree(name, record).get(key).flatMap: held =>
              held.map(vs => (IndexEntries.parseOrDamaged(request.key, vs.value.bytes).value, vs.revision)) match
                case Some((IndexValue.Value.Entry(entry), revision)) => deleteHeld(record, entry, revision)
                case _ => Future.unit

      def attemptAfter(earlier: UncertainDelete): Future[Unit] =
        recognisedDelete(name, earlier.record, request.key, earlier.writeId).flatMap:
          case DeleteRecognition.Gone => Future.unit
          case DeleteRecognition.Replaced =>
            if request.condition.isEmpty then
              Future.unit
            else
              Future.failed(S3Error.InternalError())
          case DeleteRecognition.NotCommitted(entry, revision) =>
            buckets.get(name, check).flatMap: record =>
              if record.creationId != earlier.record.creationId then
                Future.unit
              else
                buckets.answeringGone(name, record)(deleteHeld(record, entry, revision))
            .recover:
              case _: S3Error.NoSuchBucket => ()

      def onFailure(err: Throwable): Future[Unit] = err match
        case _: TransactionOutcomeUnknown | _: TransactionAborted | _: StaleWritePath => Future.unit
        // The queue's first node created by another write since this one read that queue empty
        case _: KeyNotAtRevision | _: InitialNodeAlreadyExists => Future.unit
        case _ => Future.failed(StopRetrying(err))

      AccessCheck.unlessUncertain(mayCommit.isDefined):
        client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("object.delete")(onFailure)):
          mayCommit.fold(attempt())(attemptAfter).map(_ => DeleteResult())

  /** The transaction of `delete`: replaces `entry`, at `revision` of `key`, by a tombstone and queues its cleanup */
  private def tombstone(name: String, record: BucketRecord, key: String, entry: IndexValue.ObjectEntry,
                        revision: ObjectRevision, deleteId: UUID): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      val now = System.currentTimeMillis()
      val value = IndexEntries.tombstone(deleteId, now)
      val insert = TKVLInsert(IndexEntries.indexKey(key), Value(value.toByteArray), requiredRevision = Some(revision))
      val cleanup = BulkDelete.cleanup(name, record, Seq(BulkDelete.Item(key, entry, revision)), deleteId, now,
        gateway.config.dataGracePeriod)
      for
        _ <- indexWrite(name, record, insert)
        _ <- gateway.prepareQueueAll(cleanup)
      yield ()

  /** What a retry of a delete of the object that `writeId` marks finds at `key` of the bucket `record` describes (a
    * settled read)
    */
  private[objects] def recognisedDelete(name: String, record: BucketRecord, key: String,
                                        writeId: UUID): Future[DeleteRecognition] =
    buckets.indexTree(name, record).get(IndexEntries.indexKey(key)).map: held =>
      held.flatMap(vs => IndexEntries.parseOrDamaged(key, vs.value.bytes).value.entry.map((_, vs.revision))) match
        case Some((entry, revision)) if IndexEntries.writeId(entry) == writeId =>
          DeleteRecognition.NotCommitted(entry, revision)
        case Some(_) => DeleteRecognition.Replaced
        case None => DeleteRecognition.Gone

  /** Deletes each object `request` names under the identifier's condition, answering one result per identifier in
    * order, a key's failure (a refusal or a false condition included) as its `Left`. One identifier goes the way of
    * `delete`, more go in batches (`BatchDelete`). Each has a check of its own, as S3 judges each: the reads of the
    * bucket's record made here refuse nobody. Fails the whole call, before deleting anything, NotImplemented if any
    * identifier names a version, and NoSuchBucket
    */
  def deleteMany(request: DeleteObjectsRequest)
      : Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]] =
    def record(name: String): Future[BucketRecord] = buckets.get(name, new AccessCheck(Authorize.Always))
    refuseVersion(request.objects.flatMap(_.versionId).headOption):
      record(request.bucket).flatMap: _ =>
        request.objects match
          case Vector() => Future.successful(Vector.empty)
          case Vector(id) =>
            delete(DeleteObjectRequest(request.authorize(id), request.bucket, id.key, condition = id.condition))
              .transform(outcome => Success(Vector(id -> outcome.toEither.left.map(S3Errors.toS3Error))))
          case _ => new BatchDelete(bulkDelete, this, record).delete(request)

  /** What deletes the batches of `deleteMany`: a seam for tests */
  private[objects] def bulkDelete: BulkDelete = new BulkDelete(gateway, buckets, this)

  /** The object, or the part or range `request` selects. A segmented object's root object is read once (settled),
    * before its first segment, for the layout and the part table. Fails NoSuchBucket, with `authorize`'s refusal,
    * NoSuchKey for an absent or deleted key, NotImplemented for a version, and as `select` and the library's rules for
    * parts and ranges say
    */
  def get(request: GetObjectRequest): Future[ObjectData] =
    refuseVersion(request.versionId):
      readHeld(request.bucket, request.key, new AccessCheck(request.authorize)).flatMap: held =>
        val entry = held.entry
        val info = IndexEntries.info(request.key, entry)
        request.select(info) match
          case Left(err) => Future.failed(err)
          case Right(selected) =>
            for
              root <- rootOf(entry)
              (range, partChecksum) <- request.partNumber match
                case None => Future.successful((selected.map(within(_, info.size)), None))
                case Some(n) => partOf(entry, root.map(_._2), n)
              body <- served(entry, root, range)
              // Last: the body is open by now, and if a later step failed, nobody would cancel it. This one never fails
              expiring <- lifecycle.withExpiration(request.bucket, held.record, info)
            yield
              ObjectData(expiring, range, body, partChecksum)

  /** The object's info and a page of its parts (`ListObjectPartsRequest`'s contract), of one snapshot: the parts are
    * those of the entry the info is read from, its own or in the part table of the root object it names, which no
    * overwrite, copy or rewrite of the data changes. One settled read of the root object, as `get`'s, and none for an
    * empty page or a refusal by `select`. Fails NotImplemented for a version, NoSuchBucket, with `authorize`'s refusal,
    * NoSuchKey for an absent or deleted key, with `select`'s error, and as `get` if the root object was freed since the
    * entry was read
    */
  def listParts(request: ListObjectPartsRequest): Future[ListObjectPartsResult] =
    refuseVersion(request.versionId)(partsPage(request))

  /** `listParts`, of the current object */
  private def partsPage(request: ListObjectPartsRequest): Future[ListObjectPartsResult] =
    readEntry(request.bucket, request.key, new AccessCheck(request.authorize)).flatMap: entry =>
      val info = IndexEntries.info(request.key, entry)
      request.select(info) match
        case Left(err) => Future.failed(err)
        case Right(()) =>
          val parts =
            if request.maxParts > 0 && entry.partsCount > math.max(request.afterPart, 0) then partsOf(entry)
            else Future.successful(Vector.empty)
          parts.map: all =>
            val following = all.zipWithIndex.drop(request.afterPart)
            val page = following.take(request.maxParts).map:
              case ((size, checksum), i) => ObjectPart(i + 1, size, checksum)
            ListObjectPartsResult(info, page, truncated = following.size > page.size)

  /** Each part's size and checksum, in order, of `entry`, an object uploaded in parts: IllegalStateException if they
    * are not as many as the entry counts, as a listing of them would be short of the object
    */
  private def partsOf(entry: IndexValue.ObjectEntry): Future[Vector[(Long, Option[Checksum])]] =
    val parts = rootOf(entry).flatMap:
      case Some((_, root)) => partTable(root)
      case None => Future.successful(Vector(entry.size -> IndexEntries.partChecksum(entry)))
    parts.map: all =>
      if all.size != entry.partsCount then
        throw new IllegalStateException(s"An object of ${entry.partsCount} parts has ${all.size} listed")
      all

  /** The part table of the multipart object whose root object is `root`: IllegalStateException if it names none */
  private def partTable(root: RootInfo): Future[Vector[(Long, Option[Checksum])]] =
    val pointer = root.partTable.getOrElse:
      throw new IllegalStateException("The root object of a multipart object names no part table")
    // Written once at Complete: an ordinary read
    client.read(pointer).map(state => PartTables.decode(state.data.getByteArray))

  /** The root object of a segmented object and what it says of the object (a settled read); `None` of any other */
  private[amoebas3] def rootOf(entry: IndexValue.ObjectEntry): Future[Option[(KeyValueObjectPointer, RootInfo)]] =
    IndexEntries.rootObject(entry) match
      case None => Future.successful(None)
      case Some(rootObject) =>
        RootObjects.read(client, rootObject, client.settledReaderBy(readDeadline.fromNow))
          .map(root => Some(rootObject -> root))

  /** The range of `entry`'s part `n`, and its checksum: from the part table of a multipart object with a root object,
    * `root` (IllegalStateException if it names none). An object uploaded in one part without a root object is that
    * part, its checksum in the entry; an object not uploaded in parts is its own part 1, served whole. InvalidPart
    * past the parts, InvalidRange for an empty part
    */
  private def partOf(entry: IndexValue.ObjectEntry, root: Option[RootInfo],
                     n: Int): Future[(Option[ByteRange], Option[Checksum])] =
    root.filter(_ => entry.partsCount > 0) match
      case None =>
        if n != 1 then
          Future.failed(S3Error.InvalidPart())
        else if entry.size == 0 then
          Future.failed(S3Error.InvalidRange("partNumber=1", 0))
        else
          val range = Option.when(entry.partsCount > 0)(ByteRange(0, entry.size - 1))
          Future.successful((range, IndexEntries.partChecksum(entry)))
      case Some(multipart) =>
        partTable(multipart).map: parts =>
          if n < 1 || n > parts.size then
            throw S3Error.InvalidPart()
          val first = parts.take(n - 1).map(_._1).sum
          val (size, checksum) = parts(n - 1)
          if size == 0 then
            throw S3Error.InvalidRange(s"partNumber=$n", entry.size)
          (Some(ByteRange(first, first + size - 1)), checksum)

  /** The object's info. Fails NoSuchBucket, with `authorize`'s refusal, NoSuchKey for an absent or deleted key, and
    * NotImplemented for a version
    */
  def head(request: HeadObjectRequest): Future[ObjectInfo] =
    refuseVersion(request.versionId):
      readHeld(request.bucket, request.key, new AccessCheck(request.authorize)).flatMap: held =>
        lifecycle.withExpiration(request.bucket, held.record, IndexEntries.info(request.key, held.entry))

  /** A page of the bucket's listing (the library's `ListObjectsRequest` contract), from settled reads of the record
    * and of the index tree, each node read with its own deadline (a page may read many); tombstones read as absent.
    * A damaged entry is listed as an empty object. Fails NoSuchBucket, and with `authorize`'s refusal
    */
  def list(request: ListObjectsRequest): Future[ListObjectsResult] =
    buckets.get(request.bucket, new AccessCheck(request.authorize)).flatMap: record =>
      val pager = Listing.Pager[IndexValue.ObjectEntry](request.prefix, request.delimiter, request.after,
        request.maxKeys)
      val tree = buckets.indexTree(request.bucket, record, deadlinePerRead = true)
      IndexListing.page(tree, pager, listWalkStarted).map: page =>
        val objects = page.items.collect:
          case Listed.Entry(key, entry) => IndexEntries.info(key, entry)
        ListObjectsResult(objects, page.commonPrefixes, page.truncated, page.nextAfter)

  /** Told the key each listing walk of an index tree starts at. A seam: tests count the walks */
  private[objects] def listWalkStarted(from: Array[Byte]): Unit = ()

  /** The largest object the bucket holds in one segment: its data allocator's largest object, at most
    * `IndexEntries.MaxSegmentSize`
    */
  def segmentSize(record: BucketRecord): Future[Int] =
    dataAllocator(record).map: allocator =>
      math.min(allocator.maxObjectSize.getOrElse(IndexEntries.MaxSegmentSize), IndexEntries.MaxSegmentSize)

  /** The allocator of the data of the bucket `record` describes. A seam: tests fail a transaction's prepare here */
  private[amoebas3] def dataAllocator(record: BucketRecord): Future[ObjectAllocator] =
    client.getAllocator(ObjectAllocatorId(record.dataAllocator.toByteArray))

  /** `f`, unless the request names a version, `null` included: NotImplemented */
  private def refuseVersion[T](versionId: Option[String])(f: => Future[T]): Future[T] =
    if versionId.isDefined then
      Future.failed(S3Error.NotImplemented("Versioning is not implemented"))
    else
      Future.delegate(f)

  /** The entry at `key` (settled reads of the record and the key) */
  private def readEntry(bucket: String, key: String, check: AccessCheck): Future[IndexValue.ObjectEntry] =
    readHeld(bucket, key, check).map(_.entry)

  /** The entry at `key` with its revision and the bucket's record (settled reads of the record and the key). Fails
    * NoSuchBucket, with `check`'s refusal before the key is read, and NoSuchKey for an absent or deleted key
    */
  private[objects] def readHeld(bucket: String, key: String, check: AccessCheck): Future[HeldEntry] =
    buckets.get(bucket, check).flatMap(readHeld(bucket, _, key))

  /** `readHeld` in the bucket `record` describes, which the request was checked on: a settled read of the key */
  private[objects] def readHeld(bucket: String, record: BucketRecord, key: String): Future[HeldEntry] =
    buckets.indexTree(bucket, record).get(IndexEntries.indexKey(key)).map:
      _.map(vs => (IndexEntries.parse(vs.value.bytes).value, vs.revision)) match
        case Some((IndexValue.Value.Entry(entry), revision)) => HeldEntry(record, entry, revision)
        case _ => throw S3Error.NoSuchKey(key)

  private def within(range: ByteRange, size: Long): ByteRange =
    if range.first < 0 || range.first > range.last || range.last >= size then
      throw S3Error.InvalidRange(s"bytes=${range.first}-${range.last}", size)
    range

  /** The bytes of `range` (`None`: all of them), read-only. The tree of segments of `root`, the entry's root object, is
    * served segment by segment, one ahead, from a settled tree opened for each segment
    */
  private def served(entry: IndexValue.ObjectEntry, root: Option[(KeyValueObjectPointer, RootInfo)],
                     range: Option[ByteRange]): Future[ByteStream] =
    val first = range.fold(0L)(_.first)
    val length = range.fold(entry.size)(_.length)
    (entry.data, root) match
      case (IndexValue.ObjectEntry.Data.Inline(bytes), _) =>
        val start = first.toInt
        Future.successful(BufferStream(bytes.substring(start, start + length.toInt).asReadOnlyByteBuffer()))
      case (IndexValue.ObjectEntry.Data.Segment(pointer), _) =>
        readSegment(DataObjectPointer(pointer.toByteArray), first.toInt, length.toInt, entry.size.toInt)
          .map(BufferStream(_))
      case (_, Some((rootObject, info))) =>
        Future.successful(segmentStream(rootObject, info, entry.size, first, first + length - 1))
      case _ =>
        Future.failed(new IllegalStateException("An index entry holds no data"))

  /** The bytes `first` to `last` (inclusive) of the segmented object of `size` bytes whose root object, `rootObject`,
    * was read as `root`: from the tree that was live then, to its end. If a read of it fails and the root object now
    * names the other slot (a rewrite of the data switched to it, and the old tree is being freed), the stream goes on
    * in that tree; otherwise, or if the root object cannot be read, the failure stands
    */
  private[amoebas3] def segmentStream(rootObject: KeyValueObjectPointer, root: RootInfo, size: Long, first: Long,
                                      last: Long): ByteStream =
    def layoutOf(info: RootInfo): SegmentStream.Layout =
      // A tree, and so a read deadline, for each segment: a download lasts as long as its client takes
      def openTree() =
        RootObjects.tree(client, rootObject, Some(client.settledReaderBy(readDeadline.fromNow)), info.live)
      if info.uniform then SegmentStream.Uniform(openTree, info.segmentSize, size)
      else SegmentStream.NonUniform(openTree, size)

    // The slot the stream reads: changed only by `moved`, which the stream never asks twice at once
    @volatile var inUse = root.live
    def moved(): Future[Option[SegmentStream.Layout]] =
      RootObjects.read(client, rootObject, client.settledReaderBy(readDeadline.fromNow)).map: now =>
        Option.when(now.live != inUse):
          inUse = now.live
          layoutOf(now)

    SegmentStream(this, layoutOf(root), first, last, () => moved())

  /** `length` bytes from `offset` of the segment `pointer`, which holds `segmentBytes`: read whole and cut when the
    * range is the whole segment; else a range read, or, where the object's IDA does not support range reads, a whole
    * read cut. A segment of another size is `IllegalStateException`. Read-only. A seam: tests watch the reads
    */
  private[amoebas3] def readSegment(pointer: DataObjectPointer, offset: Int, length: Int,
                                    segmentBytes: Int): Future[ByteBuffer] =
    def whole(): Future[ByteBuffer] =
      client.read(pointer).map: segment =>
        if segment.size != segmentBytes then
          throw new IllegalStateException(s"A segment holds ${segment.size} bytes, its layout $segmentBytes")
        segment.data.slice(offset, length).asReadOnlyBuffer()
    if offset == 0 && length == segmentBytes then
      whole()
    else
      client.readRange(pointer, offset, Some(length))
        .map: state =>
          if state.objectLength.exists(_ != segmentBytes) || state.data.size != length then
            throw new IllegalStateException(s"A range of $length bytes at $offset of a segment of $segmentBytes " +
              s"read ${state.data.size} bytes of ${state.objectLength}")
          state.data.asReadOnlyBuffer()
        .recoverWith:
          case _: RangeReadNotSupported => whole()

  /** The entry's data: inline, or a new segment holding `bytes` */
  private def content(record: BucketRecord, bytes: Array[Byte])(using Transaction)
      : Future[IndexValue.ObjectEntry.Data] =
    if bytes.length <= IndexEntries.InlineLimit then
      Future.successful(IndexValue.ObjectEntry.Data.Inline(ByteString.copyFrom(bytes)))
    else
      newSegment(record, DataBuffer(bytes))

  /** A new segment holding `bytes`, from the data allocator of the bucket `record` describes */
  private[objects] def newSegment(record: BucketRecord, bytes: DataBuffer)(using Transaction)
      : Future[IndexValue.ObjectEntry.Data] =
    for
      allocator <- dataAllocator(record)
      finalSegment <- SameAllocator(allocator).allocatorFor(bytes.size)
      segment <- finalSegment.allocateDataObject(bytes)
    yield
      IndexValue.ObjectEntry.Data.Segment(ByteString.copyFrom(segment.toArray))

  /** The cleanups of the data of `held`, what a write replaces at `key`; none for a damaged entry, whose data leaks */
  private[amoebas3] def dataCleanupOf(key: String, held: Option[ValueState]): List[CleanupEntry] =
    held.flatMap(vs => IndexEntries.parseOrDamaged(key, vs.value.bytes).value.entry).toList
      .flatMap(IndexEntries.dataCleanup)
