package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketVersioning}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, CopyObjectRequest, ObjectInfo}
import io.github.aspen_ddp.aspen.client.{ConflictingRequirements, InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.KeyNotAtRevision
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectRevision}

import java.nio.ByteBuffer
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

private object ObjectCopy:
  /** Where the content of a copy comes from */
  enum Content:
    /** The source's entry, whose data the copy's entry repeats: inline bytes, or those of an object whose place its
      * copy takes
      */
    case InEntry
    /** The source's one segment, read whole */
    case Segment(bytes: ByteBuffer)
    /** The source's root object, which the copy shares, as read */
    case Shared(rootObject: KeyValueObjectPointer, root: RootInfo)

  /** What `request`'s caller was shown of the source. It keeps what it judged last, of the source or of its bucket, and
    * answers the copy by that: whether the source may be read, by its ACL perhaps, and which version it was. But the
    * attempt that committed may be an earlier one, of unknown outcome, and its source another by the last
    */
  final class Judgement(request: CopyObjectRequest):
    // What each attempt judged, by its time, which its entry has
    @volatile private var judged = Map.empty[Long, ObjectInfo]
    // The attempt that judged last, None if `authorizeSource` was asked since
    @volatile private var latest: Option[Long] = None

    /** The request's, of whose calls this must know */
    val authorizeSource: Authorize = access =>
      latest = None
      request.authorizeSource(access)

    /** The verdict of `selectSource` on `source`, which the attempt of the time `at` found */
    def of(at: Long, source: ObjectInfo): Either[S3Error, Unit] =
      judged += at -> source
      latest = Some(at)
      request.selectSource(source)

    /** `made`, the copy, once the source that it was made of is the one judged last. ServiceUnavailable if that is
      * refused now, as its bucket may be another: the copy was made, so AccessDenied would be wrong
      */
    def ofMade(made: ObjectInfo): Future[ObjectInfo] =
      val at = made.lastModified.toEpochMilli
      if latest.contains(at) || judged.get(at).exists(of(at, _).isRight) then
        Future.successful(made)
      else
        Future.failed(S3Error.ServiceUnavailable())

/** CopyObject over `store`'s objects. Only the bytes of an object without a root object are copied, at most one
  * segment; an object with one is copied by one more reference to it, counted in the root object
  */
private[objects] final class ObjectCopy(store: ObjectStore, gateway: Gateway, buckets: BucketRegistry):
  import ObjectCopy.{Content, Judgement}
  import ObjectStore.{ConditionFailed, HeldEntry}
  import VersionStore.StagedWrite

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Makes `request`'s key a copy of its source, its entry marked with `writeId`, by attempts (`attempt`), each of
    * which checks both buckets and has `selectSource` judge the source as it is by then: the version named or the
    * current one, wherever it is (`VersionReads.read`).
    *
    * Retries and unknown outcomes are a PUT's (`ObjectStore.retriedPut`): what refuses an attempt after one of unknown
    * outcome, the source missing or refused included, is answered only if that one is not found to have committed. The
    * tags answered are those that the attempt which committed copied, though the copy be tagged anew by then. The
    * caller of `selectSource` answers by what it was shown last, so the source of the attempt that committed is shown
    * again if a later one judged another (`Judgement`). A tree found gone (HostEntryGone) is answered for the bucket
    * whose tree it is (`BucketRegistry.answeringGone`)
    */
  def run(request: CopyObjectRequest, writeId: UUID): Future[ObjectInfo] =
    val check = new AccessCheck(request.authorize)
    val judgement = new Judgement(request)
    val sourceCheck = new AccessCheck(judgement.authorizeSource)
    store.retriedPut("object.copy", request.bucket, request.key, writeId)(
        attempt(request, writeId, check, sourceCheck, judgement, _, _))
      .recoverWith:
        case ConditionFailed(err) => Future.failed(err)
      .flatMap(judgement.ofMade)

  /** One attempt, whose entry gets the time `now`. It first checks the target's bucket, then the source's, each on a
    * settled read of its record (one read for both, within a bucket), so a caller refused the target learns nothing of
    * the source. It goes on from a settled read of the source's entry, which `selectSource` judges and which is what is
    * copied, so a source missing or refused is answered as such, before anything is said of the target's key. It never
    * goes on to commit once `sourceCheck` was applied again after that: `authorizeSource` may have passed another
    * incarnation of the bucket, leaving the read to the object's ACL, which only `selectSource` shows (`contentOf`
    * fails the attempt). Then the source's segment or root object is read, unless the copy takes its data over
    * (`isReplaced`).
    *
    * One transaction holds the target's bucket live (`BucketRegistry.prepareGuardLive`, which checks a bucket recreated
    * since), stages the target's entry with the request's precondition (`ObjectStore.stageWrite`) and queues the data
    * it replaces to be freed. By the source's data:
    *  - taken over: no count changes, and that data is not queued to be freed (`holdsSource`)
    *  - a root object: the new entry names it, and its count is raised by one under the count key's revision as read
    *    (the pin), while the source's entry is held (`holdsSource`, `guardSource`). The count changes with the entry,
    *    so it is raised once if the copy committed, whatever this process learns of it
    *  - inline: the new entry holds the bytes
    *  - a segment: its bytes go to a new segment of the target bucket's data allocator; NotImplemented if that cannot
    *    hold them
    * The last two own their bytes and do not guard the source: they copy it as it was when read. Their pin is the
    * target key's revision, or, for an absent key, they are replay safe as a PUT is (`ObjectStore.put`)
    */
  private def attempt(request: CopyObjectRequest, writeId: UUID, check: AccessCheck, sourceCheck: AccessCheck,
                      judgement: Judgement, now: Long, staged: (BucketRecord, StagedWrite) => Unit)
      : Future[ObjectInfo] =
    val from = request.source
    val held =
      if from.bucket == request.bucket then
        store.readHeld(from.bucket, from.key, check.and(sourceCheck), from.versionId)
      else
        buckets.get(request.bucket, check)
          .flatMap(_ => store.readHeld(from.bucket, from.key, sourceCheck, from.versionId))
    for
      source <- held
      _ <- judgement.of(now, source.info(from.key)).fold(Future.failed, Future.successful)
      _ <- store.copyRead()
      takesOver = isOntoItself(request) && isReplaced(source, source.record)
      content <- if takesOver then Future.successful(Content.InEntry) else contentOf(request, source, sourceCheck)
      info <- client.transact: tx =>
        given Transaction = tx
        for
          record <- buckets.prepareGuardLive(request.bucket, check)
          data <- dataOf(content, source, record)
          entry = IndexEntries.copyEntry(source.entry, request.owner, request.metadata, request.acl, request.tags,
            writeId, now, data)
          locked = EntryLocks.onWrite(entry, request.lock, record)
          written <- buckets.answeringGone(request.bucket, record):
            store.stageWrite(request.bucket, record, request.key, locked, request.precondition, takesOver)
          isHeld = isOntoItself(request) && holdsSource(source, from.key, record, written, takesOver)
          _ = staged(record, written)
          _ <- content match
            case Content.Shared(rootObject, root) =>
              RootObjects.prepareChangeCount(rootObject, root, 1)
              if isHeld then Future.unit else guardSource(request, source)
            case _ =>
              if written.replaced.isEmpty then
                tx.replaySafe("tombstones: a key is absent only after its replay window closed")
              Future.unit
          _ <- store.prepareCleanups(written.cleanups)
          _ <- store.copyPrepared()
        yield
          written.info
      .recoverWith:
        // The target's insert split the leaf that also holds the source's key, which requires the leaf exactly as the
        // insert read it, and that read had the source's entry otherwise than the guard: one of the two was stale. Only
        // a shared copy guards its source, and only within a bucket are both entries in one tree: any other conflict
        // is a defect, which trying again would repeat for ever
        case _: ConflictingRequirements if content.isInstanceOf[Content.Shared] && from.bucket == request.bucket =>
          Future.failed(KeyNotAtRevision(treeKeyOf(source, from.key), source.revision))
    yield
      info

  private def isOntoItself(request: CopyObjectRequest): Boolean =
    request.source.bucket == request.bucket && request.source.key == request.key

  /** Whether the write `written` of a copy onto its source's own `key` holds `source`, the entry that was read: it
    * requires that entry at its revision, as it replaces, archives or removes it, and no guard is needed. If not, it
    * leaves the source alone in the versions tree.
    *
    * The source's entry is one reference to its data, and it must be there at the commit. Replaced, its data taken
    * over, it leaves that reference to the copy. Archived, it keeps it. Removed (the null version, when Suspended), or
    * replaced and not taken over, its cleanup drops it later. But for the first case the copy has data of its own, or
    * has counted a reference of its own.
    *
    * Aborts, for the attempt to start again, if the write has the source otherwise than it was read: changed, or moved
    * between the trees, where an archived one that became current would be replaced with a change made to it since. So
    * too if data was to be taken over and `record`, the bucket's as the transaction requires it, has the source
    * archived
    */
  private def holdsSource(source: HeldEntry, key: String, record: BucketRecord, written: StagedWrite,
                          takesOver: Boolean)(using tx: Transaction): Boolean =
    // The revision it requires of the source, or that it be absent; None if it leaves it alone
    val required: Option[Option[ObjectRevision]] = source.place match
      case Place.Archive(id) if !written.over.contains(id) =>
        written.removed.collectFirst { case (`id`, revision) => Some(revision) }
      case _ => Some(written.replaced)
    if required.exists(!_.contains(source.revision)) then
      tx.abortAndThrow(KeyNotAtRevision(treeKeyOf(source, key), source.revision))
    if takesOver && !isReplaced(source, record) then
      tx.abortAndThrow(new VersionPlan.StaleRecord)
    required.isDefined

  /** The key of `source`, a version of the object `key`, in the tree it was read from */
  private def treeKeyOf(source: HeldEntry, key: String): Key = source.place match
    case Place.Index => IndexEntries.indexKey(key)
    case Place.Archive(id) => VersionId.treeKey(key, id)

  /** Whether an object written over `source` takes its place, rather than archiving it, in its bucket as `record`
    * describes it. An archived version has no place to take
    */
  private def isReplaced(source: HeldEntry, record: BucketRecord): Boolean =
    source.place == Place.Index &&
      VersionPlan.replaces(BucketVersioning.of(record), IndexValue().withEntry(source.entry))

  /** What the copy takes from `source`, whose data it does not take over. Data found freed means that the source was
    * replaced or deleted since its entry was read, and that the grace period passed: KeyNotAtRevision, so the attempt
    * starts again. If the entry is still the one read, the object is damaged and the read's failure stands. Either way
    * the attempt fails once `sourceCheck` was applied, which `run` relies on
    */
  private def contentOf(request: CopyObjectRequest, source: HeldEntry, sourceCheck: AccessCheck): Future[Content] =
    val read = source.entry.data match
      case IndexValue.ObjectEntry.Data.Inline(_) => Future.successful(Content.InEntry)
      case IndexValue.ObjectEntry.Data.Segment(pointer) =>
        val size = source.entry.size.toInt
        store.readSegment(DataObjectPointer(pointer.toByteArray), 0, size, size).map(Content.Segment(_))
      case IndexValue.ObjectEntry.Data.RootObject(_) =>
        store.rootOf(source.entry).map: root =>
          val (rootObject, info) = root.get
          Content.Shared(rootObject, info)
      case IndexValue.ObjectEntry.Data.Empty =>
        Future.failed(new IllegalStateException("An index entry holds no data"))
    read.recoverWith:
      case err: InvalidObject =>
        val from = request.source
        store.readHeld(from.bucket, from.key, sourceCheck, from.versionId).flatMap: now =>
          if now.revision == source.revision then Future.failed(err)
          else Future.failed(KeyNotAtRevision(treeKeyOf(source, from.key), source.revision))

  /** The data of the copy's entry, in the bucket `record` describes */
  private def dataOf(content: Content, source: HeldEntry, record: BucketRecord)(using Transaction)
      : Future[IndexValue.ObjectEntry.Data] =
    content match
      case Content.InEntry | Content.Shared(_, _) => Future.successful(source.entry.data)
      case Content.Segment(bytes) =>
        store.segmentSize(record).flatMap: size =>
          if bytes.remaining() > size then
            Future.failed(S3Error.NotImplemented("The target bucket's segments are too small for this object"))
          else
            store.newSegment(record, DataBuffer(bytes))

  /** Holds the source's entry at the revision read, in the tree it was read from, until the commit. After the target's
    * entry is staged: both may be in one node of one tree, whose update the guard then joins
    */
  private def guardSource(request: CopyObjectRequest, source: HeldEntry)(using Transaction): Future[Unit] =
    val from = request.source
    buckets.answeringGone(from.bucket, source.record):
      val tree = source.place match
        case Place.Index => buckets.indexTree(from.bucket, source.record, settled = false)
        case Place.Archive(_) => buckets.versionsTree(from.bucket, source.record, settled = false)
      tree.prepareGuardKeys(List(treeKeyOf(source, from.key) -> source.revision), Nil)
