package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketVersioning}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{CopyObjectRequest, ObjectInfo}
import io.github.aspen_ddp.aspen.client.{ConflictingRequirements, InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.KeyNotAtRevision
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer}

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

/** CopyObject over `store`'s objects. Only the bytes of an object without a root object are copied, at most one
  * segment; an object with one is copied by one more reference to it, counted in the root object
  */
private[objects] final class ObjectCopy(store: ObjectStore, gateway: Gateway, buckets: BucketRegistry):
  import ObjectCopy.Content
  import ObjectStore.{ConditionFailed, HeldEntry}
  import VersionStore.StagedWrite

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Makes `request`'s key a copy of its source, its entry marked with `writeId`. Each attempt first checks the
    * target's bucket, then the source's, each on a settled read of its record (one read for both, within a bucket), so
    * a caller refused the target learns nothing of the source. It goes on from a settled read of the source's entry,
    * which `selectSource` judges once and which is what the attempt copies, so a source missing or refused is answered
    * as such, before anything is said of the target's key. An attempt never goes on to commit once `sourceCheck` was
    * applied again after `selectSource`: `authorizeSource` may have passed another incarnation of the bucket, leaving
    * the read to the object's ACL, which only `selectSource` shows (`contentOf` fails the attempt). Then the source's
    * segment or root object is read, and one transaction holds the target's bucket live
    * (`BucketRegistry.prepareGuardLive`, which checks a bucket recreated since), stages the target's entry with the
    * request's precondition (`ObjectStore.stageWrite`) and queues the data it replaces to be freed. By the source's
    * data:
    *  - a root object: the new entry names it, and its count is raised by one under the count key's revision as read
    *    (the pin). The source's entry is guarded at the revision read, shared, so the reference it holds is still
    *    there at the commit, and the root object with it
    *  - inline: the new entry holds the bytes
    *  - a segment: its bytes go to a new segment of the target bucket's data allocator; NotImplemented if that cannot
    *    hold them
    * The last two own their bytes and do not guard the source: they copy it as it was when read. Their pin is the
    * target key's revision, or, for an absent key, they are replay safe as a PUT is (`ObjectStore.put`).
    *
    * Onto itself, the new entry takes over the old one's data whatever it is, if it takes the old one's place
    * (`VersionPlan.replaces`): no count changes, and that data is not queued to be freed. The entry replaced must be
    * the one read, and the bucket's versioning still have it replaced, or the attempt starts again. Where the old entry
    * is archived, it keeps its data, and the copy is one as any other.
    *
    * Retries and unknown outcomes are a PUT's (`ObjectStore.retriedPut`): the tags answered are those that the attempt
    * which committed copied, as `selectSource` judged them, though the copy be tagged anew by then. The count changes
    * with the entry, so it is raised once if the copy committed, whatever this process learns of it. A tree found gone
    * (HostEntryGone) is answered for the bucket whose tree it is (`BucketRegistry.answeringGone`)
    */
  def run(request: CopyObjectRequest, writeId: UUID): Future[ObjectInfo] =
    val check = new AccessCheck(request.authorize)
    val sourceCheck = new AccessCheck(request.authorizeSource)
    store.retriedPut("object.copy", request.bucket, request.key, writeId)(
        attempt(request, writeId, check, sourceCheck, _, _))
      .recoverWith:
        case ConditionFailed(err) => Future.failed(err)

  private def attempt(request: CopyObjectRequest, writeId: UUID, check: AccessCheck, sourceCheck: AccessCheck,
                      now: Long, staged: (BucketRecord, StagedWrite) => Unit)
      : Future[ObjectInfo] =
    val from = request.source
    val ontoItself = from.bucket == request.bucket && from.key == request.key
    val held =
      if from.bucket == request.bucket then
        store.readHeld(from.bucket, from.key, check.and(sourceCheck))
      else
        buckets.get(request.bucket, check).flatMap(_ => store.readHeld(from.bucket, from.key, sourceCheck))
    for
      source <- held
      _ <- request.selectSource(IndexEntries.info(from.key, source.entry)).fold(Future.failed, Future.successful)
      _ <- store.copyRead()
      takesOver = ontoItself && isReplaced(source, source.record)
      content <- if takesOver then Future.successful(Content.InEntry) else contentOf(request, source, sourceCheck)
      info <- client.transact: tx =>
        given Transaction = tx
        for
          record <- buckets.prepareGuardLive(request.bucket, check)
          data <- dataOf(content, source, record)
          entry = IndexEntries.copyEntry(source.entry, request.owner, request.metadata, request.acl, request.tags,
            writeId, now, data)
          written <- buckets.answeringGone(request.bucket, record):
            store.stageWrite(request.bucket, record, request.key, entry, request.precondition)
          _ =
            if ontoItself && !written.replaced.contains(source.revision) then
              tx.abortAndThrow(KeyNotAtRevision(IndexEntries.indexKey(from.key), source.revision))
            if takesOver && !isReplaced(source, record) then
              tx.abortAndThrow(new VersionPlan.StaleRecord)
            staged(record, written)
          _ <- content match
            case Content.Shared(rootObject, root) =>
              RootObjects.prepareChangeCount(rootObject, root, 1)
              // The write itself requires the source's entry, if that is the one it replaces or archives
              if ontoItself then Future.unit else guardSource(request, source)
            case _ =>
              if written.replaced.isEmpty then
                tx.replaySafe("tombstones: a key is absent only after its replay window closed")
              Future.unit
          kept = if takesOver then IndexEntries.dataCleanup(source.entry) else Nil
          _ <- store.prepareCleanups(written.cleanups.filterNot((cleanup, _) => kept.contains(cleanup)))
          _ <- store.copyPrepared()
        yield
          written.info
      .recoverWith:
        // The target's insert split the leaf that also holds the source's key, which requires the leaf exactly as the
        // insert read it, and that read had the source's entry otherwise than the guard: one of the two was stale. Only
        // a shared copy guards its source, and only within a bucket are both entries in one tree: any other conflict
        // is a defect, which trying again would repeat for ever
        case _: ConflictingRequirements if content.isInstanceOf[Content.Shared] && from.bucket == request.bucket =>
          Future.failed(KeyNotAtRevision(IndexEntries.indexKey(from.key), source.revision))
    yield
      info

  /** Whether an object written over `source` takes its place, rather than archiving it, in its bucket as `record`
    * describes it
    */
  private def isReplaced(source: HeldEntry, record: BucketRecord): Boolean =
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
        store.readHeld(request.source.bucket, request.source.key, sourceCheck).flatMap: now =>
          if now.revision == source.revision then Future.failed(err)
          else Future.failed(KeyNotAtRevision(IndexEntries.indexKey(request.source.key), source.revision))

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

  /** Holds the source's entry at the revision read until the commit. After the target's entry is staged: both may be
    * in one node of one tree, whose update the guard then joins
    */
  private def guardSource(request: CopyObjectRequest, source: HeldEntry)(using Transaction): Future[Unit] =
    val from = request.source
    buckets.answeringGone(from.bucket, source.record):
      buckets.indexTree(from.bucket, source.record, settled = false)
        .prepareGuardKeys(List(IndexEntries.indexKey(from.key) -> source.revision), Nil)
