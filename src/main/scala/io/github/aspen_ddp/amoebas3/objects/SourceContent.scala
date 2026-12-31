package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.BucketVersioning
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.{InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.KeyNotAtRevision
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer}

import java.nio.ByteBuffer
import scala.concurrent.{ExecutionContext, Future}

/** Where the content of a copy comes from */
private[amoebas3] enum SourceContent:
  /** The source's entry, whose data the copy's entry repeats: inline bytes, or those of an object whose place its copy
    * takes
    */
  case InEntry
  /** The source's one segment, read whole */
  case Segment(bytes: ByteBuffer)
  /** The source's root object, which the copy shares, as read */
  case Shared(rootObject: KeyValueObjectPointer, root: RootInfo)

private[amoebas3] object SourceContent:
  import ObjectStore.HeldEntry

  /** What a copy takes from `source`, at `treeKey` of its tree, whose data it does not take over. Data found freed
    * means that the source was replaced or deleted since its entry was read, and that the grace period passed:
    * KeyNotAtRevision, so the caller starts again. If the entry is still the one read, by `again`, the object is
    * damaged and the read's failure stands. `rootOf` is `ObjectStore.rootOf`, for a caller that makes several copies
    */
  def read(store: ObjectStore, source: HeldEntry, treeKey: Key, again: () => Future[HeldEntry],
           rootOf: IndexValue.ObjectEntry => Future[Option[(KeyValueObjectPointer, RootInfo)]])
          (using ExecutionContext): Future[SourceContent] =
    val read = source.entry.data match
      case IndexValue.ObjectEntry.Data.Inline(_) => Future.successful(InEntry)
      case IndexValue.ObjectEntry.Data.Segment(pointer) =>
        val size = source.entry.size.toInt
        store.readSegment(DataObjectPointer(pointer.toByteArray), 0, size, size).map(Segment(_))
      case IndexValue.ObjectEntry.Data.RootObject(_) =>
        rootOf(source.entry).map: root =>
          val (rootObject, info) = root.get
          Shared(rootObject, info)
      case IndexValue.ObjectEntry.Data.Empty =>
        Future.failed(new IllegalStateException("An index entry holds no data"))
    read.recoverWith:
      case err: InvalidObject =>
        again().flatMap: now =>
          if now.revision == source.revision then Future.failed(err)
          else Future.failed(KeyNotAtRevision(treeKey, source.revision))

  /** The data of the copy's entry, in the bucket `record` describes: a segment's bytes go to a new one of that bucket's
    * data allocator, NotImplemented if that cannot hold them
    */
  def data(store: ObjectStore, content: SourceContent, source: HeldEntry, record: BucketRecord)
          (using Transaction, ExecutionContext): Future[IndexValue.ObjectEntry.Data] =
    content match
      case InEntry | Shared(_, _) => Future.successful(source.entry.data)
      case Segment(bytes) =>
        store.segmentSize(record).flatMap: size =>
          if bytes.remaining() > size then
            Future.failed(S3Error.NotImplemented("The target bucket's segments are too small for this object"))
          else
            store.newSegment(record, DataBuffer(bytes))

  /** The key of `source`, a version of the object `key`, in the tree it was read from */
  def treeKeyOf(source: HeldEntry, key: String): Key = source.place match
    case Place.Index => IndexEntries.indexKey(key)
    case Place.Archive(id) => VersionId.treeKey(key, id)

  /** Whether an object written over `source` takes its place, rather than archiving it, in its bucket as `record`
    * describes it. An archived version has no place to take
    */
  def isReplaced(source: HeldEntry, record: BucketRecord): Boolean =
    source.place == Place.Index &&
      VersionPlan.replaces(BucketVersioning.of(record), IndexValue().withEntry(source.entry))
