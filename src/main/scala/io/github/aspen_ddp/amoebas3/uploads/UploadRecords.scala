package io.github.aspen_ddp.amoebas3.uploads

import com.google.protobuf.{ByteString, InvalidProtocolBufferException}
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.bucket.AclRecords
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, ChecksumKind, CleanupEntry, IndexValue, PartRecord,
  UploadRecord}
import io.github.aspen_ddp.amoebas3.objects.{EntryLocks, IndexEntries}
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.storage.{ChecksumType, ObjectAcl, ObjectMetadata, PartInfo, UploadInfo}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import java.time.Instant
import java.util.UUID
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** The formats of the values in a bucket's uploads tree, and the cleanups of what they hold */
object UploadRecords:
  def live(info: UploadInfo): UploadRecord =
    val lock = EntryLocks.set(IndexValue.ObjectEntry(), info.lock)
    UploadRecord(UploadRecord.Value.Live(UploadRecord.Live(
      initiatedMillis = info.initiated.toEpochMilli,
      owner = AccountIds.encode(info.owner),
      metadata = Some(IndexEntries.metadataToProto(info.metadata)),
      checksumAlgorithm = info.checksumAlgorithm.fold("")(_.name),
      checksumType = info.checksumType match
        case None => ChecksumKind.CHECKSUM_KIND_UNSET
        case Some(ChecksumType.FullObject) => ChecksumKind.FULL_OBJECT
        case Some(ChecksumType.Composite) => ChecksumKind.COMPOSITE,
      acl = AclRecords.encode(info.acl.canned),
      bucketOwnerFullControl = info.acl.bucketOwnerFullControl,
      tags = IndexEntries.tagsToProto(info.tags),
      retentionMode = lock.retentionMode,
      retainUntilMillis = lock.retainUntilMillis,
      legalHold = lock.legalHold)))

  /** The tombstone of an upload ended by the Complete or Abort request `endId`. `taken` are the parts (1 to 10000)
    * whose segments the completed object took
    */
  def ended(endId: UUID, millis: Long, completed: Boolean, taken: Set[Int] = Set.empty): UploadRecord =
    UploadRecord(UploadRecord.Value.Ended(UploadRecord.Ended(millis, ByteString.copyFrom(uuid2byte(endId)), completed,
      takenBitmap(taken))))

  /** What S3 reports of the live upload `id` of `key`. An ACL that is not known is private, and a lock that cannot be
    * read as an entry's (`EntryLocks.decode`)
    */
  def info(key: String, id: UUID, live: UploadRecord.Live): UploadInfo =
    UploadInfo(
      key = key,
      uploadId = UploadKeys.render(id),
      initiated = Instant.ofEpochMilli(live.initiatedMillis),
      owner = AccountIds.decode(live.owner, s"the owner of upload ${UploadKeys.render(id)} of $key"),
      metadata = live.metadata.fold(ObjectMetadata())(IndexEntries.metadataFromProto),
      checksumAlgorithm =
        if live.checksumAlgorithm.isEmpty then None
        else
          Some(ChecksumAlgorithm.fromName(live.checksumAlgorithm).getOrElse:
            throw new IllegalStateException(s"An upload has the unknown checksum algorithm ${live.checksumAlgorithm}")),
      checksumType = live.checksumType match
        case ChecksumKind.FULL_OBJECT => Some(ChecksumType.FullObject)
        case ChecksumKind.COMPOSITE => Some(ChecksumType.Composite)
        case _ => None,
      acl = ObjectAcl(AclRecords.decode(live.acl, s"upload ${UploadKeys.render(id)} of $key"),
        live.bucketOwnerFullControl),
      tags = IndexEntries.tagsFromProto(live.tags),
      lock = EntryLocks.decode(live.retentionMode, live.retainUntilMillis, live.legalHold))

  /** Anything that does not parse, or sets no case, is `IllegalStateException`: a damaged or newer value is never
    * "absent"
    */
  def parse(bytes: Array[Byte]): UploadRecord =
    val record =
      try UploadRecord.parseFrom(bytes)
      catch case e: InvalidProtocolBufferException =>
        throw new IllegalStateException("An upload record does not parse", e)
    if record.value.isEmpty then
      throw new IllegalStateException("An upload record has no case set")
    record

  def parsePart(bytes: Array[Byte]): PartRecord =
    try PartRecord.parseFrom(bytes)
    catch case e: InvalidProtocolBufferException =>
      throw new IllegalStateException("A part record does not parse", e)

  /** The part records of the upload `id` in `tree`, in part-number order from `first`, with their revisions, stopping
    * once `enough` holds of the number found (which may then exceed it by what one node held). Fails
    * IllegalStateException for a part record that does not parse
    */
  def walkParts(tree: TieredKeyValueList, id: UUID, first: Int)
               (enough: Int => Boolean): Future[Vector[(Int, PartRecord, ObjectRevision)]] =
    given ExecutionContext = tree.client.clientContext
    walkPartsTried(tree, id, first)(enough).map(_.map((n, part, revision) => (n, part.get, revision)))

  /** `walkParts` for a cleanup, which goes on past a damaged record: one that does not parse is a `Failure` */
  def walkPartsTried(tree: TieredKeyValueList, id: UUID, first: Int)
                    (enough: Int => Boolean): Future[Vector[(Int, Try[PartRecord], ObjectRevision)]] =
    given ExecutionContext = tree.client.clientContext
    val end = UploadKeys.partsEnd(id)
    val found = ArrayBuffer.empty[(Int, Try[PartRecord], ObjectRevision)]
    @volatile var past = false

    def visit(key: Key, vs: ValueState): Future[Unit] =
      if ByteArrayKeyOrdering.compare(key, end) >= 0 then
        past = true
      else
        found += ((UploadKeys.partNumberOf(key), Try(parsePart(vs.value.bytes)), vs.revision))
      Future.unit

    tree.foreachFrom(UploadKeys.partKey(id, first), (_, key, vs) => visit(key, vs),
      () => past || enough(found.size))
    .map(_ => found.toVector)

  /** The completed uploads among the upload records in `tree`, from the first after `after` (from the first of all
    * without it), stopping once `limit` upload records were seen (or a few more: the rest of a node). Of each, its id
    * and the parts whose segments its object took. With them, the last key seen, to go on after, unless every record
    * was seen. An upload record that does not parse is logged and counts as completed, its object having taken every
    * part: it may have, and a segment kept for nothing is only leaked, where one freed may be a live object's
    */
  def completedUploads(tree: TieredKeyValueList, after: Option[Key], limit: Int)
      : Future[(Vector[(UUID, Set[Int])], Option[Key])] =
    given ExecutionContext = tree.client.clientContext
    val found = ArrayBuffer.empty[(UUID, Set[Int])]
    @volatile var seen = 0
    @volatile var last = after
    @volatile var past = false

    def visit(key: Key, vs: ValueState): Future[Unit] =
      if ByteArrayKeyOrdering.compare(key, UploadKeys.UploadsEnd) >= 0 then
        past = true
      else if !after.contains(key) then
        seen += 1
        last = Some(key)
        Try(parse(vs.value.bytes).value.ended.filter(_.completed)
          .map(e => (UploadKeys.uploadKeyParts(key)._2, takenParts(e.taken)))) match
          case Success(completed) => found ++= completed
          case Failure(err) =>
            val (objectKey, id) = UploadKeys.uploadKeyParts(key)
            scribe.error(s"The record of upload $id of $objectKey, in a bucket being deleted, is damaged: its parts' " +
              "segments are left, and leaked if no object took them", err)
            found += ((id, (1 to Uploads.MaxPartNumber).toSet))
      Future.unit

    tree.foreachFrom(after.getOrElse(Key(UploadKeys.keyPrefix(Array.emptyByteArray))), (_, key, vs) => visit(key, vs),
      () => past || seen >= limit)
    .map: _ =>
      (found.toVector, if past || seen < limit then None else last)

  def partInfo(number: Int, p: PartRecord): PartInfo =
    PartInfo(
      partNumber = number,
      etag = p.md5.toByteArray.map(b => f"${b & 0xFF}%02x").mkString,
      size = p.size,
      lastModified = Instant.ofEpochMilli(p.lastModifiedMillis),
      checksum = p.checksum.map(IndexEntries.checksumFromProto))

  /** The cleanup that deletes the part records of the ended upload `id` of bucket `bucket` and frees what they hold,
    * except the segments of the parts in `taken` (1 to 10000), which the completed object took. It then queues the
    * purge of the upload's tombstone, at `uploadKey` and written by the request `endId`
    */
  def remainder(bucket: String, record: BucketRecord, id: UUID, taken: Set[Int], uploadKey: Key,
                endId: UUID): CleanupEntry =
    CleanupEntry(CleanupEntry.Entry.FreeUploadRemainder(CleanupEntry.FreeUploadRemainder(
      bucket = bucket,
      creationId = record.creationId,
      uploadId = ByteString.copyFrom(uuid2byte(id)),
      taken = takenBitmap(taken),
      uploadKey = ByteString.copyFrom(uploadKey.bytes),
      endId = ByteString.copyFrom(uuid2byte(endId)))))

  private def takenBitmap(taken: Set[Int]): ByteString =
    val bitmap = new Array[Byte]((taken.maxOption.getOrElse(0) + 7) / 8)
    taken.foreach: n =>
      bitmap((n - 1) / 8) = (bitmap((n - 1) / 8) | (1 << ((n - 1) % 8))).toByte
    ByteString.copyFrom(bitmap)

  /** The parts `remainder` or `ended` recorded in `bitmap`. A bit set past part 10000 is `IllegalStateException`: a
    * damaged or newer value
    */
  def takenParts(bitmap: ByteString): Set[Int] =
    val parts = (0 until bitmap.size * 8).filter(i => (bitmap.byteAt(i / 8) & (1 << (i % 8))) != 0).map(_ + 1).toSet
    parts.find(_ > Uploads.MaxPartNumber).foreach: n =>
      throw new IllegalStateException(s"An upload's taken parts name part $n, past ${Uploads.MaxPartNumber}")
    parts

  /** The cleanup that removes the tombstone at `key` (written by the request `endId`) from the uploads tree of
    * bucket `bucket`, once its replay window has closed
    */
  def purge(bucket: String, record: BucketRecord, key: Key, endId: UUID): CleanupEntry =
    CleanupEntry(CleanupEntry.Entry.PurgeTombstone(CleanupEntry.PurgeTombstone(
      bucket = bucket,
      creationId = record.creationId,
      keys = Seq(ByteString.copyFrom(key.bytes)),
      deleteId = ByteString.copyFrom(uuid2byte(endId)),
      uploads = true)))
