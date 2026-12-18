package io.github.aspen_ddp.amoebas3.uploads

import com.google.protobuf.{ByteString, InvalidProtocolBufferException}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, ChecksumKind, CleanupEntry, PartRecord, UploadRecord}
import io.github.aspen_ddp.amoebas3.objects.IndexEntries
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.storage.{ChecksumType, ObjectMetadata, PartInfo, UploadInfo}
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import java.time.Instant
import java.util.UUID

/** The formats of the values in a bucket's uploads tree, and the cleanups of what they hold */
object UploadRecords:
  def live(info: UploadInfo): UploadRecord =
    UploadRecord(UploadRecord.Value.Live(UploadRecord.Live(
      initiatedMillis = info.initiated.toEpochMilli,
      owner = info.owner,
      metadata = Some(IndexEntries.metadataToProto(info.metadata)),
      checksumAlgorithm = info.checksumAlgorithm.fold("")(_.name),
      checksumType = info.checksumType match
        case None => ChecksumKind.CHECKSUM_KIND_UNSET
        case Some(ChecksumType.FullObject) => ChecksumKind.FULL_OBJECT
        case Some(ChecksumType.Composite) => ChecksumKind.COMPOSITE)))

  /** The tombstone of an upload ended by the Complete or Abort request `endId` */
  def ended(endId: UUID, millis: Long, completed: Boolean): UploadRecord =
    UploadRecord(UploadRecord.Value.Ended(UploadRecord.Ended(millis, ByteString.copyFrom(uuid2byte(endId)), completed)))

  /** What S3 reports of the live upload `id` of `key` */
  def info(key: String, id: UUID, live: UploadRecord.Live): UploadInfo =
    UploadInfo(
      key = key,
      uploadId = UploadKeys.render(id),
      initiated = Instant.ofEpochMilli(live.initiatedMillis),
      owner = live.owner,
      metadata = live.metadata.fold(ObjectMetadata())(IndexEntries.metadataFromProto),
      checksumAlgorithm =
        if live.checksumAlgorithm.isEmpty then None
        else
          Some(ChecksumAlgorithm.fromName(live.checksumAlgorithm).getOrElse:
            throw new IllegalStateException(s"An upload has the unknown checksum algorithm ${live.checksumAlgorithm}")),
      checksumType = live.checksumType match
        case ChecksumKind.FULL_OBJECT => Some(ChecksumType.FullObject)
        case ChecksumKind.COMPOSITE => Some(ChecksumType.Composite)
        case _ => None)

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

  def partInfo(number: Int, p: PartRecord): PartInfo =
    PartInfo(
      partNumber = number,
      etag = p.md5.toByteArray.map(b => f"${b & 0xFF}%02x").mkString,
      size = p.size,
      lastModified = Instant.ofEpochMilli(p.lastModifiedMillis),
      checksum = p.checksum.map(IndexEntries.checksumFromProto))

  /** The cleanup that deletes the part records of the ended upload `id` of bucket `bucket` and frees what they hold,
    * except the segments of the parts in `taken` (1 to 10000), which the completed object took
    */
  def remainder(bucket: String, record: BucketRecord, id: UUID, taken: Set[Int]): CleanupEntry =
    val bitmap = new Array[Byte]((taken.maxOption.getOrElse(0) + 7) / 8)
    taken.foreach: n =>
      bitmap((n - 1) / 8) = (bitmap((n - 1) / 8) | (1 << ((n - 1) % 8))).toByte
    CleanupEntry(CleanupEntry.Entry.FreeUploadRemainder(CleanupEntry.FreeUploadRemainder(
      bucket, record.creationId, ByteString.copyFrom(uuid2byte(id)), ByteString.copyFrom(bitmap))))

  /** The parts `remainder` recorded in `bitmap`. A bit set past part 10000 is `IllegalStateException`: a damaged or
    * newer entry
    */
  def takenParts(bitmap: ByteString): Set[Int] =
    val parts = (0 until bitmap.size * 8).filter(i => (bitmap.byteAt(i / 8) & (1 << (i % 8))) != 0).map(_ + 1).toSet
    parts.find(_ > Uploads.MaxPartNumber).foreach: n =>
      throw new IllegalStateException(s"A remainder's taken parts name part $n, past ${Uploads.MaxPartNumber}")
    parts

  /** The cleanup that removes the tombstone at `key` (written by the request `endId`) from the uploads tree of
    * bucket `bucket`, once its replay window has closed
    */
  def purge(bucket: String, record: BucketRecord, key: Key, endId: UUID): CleanupEntry =
    CleanupEntry(CleanupEntry.Entry.PurgeTombstone(CleanupEntry.PurgeTombstone(
      bucket = bucket,
      creationId = record.creationId,
      key = ByteString.copyFrom(key.bytes),
      deleteId = ByteString.copyFrom(uuid2byte(endId)),
      uploads = true)))
