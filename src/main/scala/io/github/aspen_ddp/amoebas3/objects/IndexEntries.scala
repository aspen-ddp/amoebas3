package io.github.aspen_ddp.amoebas3.objects

import com.google.protobuf.{ByteString, InvalidProtocolBufferException}
import io.github.aspen_ddp.amoebas3.codec.{Checksum as PbChecksum, CleanupEntry, IndexValue, Metadata, TreeData}
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.storage.{Checksum, ChecksumType, ObjectInfo, ObjectMetadata}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** The format of the values in a bucket's object index, and its conversions to what S3 reports */
object IndexEntries:
  /** Objects of 0 to this many bytes are stored in their index entry */
  val InlineLimit = 4096

  /** The largest segment a bucket's data objects are cut to, however large its allocator allows */
  val MaxSegmentSize: Int = 8 * 1024 * 1024

  /** How long a tombstone stays before it is purged: longer than the replay window of the transaction that wrote it */
  val TombstonePurgeDelay: FiniteDuration = 60.seconds

  /** A key's place in the index tree: its UTF-8 bytes */
  def indexKey(key: String): Key = Key(key.getBytes(UTF_8))

  def objectEntry(key: String, size: Long, digests: BodyDigests, owner: String, metadata: ObjectMetadata,
                  writeId: UUID, lastModifiedMillis: Long, data: IndexValue.ObjectEntry.Data)
      : IndexValue.ObjectEntry =
    val checksum = digests.checksum.map: (alg, digest) =>
      PbChecksum(alg.name, ByteString.copyFrom(digest), composite = false)
    IndexValue.ObjectEntry(
      size = size,
      md5 = ByteString.copyFrom(digests.md5),
      checksum = checksum,
      metadata = Some(toProto(metadata)),
      lastModifiedMillis = lastModifiedMillis,
      owner = owner,
      writeId = ByteString.copyFrom(uuid2byte(writeId)),
      data = data)

  /** What S3 reports of `entry`, stored under `key` */
  def info(key: String, entry: IndexValue.ObjectEntry): ObjectInfo =
    ObjectInfo(
      key = key,
      size = entry.size,
      etag = entry.md5.toByteArray.map(b => f"${b & 0xFF}%02x").mkString,
      lastModified = Instant.ofEpochMilli(entry.lastModifiedMillis),
      owner = entry.owner,
      metadata = entry.metadata.fold(ObjectMetadata())(fromProto),
      checksum = entry.checksum.map(fromProto))

  def tombstone(deleteId: UUID, millis: Long): IndexValue =
    IndexValue(IndexValue.Value.Tombstone(
      IndexValue.Tombstone(millis, ByteString.copyFrom(uuid2byte(deleteId)))))

  /** The value stored in the index. Anything that does not parse, or sets no case, is `IllegalStateException`: a
    * damaged or newer value is never "absent"
    */
  def parse(bytes: Array[Byte]): IndexValue =
    val value =
      try IndexValue.parseFrom(bytes)
      catch case e: InvalidProtocolBufferException =>
        throw new IllegalStateException("An index value does not parse", e)
    if value.value.isEmpty then
      throw new IllegalStateException("An index value has no case set")
    value

  def writeId(entry: IndexValue.ObjectEntry): UUID = byte2uuid(entry.writeId.toByteArray)

  /** The segment holding the content, if it is not inline */
  def segment(entry: IndexValue.ObjectEntry): Option[DataObjectPointer] =
    entry.data match
      case IndexValue.ObjectEntry.Data.Segment(bytes) => Some(DataObjectPointer(bytes.toByteArray))
      case _ => None

  /** The tree of segments holding the content, if it is segmented */
  def tree(entry: IndexValue.ObjectEntry): Option[TreeData] =
    entry.data match
      case IndexValue.ObjectEntry.Data.Tree(t) => Some(t)
      case _ => None

  /** The cleanup that frees `entry`'s data once nothing refers to it: FreeData for a segment, FreeObject for a tree,
    * none for inline content
    */
  def dataCleanup(entry: IndexValue.ObjectEntry): Option[CleanupEntry] =
    entry.data match
      case IndexValue.ObjectEntry.Data.Segment(bytes) =>
        Some(CleanupEntry(CleanupEntry.Entry.FreeData(CleanupEntry.FreeData(Seq(bytes)))))
      case IndexValue.ObjectEntry.Data.Tree(t) =>
        Some(CleanupEntry(CleanupEntry.Entry.FreeObject(CleanupEntry.FreeObject(t.rootObject))))
      case _ => None

  private def toProto(m: ObjectMetadata): Metadata =
    Metadata(
      contentType = m.contentType,
      contentEncoding = m.contentEncoding,
      contentDisposition = m.contentDisposition,
      contentLanguage = m.contentLanguage,
      cacheControl = m.cacheControl,
      expires = m.expires,
      user = m.user.map((n, v) => Metadata.UserMeta(n, v)))

  private def fromProto(m: Metadata): ObjectMetadata =
    ObjectMetadata(
      contentType = m.contentType,
      contentEncoding = m.contentEncoding,
      contentDisposition = m.contentDisposition,
      contentLanguage = m.contentLanguage,
      cacheControl = m.cacheControl,
      expires = m.expires,
      user = m.user.map(u => u.name -> u.value).toVector)

  private def fromProto(c: PbChecksum): Checksum =
    val alg = ChecksumAlgorithm.values.find(_.name == c.algorithm).getOrElse:
      throw new IllegalStateException(s"An index entry has the unknown checksum algorithm ${c.algorithm}")
    Checksum(alg, alg.encode(c.digest.toByteArray),
      if c.composite then ChecksumType.Composite else ChecksumType.FullObject)
