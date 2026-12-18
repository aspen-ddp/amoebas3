package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec.{CleanupEntry, IndexValue, TreeData}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.storage.{Checksum, ChecksumType, ObjectMetadata}
import com.google.protobuf.ByteString
import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID

class IndexEntriesSuite extends AnyFunSuite:
  private val md5 = Array.tabulate[Byte](16)(i => (i * 17).toByte)
  private val inline = IndexValue.ObjectEntry.Data.Inline(ByteString.copyFromUtf8("hello"))

  test("an entry round-trips to the ObjectInfo it was made from"):
    val crc = Array[Byte](1, 2, 3, 4)
    val digests = BodyDigests(5, md5, Some(ChecksumAlgorithm.CRC32 -> crc))
    val metadata = ObjectMetadata(
      contentType = Some("text/plain"), contentEncoding = Some("gzip"), contentDisposition = Some("inline"),
      contentLanguage = Some("en"), cacheControl = Some("no-cache"), expires = Some("Thu, 01 Dec 2033 16:00:00 GMT"),
      user = Vector("b" -> "2", "a" -> "1"))
    val writeId = UUID.randomUUID()
    val entry = IndexEntries.objectEntry("k", 5, digests, "owner1", metadata, writeId, 1234567L, inline)
    val parsed = IndexEntries.parse(IndexValue(IndexValue.Value.Entry(entry)).toByteArray) match
      case IndexValue(IndexValue.Value.Entry(e), _) => e
      case other => fail(s"not an entry: $other")
    val info = IndexEntries.info("k", parsed)
    assert(info.key == "k")
    assert(info.size == 5)
    assert(info.etag == digests.md5Hex)
    assert(info.owner == "owner1")
    assert(info.metadata == metadata)
    assert(info.lastModified == Instant.ofEpochMilli(1234567L))
    assert(info.checksum == Some(Checksum(ChecksumAlgorithm.CRC32, ChecksumAlgorithm.CRC32.encode(crc),
      ChecksumType.FullObject)))
    assert(IndexEntries.writeId(parsed) == writeId)
    assert(IndexEntries.segment(parsed).isEmpty)

  test("an entry without a checksum has none"):
    val digests = BodyDigests(0, md5, None)
    val entry = IndexEntries.objectEntry("k", 0, digests, "o", ObjectMetadata(), UUID.randomUUID(), 1L,
      IndexValue.ObjectEntry.Data.Inline(ByteString.EMPTY))
    val info = IndexEntries.info("k", entry)
    assert(info.checksum.isEmpty)
    assert(info.metadata == ObjectMetadata())

  test("indexKey is the key's UTF-8 bytes"):
    val key = "pütöbject/𝄞"
    assert(IndexEntries.indexKey(key).bytes.toSeq == key.getBytes(UTF_8).toSeq)

  test("a tombstone parses back with its delete id"):
    val id = UUID.randomUUID()
    IndexEntries.parse(IndexEntries.tombstone(id, 99L).toByteArray) match
      case IndexValue(IndexValue.Value.Tombstone(t), _) =>
        assert(t.deletedMillis == 99L)
        assert(t.deleteId.toByteArray.toSeq == io.github.aspen_ddp.aspen.common.util.uuid2byte(id).toSeq)
      case other => fail(s"not a tombstone: $other")

  test("parse refuses bytes that are not an IndexValue, and an IndexValue with no case"):
    assertThrows[IllegalStateException](IndexEntries.parse(Array[Byte](0xFF.toByte, 0xFF.toByte, 0xFF.toByte)))
    assertThrows[IllegalStateException](IndexEntries.parse(Array.emptyByteArray))

  private val digests = BodyDigests(5, md5, None)
  private def entryWith(data: IndexValue.ObjectEntry.Data) =
    IndexEntries.objectEntry("k", 5, digests, "o", ObjectMetadata(), UUID.randomUUID(), 1L, data)
  private def kvPointer(n: Long) =
    new KeyValueObjectPointer(ObjectId(new UUID(1, n)), PoolId(new UUID(2, 0)), new Array[Byte](40))

  test("dataCleanup: none inline, FreeData for a segment, FreeObject for a tree"):
    assert(IndexEntries.dataCleanup(entryWith(inline)).isEmpty)
    val segment = new DataObjectPointer(ObjectId(new UUID(3, 1)), PoolId(new UUID(2, 0)), new Array[Byte](40))
    val segmentBytes = ByteString.copyFrom(segment.toArray)
    IndexEntries.dataCleanup(entryWith(IndexValue.ObjectEntry.Data.Segment(segmentBytes))) match
      case Some(CleanupEntry(CleanupEntry.Entry.FreeData(fd), _)) => assert(fd.segments == Seq(segmentBytes))
      case other => fail(s"not FreeData: $other")
    val root = ByteString.copyFrom(kvPointer(7).toArray)
    val tree = TreeData(rootObject = root, segmentSize = 1024, uniform = true)
    IndexEntries.dataCleanup(entryWith(IndexValue.ObjectEntry.Data.Tree(tree))) match
      case Some(CleanupEntry(CleanupEntry.Entry.FreeObject(fo), _)) => assert(fo.rootObject == root)
      case other => fail(s"not FreeObject: $other")

  test("an entry with tree data round-trips its root object, segment size and uniform flag"):
    val root = ByteString.copyFrom(kvPointer(9).toArray)
    val entry = entryWith(IndexValue.ObjectEntry.Data.Tree(TreeData(root, 8 * 1024 * 1024, uniform = true)))
    val parsed = IndexEntries.parse(IndexValue(IndexValue.Value.Entry(entry)).toByteArray) match
      case IndexValue(IndexValue.Value.Entry(e), _) => e
      case other => fail(s"not an entry: $other")
    val tree = IndexEntries.tree(parsed).getOrElse(fail("no tree"))
    assert(tree.rootObject == root)
    assert(KeyValueObjectPointer(tree.rootObject.toByteArray) == kvPointer(9))
    assert(tree.segmentSize == 8 * 1024 * 1024)
    assert(tree.uniform)
    assert(IndexEntries.segment(parsed).isEmpty)
    assert(IndexEntries.tree(entryWith(inline)).isEmpty)
