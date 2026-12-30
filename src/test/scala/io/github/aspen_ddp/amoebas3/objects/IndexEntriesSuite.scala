package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.{CleanupEntry, IndexValue, ObjectVersion}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.storage.{CannedAcl, Checksum, ChecksumType, Completion, LegalHold, ObjectAcl,
  ObjectLock, ObjectMetadata, ObjectTags, PartInfo, UploadInfo}
import com.google.protobuf.ByteString
import org.scalatest.funsuite.AnyFunSuite
import scalapb.UnknownFieldSet

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID

class IndexEntriesSuite extends AnyFunSuite:
  private val md5 = Array.tabulate[Byte](16)(i => (i * 17).toByte)
  private val inline = IndexValue.ObjectEntry.Data.Inline(ByteString.copyFromUtf8("hello"))

  /** Two tags, one without a value */
  private val Tags = ObjectTags.of(Seq("b" -> "", "a" -> "één")).toOption.get

  test("an entry round-trips to the ObjectInfo it was made from"):
    val crc = Array[Byte](1, 2, 3, 4)
    val digests = BodyDigests(5, md5, Some(ChecksumAlgorithm.CRC32 -> crc))
    val metadata = ObjectMetadata(
      contentType = Some("text/plain"), contentEncoding = Some("gzip"), contentDisposition = Some("inline"),
      contentLanguage = Some("en"), cacheControl = Some("no-cache"), expires = Some("Thu, 01 Dec 2033 16:00:00 GMT"),
      user = Vector("b" -> "2", "a" -> "1"))
    val writeId = UUID.randomUUID()
    val entry = IndexEntries.objectEntry("k", 5, digests, Owner, metadata, ObjectAcl(), Tags, writeId, 1234567L,
      inline)
    val parsed = IndexEntries.parse(IndexValue(IndexValue.Value.Entry(entry)).toByteArray) match
      case IndexValue(IndexValue.Value.Entry(e), _) => e
      case other => fail(s"not an entry: $other")
    val info = IndexEntries.info("k", parsed)
    assert(info.key == "k")
    assert(info.size == 5)
    assert(info.etag == digests.md5Hex)
    assert(info.owner == Owner)
    assert(info.metadata == metadata)
    assert(info.tags == Tags)
    assert(info.lastModified == Instant.ofEpochMilli(1234567L))
    assert(info.checksum == Some(Checksum(ChecksumAlgorithm.CRC32, ChecksumAlgorithm.CRC32.encode(crc),
      ChecksumType.FullObject)))
    assert(IndexEntries.writeId(parsed) == writeId)
    assert(IndexEntries.segment(parsed).isEmpty)

  test("an entry without a checksum has none"):
    val digests = BodyDigests(0, md5, None)
    val entry = IndexEntries.objectEntry("k", 0, digests, Owner, ObjectMetadata(), ObjectAcl(), ObjectTags.Empty,
      UUID.randomUUID(), 1L, IndexValue.ObjectEntry.Data.Inline(ByteString.EMPTY))
    val info = IndexEntries.info("k", entry)
    assert(info.checksum.isEmpty)
    assert(info.tags == ObjectTags.Empty)
    assert(info.metadata == ObjectMetadata())

  test("a malformed owner is shown as 64 zeros, and a damaged entry's too"):
    val entry = entryWith(inline)
    for size <- Seq(0, 31, 33) do
      val damaged = entry.withOwner(ByteString.copyFrom(Array.fill[Byte](size)(1)))
      assert(IndexEntries.info("k", damaged).owner.toString == "0" * 64)
      // It is no reason to take the object for an empty one
      val value = IndexValue().withEntry(damaged)
      assert(IndexEntries.parseOrDamaged("k", value.toByteArray) == value)
    val lost = IndexEntries.parseOrDamaged("k", Array.emptyByteArray).getEntry
    assert(IndexEntries.info("k", lost).owner == AccountIds.Unknown)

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

  test("an unreadable version is damaged, and says which version it is and what its bytes were"):
    val version = ObjectVersion(5, 6, nullVersion = ByteString.copyFrom(new Array[Byte](16)), lastPromotion = 7)
    val bytes = ByteString.copyFrom(Array[Byte](-1, -1))
    for kept <- List(bytes, ByteString.EMPTY) do
      val stored = IndexEntries.unreadable(version, kept).toByteArray
      assertThrows[IllegalStateException](IndexEntries.parse(stored))
      assertThrows[IllegalStateException](IndexEntries.parseSound("k", stored))
      val value = IndexEntries.parseOrDamaged("k", stored)
      assert(IndexEntries.isDamaged(value))
      assert(Versions.messageOf(value).contains(version))
      assert(IndexEntries.unreadableIn(stored).contains((version, kept)))

  test("an unreadable version that is damaged itself does not say which version it is"):
    val version = ObjectVersion(5, 6)
    val stored = IndexEntries.unreadable(version, ByteString.copyFrom(Array[Byte](-1, -1)))
    val more = Array[Byte](0xF0.toByte, 1, 1) // the number 1 in the field 30, unknown to every message here
    val entry = stored.getEntry
    val short = ByteString.copyFrom(Array[Byte](1))
    def withUnknown(message: ByteString): Array[Byte] =
      message.concat(ByteString.copyFrom(more)).toByteArray
    val damaged = List(
      IndexValue().withEntry(entry.clearVersion).toByteArray,
      IndexValue().withEntry(entry.withSize(1)).toByteArray,
      IndexValue().withEntry(entry.withWriteId(short)).toByteArray,
      IndexValue().withEntry(entry.withVersion(version.withNullVersion(short))).toByteArray,
      withUnknown(stored.toByteString),
      IndexValue().withEntry(IndexValue.ObjectEntry.parseFrom(withUnknown(entry.toByteString))).toByteArray,
      IndexValue().withEntry(entry.withVersion(ObjectVersion.parseFrom(withUnknown(version.toByteString)))).toByteArray)
    for bytes <- damaged do
      assertThrows[IllegalStateException](IndexEntries.parse(bytes))
      val value = IndexEntries.parseOrDamaged("k", bytes)
      assert(IndexEntries.isDamaged(value) && Versions.messageOf(value).isEmpty)

  test("an object is no unreadable version, though it has that field set"):
    for version <- List(None, Some(ObjectVersion(5, 6))) do
      val entry = entryWith(inline).copy(version = version, unreadable = Some(ByteString.copyFrom(Array[Byte](1))))
      val value = IndexValue().withEntry(entry)
      assert(IndexEntries.parseSound("k", value.toByteArray) == value)
      assert(IndexEntries.unreadableIn(value.toByteArray).isEmpty)

  private val digests = BodyDigests(5, md5, None)
  private def entryWith(data: IndexValue.ObjectEntry.Data) =
    IndexEntries.objectEntry("k", 5, digests, Owner, ObjectMetadata(), ObjectAcl(), ObjectTags.Empty,
      UUID.randomUUID(), 1L, data)
  private def kvPointer(n: Long) =
    new KeyValueObjectPointer(ObjectId(new UUID(1, n)), PoolId(new UUID(2, 0)), new Array[Byte](40))

  test("dataCleanup: none inline, FreeData for a segment, FreeObject for a tree"):
    assert(IndexEntries.dataCleanup(entryWith(inline)).isEmpty)
    val segment = new DataObjectPointer(ObjectId(new UUID(3, 1)), PoolId(new UUID(2, 0)), new Array[Byte](40))
    val segmentBytes = ByteString.copyFrom(segment.toArray)
    IndexEntries.dataCleanup(entryWith(IndexValue.ObjectEntry.Data.Segment(segmentBytes))) match
      case List(CleanupEntry(CleanupEntry.Entry.FreeData(fd), _)) => assert(fd.segments == Seq(segmentBytes))
      case other => fail(s"not FreeData: $other")
    val root = ByteString.copyFrom(kvPointer(7).toArray)
    IndexEntries.dataCleanup(entryWith(IndexValue.ObjectEntry.Data.RootObject(root))) match
      case List(CleanupEntry(CleanupEntry.Entry.FreeObject(fo), _)) => assert(fo.rootObject == root)
      case other => fail(s"not FreeObject: $other")

  test("an entry of a segmented object round-trips its root object"):
    val root = ByteString.copyFrom(kvPointer(9).toArray)
    val entry = entryWith(IndexValue.ObjectEntry.Data.RootObject(root))
    val parsed = IndexEntries.parse(IndexValue(IndexValue.Value.Entry(entry)).toByteArray) match
      case IndexValue(IndexValue.Value.Entry(e), _) => e
      case other => fail(s"not an entry: $other")
    assert(IndexEntries.rootObject(parsed).contains(kvPointer(9)))
    assert(IndexEntries.segment(parsed).isEmpty)
    assert(IndexEntries.rootObject(entryWith(inline)).isEmpty)

  private val partChecksum = Checksum(ChecksumAlgorithm.CRC32,
    ChecksumAlgorithm.CRC32.encode(Array[Byte](5, 6, 7, 8)), ChecksumType.FullObject)
  private val objectChecksum = Checksum(ChecksumAlgorithm.CRC32,
    ChecksumAlgorithm.CRC32.encode(Array[Byte](1, 2, 3, 4)), ChecksumType.Composite)

  /** The entry, stored and parsed back, of a completion of `parts` parts of 5 MiB, each with `partChecksum` */
  private def multipart(parts: Int, data: IndexValue.ObjectEntry.Data): IndexValue.ObjectEntry =
    val infos = Vector.tabulate(parts)(i =>
      PartInfo(i + 1, "00112233445566778899aabbccddeeff", 5L << 20, Instant.EPOCH, Some(partChecksum)))
    val etag = s"0123456789abcdef0123456789abcdef-$parts"
    val completion = Completion(infos, parts * (5L << 20), etag, Some(objectChecksum))
    val upload = UploadInfo("k", "id", Instant.EPOCH, Stranger, ObjectMetadata(contentType = Some("a/b")))
    val entry = IndexEntries.multipartEntry("k", completion, upload, UUID.randomUUID(), 77L, data)
    IndexEntries.parse(IndexValue(IndexValue.Value.Entry(entry)).toByteArray).getEntry

  private val rootData = IndexValue.ObjectEntry.Data.RootObject(ByteString.copyFrom(kvPointer(11).toArray))
  private val segmentData = IndexValue.ObjectEntry.Data.Segment(ByteString.copyFromUtf8("seg"))

  test("a multipart entry's info has the -N etag, partsCount and a composite checksum"):
    val info = IndexEntries.info("k", multipart(2, rootData))
    assert(info.etag == "0123456789abcdef0123456789abcdef-2")
    assert(info.partsCount.contains(2))
    assert(info.size == 10L << 20)
    assert(info.owner == Stranger)
    assert(info.lastModified == Instant.ofEpochMilli(77L))
    assert(info.metadata.contentType.contains("a/b"))
    assert(info.checksum.contains(objectChecksum))
    assert(IndexEntries.info("k", entryWith(inline)).partsCount.isEmpty)

  test("a multipart entry without a root object holds its part's checksum; one with a root object does not"):
    assert(IndexEntries.partChecksum(multipart(1, segmentData)).contains(partChecksum))
    assert(IndexEntries.partChecksum(multipart(1, inline)).contains(partChecksum))
    assert(IndexEntries.partChecksum(multipart(1, rootData)).isEmpty)
    assert(IndexEntries.partChecksum(multipart(2, rootData)).isEmpty)
    assert(IndexEntries.partChecksum(entryWith(inline)).isEmpty)

  test("dataCleanup of a multipart entry is its data's alone"):
    assert(IndexEntries.dataCleanup(multipart(1, inline)).isEmpty)
    IndexEntries.dataCleanup(multipart(1, segmentData)).map(_.entry) match
      case List(CleanupEntry.Entry.FreeData(fd)) => assert(fd.segments == Seq(segmentData.value))
      case other => fail(s"not one FreeData: $other")
    IndexEntries.dataCleanup(multipart(2, rootData)).map(_.entry) match
      case List(CleanupEntry.Entry.FreeObject(fo)) => assert(fo.rootObject == rootData.value)
      case other => fail(s"not one FreeObject: $other")

  private val acls = for canned <- CannedAcl.values.toList; full <- List(false, true) yield ObjectAcl(canned, full)

  private def reread(entry: IndexValue.ObjectEntry): IndexValue.ObjectEntry =
    IndexEntries.parse(IndexValue().withEntry(entry).toByteArray).getEntry

  test("each kind of entry keeps the ACL it is made with, and a copy never its source's"):
    val source = entryWith(inline)
    val completion = Completion(Vector.empty, 0, s"${"00" * 16}-1", None)
    for acl <- acls do
      val put = IndexEntries.objectEntry("k", 5, digests, Owner, ObjectMetadata(), acl, ObjectTags.Empty,
        UUID.randomUUID(), 1L, inline)
      assert(IndexEntries.info("k", reread(put)).acl == acl)
      val upload = UploadInfo("k", "id", Instant.EPOCH, Owner, acl = acl)
      val completed = IndexEntries.multipartEntry("k", completion, upload, UUID.randomUUID(), 1L, inline)
      assert(IndexEntries.info("k", reread(completed)).acl == acl)
      for asked <- acls do
        val copy = IndexEntries.copyEntry(put, Stranger, None, asked, None, UUID.randomUUID(), 2L, inline)
        assert(IndexEntries.info("k", reread(copy)).acl == asked)
    assert(IndexEntries.info("k", source).acl == ObjectAcl())

  test("a copy never keeps its source's version"):
    val version = codec.ObjectVersion(ordinal = 5, random = 6, isNull = true,
      nullVersion = ByteString.copyFrom(new Array[Byte](16)), lastPromotion = 7, noncurrentMillis = 8)
    val copy = IndexEntries.copyEntry(entryWith(inline).withVersion(version), Stranger, None, ObjectAcl(), None,
      UUID.randomUUID(), 2L, inline)
    assert(reread(copy).version.isEmpty)

  test("a copy has nothing of its source's lock, fields that are not known included"):
    val unknown = UnknownFieldSet(Map(100 -> UnknownFieldSet.Field(varint = Seq(1L))))
    def entryOf(unknown: UnknownFieldSet) =
      val checksum = codec.Checksum("CRC32", ByteString.copyFrom(new Array[Byte](4)), unknownFields = unknown)
      entryWith(inline).copy(checksum = Some(checksum), partChecksum = Some(checksum),
        metadata = Some(codec.Metadata(contentType = Some("x/y"),
          user = Seq(codec.Metadata.UserMeta("a", "b", unknownFields = unknown)), unknownFields = unknown)),
        tags = Seq(codec.Tag("c", "d", unknownFields = unknown)), unknownFields = unknown)
    val source = EntryLocks.atFullLength(entryOf(unknown))
    val writeId = UUID.randomUUID()
    def copyOf(entry: IndexValue.ObjectEntry) =
      IndexEntries.copyEntry(entry, Owner, None, ObjectAcl(), None, writeId, 2L, inline)
    val copy = copyOf(source)
    assert(copy == copyOf(entryOf(UnknownFieldSet.empty)))
    assert(copy.metadata.flatMap(_.contentType).contains("x/y") && copy.tags.map(_.key) == Seq("c"))
    assert(IndexEntries.info("k", reread(copy)).lock == ObjectLock.None)
    assert(IndexEntries.info("k", source).lock.hold.contains(LegalHold.On))

  test("an ACL that is not known is private, and its entry is not damaged"):
    for number <- List(-1, 3, 1000) do
      val entry = entryWith(inline).copy(acl = codec.CannedAcl.fromValue(number))
      assert(IndexEntries.info("k", reread(entry)).acl == ObjectAcl())
      val value = IndexValue().withEntry(entry)
      assert(IndexEntries.parseOrDamaged("k", value.toByteArray) == value)

  test("a damaged entry is private"):
    assert(IndexEntries.info("k", IndexEntries.parseOrDamaged("k", Array.emptyByteArray).getEntry).acl == ObjectAcl())

  // A round trip does not see two fields swapped in both directions
  test("an entry holds its tags in order, each text in its field"):
    val tagged = IndexEntries.objectEntry("k", 5, digests, Owner, ObjectMetadata(), ObjectAcl(), Tags,
      UUID.randomUUID(), 1L, inline)
    assert(tagged.tags == Seq(codec.Tag(key = "a", value = "één"), codec.Tag(key = "b", value = "")))

  test("a completed object has its upload's tags"):
    val completion = Completion(Vector.empty, 0, s"${"00" * 16}-1", None)
    for tags <- List(Tags, ObjectTags.Empty) do
      val upload = UploadInfo("k", "id", Instant.EPOCH, Owner, tags = tags)
      val completed = IndexEntries.multipartEntry("k", completion, upload, UUID.randomUUID(), 1L, inline)
      assert(IndexEntries.info("k", reread(completed)).tags == tags)

  test("a copy has the tags it is given, else the source's, whatever its metadata"):
    val replacement = ObjectTags.of(Seq("c" -> "3")).toOption.get
    val source = entryWith(inline).copy(tags = IndexEntries.tagsToProto(Tags))
    for
      metadata <- List(None, Some(ObjectMetadata(contentType = Some("a/b"))))
      (asked, expected) <- List(None -> Tags, Some(replacement) -> replacement,
        Some(ObjectTags.Empty) -> ObjectTags.Empty)
    do
      val copy = IndexEntries.copyEntry(source, Stranger, metadata, ObjectAcl(), asked, UUID.randomUUID(), 2L, inline)
      assert(IndexEntries.info("k", reread(copy)).tags == expected)

  test("stored tags that break the rules are read as they are, and their entry is not damaged"):
    val stored = Seq("z" * 200 -> "v" * 300, "aws:x" -> "\u0001", "aws:x" -> "", "" -> "") ++
      (1 to 10).map(i => s"k$i" -> "")
    assert(ObjectTags.of(stored).isLeft)
    val value = IndexValue().withEntry(entryWith(inline).copy(tags = stored.map((k, v) => codec.Tag(k, v))))
    assert(IndexEntries.parseOrDamaged("k", value.toByteArray) == value)
    assert(IndexEntries.info("k", reread(value.getEntry)).tags.entries == stored)
