package io.github.aspen_ddp.amoebas3.uploads

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, PartRecord, UploadRecord}
import io.github.aspen_ddp.amoebas3.objects.{EntryLocks, PartTables}
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.storage.{CannedAcl, Checksum, ChecksumType, LegalHold, ObjectAcl, ObjectLock,
  ObjectMetadata, ObjectRetention, ObjectTags, PartInfo, RetentionMode, UploadInfo}
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.util.byte2uuid
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import java.util.UUID

class UploadRecordsSuite extends AnyFunSuite:
  private val record = BucketRecord(creationId = ByteString.copyFrom(new Array[Byte](16)))

  private val uploadKey = UploadKeys.uploadKey("k", UploadKeys.newUploadId())
  private val endId = UUID.randomUUID()

  private def remainderOf(taken: Set[Int]) =
    UploadRecords.remainder("b", record, UUID.randomUUID(), taken, uploadKey, endId).entry match
      case CleanupEntry.Entry.FreeUploadRemainder(r) => r
      case other => fail(s"not a remainder: $other")

  test("a remainder's taken bitmap round-trips parts 1 and 10000"):
    val r = remainderOf(Set(1, 10000))
    assert(r.taken.size == 1250)
    assert(UploadRecords.takenParts(r.taken) == Set(1, 10000))
    assert(r.bucket == "b" && r.creationId == record.creationId)
    assert(Key(r.uploadKey.toByteArray) == uploadKey && byte2uuid(r.endId.toByteArray) == endId)
    assert(remainderOf(Set.empty).taken.isEmpty)
    assert(UploadRecords.takenParts(remainderOf(Set(2, 8, 9)).taken) == Set(2, 8, 9))

  test("a bit past 10000 is unparsable"):
    val bitmap = new Array[Byte](1251)
    bitmap(1250) = 1
    assertThrows[IllegalStateException](UploadRecords.takenParts(ByteString.copyFrom(bitmap)))
    // Bytes past part 10000 with no bit set are harmless
    assert(UploadRecords.takenParts(ByteString.copyFrom(new Array[Byte](1300))) == Set.empty)

  test("part tables round-trip"):
    val crc = Checksum(ChecksumAlgorithm.CRC32, ChecksumAlgorithm.CRC32.encode(Array[Byte](9, 8, 7, 6)))
    val parts = Vector(
      PartInfo(1, "00" * 16, 5L << 20, Instant.EPOCH, Some(crc)),
      PartInfo(2, "11" * 16, 17, Instant.EPOCH))
    assert(PartTables.decode(PartTables.encode(parts)) == Vector((5L << 20, Some(crc)), (17L, None)))
    assert(PartTables.decode(PartTables.encode(Vector.empty)).isEmpty)

  test("a live upload record round-trips to its UploadInfo"):
    val id = UploadKeys.newUploadId()
    val info = UploadInfo("k/1", UploadKeys.render(id), Instant.ofEpochMilli(1234L), Owner,
      ObjectMetadata(contentType = Some("x/y"), user = Vector("a" -> "1")), Some(ChecksumAlgorithm.SHA256),
      Some(ChecksumType.Composite))
    val parsed = UploadRecords.parse(UploadRecords.live(info).toByteArray)
    assert(UploadRecords.info("k/1", id, parsed.getLive) == info)
    val plain = info.copy(checksumAlgorithm = None, checksumType = None)
    assert(UploadRecords.info("k/1", id, UploadRecords.live(plain).getLive) == plain)

  test("a live upload record's malformed owner reads as unknown"):
    val id = UploadKeys.newUploadId()
    val live = UploadRecords.live(UploadInfo("k", UploadKeys.render(id), Instant.EPOCH, Owner)).getLive
    for size <- Seq(0, 31, 33) do
      val info = UploadRecords.info("k", id, live.withOwner(ByteString.copyFrom(Array.fill[Byte](size)(1))))
      assert(info.owner == AccountIds.Unknown)

  test("a live upload record keeps the lock it asked for, and one that cannot be read counts as locked"):
    val id = UploadKeys.newUploadId()
    val date = Instant.parse("2020-01-02T03:04:05.678Z")
    val retentions = None :: RetentionMode.values.toList.map(mode => Some(ObjectRetention(mode, date)))
    for retention <- retentions; hold <- None :: LegalHold.values.toList.map(Some(_)) do
      val info = UploadInfo("k", UploadKeys.render(id), Instant.EPOCH, Owner, lock = ObjectLock(retention, hold))
      assert(UploadRecords.info("k", id, UploadRecords.parse(UploadRecords.live(info).toByteArray).getLive) == info)
    // A date without a mode, and a hold that is not known
    val live = UploadRecords.live(UploadInfo("k", UploadKeys.render(id), Instant.EPOCH, Owner)).getLive
      .copy(retainUntilMillis = 5, legalHold = codec.LegalHold.fromValue(9))
    assert(UploadRecords.info("k", id, live).lock == ObjectLock(
      Some(ObjectRetention(RetentionMode.Compliance, EntryLocks.NoEnd)), Some(LegalHold.On)))

  test("a live upload record keeps its ACL, and one that is not known is private"):
    val id = UploadKeys.newUploadId()
    for canned <- CannedAcl.values; full <- Seq(false, true) do
      val info = UploadInfo("k", UploadKeys.render(id), Instant.EPOCH, Owner, acl = ObjectAcl(canned, full))
      assert(UploadRecords.info("k", id, UploadRecords.parse(UploadRecords.live(info).toByteArray).getLive) == info)
    val live = UploadRecords.live(UploadInfo("k", UploadKeys.render(id), Instant.EPOCH, Owner)).getLive
    for number <- List(-1, 3, 1000) do
      val stored = UploadRecord().withLive(live.copy(acl = codec.CannedAcl.fromValue(number))).toByteArray
      assert(UploadRecords.info("k", id, UploadRecords.parse(stored).getLive).acl == ObjectAcl())

  test("a live upload record keeps its tags, in order, and those that break the rules as they are"):
    val id = UploadKeys.newUploadId()
    val sound = ObjectTags.of(Seq("b" -> "", "a" -> "1")).toOption.get
    for tags <- Seq(sound, ObjectTags.stored(Seq("z" * 200 -> "1", "aws:a" -> "2", "aws:a" -> "3"))) do
      val info = UploadInfo("k", UploadKeys.render(id), Instant.EPOCH, Owner, tags = tags)
      val live = UploadRecords.parse(UploadRecords.live(info).toByteArray).getLive
      assert(live.tags == tags.entries.map((key, value) => codec.Tag(key = key, value = value)))
      assert(UploadRecords.info("k", id, live) == info)

  test("an ended record, a part record and bad bytes"):
    val end = UUID.randomUUID()
    UploadRecords.parse(UploadRecords.ended(end, 5L, completed = true).toByteArray).value match
      case UploadRecord.Value.Ended(e) => assert(e.endedMillis == 5L && e.completed && e.taken.isEmpty)
      case other => fail(s"not ended: $other")
    val taking = UploadRecords.parse(UploadRecords.ended(end, 5L, completed = true, Set(1, 9, 10000)).toByteArray)
    assert(taking.getEnded.taken.size == 1250)
    assert(UploadRecords.takenParts(taking.getEnded.taken) == Set(1, 9, 10000))
    assertThrows[IllegalStateException](UploadRecords.parse(Array.emptyByteArray))
    assertThrows[IllegalStateException](UploadRecords.parse(Array[Byte](0xFF.toByte, 0xFF.toByte, 0xFF.toByte)))
    assertThrows[IllegalStateException](UploadRecords.parsePart(Array[Byte](0xFF.toByte, 0xFF.toByte, 0xFF.toByte)))
    val p = PartRecord(size = 9, md5 = ByteString.copyFrom(Array.fill[Byte](16)(0xAB.toByte)), lastModifiedMillis = 3L)
    val info = UploadRecords.partInfo(4, UploadRecords.parsePart(p.toByteArray))
    assert(info == PartInfo(4, "ab" * 16, 9, Instant.ofEpochMilli(3L)))

  test("purge names the uploads tree"):
    val key = UploadKeys.uploadKey("k", UUID.randomUUID())
    UploadRecords.purge("b", record, key, UUID.randomUUID()).entry match
      case CleanupEntry.Entry.PurgeTombstone(p) =>
        assert(p.uploads && p.bucket == "b" && p.keys == Seq(ByteString.copyFrom(key.bytes)))
      case other => fail(s"not a purge: $other")
