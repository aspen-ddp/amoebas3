package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, ObjectLockSettings}
import io.github.aspen_ddp.amoebas3.codec.IndexValue.ObjectEntry
import io.github.aspen_ddp.asyncs3.storage.{LegalHold, ObjectLock, ObjectRetention, RetentionMode}
import io.github.aspen_ddp.aspen.LogCapture

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

class EntryLocksSuite extends AnyFunSuite, Matchers:

  private val Date = Instant.parse("2027-01-02T03:04:05.678Z")
  private val Endless = Some(ObjectRetention(RetentionMode.Compliance, EntryLocks.NoEnd))

  private def stored(entry: ObjectEntry): ObjectEntry = ObjectEntry.parseFrom(entry.toByteArray)

  private def read(entry: ObjectEntry): ObjectLock = EntryLocks.of(stored(entry))

  test("every lock comes back, and replaces the one before, and nothing else changes"):
    val retentions = None :: RetentionMode.values.toList.map(mode => Some(ObjectRetention(mode, Date)))
    val holds = None :: LegalHold.values.toList.map(Some(_))
    val locks = for retention <- retentions; hold <- holds yield ObjectLock(retention, hold)
    locks should have size 9
    val entry = ObjectEntry(size = 7, partsCount = 3)
    for before <- locks; lock <- locks do
      val set = EntryLocks.set(EntryLocks.set(entry, before), lock)
      read(set) shouldBe lock
      EntryLocks.set(set, ObjectLock.None) shouldBe entry

  // A round trip does not see two values swapped in both directions
  test("each value has its number, and an entry without a lock takes no more bytes"):
    def set(lock: ObjectLock) = EntryLocks.set(ObjectEntry(), lock)
    RetentionMode.values.toList.map(mode => set(ObjectLock(Some(ObjectRetention(mode, Date)))).retentionMode.value)
      .shouldBe(List(1, 2))
    LegalHold.values.toList.map(hold => set(ObjectLock(hold = Some(hold))).legalHold.value) shouldBe List(1, 2)
    set(ObjectLock.None).serializedSize shouldBe 0

  test("a retention that cannot be read is compliance without an end"):
    val millis = Date.toEpochMilli
    val damaged = List(
      ObjectEntry(retentionMode = codec.RetentionMode.fromValue(3), retainUntilMillis = millis),
      ObjectEntry(retentionMode = codec.RetentionMode.fromValue(-1)),
      ObjectEntry(retentionMode = codec.RetentionMode.RETENTION_GOVERNANCE),
      ObjectEntry(retentionMode = codec.RetentionMode.RETENTION_COMPLIANCE),
      ObjectEntry(retentionMode = codec.RetentionMode.RETENTION_GOVERNANCE, retainUntilMillis = -1),
      ObjectEntry(retainUntilMillis = millis),
      ObjectEntry(retainUntilMillis = -1))
    damaged.foreach(read(_) shouldBe ObjectLock(Endless))
    // The hold is still read
    read(damaged.head.withLegalHold(codec.LegalHold.HOLD_OFF)) shouldBe ObjectLock(Endless, Some(LegalHold.Off))

  test("a hold that is not known is on"):
    for number <- List(-1, 3, 1000) do
      read(ObjectEntry(legalHold = codec.LegalHold.fromValue(number))) shouldBe ObjectLock(hold = Some(LegalHold.On))

  test("no lock takes more bytes than the full length"):
    val full = EntryLocks.atFullLength(ObjectEntry(size = 7))
    full.size shouldBe 7
    for mode <- RetentionMode.values; until <- List(Date, EntryLocks.NoEnd); hold <- LegalHold.values do
      EntryLocks.set(ObjectEntry(size = 7), ObjectLock(Some(ObjectRetention(mode, until)), Some(hold)))
        .serializedSize should be <= full.serializedSize

  test("a new version has the retention it asks for, else the bucket's default from its time, and its hold"):
    val entry = ObjectEntry(size = 7, lastModifiedMillis = Date.toEpochMilli)
    def bucket(settings: Option[ObjectLockSettings]) = BucketRecord(objectLock = settings)
    val daily = bucket(Some(ObjectLockSettings(codec.RetentionMode.RETENTION_GOVERNANCE, defaultDays = 1)))
    val hold = Some(LegalHold.Off)
    // Its date has passed when it is counted from the entry's time
    val own = Some(ObjectRetention(RetentionMode.Compliance, Date.minusSeconds(1)))
    val default = Some(ObjectRetention(RetentionMode.Governance, Date.plusSeconds(24 * 3600)))
    def made(asked: ObjectLock, record: BucketRecord) = EntryLocks.of(EntryLocks.onWrite(entry, asked, record))
    made(ObjectLock.None, bucket(None)) shouldBe ObjectLock.None
    made(ObjectLock(hold = hold), bucket(Some(ObjectLockSettings()))) shouldBe ObjectLock(hold = hold)
    made(ObjectLock(hold = hold), daily) shouldBe ObjectLock(default, hold)
    made(ObjectLock(own), daily) shouldBe ObjectLock(own)
    val damaged = bucket(Some(ObjectLockSettings(defaultDays = 1)))
    made(ObjectLock(own, hold), damaged) shouldBe ObjectLock(own, hold)
    an[IllegalStateException] should be thrownBy made(ObjectLock(hold = hold), damaged)

  test("what is damaged is logged with what it is of, and a sound lock is not"):
    val lines = new ConcurrentLinkedQueue[String]()
    val errors = scribe.handler.LogHandler(scribe.Level.Error)(r => lines.add(r.logOutput.plainText))
    LogCapture.during("io.github.aspen_ddp.amoebas3.objects.EntryLocks", errors):
      for entry <- List(ObjectEntry(retainUntilMillis = 5), ObjectEntry(legalHold = codec.LegalHold.fromValue(9)),
          EntryLocks.atFullLength(ObjectEntry()), ObjectEntry()) do
        EntryLocks.logDamage(entry, "version logged-here")
    // Other suites may log at the same time
    lines.asScala.filter(_.contains("version logged-here")).toList.map(_.contains("retention")) shouldBe
      List(true, false)
