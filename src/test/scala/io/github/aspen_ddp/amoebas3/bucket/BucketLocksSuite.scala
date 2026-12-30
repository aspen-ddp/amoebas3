package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, ObjectLockSettings}
import io.github.aspen_ddp.asyncs3.storage.{DefaultRetention, ObjectLockConfiguration, RetentionMode, RetentionPeriod}
import io.github.aspen_ddp.aspen.LogCapture

import com.google.protobuf.ByteString
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.ConcurrentLinkedQueue

class BucketLocksSuite extends AnyFunSuite, Matchers:

  private def stored(settings: Option[ObjectLockSettings]): BucketRecord =
    BucketRecord.parseFrom(BucketRecord(creationId = ByteString.copyFrom(new Array[Byte](16)), objectLock = settings)
      .toByteArray)

  private def withDefault(mode: RetentionMode, period: RetentionPeriod): ObjectLockConfiguration =
    ObjectLockConfiguration(Some(DefaultRetention(mode, period)))

  test("a record without settings has Object Lock off"):
    BucketLocks.isOn(stored(None)) shouldBe false
    BucketLocks.of(stored(None)) shouldBe None

  test("every configuration comes back, and one without a default is on too"):
    val periods = List(RetentionPeriod.Days(30), RetentionPeriod.Years(7))
    val some = for mode <- RetentionMode.values.toList; period <- periods yield withDefault(mode, period)
    for configuration <- ObjectLockConfiguration() :: some do
      val record = stored(Some(BucketLocks.encode(configuration)))
      BucketLocks.isOn(record) shouldBe true
      BucketLocks.of(record) shouldBe Some(configuration)

  // A round trip does not see two values swapped in both directions
  test("each value has its field and its number"):
    BucketLocks.encode(withDefault(RetentionMode.Governance, RetentionPeriod.Days(30))) shouldBe
      ObjectLockSettings(codec.RetentionMode.RETENTION_GOVERNANCE, defaultDays = 30)
    BucketLocks.encode(withDefault(RetentionMode.Compliance, RetentionPeriod.Years(7))) shouldBe
      ObjectLockSettings(codec.RetentionMode.RETENTION_COMPLIANCE, defaultYears = 7)

  test("a default that cannot be read fails, logged, and Object Lock is on all the same"):
    import codec.RetentionMode.{RETENTION_COMPLIANCE as Compliance, RETENTION_GOVERNANCE as Governance}
    val damaged = List(
      ObjectLockSettings(Governance),
      ObjectLockSettings(Compliance),
      ObjectLockSettings(Compliance, defaultDays = 1, defaultYears = 1),
      ObjectLockSettings(Governance, defaultDays = -1),
      ObjectLockSettings(Governance, defaultYears = -1),
      ObjectLockSettings(codec.RetentionMode.fromValue(3), defaultDays = 1),
      ObjectLockSettings(codec.RetentionMode.fromValue(3)),
      ObjectLockSettings(defaultDays = 1),
      ObjectLockSettings(defaultYears = 1))
    val errors = new ConcurrentLinkedQueue[String]()
    val handler = scribe.handler.LogHandler(scribe.Level.Error)(r => errors.add(r.logOutput.plainText))
    LogCapture.during("io.github.aspen_ddp.amoebas3.bucket.BucketLocks", handler):
      for settings <- damaged do
        val record = stored(Some(settings))
        BucketLocks.isOn(record) shouldBe true
        an[IllegalStateException] should be thrownBy BucketLocks.of(record)
    errors.size should be >= damaged.size

  test("the access that requests are judged on says whether Object Lock is on"):
    Buckets.access("b", stored(None)).objectLock shouldBe false
    Buckets.access("b", stored(Some(ObjectLockSettings()))).objectLock shouldBe true
    Buckets.access("b", stored(Some(ObjectLockSettings(defaultDays = 1)))).objectLock shouldBe true
