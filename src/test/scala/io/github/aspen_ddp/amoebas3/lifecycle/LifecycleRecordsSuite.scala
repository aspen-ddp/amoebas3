package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.codec.LifecycleSettings
import io.github.aspen_ddp.asyncs3.storage.{LifecycleConfiguration, LifecycleExpiration, LifecycleFilter,
  LifecycleRule, NoncurrentExpiration}

import com.google.protobuf.{ByteString, InvalidProtocolBufferException}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.time.Instant

class LifecycleRecordsSuite extends AnyFunSuite with Matchers:
  import LifecycleExpiration.{Date, Days, ExpiredDeleteMarker}
  import LifecycleRecords.{Stored, decode, encode}

  private val Id = ByteString.copyFrom(Array.tabulate[Byte](16)(_.toByte))

  private val Full = LifecycleConfiguration(Vector(
    LifecycleRule("all & more", enabled = true,
      LifecycleFilter(Some("logs/é"), Vector("b" -> "2", "a" -> ""), Some(0), Some(5L << 30)), Some(Days(30)), Some(7),
      Some(NoncurrentExpiration(5, Some(3)))),
    LifecycleRule("old form", enabled = false, LifecycleFilter(Some(""), inRule = true),
      Some(Date(Instant.parse("2030-01-01T00:00:00Z")))),
    LifecycleRule("epoch", enabled = true, LifecycleFilter(), Some(Date(Instant.EPOCH))),
    LifecycleRule("marker", enabled = true, LifecycleFilter(), Some(ExpiredDeleteMarker(true)), None,
      Some(NoncurrentExpiration(1, None))),
    LifecycleRule("no marker", enabled = true, LifecycleFilter(), Some(ExpiredDeleteMarker(false))),
    LifecycleRule("uploads", enabled = true, LifecycleFilter(), None, Some(1))))

  test("rules are read back as they were, in their order"):
    decode(encode(Stored(Id, Full))) shouldBe Some(Stored(Id, Full))

  test("no bytes are no rules"):
    decode(Array.emptyByteArray) shouldBe None

  test("garbage is refused"):
    an[InvalidProtocolBufferException] should be thrownBy decode(Array[Byte](-1))

  test("an id of another length than 16 bytes is refused"):
    for length <- List(0, 15, 17) do
      withClue(length):
        an[IllegalStateException] should be thrownBy
          decode(encode(Stored(ByteString.copyFrom(new Array[Byte](length)), Full)))

  test("an id without rules is refused"):
    an[IllegalStateException] should be thrownBy decode(encode(Stored(Id, LifecycleConfiguration(Vector.empty))))

  test("days below 1 are refused, whatever they count"):
    def rule(expiration: Option[LifecycleExpiration] = None, uploads: Option[Int] = None,
             noncurrent: Option[NoncurrentExpiration] = None) =
      LifecycleRule("rule", enabled = true, LifecycleFilter(), expiration, uploads, noncurrent)
    for
      days <- List(0, -1)
      damaged <- List(rule(expiration = Some(Days(days))), rule(uploads = Some(days)),
        rule(noncurrent = Some(NoncurrentExpiration(days, None))))
    do
      withClue(damaged):
        an[IllegalStateException] should be thrownBy
          decode(encode(Stored(Id, LifecycleConfiguration(Full.rules :+ damaged))))

  // It would match every object
  test("a rule that lost its filter is refused"):
    val settings = LifecycleSettings.parseFrom(encode(Stored(Id, Full)))
    val damaged = settings.copy(rules = settings.rules.map(_.clearFilter))
    an[IllegalStateException] should be thrownBy decode(damaged.toByteArray)
