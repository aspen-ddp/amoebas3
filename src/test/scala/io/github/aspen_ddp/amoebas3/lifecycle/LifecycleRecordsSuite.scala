package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.codec.{LifecycleSettings, Tag}
import io.github.aspen_ddp.asyncs3.storage.{LifecycleConfiguration, LifecycleExpiration, LifecycleFilter,
  LifecycleRule, NoncurrentExpiration}

import com.google.protobuf.{ByteString, InvalidProtocolBufferException}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import scalapb.UnknownFieldSet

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

  // A 0 may be a number that was lost, by which every old version would go
  test("a number of newer versions to keep that no request can ask for is refused"):
    for kept <- List(0, -1, 101) do
      withClue(kept):
        val damaged = LifecycleRule("rule", enabled = true, LifecycleFilter(), None, None,
          Some(NoncurrentExpiration(1, Some(kept))))
        an[IllegalStateException] should be thrownBy
          decode(encode(Stored(Id, LifecycleConfiguration(Full.rules :+ damaged))))
    for kept <- List(1, 100) do
      val rules = LifecycleConfiguration(Vector(LifecycleRule("rule", enabled = true, LifecycleFilter(), None, None,
        Some(NoncurrentExpiration(1, Some(kept))))))
      decode(encode(Stored(Id, rules))) shouldBe Some(Stored(Id, rules))

  // It would match every object
  test("a rule that lost its filter is refused"):
    val settings = LifecycleSettings.parseFrom(encode(Stored(Id, Full)))
    val damaged = settings.copy(rules = settings.rules.map(_.clearFilter))
    an[IllegalStateException] should be thrownBy decode(damaged.toByteArray)

  // Such a field may be one whose tag was corrupted, without which the rule names more
  test("a field that is not known is refused, in the settings and in every message within"):
    import LifecycleSettings.Rule
    val unknown = UnknownFieldSet(Map(100 -> UnknownFieldSet.Field(varint = Seq(1L))))
    val settings = LifecycleSettings.parseFrom(encode(Stored(Id, Full)))
    def inFirst(change: Rule => Rule): LifecycleSettings =
      settings.copy(rules = change(settings.rules.head) +: settings.rules.tail)
    def inFilter(change: Rule.Filter => Rule.Filter): LifecycleSettings =
      inFirst(rule => rule.copy(filter = rule.filter.map(change)))
    val damages = List(
      "settings" -> settings.copy(unknownFields = unknown),
      "rule" -> inFirst(_.copy(unknownFields = unknown)),
      "filter" -> inFilter(_.copy(unknownFields = unknown)),
      "tag" -> inFilter(f => f.copy(tags = f.tags.map((t: Tag) => t.copy(unknownFields = unknown)))),
      "noncurrent expiration" -> inFirst(rule =>
        rule.copy(noncurrentExpiration = rule.noncurrentExpiration.map(_.copy(unknownFields = unknown)))))
    for (where, damaged) <- damages do
      withClue(where):
        an[IllegalStateException] should be thrownBy decode(damaged.toByteArray)

  test("a prefix whose tag was corrupted is refused"):
    val prefix = "logs/"
    val bytes = encode(Stored(Id, LifecycleConfiguration(Vector(
      LifecycleRule("rule", enabled = true, LifecycleFilter(Some(prefix)), Some(Days(1)))))))
    // The prefix is field 1 of the filter, its length before it: as field 9 it would be gone, and the rule name every
    // object
    val at = bytes.indexOfSlice(prefix.getBytes("UTF-8")) - 2
    bytes(at) shouldBe 0x0a
    an[IllegalStateException] should be thrownBy decode(bytes.updated(at, 0x4a.toByte))
