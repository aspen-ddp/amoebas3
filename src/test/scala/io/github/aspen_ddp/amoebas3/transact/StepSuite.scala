package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.time.Instant

/** What `Step.of` makes of changes, and refuses, without a read */
class StepSuite extends AnyFunSuite with Matchers:
  private val Now = Instant.parse("2026-12-31T12:00:00Z")
  private val Some1 = Array[Byte](1)

  private def of(changes: Change*): Either[(Int, S3Error), Vector[Step]] = Step.of(changes, Owner, Now)

  private def put(key: String): Put = Put("bucket-a", key, Some1)

  /** The index and the code of what refuses `changes` */
  private def refusal(changes: Change*): (Int, String) = of(changes*) match
    case Left((index, err)) => (index, err.code)
    case Right(_) => fail("the changes were taken")

  private def retention(until: Instant): ObjectLock =
    ObjectLock(retention = Some(ObjectRetention(RetentionMode.Governance, until)))

  test("there are 1 to 100 changes"):
    refusal() shouldBe (0, "InvalidRequest")
    refusal(Vector.tabulate(101)(i => put(s"k$i"))*) shouldBe (100, "InvalidRequest")
    of(Vector.tabulate(100)(i => put(s"k$i"))*).map(_.map(_.index)) shouldBe Right(Vector.range(0, 100))

  test("a key is written by one change at most"):
    refusal(put("a"), put("b"), Delete("bucket-a", "a")) shouldBe (2, "InvalidRequest")
    refusal(Delete("bucket-a", "a", Some("null")), Delete("bucket-a", "a", Some("0" * 32))) shouldBe
      (1, "InvalidRequest")
    of(put("a"), Put("bucket-b", "a", Some1)).isRight shouldBe true

  test("a key may be required and written, and required twice"):
    of(Require("bucket-a", "a", Requirement.Exists), put("a"), Require("bucket-a", "a", Requirement.Absent))
      .isRight shouldBe true
    of(Require("bucket-a", "a", Requirement.Exists), Require("bucket-a", "a", Requirement.Matches("x")))
      .isRight shouldBe true

  test("what a request could not carry is refused, with the index of its change"):
    val tags = ObjectTags.stored(Vector.tabulate(11)(i => s"t$i" -> "v"))
    refusal(put("a"), put("b").copy(tags = tags)) shouldBe (1, "InvalidTag")
    refusal(put("a"), put("")) shouldBe (1, "InvalidArgument")
    refusal(put("a"), Delete("bucket-a", "k" * 1025)) shouldBe (1, "KeyTooLongError")
    refusal(put("a"), Require("bucket-a", "a\ud800", Requirement.Exists)) shouldBe (1, "InvalidArgument")
    refusal(put("a"), put("b").copy(metadata = ObjectMetadata(user = Vector("a b" -> "x")))) shouldBe
      (1, "InvalidArgument")
    refusal(put("a"), put("b").copy(lock = retention(Now))) shouldBe (1, "InvalidArgument")

  test("a retention date is cut to milliseconds before it is judged"):
    refusal(put("a").copy(lock = retention(Now.plusNanos(999999)))) shouldBe (0, "InvalidArgument")
    of(put("a").copy(lock = retention(Now.plusNanos(1999999)))) match
      case Right(Vector(step: Step.Put)) => step.request.lock shouldBe retention(Now.plusMillis(1))
      case other => fail(s"$other")

  test("tags are sorted, and metadata named, as over HTTP"):
    of(put("a").copy(tags = ObjectTags.stored(Vector("b" -> "2", "a" -> "1")),
        metadata = ObjectMetadata(user = Vector("Name" -> "x")))) match
      case Right(Vector(step: Step.Put)) =>
        Right(step.request.tags) shouldBe ObjectTags.of(Vector("a" -> "1", "b" -> "2"))
        step.request.metadata.user shouldBe Vector("name" -> "x")
      case other => fail(s"$other")

  test("an empty put is taken, for the session's account"):
    of(Put("bucket-a", "a", Array.emptyByteArray)) match
      case Right(Vector(step: Step.Put)) =>
        val expected = BodyDigests.of(Array.emptyByteArray)
        val digests = step.request.digests.value.get.get
        step.request.length shouldBe 0
        step.request.owner shouldBe Owner
        step.request.acl shouldBe ObjectAcl()
        digests.md5Hex shouldBe expected.md5Hex
        digests.checksumBase64 shouldBe expected.checksumBase64
        digests.checksumDefaulted shouldBe true
      case other => fail(s"$other")

  test("S3Conflict.matches finds a conflict among the causes, and ends on circular ones"):
    val conflict = S3Conflict(new Exception("collision"))
    S3Conflict.matches(conflict) shouldBe true
    S3Conflict.matches(new Exception("outer", new Exception("inner", conflict))) shouldBe true
    S3Conflict.matches(new Exception("other")) shouldBe false
    val a = new Exception("a")
    val b = new Exception("b", a)
    a.initCause(b)
    S3Conflict.matches(a) shouldBe false
