package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{LegalHold, ObjectLock, ObjectRetention, RetentionMode}
import io.github.aspen_ddp.asyncs3.storage.RetentionMode.{Compliance, Governance}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try}

/** What `LockLog`, by which the race over versions judges locks, reports and excuses */
class LockLogSuite extends AnyFunSuite with Matchers:
  import LockLog.Weakening

  private val Version = "k" -> "1"
  private val Another = "k" -> "2"
  private val Now = 1000L
  private val OnHold = ObjectLock(hold = Some(LegalHold.On))
  private val Lifted = ObjectLock(hold = Some(LegalHold.Off))
  private val Done = Success(())
  private val Unsure = Failure(S3Error.ServiceUnavailable())
  private val Denied = Failure(S3Error.AccessDenied())

  private def retained(mode: RetentionMode, until: Long): ObjectLock =
    ObjectLock(Some(ObjectRetention(mode, Instant.ofEpochMilli(until))))

  private class Fixture:
    val wrong = new ConcurrentLinkedQueue[String]
    val log = new LockLog(wrong)

    def request(answer: Try[Any], weakens: Option[Weakening] = None, sets: ObjectLock = ObjectLock.None,
                of: (String, String) = Version): Unit =
      log.end(log.begin(of, weakens, sets), answer)

    /** What is broken if `Version` is stored with `lock`, or is gone */
    def broken(lock: Option[ObjectLock], removedAt: Option[Long] = None): Int =
      log.broken(lock.map(Version -> _).toMap, removedAt.map(Version -> _).toMap, Now).size

  private val locks = List(retained(Governance, Now + 1), retained(Compliance, Now + 1), OnHold)

  for (what, lock) <- List("governance", "compliance", "a hold").zip(locks) do
    test(s"$what acknowledged: its loss and its absence are reported, and it is kept as it is"):
      val f = new Fixture
      f.request(Done, sets = lock)
      f.broken(None) shouldBe 1
      f.broken(Some(ObjectLock.None)) shouldBe 1
      f.broken(Some(lock)) shouldBe 0
      f.log.inForce(Now) shouldBe 1

  test("a lock that was refused, or whose outcome is unknown, need not be there"):
    for lock <- locks; answer <- List(Unsure, Denied) do
      val f = new Fixture
      f.request(answer, sets = lock)
      f.broken(None) shouldBe 0
      f.log.inForce(Now) shouldBe 0

  test("a weaker lock is reported: a sooner date, another mode, a hold lifted; a later date is none"):
    for mode <- RetentionMode.values do
      val f = new Fixture
      f.request(Done, sets = retained(mode, Now + 5))
      f.broken(Some(retained(mode, Now + 4))) shouldBe 1
      f.broken(Some(retained(RetentionMode.values.find(_ != mode).get, Now + 5))) shouldBe 1
      f.broken(Some(retained(mode, Now + 6))) shouldBe 0
    val held = new Fixture
    held.request(Done, sets = OnHold)
    held.broken(Some(Lifted)) shouldBe 1

  test("a removal answered before the retention's end is reported, over or not, and one at its end is not"):
    for mode <- RetentionMode.values do
      val ended = new Fixture
      ended.request(Done, sets = retained(mode, Now - 10))
      ended.broken(None, removedAt = Some(Now - 11)) shouldBe 1
      ended.broken(None, removedAt = Some(Now - 10)) shouldBe 0
      // The blind spot: gone, and nobody knows when
      ended.broken(None) shouldBe 0
    val later = new Fixture
    later.request(Done, sets = retained(Compliance, Now - 10))
    later.request(Done, sets = retained(Compliance, Now + 10))
    // Before the end of the second alone; and it is not there, as it must be
    later.broken(None, removedAt = Some(Now - 5)) shouldBe 2

  for (outcome, answer) <- List("done" -> Done, "of unknown outcome" -> Unsure) do
    test(s"a bypass $outcome excuses the loss of governance, and a lift that of a hold, each no other"):
      for (lock, how) <- List(retained(Governance, Now + 1) -> Weakening.Bypass, OnHold -> Weakening.Lift) do
        val excused = new Fixture
        excused.request(Done, sets = lock)
        excused.request(answer, weakens = Some(how))
        excused.broken(None) shouldBe 0
        excused.log.inForce(Now) shouldBe 0
        val other = new Fixture
        other.request(Done, sets = lock)
        other.request(answer, weakens = Weakening.values.find(_ != how))
        other.broken(None) shouldBe 1

    test(s"no bypass and no lift, each $outcome, excuses the loss of compliance"):
      val f = new Fixture
      f.request(Done, sets = retained(Compliance, Now + 1))
      for how <- Weakening.values do f.request(answer, weakens = Some(how))
      f.broken(None) shouldBe 1

  test("a refused bypass, one done before the lock was sent, and the lock's own excuse nothing"):
    val lock = retained(Governance, Now + 1)
    val refused = new Fixture
    refused.request(Done, sets = lock)
    refused.request(Denied, weakens = Some(Weakening.Bypass))
    refused.broken(None) shouldBe 1
    val before = new Fixture
    before.request(Done, weakens = Some(Weakening.Bypass))
    before.request(Done, sets = lock)
    before.broken(None) shouldBe 1
    val own = new Fixture
    own.request(Done, weakens = Some(Weakening.Bypass), sets = lock)
    own.broken(None) shouldBe 1

  test("a bypass under way as the lock was sent excuses its loss"):
    val f = new Fixture
    val bypass = f.log.begin(Version, Some(Weakening.Bypass), ObjectLock.None)
    f.request(Done, sets = retained(Governance, Now + 1))
    f.log.end(bypass, Done)
    f.broken(None) shouldBe 0

  test("a bypass and a lift on one version excuse nothing of another"):
    for (lock, how) <- List(retained(Governance, Now + 1) -> Weakening.Bypass, OnHold -> Weakening.Lift) do
      val f = new Fixture
      f.request(Done, sets = lock)
      f.request(Done, weakens = Some(how), of = Another)
      f.broken(None) shouldBe 1
      f.log.inForce(Now) shouldBe 1

  test("a lock on one version explains no refusal of another"):
    for lock <- locks do
      val f = new Fixture
      f.request(Done, sets = lock, of = Another)
      f.request(Denied)
      f.wrong should have size 1

  test("a refusal is reported unless another request set, or may have set, a lock that explains it"):
    val governed = retained(Governance, Now + 1)
    /** What another request asked for, its answer, what the refused one asks for, and whether that is explained */
    val rows = List(
      (governed, Done, ObjectLock.None, true),
      (governed, Unsure, ObjectLock.None, true),
      (governed, Denied, ObjectLock.None, false),
      (OnHold, Done, ObjectLock.None, true),
      (Lifted, Done, ObjectLock.None, false),
      (governed, Done, governed, true),
      (OnHold, Done, governed, false),
      (governed, Done, OnHold, false),
      (OnHold, Done, Lifted, false))
    for (other, answer, sets, explained) <- rows do
      val f = new Fixture
      f.request(answer, sets = other)
      f.wrong.clear()
      f.request(Denied, sets = sets)
      withClue((other, answer, sets))(f.wrong.asScala.isEmpty shouldBe explained)
    for sets <- List(ObjectLock.None, governed, OnHold) do
      val alone = new Fixture
      alone.request(Denied, sets = sets)
      alone.wrong should have size 1
