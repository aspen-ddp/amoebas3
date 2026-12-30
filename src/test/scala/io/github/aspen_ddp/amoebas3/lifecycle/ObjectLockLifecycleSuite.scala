package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketObjectLock}
import io.github.aspen_ddp.amoebas3.codec.IndexValue
import io.github.aspen_ddp.amoebas3.gateway.LifecycleLimits
import io.github.aspen_ddp.amoebas3.objects.EntryLocks
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.common.objects.ObjectId

import scalapb.UnknownFieldSet

import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

/** Lifecycle runs of buckets with Object Lock. An object is told by its size, a delete marker is 0. The clock of the
  * runs is 3 days ahead (`LifecycleFixtures`), that of the locks is not: a lock that ends in a day or two is in force
  */
class ObjectLockLifecycleSuite extends LifecycleFixtures:
  private val Old = noncurrent("old", "")

  private val OnHold = ObjectLock(hold = Some(LegalHold.On))

  private def retained(mode: RetentionMode, until: Instant): ObjectLock =
    ObjectLock(retention = Some(ObjectRetention(mode, until)))

  private def inADay: Instant = Instant.ofEpochMilli(System.currentTimeMillis() + 1.day.toMillis)

  /** A retention with a date and no mode */
  private val damagedLock = (value: IndexValue) => value.withEntry(value.getEntry.withRetainUntilMillis(5))

  private def locked(lock: ObjectLock) = (value: IndexValue) => value.withEntry(EntryLocks.set(value.getEntry, lock))

  private def turnLocksOn(f: LifecycleFixture): Future[Unit] =
    val service = f.gateway.service
    new BucketObjectLock(service, f.buckets, f.settings)
      .set(Bucket, new AccessCheck(Authorize.Always), ObjectLockConfiguration(None))

  /** A bucket with `rules` that keeps versions and has Object Lock */
  private def lockedSetup(rules: LifecycleRule*): Future[LifecycleFixture] =
    for
      f <- lifecycleSetup(rules*)()
      _ <- f.turn(BucketVersioning.Enabled)
      _ <- turnLocksOn(f)
    yield f

  private def change(f: LifecycleFixture, key: String, place: Int)(to: IndexValue => IndexValue): Future[Unit] =
    f.alterArchived(key, place)(to(_).toByteArray)

  /** `body` and the errors logged meanwhile about versions of the key `key`, by other suites too */
  private def errorsOf[A](key: String)(body: => Future[A]): Future[(A, List[String])] =
    val lines = new ConcurrentLinkedQueue[String]
    val handler = scribe.handler.LogHandler(scribe.Level.Error)(r => lines.add(r.logOutput.plainText))
    LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.objects", handler)(body)
      .map((_, lines.asScala.toList.filter(_.contains(s"of $key in bucket $Bucket"))))

  private def indexNodes(f: LifecycleFixture): Future[Set[ObjectId]] =
    val nodes = new ConcurrentLinkedQueue[ObjectId]
    for
      tree <- f.index
      _ <- tree.foreachNode: (_, pointer) =>
        nodes.add(pointer.id)
        Future.unit
    yield nodes.asScala.toSet

  atest("of old versions, one retained, held or damaged stays; the retained one goes in the run after its date"):
    // A key of its own: other suites log the same of theirs meanwhile
    val key = "expired-damaged-lock"
    ending: _ =>
      for
        f <- lockedSetup(Old)
        _ <- f.putSizes(key, 1 to 6*)
        until = inADay
        _ <- change(f, key, 1)(locked(retained(RetentionMode.Compliance, until)))
        _ <- change(f, key, 2)(locked(OnHold))
        _ <- change(f, key, 3)(damagedLock)
        _ <- f.alterArchived(key, 4)(_ => Array[Byte](-1, -1))
        (_, errors) <- errorsOf(key)(f.runOnce())
        left <- f.shapes
        _ = f.gateway.lockClock = () => until.toEpochMilli + 1
        _ <- f.nextDay()
        _ <- f.runOnce()
        later <- f.shapes
      yield
        left shouldBe Map(key -> List(6, 5, 4, 3, 0))
        // The damaged lock, once. The version that does not parse is logged by the walk
        errors.count(_.contains("retention")) shouldBe 1
        later shouldBe Map(key -> List(6, 4, 3, 0))

  // In pages of 1 the newer ones of the pages before are counted apart from the page at hand
  for page <- List(1, 1000) do
    atest(s"locked versions count among the newer ones, in pages of $page"):
      ending: _ =>
        for
          f <- lockedSetup(noncurrent("old", "", newer = Some(2)))
          _ = f.gateway.lifecycleLimits = LifecycleLimits(page = page)
          _ <- f.putSizes("k", 1 to 6*)
          _ <- change(f, "k", 1)(locked(OnHold))
          _ <- change(f, "k", 2)(locked(OnHold))
          _ <- change(f, "k", 4)(locked(OnHold))
          _ <- f.runOnce()
          left <- f.shapes
        yield
          left shouldBe Map("k" -> List(6, 5, 4, 2))

  atest("a page of locked versions alone reads no key, and makes no transaction but the run's own"):
    ending: audit =>
      for
        f <- lockedSetup(Old.copy(
          noncurrentExpiration = Some(NoncurrentExpiration(30, None))))
        _ <- f.putSizes("a", 1, 2)
        _ <- f.putSizes("b", 1, 2)
        _ <- f.putSizes("c", 1, 2)
        _ <- f.put("d", 1)
        _ <- f.delete("d")
        _ <- f.put("d", 2)
        _ <- change(f, "a", 1)(locked(retained(RetentionMode.Governance, inADay)))
        _ <- change(f, "b", 1)(locked(OnHold))
        _ <- change(f, "c", 1)(damagedLock)
        // A delete marker with fields that are not known, over a locked object
        _ <- change(f, "d", 1): v =>
          v.withMarker(v.getMarker.copy(unknownFields = UnknownFieldSet(Map(100 ->
            UnknownFieldSet.Field(varint = Seq(1L))))))
        _ <- change(f, "d", 2)(locked(OnHold))
        before <- f.shapes
        nodes <- indexNodes(f)
        lookups = new AtomicInteger
        _ = f.gateway.betweenLifecycleReads = _ =>
          lookups.incrementAndGet()
          Future.unit
        run = () =>
          for
            _ <- waitForTransactionsToComplete()
            looked = lookups.get
            built = audit.builtExceptMarks.size
            (_, reads) <- net.countReads(f.runOnce())
            _ <- waitForTransactionsToComplete()
          yield (lookups.get - looked, audit.builtExceptMarks.size - built, nodes.toList.map(reads.getOrElse(_, 0)).sum)
        // The first run of a gateway also sets up its tasks. Nothing is old enough for this one, or the next
        _ <- run()
        _ <- f.nextDay()
        young <- run()
        _ <- f.setRules(Old)
        _ <- f.nextDay()
        expired <- run()
        left <- f.shapes
      yield
        left shouldBe before
        young._3 shouldBe 0
        expired shouldBe young

  atest("an expired current object that is locked gets a delete marker, and is archived with its lock"):
    ending: _ =>
      val lock = retained(RetentionMode.Compliance, inADay).copy(hold = Some(LegalHold.On))
      for
        f <- lockedSetup(expire("all", ""), Old)
        _ <- f.put("k", 7)
        _ <- f.alterCurrent("k")(locked(lock)(_).toByteArray)
        _ <- f.runOnce()
        all <- f.versions
      yield
        all("k").map(_._2.value.isMarker) shouldBe Vector(true, false)
        EntryLocks.of(all("k")(1)._2.getEntry) shouldBe lock

  atest("a lone marker with fields that are not known stays"):
    ending: _ =>
      for
        f <- lockedSetup(loneMarkers("lone", ""))
        _ <- f.delete("odd")
        _ <- f.delete("sound")
        _ <- f.alterCurrent("odd"): v =>
          v.withMarker(v.getMarker.copy(unknownFields = UnknownFieldSet(Map(100 ->
            UnknownFieldSet.Field(varint = Seq(1L)))))).toByteArray
        _ <- f.runOnce()
        left <- f.shapes
      yield
        left shouldBe Map("odd" -> List(0))

  for (moment, arm) <- List[(String, (LifecycleFixture, () => Future[Unit]) => Unit)](
    ("once the page is judged", (f, change) =>
      // The first reads of the bucket are the round's, the next those before the batch
      val calls = new AtomicInteger
      f.gateway.betweenLifecycleReads = n =>
        if n == 2 && calls.incrementAndGet() == 2 then change() else Future.unit),
    ("once the batch is staged", (f, change) =>
      val calls = new AtomicInteger
      f.gateway.beforeLifecycleCommit = _ => if calls.incrementAndGet() == 1 then change() else Future.unit))
  do
    atest(s"a lock put on $moment keeps the version"):
      ending: _ =>
        for
          f <- lockedSetup(Old)
          _ <- f.putSizes("k", 1, 2, 3)
          made = new AtomicInteger
          _ = arm(f, () =>
            made.incrementAndGet()
            change(f, "k", 1)(locked(OnHold)))
          _ <- f.runOnce()
          left <- f.shapes
        yield
          made.get shouldBe 1
          left shouldBe Map("k" -> List(3, 2))
