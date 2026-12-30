package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.Enabled

import com.google.protobuf.ByteString

import org.scalatest.Assertion

import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future

/** DeleteObjects of versions some of which are locked, or may be */
class ObjectLockBatchDeleteSuite extends BatchDeleteFixtures:
  import RetentionMode.{Compliance, Governance}

  private val ok: Answer = Right(DeleteResult())
  private val denied: Answer = Left(ObjectLockRules.refusal)
  private val unavailable: Answer = Left(S3Error.ServiceUnavailable())
  private val Null = Some(VersionIds.Null)
  private val Garbage = Array[Byte](-1, -1, -1)
  private val OnHold = ObjectLock(hold = Some(LegalHold.On))
  private val OtherSize = Some(DeleteCondition(size = Some(99)))
  private val unmet: Answer = Left(S3Error.PreconditionFailed("x-amz-if-match-size"))
  private val Bypass: BypassGovernance = _ => true

  private val seeds: Map[Seq[Byte], Int] = (1 to 9).map(seed => bytesOf(10, seed).toSeq -> seed).toMap

  private def until(mode: RetentionMode, seconds: Long = 3600): ObjectLock =
    ObjectLock(Some(ObjectRetention(mode, Instant.now().plusSeconds(seconds))))

  private def id(version: Stored): Option[String] = Some(shown(version))

  /** Leaves 4 versions of each of `keys`, 4 the current one and 1 the null version, in a bucket with Object Lock, and
    * answers those of each, the newest first
    */
  private def fourOfEach(f: Fixture, keys: String*): Future[Vector[Vector[Stored]]] =
    for
      _ <- each(keys)(f.put(_, bytesOf(10, 1)))
      _ <- f.turn(Enabled)
      _ <- each(keys)(key => each(2 to 4)(seed => f.put(key, bytesOf(10, seed))))
      _ <- f.turnLocksOn()
      all <- f.versions
    yield keys.toVector.map(all)

  private def four(f: Fixture): Future[Vector[Stored]] = fourOfEach(f, "k").map(_.head)

  /** One batch was staged, at the first attempt, and nothing set aside. Each of its `keys` is read by itself */
  private def checkOneAttempt(store: Batches, keys: Int = 1): Assertion =
    store.batches should have size 1
    store.reads shouldBe keys
    store.aside shouldBe empty

  // -- Which go --

  tested("a locked current version stays, and the free ones under it go"): f =>
    for
      versions <- four(f)
      _ <- f.lock("k", versions(0), OnHold)
      store = new Batches(f)
      answers <- deleteMany(store, versions.map(v => mention("k", id(v))))
      left <- f.shape("k", seeds)
    yield
      answers shouldBe denied +: versions.tail.map(v => removed(id(v)))
      left shouldBe Vector("id" -> 4)
      checkOneAttempt(store)

  tested("a locked version under a free current one, both named, becomes current with its lock"): f =>
    for
      versions <- four(f)
      _ <- f.lock("k", versions(2), OnHold)
      store = new Batches(f)
      answers <- deleteMany(store, versions.take(3).map(v => mention("k", id(v))))
      left <- f.versionsOf("k")
      again <- deleteMany(f.store, Vector(mention("k", id(versions(2))), mention("k", Null)))
    yield
      answers shouldBe Vector(removed(id(versions(0))), removed(id(versions(1))), denied)
      left.map(_.id) shouldBe versions.drop(2).map(_.id)
      EntryLocks.of(left.head.entry) shouldBe OnHold
      again shouldBe Vector(denied, removed(Null))
      checkOneAttempt(store)

  tested("250 versions of a key, every third locked: the free ones go, in 3 transactions"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- f.put("k", bytesOf(10, 1))
      _ <- fill(f, "k", 249, i => if i % 3 == 0 then OnHold else ObjectLock.None)
      _ <- f.turnLocksOn()
      before <- f.versionsOf("k")
      isLocked = (v: Stored) => EntryLocks.of(v.entry) == OnHold
      store = new Batches(f)
      answers <- deleteMany(store, before.map(v => mention("k", id(v))))
      left <- f.versionsOf("k")
    yield
      before.count(isLocked) shouldBe 83
      answers shouldBe before.map(v => if isLocked(v) then denied else removed(id(v)))
      left.map(_.id) shouldBe before.filter(isLocked).map(_.id)
      store.batches should have size 3
      store.reads shouldBe 3
      store.aside shouldBe empty

  tested("of 100 keys one is locked: the other 99 go in one transaction"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(keys(100))(f.put(_, bytesOf(10, 1)))
      _ <- f.turnLocksOn()
      versions <- f.versions
      _ <- f.lock("k050", versions("k050").head, OnHold)
      store = new Batches(f)
      ids = keys(100).map(key => mention(key, id(versions(key).head)))
      answers <- deleteMany(store, ids)
      left <- f.versions
    yield
      answers shouldBe ids.map(named => if named.key == "k050" then denied else removed(named.versionId))
      store.batches shouldBe List(keys(100).filterNot(_ == "k050"))
      store.reads should be <= ObjectStore.DeleteConcurrency
      store.aside shouldBe empty
      left.keySet shouldBe Set("k050")

  tested("if all that is named is locked there is no transaction"): f =>
    for
      versions <- four(f)
      _ <- each(versions)(f.lock("k", _, OnHold))
      store = new Batches(f)
      answers <- deleteMany(store, versions.map(v => mention("k", id(v))))
      left <- f.versionsOf("k")
    yield
      answers.distinct shouldBe Vector(denied)
      left.map(_.id) shouldBe versions.map(_.id)
      store.batches shouldBe empty
      store.reads shouldBe 1
      store.aside shouldBe empty

  atest("a batch over a locked version reads and writes what one over free ones does"):
    audited: audit =>
      for
        f <- setup()
        all <- fourOfEach(f, "a", "b")
        _ <- f.lock("b", all(1)(1), OnHold)
        counting = new CountingRegistry(f.gateway.service)
        costs <- each(List(2, 1)): place =>
          val ids = Vector("a", "b").zip(all).map((key, some) => mention(key, id(some(place))))
          counting.costOf(audit)(deleteMany(new Batches(f, Some(counting)), ids))
      yield
        costs.map(_._2.map(_.isRight)) shouldBe Vector(Vector(true, true), Vector(true, false))
        costs.map((cost, _) => (cost.records, cost.states, cost.index, cost.versions, cost.transactions.size))
          .distinct shouldBe Vector((2, 0, 1, 1, 1))

  tested("a key without a version gets its marker over a locked version"): f =>
    for
      all <- fourOfEach(f, "a", "b")
      _ <- each(List("a", "b").zip(all))((key, some) => f.lock(key, some(0), OnHold))
      store = new Batches(f)
      answers <- deleteMany(store, Vector(mention("a"), mention("b")))
      left <- each(List("a", "b"))(f.shape(_, seeds))
    yield
      answers.map(_.map(_.deleteMarker)) shouldBe Vector(Right(true), Right(true))
      left.distinct shouldBe Vector(Vector("id" -> 0, "id" -> 4, "id" -> 3, "id" -> 2, "null" -> 1))
      checkOneAttempt(store, keys = 2)

  // -- What the mentions are answered --

  tested("each mention of a locked version is answered as by a DELETE: its check, its condition, then the lock"): f =>
    val refused = Left(S3Error.AccessDenied())
    val authorize = (named: ObjectIdentifier) =>
      if named.condition.exists(_.etag.contains("refused")) then (_: BucketAccess) => refused else Authorize.Always
    val Refused = Some(DeleteCondition(etag = Some("refused"), size = Some(99)))
    for
      versions <- four(f)
      _ <- each(List(0, 3))(place => f.lock("k", versions(place), OnHold))
      (current, free) = (id(versions(0)), id(versions(1)))
      ids = Vector(mention("k", current, Refused), mention("k", current), mention("k", Null, OtherSize),
        mention("k", current), mention("k", free, OtherSize), mention("k", current, OtherSize), mention("k", Null),
        mention("k", free), mention("k", free), mention("k", Null))
      store = new Batches(f)
      answers <- deleteMany(store, ids, authorize)
      left <- f.shape("k", seeds)
    yield
      answers shouldBe
        Vector(refused, denied, unmet, denied, unmet, unmet, denied, removed(free), ok, denied)
      left shouldBe Vector("id" -> 4, "id" -> 2, "null" -> 1)
      checkOneAttempt(store)

  tested("a key named with and without a locked version: the marker is put, and the version stays"): f =>
    for
      versions <- four(f)
      _ <- each(List(1, 2))(place => f.lock("k", versions(place), if place == 1 then OnHold else until(Governance)))
      ids = Vector(mention("k", id(versions(1))), mention("k"), mention("k", id(versions(1))),
        mention("k", id(versions(2))))
      answers <- deleteMany(f.store, ids, bypass = Bypass)
      left <- f.shape("k", seeds)
    yield
      answers.patch(1, Nil, 1) shouldBe Vector(denied, denied, removed(id(versions(2))))
      answers(1).map(_.deleteMarker) shouldBe Right(true)
      left shouldBe Vector("id" -> 0, "id" -> 4, "id" -> 3, "null" -> 1)

  // -- Governance --

  /** Locks, and whether they keep a version, without and with the bypass of governance */
  private val locks = Vector[(ObjectLock, Boolean, Boolean)](
    (until(Governance), true, false),
    (until(Compliance), true, true),
    (OnHold, true, true),
    (until(Governance).copy(hold = Some(LegalHold.On)), true, true),
    (until(Compliance, -1), false, false),
    (ObjectLock(hold = Some(LegalHold.Off)), false, false))

  for (what, bypass, keeps) <- List[(String, BypassGovernance, ((ObjectLock, Boolean, Boolean)) => Boolean)](
      ("without the bypass", _ => false, _._2),
      ("with the bypass, governance alone goes", _.owner == AmoebaS3Suite.Owner, _._3))
  do
    tested(s"what each lock keeps, $what"): f =>
      val named = keys(locks.size)
      for
        all <- fourOfEach(f, named*)
        _ <- each(named.indices)(i => f.lock(named(i), all(i)(1), locks(i)._1))
        other = all(0)(2)
        _ <- f.lock(named(0), other, locks(0)._1)
        store = new Batches(f)
        answers <- deleteMany(store, named.indices.map(i => mention(named(i), id(all(i)(1)))), bypass = bypass)
        left <- each(named)(f.versionsOf)
        // One identifier alone goes another way
        alone <- deleteMany(f.store, Vector(mention(named(0), id(other))), bypass = bypass)
      yield
        for i <- named.indices do
          answers(i) shouldBe (if keeps(locks(i)) then denied else removed(id(all(i)(1))))
          left(i) should have size (if keeps(locks(i)) then 4 else 3)
        alone shouldBe Vector(if keeps(locks(0)) then denied else removed(id(other)))
        checkOneAttempt(store, keys = named.size)

  tested("the bypass is asked of the bucket's record as each attempt reads it"): f =>
    val other = ByteString.copyFrom(new Array[Byte](31)).concat(ByteString.copyFrom(Array[Byte](1)))
    for
      versions <- four(f)
      _ <- f.lock("k", versions(1), until(Governance))
      store = new Batches(f)
      _ = store.atBatch = once(f.changeRecord(_.withOwner(other)).flatMap(_ => Future.failed(failure())))
      answers <- deleteMany(store, versions.slice(1, 3).map(v => mention("k", id(v))),
        bypass = _.owner == AmoebaS3Suite.Owner)
      left <- f.shape("k", seeds)
    yield
      answers shouldBe Vector(denied, removed(id(versions(2))))
      left shouldBe Vector("id" -> 4, "id" -> 3, "null" -> 1)
      store.batches should have size 2

  // -- Races --

  // Once the changes are staged the trees require what they read for them. Before that only the batch's own revisions
  // tell
  for
    (what, place) <- List("current" -> 0, "archived" -> 2)
    (isStaged, isUnknown) <- List((false, false), (true, false), (true, true))
  do
    tested(s"the $what version, locked ${if isStaged then "once its batch is staged" else "as its batch is judged"}, " +
        "stays, and the rest goes" + (if isUnknown then ", the outcome of the first attempt unknown" else "")): f =>
      for
        all <- fourOfEach(f, "a", "k")
        versions = all(1)
        store = new Batches(f)
        locking = once(f.lock("k", versions(place), OnHold)
          .flatMap(_ => if isUnknown then Future.failed(unknown()) else Future.unit))
        _ =
          if isStaged then store.atBatch = locking
          else if place == 0 then store.beforeIndexWrite = locking
          else store.beforeArchiveWrite = locking
        ids = mention("a", id(all(0)(0))) +: versions.take(3).map(v => mention("k", id(v)))
        answers <- deleteMany(store, ids)
        left <- each(List("a", "k"))(f.shape(_, seeds))
      yield
        answers shouldBe ids.map(named => removed(named.versionId))
          .updated(1 + place, if isUnknown then unavailable else denied)
        left shouldBe Vector(Vector("id" -> 3, "id" -> 2, "null" -> 1), Vector("id" -> (4 - place), "null" -> 1))
        // Two keys, and then the same again
        store.reads shouldBe 4
        store.aside shouldBe empty

  tested("a batch of unknown outcome that committed is answered as made, beside what was locked before it"): f =>
    for
      all <- fourOfEach(f, "a", "k")
      _ <- f.lock("k", all(1)(1), OnHold)
      ids = mention("a", id(all(0)(0))) +: all(1).take(3).map(v => mention("k", id(v)))
      store = new Batches(f)
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(_ => true)
      answers <- deleteMany(store, ids)
      left <- f.shape("k", seeds)
    yield
      net.pendingUnknownCommits shouldBe 0
      answers shouldBe ids.map(named => removed(named.versionId)).updated(2, denied)
      left shouldBe Vector("id" -> 3, "null" -> 1)
      store.batches should have size 1

  tested("a tombstone of an attempt of unknown outcome proves what it removed, though a version was locked since"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- f.put("a", bytesOf(10, 1))
      _ <- each(1 to 2)(seed => f.put("k", bytesOf(10, seed)))
      _ <- f.turnLocksOn()
      all <- f.versions
      store = new Batches(f)
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(_ => true)
      _ = readingAgain(store, 2)(f.versionsOf("k").flatMap(some => f.lock("k", some.head, OnHold)))
      ids = List("a", "k").map(key => mention(key, id(all(key).head)))
      answers <- deleteMany(store, ids)
      left <- f.shape("k", seeds)
    yield
      net.pendingUnknownCommits shouldBe 0
      answers shouldBe ids.map(named => removed(named.versionId))
      left shouldBe Vector("id" -> 1)
      store.batches should have size 1

  tested("a clock that steps back while a batch is judged and planned has a locked version read again, and kept"): f =>
    val date = Instant.now().plusSeconds(3600)
    val steps = 0 to 8
    for
      all <- fourOfEach(f, (keys(steps.size) ++ keys(steps.size).map("free" + _))*)
      _ <- each(steps)(n => f.lock(keys(steps.size)(n), all(n)(1), ObjectLock(Some(ObjectRetention(Compliance, date)))))
      outcomes <- each(steps): n =>
        val key = keys(steps.size)(n)
        val store = new Batches(f)
        val asked = new AtomicInteger
        // Past the date until it was asked n times
        f.gateway.lockClock = () => date.toEpochMilli - (if asked.incrementAndGet() > n then 1 else 0)
        for
          answers <- deleteMany(store, Vector(mention("free" + key, Null), mention(key, id(all(n)(1)))))
          left <- f.versionsOf(key)
        yield
          store.aside shouldBe empty
          store.batches should have size 1
          answers(0) shouldBe removed(Null)
          answers(1) shouldBe (if left.size == 4 then denied else removed(id(all(n)(1))))
          (left.size == 4, store.reads)
    yield
      // Two keys are read in two runs: at once found locked, found so when read again, and never
      outcomes should contain ((true, 2))
      outcomes should contain ((true, 4))
      outcomes should contain ((false, 2))

  // -- What cannot be read --

  atest("damaged versions count as locked, bypass or not, and each is logged once"):
    val names = Vector("batch-garbage", "batch-current", "batch-fields", "batch-retention", "batch-free")
    audited: _ =>
      for
        f <- setup()
        all <- fourOfEach(f, names*)
        _ <- f.overwriteArchived(names(0), all(0)(1).id, Garbage)
        _ <- f.changeValue(names(2), all(2)(1))(unknowns.toMap.apply("its entry"))
        _ <- f.changeEntry(names(3), all(3)(1))(_.withRetainUntilMillis(5))
        _ <- f.overwrite(names(1), Garbage)
        store = new Batches(f)
        ids = names.zip(all).map((key, some) => mention(key, if key == names(1) then Null else id(some(1))))
        (answers, lines) <- errorsWith("batch-")(deleteMany(store, ids, bypass = Bypass))
        current <- f.inIndex(names(1))
        archived <- f.archived
      yield
        answers shouldBe Vector(denied, denied, denied, denied, removed(ids(4).versionId))
        for name <- names.init do lines.count(_.contains(s"of $name in bucket $Bucket")) shouldBe 1
        current shouldBe Garbage
        archived.map(_._1).toSet shouldBe all.flatMap(_.tail).map(_.id).toSet - all(4)(1).id
        checkOneAttempt(store, keys = names.size)

  atest("null and the readable id of a damaged current value name one version, and both are denied"):
    audited: _ =>
      for
        f <- setup()
        versions <- four(f)
        entry = versions.head.entry
        damaged = versions.head.value.withEntry(entry.copy(writeId = entry.writeId.substring(0, 3))).toByteArray
        _ <- f.overwrite("k", damaged)
        answers <- deleteMany(f.store, Vector(mention("k", Null), mention("k", id(versions.head)), mention("k", Null),
          mention("k", id(versions(1)))), bypass = Bypass)
        current <- f.inIndex("k")
        archived <- f.archived
      yield
        answers shouldBe Vector(denied, denied, denied, removed(id(versions(1))))
        current shouldBe damaged
        archived.map(_._1) shouldBe versions.drop(2).map(_.id)
