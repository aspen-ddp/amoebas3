package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.IndexValue
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.Enabled
import io.github.aspen_ddp.asyncs3.storage.RetentionMode.{Compliance, Governance}

import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.concurrent.Future
import scala.util.Success

/** Changes of the retention and the legal hold of a version, wherever it is */
class ObjectLockChangesSuite extends VersionFixtures:

  private val Null = Some(VersionIds.Null)
  private val NoVersion = "0" * 32
  private val Bypass: BypassGovernance = _ => true
  private val NoBypass: BypassGovernance = _ => false
  private val OnHold = ObjectLock(hold = Some(LegalHold.On))

  private def small(seed: Int): Array[Byte] = bytesOf(10, seed)

  private def seams(f: Fixture): VersionSeams = f.store.asInstanceOf[VersionSeams]

  private def inDays(days: Int): Instant = Instant.now().truncatedTo(ChronoUnit.MILLIS).plus(days, ChronoUnit.DAYS)

  private val sooner = inDays(3000)
  private val at = inDays(3300)
  private val later = inDays(3600)
  private val passed = inDays(-1)

  private def retained(mode: RetentionMode, until: Instant = at): ObjectLock =
    ObjectLock(Some(ObjectRetention(mode, until)))

  private def retain(f: Fixture, mode: RetentionMode, until: Instant, id: Option[String] = None,
                     bypass: BypassGovernance = NoBypass): Future[Option[String]] =
    f.store.putRetention(
      PutObjectRetentionRequest(Authorize.Always, Bucket, "k", ObjectRetention(mode, until), bypass, id))

  private def hold(f: Fixture, status: LegalHold, id: Option[String] = None): Future[Option[String]] =
    f.store.putLegalHold(PutObjectLegalHoldRequest(Authorize.Always, Bucket, "k", status, id))

  /** `k` with the null version 1 and then 2 and 3, under ids, in a bucket that then gets Object Lock: the current one,
    * the archived one and the null one
    */
  private def threeVersions(f: Fixture): Future[Vector[Stored]] =
    for
      _ <- f.put("k", small(1))
      _ <- f.turn(Enabled)
      _ <- f.put("k", small(2))
      _ <- f.put("k", small(3))
      _ <- f.turnLocksOn()
      versions <- f.versionsOf("k")
    yield versions

  private val Places = List("current" -> 0, "archived" -> 1, "null" -> 2)

  private def shown(version: Stored): Some[String] = Some(Versions.shownId(version.value))

  /** The version that is where `version` was, or has its id */
  private def reread(f: Fixture, version: Stored): Future[Stored] =
    f.versionsOf("k").map(_.find(_.id == version.id).get)

  private def lockOf(f: Fixture, version: Stored): Future[ObjectLock] =
    reread(f, version).map(found => EntryLocks.of(found.entry))

  /** `value` without what the changes change */
  private def restOf(value: IndexValue): IndexValue =
    val none = IndexValue.ObjectEntry.defaultInstance
    value.withEntry(value.getEntry.copy(retentionMode = none.retentionMode,
      retainUntilMillis = none.retainUntilMillis, legalHold = none.legalHold))

  private def indexRevision(f: Fixture) = f.index.map(_.find(_._1 == "k").get._3)

  // -- The rules --

  /** What a version has, what is asked, and whether that is taken without the bypass, and with it */
  private val rows = List[(Option[ObjectRetention], RetentionMode, Instant, Boolean, Boolean)](
    (None, Governance, sooner, true, true),
    (None, Compliance, sooner, true, true),
    (Some(ObjectRetention(Governance, passed)), Compliance, sooner, true, true),
    (Some(ObjectRetention(Compliance, passed)), Governance, sooner, true, true),
    (Some(ObjectRetention(Governance, at)), Governance, at, true, true),
    (Some(ObjectRetention(Governance, at)), Governance, later, true, true),
    (Some(ObjectRetention(Compliance, at)), Compliance, at, true, true),
    (Some(ObjectRetention(Compliance, at)), Compliance, later, true, true),
    (Some(ObjectRetention(Governance, at)), Governance, sooner, false, true),
    (Some(ObjectRetention(Governance, at)), Compliance, sooner, false, true),
    (Some(ObjectRetention(Governance, at)), Compliance, at, false, true),
    (Some(ObjectRetention(Governance, at)), Compliance, later, false, true),
    (Some(ObjectRetention(Compliance, at)), Compliance, sooner, false, false),
    (Some(ObjectRetention(Compliance, at)), Governance, sooner, false, false),
    (Some(ObjectRetention(Compliance, at)), Governance, at, false, false),
    (Some(ObjectRetention(Compliance, at)), Governance, later, false, false))

  for (name, place) <- Places do
    tested(s"every change of the retention of the $name version goes by the rules, and nothing else of it changes"):
      f =>
        for
          versions <- threeVersions(f)
          version = versions(place)
          _ <- each(for row <- rows; bypass <- List(false, true) yield (row, bypass)): (row, bypass) =>
            val (held, mode, until, plain, bypassing) = row
            val before = ObjectLock(held, Some(LegalHold.Off))
            val asked = ObjectRetention(mode, until)
            val taken = if bypass then bypassing else plain
            for
              _ <- f.lock("k", version, before)
              was <- f.versionsOf("k")
              outcome <- retain(f, mode, until, shown(version), if bypass then Bypass else NoBypass)
                .map(Right(_)).recover(Left(_))
              now <- f.versionsOf("k")
            yield
              withClue(s"$held, $asked, bypass $bypass: "):
                now.map(_.id) shouldBe was.map(_.id)
                now.patch(place, Nil, 1) shouldBe was.patch(place, Nil, 1)
                restOf(now(place).value) shouldBe restOf(was(place).value)
                if taken then
                  outcome shouldBe Right(shown(version))
                  EntryLocks.of(now(place).entry) shouldBe before.copy(retention = Some(asked))
                else
                  outcome.left.map(_.getClass) shouldBe Left(classOf[S3Error.AccessDenied])
                  now shouldBe was
        yield ()

    tested(s"a hold of the $name version is set and lifted whatever its retention, and nothing else of it changes"):
      f =>
        for
          versions <- threeVersions(f)
          version = versions(place)
          _ <- each(List(ObjectLock.None, retained(Governance), retained(Compliance), retained(Compliance, passed))):
            lock =>
              for
                _ <- f.lock("k", version, lock)
                was <- f.versionsOf("k")
                _ <- each(List(LegalHold.Off, LegalHold.On, LegalHold.Off)): status =>
                  for
                    answered <- hold(f, status, shown(version))
                    now <- f.versionsOf("k")
                  yield
                    withClue(s"$lock, $status: "):
                      answered shouldBe shown(version)
                      EntryLocks.of(now(place).entry) shouldBe lock.copy(hold = Some(status))
                      restOf(now(place).value) shouldBe restOf(was(place).value)
                      now.patch(place, Nil, 1) shouldBe was.patch(place, Nil, 1)
              yield ()
        yield ()

  tested("a date that is not to come by the gateway's lock clock is InvalidArgument, whatever the version has"): f =>
    for
      versions <- threeVersions(f)
      past <- retain(f, Governance, passed, bypass = Bypass).failed
      _ = f.gateway.lockClock = () => later.toEpochMilli
      atOnce <- retain(f, Compliance, later).failed
      same <- f.lock("k", versions(0), retained(Compliance)).flatMap(_ => retain(f, Compliance, at).failed)
      lock <- lockOf(f, versions(0))
    yield
      all(List(past, atOnce, same)) shouldBe an[S3Error.InvalidArgument]
      lock shouldBe retained(Compliance)

  tested("what a version has already is not written, wherever it is, and its id answered"): f =>
    for
      versions <- threeVersions(f)
      _ <- each(versions): version =>
        f.lock("k", version, ObjectLock(Some(ObjectRetention(Compliance, at)), Some(LegalHold.On)))
      before <- f.versionsOf("k")
      revision <- indexRevision(f)
      _ = seams(f).atPrepared = _ => fail("it is written")
      answers <- each(versions): version =>
        retain(f, Compliance, at, shown(version)).zip(hold(f, LegalHold.On, shown(version)))
      plain <- retain(f, Compliance, at)
      after <- f.versionsOf("k")
      revisionAfter <- indexRevision(f)
    yield
      answers shouldBe versions.map(v => (shown(v), shown(v)))
      plain shouldBe shown(versions(0))
      after shouldBe before
      revisionAfter shouldBe revision

  tested("a change without a version id is of the current one, and no marker, missing version or no id is changed"):
    f =>
      def refusals(id: Option[String]): Future[Vector[Throwable]] =
        each(List(() => retain(f, Governance, at, id), () => hold(f, LegalHold.On, id)))(_().failed)
      for
        versions <- threeVersions(f)
        changed <- retain(f, Governance, at)
        held <- hold(f, LegalHold.On)
        current <- lockOf(f, versions(0))
        absent <- refusals(Some(NoVersion))
        noId <- refusals(Some("x"))
        marker <- f.remove("k").map(_.versionId)
        was <- f.versions
        plain <- refusals(None)
        named <- refusals(marker)
        now <- f.versions
      yield
        List(changed, held) shouldBe List(shown(versions(0)), shown(versions(0)))
        current shouldBe ObjectLock(Some(ObjectRetention(Governance, at)), Some(LegalHold.On))
        all(absent) shouldBe S3Error.NoSuchVersion("k", NoVersion)
        all(noId) shouldBe an[S3Error.InvalidArgument]
        all(plain) shouldBe S3Error.NoSuchKey("k", marker = marker)
        all(named) shouldBe a[S3Error.DeleteMarkerRead]
        now shouldBe was

  tested("the bypass is asked of the access that the bucket's record gives"): f =>
    val asked = new AtomicReference[List[BucketAccess]](Nil)
    for
      versions <- threeVersions(f)
      _ <- f.lock("k", versions(0), retained(Governance))
      _ <- retain(f, Governance, sooner, bypass = access =>
        asked.updateAndGet(access :: _)
        access.objectLock)
      lock <- lockOf(f, versions(0))
    yield
      asked.get.map(_.owner).distinct shouldBe List(Owner)
      lock shouldBe retained(Governance, sooner)

  // -- Damage, fields that are not known, room --

  private val damagedRetentions = List[(String, IndexValue.ObjectEntry => IndexValue.ObjectEntry)](
    "a mode that is not known" -> (_.copy(retentionMode = codec.RetentionMode.Unrecognized(7),
      retainUntilMillis = 5)),
    "a mode without a date" -> (_.copy(retentionMode = codec.RetentionMode.RETENTION_GOVERNANCE,
      retainUntilMillis = 0)),
    "a date without a mode" -> (_.copy(retentionMode = codec.RetentionMode.RETENTION_NONE, retainUntilMillis = 5)),
    "a date before 1970" -> (_.copy(retentionMode = codec.RetentionMode.RETENTION_COMPLIANCE,
      retainUntilMillis = -5)))

  private def rawRetention(entry: IndexValue.ObjectEntry) = (entry.retentionMode, entry.retainUntilMillis)

  for (what, damage) <- damagedRetentions; (name, place) <- Places do
    tested(s"a retention of the $name version that has $what cannot be changed, and a change of the hold leaves it"):
      f =>
        for
          versions <- threeVersions(f)
          version = versions(place)
          _ <- f.changeEntry("k", version)(damage)
          was <- reread(f, version)
          // A damaged one counts as lasting until NoEnd, which a request can ask for, and go beyond
          dates = List(later, EntryLocks.NoEnd, EntryLocks.NoEnd.plusMillis(999))
          asked = for mode <- List(Governance, Compliance); until <- dates; bypass <- List(Bypass, NoBypass)
          yield (mode, until, bypass)
          (refused, logged) <- errorsWith("retention of version"):
            each(asked)((mode, until, bypass) => retain(f, mode, until, shown(version), bypass).transform(Success(_)))
          unchanged <- reread(f, version)
          _ <- hold(f, LegalHold.On, shown(version))
          _ <- hold(f, LegalHold.Off, shown(version))
          held <- reread(f, version)
        yield
          for (outcome, request) <- refused.zip(asked) do
            withClue(s"${request._1} until ${request._2}: "):
              outcome.failed.toOption.map(_.getClass) shouldBe Some(classOf[S3Error.AccessDenied])
          logged should not be empty
          unchanged shouldBe was
          rawRetention(held.entry) shouldBe rawRetention(was.entry)
          EntryLocks.of(held.entry).hold shouldBe Some(LegalHold.Off)

  for status <- LegalHold.values do
    tested(s"a damaged hold can be set ${status.name}, and a change of the retention leaves it"): f =>
      val damaged = codec.LegalHold.Unrecognized(7)
      for
        versions <- threeVersions(f)
        _ <- each(versions)(f.changeEntry("k", _)(_.copy(legalHold = damaged)))
        _ <- each(versions)(version => retain(f, Governance, at, shown(version)))
        retainedNow <- f.versionsOf("k")
        _ <- each(versions)(version => hold(f, status, shown(version)))
        now <- f.versionsOf("k")
      yield
        retainedNow.map(_.entry.legalHold) shouldBe Vector.fill(3)(damaged)
        now.map(v => EntryLocks.of(v.entry)) shouldBe
          Vector.fill(3)(ObjectLock(Some(ObjectRetention(Governance, at)), Some(status)))

  tested("an entry with fields that are not known keeps them, and stays locked, whatever is changed"): f =>
    for
      versions <- threeVersions(f)
      _ <- f.changeEntry("k", versions(1))(_.copy(unknownFields = Unknown))
      _ <- retain(f, Governance, at, shown(versions(1)))
      _ <- hold(f, LegalHold.Off, shown(versions(1)))
      found <- reread(f, versions(1))
      refused <- f.remove("k", shown(versions(1)), bypass = Bypass).failed
    yield
      found.entry.unknownFields shouldBe Unknown
      refused shouldBe ObjectLockRules.refusal

  tested("a version too full for a lock when Object Lock was turned on is given none: InvalidRequest"): f =>
    def tag(length: Int): Future[Option[String]] = f.tagged("k", None, "v" -> "x" * length)
    val tooLong = 16000
    for
      _ <- f.put("k", small(1))
      _ <- f.turn(Enabled)
      err <- tag(tooLong).failed
      numbers = "(\\d+) bytes, of at most (\\d+)".r.findFirstMatchIn(err.getMessage).get
      _ <- tag(tooLong - (numbers.group(1).toInt - numbers.group(2).toInt))
      _ <- f.turnLocksOn()
      was <- f.versions
      refused <- each(List(() => retain(f, Governance, at), () => hold(f, LegalHold.On)))(_().failed)
      now <- f.versions
    yield
      all(refused) shouldBe an[S3Error.InvalidRequest]
      now shouldBe was

  // -- Changes at once --

  /** Runs `move` once, when the next change of a version in the index, or in the versions tree, is staged */
  private def meanwhile(f: Fixture, archived: Boolean)(move: => Future[Any]): AtomicBoolean =
    val done = new AtomicBoolean
    val once: Int => Future[Any] = _ => if done.compareAndSet(false, true) then move else Future.unit
    if archived then seams(f).beforeArchiveWrite = once else seams(f).beforeIndexWrite = once
    done

  /** A retention asked for: its mode, date and bypass */
  private type Asked = (RetentionMode, Instant, BypassGovernance)

  /** What a version has, what is asked first, what is asked while that is under way, and whether the first is taken
    * after the second, which always is
    */
  private val races = List[(String, ObjectLock, Asked, Asked, Boolean)](
    ("a shortening with bypass, overtaken by an extension", retained(Governance), (Governance, sooner, Bypass),
      (Governance, later, NoBypass), true),
    ("an extension, overtaken by a shortening with bypass", retained(Governance), (Governance, later, NoBypass),
      (Governance, sooner, Bypass), true),
    ("a shortening with bypass, overtaken by compliance", retained(Governance), (Governance, sooner, Bypass),
      (Compliance, later, Bypass), false),
    ("an extension, overtaken by compliance", retained(Governance), (Governance, later, NoBypass),
      (Compliance, sooner, Bypass), false),
    ("a shorter compliance, overtaken by a longer one", retained(Compliance, sooner), (Compliance, at, Bypass),
      (Compliance, later, NoBypass), false))

  for (what, has, first, second, taken) <- races; (name, place) <- List("current" -> 0, "archived" -> 1) do
    tested(s"$what, of the $name version: the outcome is that of one order"): f =>
      for
        versions <- threeVersions(f)
        id = shown(versions(place))
        _ <- f.lock("k", versions(place), has)
        done = meanwhile(f, archived = place > 0)(retain(f, second._1, second._2, id, second._3))
        outcome <- retain(f, first._1, first._2, id, first._3).map(Right(_)).recover(Left(_))
        lock <- lockOf(f, versions(place))
      yield
        done.get shouldBe true
        if taken then
          outcome shouldBe Right(id)
          lock shouldBe retained(first._1, first._2)
        else
          outcome.left.map(_.getClass) shouldBe Left(classOf[S3Error.AccessDenied])
          lock shouldBe retained(second._1, second._2)

  for (name, place) <- List("current" -> 0, "archived" -> 1) do
    tested(s"a hold and a retention of the $name version set at once are both there"): f =>
      for
        versions <- threeVersions(f)
        id = shown(versions(place))
        done = meanwhile(f, archived = place > 0)(hold(f, LegalHold.On, id))
        _ <- retain(f, Governance, at, id)
        lock <- lockOf(f, versions(place))
      yield
        done.get shouldBe true
        lock shouldBe ObjectLock(Some(ObjectRetention(Governance, at)), Some(LegalHold.On))

    tested(s"a hold put on the $name version under its DELETE keeps it"): f =>
      for
        versions <- threeVersions(f)
        id = shown(versions(place))
        store = new VersionSeams(f.gateway, f.buckets)
        _ = store.atPrepared = n => if n == 1 then hold(f, LegalHold.On, id) else Future.unit
        refused <- f.through(store).remove("k", id).failed
        lock <- lockOf(f, versions(place))
      yield
        refused shouldBe ObjectLockRules.refusal
        lock shouldBe OnHold

  // -- Unknown outcomes --

  /** A change of the version `id`: its name, what it starts from, the change, what that makes of the lock, and another
    * change
    */
  private case class Change(name: String, from: ObjectLock, make: (Fixture, Option[String]) => Future[Option[String]],
                            made: ObjectLock, otherwise: (Fixture, Option[String]) => Future[Any],
                            other: ObjectLock)

  private val changes = List(
    Change("a shortening of the retention with bypass", retained(Governance),
      (f, id) => retain(f, Governance, sooner, id, Bypass), retained(Governance, sooner),
      (f, id) => retain(f, Compliance, later, id, Bypass), retained(Compliance, later)),
    Change("compliance in place of governance", retained(Governance),
      (f, id) => retain(f, Compliance, at, id, Bypass), retained(Compliance),
      (f, id) => retain(f, Compliance, later, id, Bypass), retained(Compliance, later)),
    Change("a hold", ObjectLock.None, (f, id) => hold(f, LegalHold.On, id), OnHold,
      (f, id) => hold(f, LegalHold.Off, id), ObjectLock(hold = Some(LegalHold.Off))))

  /** What is done to the version once an attempt to change it ended, its outcome unknown */
  private val Afterwards = List("nothing", "a write of the key", "changed otherwise", "deleted")

  for
    change <- changes
    (where, place, isNamed) <- List(("archived", 1, true), ("current", 0, true), ("current, not named,", 0, false))
    committed <- List(true, false)
  do
    tested(s"${change.name} of the $where version, its outcome unknown, that " +
        s"${if committed then "committed" else "did not commit"}: found as wanted it is answered as made, and else " +
        "only made again if nothing changed"): f =>
      each(Afterwards): then_ =>
        for
          // The versions of the last run go, locked or not
          old <- f.versionsOf("k")
          _ <- each(old)(f.lock("k", _, ObjectLock.None))
          _ <- f.removeAll()
          _ <- f.put("k", small(1))
          _ <- f.turn(Enabled)
          _ <- f.put("k", small(2))
          _ <- f.put("k", small(3))
          _ <- if old.isEmpty then f.turnLocksOn() else Future.unit
          versions <- f.versionsOf("k")
          version = versions(place)
          id = shown(version)
          _ <- f.lock("k", version, change.from)
          _ <- waitForTransactionsToComplete()
          store = new VersionSeams(f.gateway, f.buckets)
          _ =
            if committed then net.reportCommitAsUnknown(removes("k", version.id))
            else store.atPrepared = n => if n == 1 then Future.failed(unknown()) else Future.unit
          // The retry's read
          _ = store.beforeIndexRead = n =>
            if n != 2 then Future.unit
            else then_ match
              case "a write of the key" => f.put("k", small(4))
              case "changed otherwise" => change.otherwise(f, id)
              case "deleted" =>
                reread(f, version).flatMap(f.lock("k", _, ObjectLock.None)).flatMap(_ => f.remove("k", id))
              case _ => Future.unit
          outcome <- change.make(f.through(store), if isNamed then id else None).map(Right(_)).recover(Left(_))
          pending = net.pendingUnknownCommits
          now <- f.versionsOf("k")
          lock = now.find(_.id == version.id).map(v => EntryLocks.of(v.entry))
          others = now.filterNot(_.id == version.id).map(v => EntryLocks.of(v.entry))
        yield
          withClue(s"$then_: "):
            pending shouldBe 0
            all(others) shouldBe ObjectLock.None
            // It changed neither place nor revision
            val isUntouched = then_ == "nothing" || (then_ == "a write of the key" && place > 0)
            val isGone = then_ == "deleted"
            val isOther = then_ == "changed otherwise"
            // The other change, of a lock that the attempt did not commit, is of what the version had
            val isMade = !isGone && !isOther && (committed || isUntouched)
            outcome shouldBe (if isMade then Right(id) else Left(S3Error.ServiceUnavailable()))
            lock shouldBe (if isGone then None else if isOther then Some(change.other)
              else if isMade then Some(change.made) else Some(change.from))

  for committed <- List(true, false) do
    tested(s"a retention of unknown outcome, ${if committed then "committed" else "not committed"}, whose date has " +
        "passed by the retry is ServiceUnavailable, not refused"): f =>
      for
        versions <- threeVersions(f)
        _ <- waitForTransactionsToComplete()
        store = new VersionSeams(f.gateway, f.buckets)
        _ =
          if committed then net.reportCommitAsUnknown(writes("k"))
          else store.atPrepared = n => if n == 1 then Future.failed(unknown()) else Future.unit
        _ = store.beforeIndexRead = n =>
          if n == 2 then f.gateway.lockClock = () => later.toEpochMilli
          Future.unit
        failed <- retain(f.through(store), Governance, at).failed
        lock <- lockOf(f, versions(0))
      yield
        failed shouldBe S3Error.ServiceUnavailable()
        lock shouldBe (if committed then retained(Governance) else ObjectLock.None)

  // -- Costs --

  atest("a change of a lock reads and writes what a change of tags does"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        f = Fixture(base.gateway, buckets, base.record)
        versions <- threeVersions(f)
        // The last is of the current version again, so each asks for what that does not have yet
        rounds = List((shown(versions(1)), later, LegalHold.On), (shown(versions(0)), later, LegalHold.On),
          (None, later.plusSeconds(1), LegalHold.Off))
        costs <- each(rounds): (id, until, asked) =>
          for
            (tags, _) <- buckets.costOf(audit)(f.tagged("k", id, "a" -> s"$id"))
            (retention, _) <- buckets.costOf(audit)(retain(f, Governance, until, id))
            (status, _) <- buckets.costOf(audit)(hold(f, asked, id))
            (again, _) <- buckets.costOf(audit)(hold(f, asked, id))
          yield (tags, retention, status, again)
      yield
        for (tags, retention, status, again) <- costs do
          retention shouldBe tags
          status shouldBe tags
          again.transactions shouldBe empty
        succeed
