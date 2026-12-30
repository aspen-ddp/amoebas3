package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry}
import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue, Versioning}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.Enabled
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import scalapb.UnknownFieldSet

import java.time.Instant
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.concurrent.Future

/** The DELETE of one version that is locked, or may be, and what a write or a delete without a version does over it */
class ObjectLockDeleteSuite extends VersionFixtures:

  private val Null = Some(VersionIds.Null)
  private val Garbage = Array[Byte](-1, -1, -1)
  private val OnHold = ObjectLock(hold = Some(LegalHold.On))
  private val Unmet = Some(DeleteCondition(etag = Some("other")))
  private val Bypass: BypassGovernance = _ => true
  private val Unknown = UnknownFieldSet(Map(100 -> UnknownFieldSet.Field(varint = Seq(1L))))

  private val seeds: Map[Seq[Byte], Int] = (1 to 9).map(seed => bytesOf(10, seed).toSeq -> seed).toMap

  private def put(f: Fixture, key: String, seed: Int): Future[ObjectInfo] = f.put(key, bytesOf(10, seed))

  private def shown(version: Stored): Option[String] = Some(Versions.shownId(version.value))

  /** Leaves three versions of each of `keys`, the oldest the null version, in a bucket that then gets Object Lock */
  private def threeOfEach(f: Fixture, keys: String*): Future[Unit] =
    for
      _ <- each(keys)(put(f, _, 1))
      _ <- f.turn(Enabled)
      _ <- each(keys)(key => put(f, key, 2).flatMap(_ => put(f, key, 3)))
      _ <- f.turnLocksOn()
    yield ()

  private def threeVersions(f: Fixture, key: String = "k"): Future[Vector[Stored]] =
    threeOfEach(f, key).flatMap(_ => f.versionsOf(key))

  private val AllThree = Vector("id" -> 3, "id" -> 2, "null" -> 1)

  private def seamed(f: Fixture): (VersionSeams, Fixture) =
    val seams = new VersionSeams(f.gateway, f.buckets)
    (seams, f.through(seams))

  private def once(action: => Future[Any]): Int => Future[Any] = n => if n == 1 then action else Future.unit

  // -- What a lock keeps --

  private def until(mode: RetentionMode, seconds: Long): Option[ObjectRetention] =
    Some(ObjectRetention(mode, Instant.now().plusSeconds(seconds)))

  import RetentionMode.{Compliance, Governance}

  /** A lock, and whether it keeps a version from a DELETE, without and with the bypass of governance */
  private val locks = List[(String, ObjectLock, Boolean, Boolean)](
    ("no lock", ObjectLock.None, false, false),
    ("governance", ObjectLock(until(Governance, 3600)), true, false),
    ("compliance", ObjectLock(until(Compliance, 3600)), true, true),
    ("governance that has passed", ObjectLock(until(Governance, -1)), false, false),
    ("compliance that has passed", ObjectLock(until(Compliance, -1)), false, false),
    ("a hold", OnHold, true, true),
    ("a hold after its retention", ObjectLock(until(Compliance, -1), Some(LegalHold.On)), true, true),
    ("a hold lifted", ObjectLock(hold = Some(LegalHold.Off)), false, false))

  for (what, lock, keeps, keepsFromBypass) <- locks; (name, place) <- List("current" -> 0, "archived" -> 1, "null" -> 2)
  do
    tested(s"a DELETE of the $name version with $what, without and with bypass"): f =>
      // Without its lock the first deletes it, so each has a key of its own
      def outcome(key: String, bypass: BypassGovernance, isKept: Boolean): Future[Unit] =
        for
          versions <- f.versionsOf(key)
          _ <- f.lock(key, versions(place), lock)
          id = shown(versions(place))
          unmet <- f.remove(key, id, Unmet, bypass).failed
          answer <- f.remove(key, id, bypass = bypass).transform(scala.util.Success(_))
          left <- f.shape(key, seeds)
        yield
          unmet shouldBe a[S3Error.PreconditionFailed]
          if isKept then
            answer.failed.get shouldBe ObjectLockRules.refusal
            left shouldBe AllThree
          else
            answer.get shouldBe DeleteResult(id)
            left shouldBe AllThree.patch(place, Nil, 1)
      for
        _ <- threeOfEach(f, "a", "b")
        _ <- outcome("a", _ => false, keeps)
        _ <- outcome("b", Bypass, keepsFromBypass)
      yield ()

  tested("the bypass is asked of the access that the bucket's record gives"): f =>
    val asked = new AtomicReference[List[BucketAccess]](Nil)
    for
      versions <- threeVersions(f)
      _ <- f.lock("k", versions(1), ObjectLock(until(Governance, 3600)))
      _ <- f.remove("k", shown(versions(1)), bypass = access =>
        asked.updateAndGet(access :: _)
        access.objectLock)
      left <- f.shape("k", seeds)
    yield
      asked.get.map(_.owner).distinct shouldBe List(io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner)
      left shouldBe AllThree.patch(1, Nil, 1)

  tested("a retention ends by the gateway's lock clock, and a DELETE that names no version puts a marker over it"): f =>
    val date = Instant.now().plusSeconds(3600)
    for
      versions <- threeVersions(f)
      _ <- f.lock("k", versions(0), ObjectLock(Some(ObjectRetention(Compliance, date))))
      marked <- f.remove("k")
      denied <- f.remove("k", shown(versions(0))).failed
      _ = f.gateway.lockClock = () => date.toEpochMilli
      _ <- f.remove("k", shown(versions(0)))
      left <- f.shape("k", seeds)
    yield
      marked.deleteMarker shouldBe true
      denied shouldBe ObjectLockRules.refusal
      left shouldBe Vector("id" -> 0, "id" -> 2, "null" -> 1)

  // -- Races --

  // Once the change is staged the trees require what they read for it. Before that only the DELETE's own revision tells
  for
    (name, place) <- List("current" -> 0, "archived" -> 1, "null" -> 2)
    (isStaged, isUnknown) <- List((false, false), (true, false), (true, true))
  do
    tested(s"the $name version, locked between a DELETE's read and its commit, stays" +
        (if isStaged then ", the DELETE being staged" else "") +
        (if isUnknown then ", the outcome of the first attempt unknown" else "")): f =>
      for
        versions <- threeVersions(f)
        (seams, racing) = seamed(f)
        locked = new AtomicBoolean
        locking = once:
          locked.set(true)
          f.lock("k", versions(place), OnHold)
            .flatMap(_ => if isUnknown then Future.failed(unknown()) else Future.unit)
        _ =
          if isStaged then seams.atPrepared = locking
          else if place == 0 then seams.beforeIndexWrite = locking
          else seams.beforeArchiveWrite = locking
        err <- racing.remove("k", shown(versions(place))).failed
        left <- f.shape("k", seeds)
      yield
        locked.get shouldBe true
        if isUnknown then err shouldBe a[S3Error.ServiceUnavailable] else err shouldBe ObjectLockRules.refusal
        left shouldBe AllThree

  /** A registry that gives requests `stale` while it is set */
  private class SwitchedRegistry(f: Fixture) extends BucketRegistry(f.gateway.service):
    @volatile var stale: Option[BucketRecord] = None
    override def getRevised(name: String, check: AccessCheck): Future[(BucketRecord, ObjectRevision)] =
      super.getRevised(name, check).map: (record, revision) =>
        val used = stale.getOrElse(record)
        stale = None
        (used, revision)

  tested("the retry of a DELETE that read of no versions, by an outdated record, archives a version locked since"):
    f =>
      val buckets = new SwitchedRegistry(f)
      val seams = new VersionSeams(f.gateway, buckets)
      for
        _ <- put(f, "k", 1)
        never <- f.buckets.getUnchecked(Bucket).map(_.get)
        _ = seams.atPrepared = once:
          for
            _ <- f.turn(Enabled)
            _ <- f.turnLocksOn()
            version <- f.versionsOf("k").map(_.head)
            _ <- f.lock("k", version, OnHold)
            _ = buckets.stale = Some(never)
            _ <- Future.failed(unknown())
          yield ()
        answer <- f.copy(buckets = buckets).through(seams).remove("k")
        left <- f.shape("k", seeds)
      yield
        buckets.stale shouldBe None
        answer.deleteMarker shouldBe true
        left shouldBe Vector("id" -> 0, "null" -> 1)

  tested("the retry of a DELETE fails over a locked version if the record says for good that there are none"): f =>
    for
      _ <- put(f, "k", 1)
      (seams, racing) = seamed(f)
      _ = seams.atPrepared = once:
        for
          _ <- f.turn(Enabled)
          _ <- f.turnLocksOn()
          version <- f.versionsOf("k").map(_.head)
          _ <- f.lock("k", version, OnHold)
          _ <- f.changeRecord(_.withVersioning(Versioning.VERSIONING_NEVER))
          _ <- Future.failed(unknown())
        yield ()
      err <- racing.remove("k").failed
      left <- f.shape("k", seeds)
    yield
      err shouldBe an[IllegalStateException]
      left shouldBe Vector("null" -> 1)

  // -- What cannot be read --

  /** The archived versions of all keys, by their tree's order, and their bytes */
  private def archivedOf(f: Fixture): Future[Vector[(VersionId, Seq[Byte])]] =
    val found = Vector.newBuilder[(VersionId, Seq[Byte])]
    f.buckets.versionsTree(Bucket, f.record).foreach: (_, k, vs) =>
      found += VersionId.keyParts(k)._2 -> vs.value.bytes.toSeq
      Future.unit
    .map(_ => found.result())

  atest("a PUT over a value that does not parse lists both, and the old one is kept from every DELETE"):
    val key = "unparsable-version"
    audited: _ =>
      for
        f <- setup()
        _ <- f.turn(Enabled)
        _ <- f.turnLocksOn()
        _ <- put(f, key, 1)
        _ <- f.overwrite(key, Garbage)
        made <- put(f, key, 2)
        listed <- f.store.listVersions(ListObjectVersionsRequest(Authorize.Always, Bucket))
        ids = listed.versions.collect { case ListedVersion.Object(info, _) => info.versionId }
        (denied, lines) <- errorsWith(key)(f.remove(key, ids(1)).failed)
        bypassing <- f.remove(key, ids(1), bypass = Bypass).failed
        stored <- archivedOf(f)
      yield
        ids should have size 2
        ids.head shouldBe made.versionId
        List(denied, bypassing).foreach(_ shouldBe ObjectLockRules.refusal)
        stored.map(_._2) shouldBe Vector(Garbage.toSeq)
        lines.filter(line => line.contains(Bucket) && line.contains(ids(1).get)) should have size 1

  tested("a lock that cannot be read keeps its version, bypass or not, and is logged with its bucket and key"): f =>
    val key = "deleted-damaged-lock"
    for
      versions <- threeVersions(f, key)
      _ <- f.changeEntry(key, versions(1))(_.withRetentionMode(codec.RetentionMode.RETENTION_GOVERNANCE))
      (denied, lines) <- errorsWith(key)(f.remove(key, shown(versions(1)), bypass = Bypass).failed)
      left <- f.shape(key, seeds)
    yield
      denied shouldBe ObjectLockRules.refusal
      left shouldBe AllThree
      lines should have size 1
      lines.head should include(Bucket)

  /** Fields that are not known, where a lock's may have been */
  private val unknowns = List[(String, IndexValue.ObjectEntry => IndexValue.ObjectEntry)](
    "its entry" -> (_.copy(unknownFields = Unknown)),
    "its version message" -> (entry => entry.copy(version = entry.version.map(_.copy(unknownFields = Unknown)))))

  for (where, change) <- unknowns do
    tested(s"a version with unknown fields in $where counts as locked in a bucket with Object Lock alone"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- each(1 to 3)(put(f, "k", _))
        versions <- f.versionsOf("k")
        _ <- each(versions.tail)(f.changeEntry("k", _)(change))
        _ <- f.remove("k", shown(versions(2)))
        _ <- f.turnLocksOn()
        denied <- f.remove("k", shown(versions(1)), bypass = Bypass).failed
        head <- f.head("k", shown(versions(1)))
        // A copy has nothing of it
        copy <- f.copyVersion("k", shown(versions(1)), "copy")
        _ <- f.remove("copy", copy.versionId)
        left <- f.shape("k", seeds)
      yield
        denied shouldBe ObjectLockRules.refusal
        head.lock shouldBe ObjectLock.None
        left shouldBe Vector("id" -> 3, "id" -> 2)

  // 16 KiB nodes have room for entries of 12,800 bytes
  for (size, fits) <- List(3 -> true, 20_000 -> false) do
    atest(s"a DELETE of the version over a damaged one of $size bytes " +
        (if fits then "makes that current" else "fails, and changes nothing, as the index has no room for it")):
      val bytes = Array.fill[Byte](size)(-1)
      audited: _ =>
        for
          f <- setup()
          versions <- threeVersions(f)
          _ <- f.overwriteArchived("k", versions(1).id, bytes)
          before <- f.inIndex("k")
          outcome <- f.remove("k", shown(versions(0))).transform(scala.util.Success(_))
          after <- f.inIndex("k")
          archived <- archivedOf(f)
        yield
          if fits then
            outcome.get shouldBe DeleteResult(shown(versions(0)))
            IndexEntries.unreadableIn(after).map(_._2.toByteArray.toSeq) shouldBe Some(bytes.toSeq)
            archived.map(_._1) shouldBe Vector(versions(2).id)
          else
            outcome.failed.get shouldBe an[IllegalStateException]
            after shouldBe before
            archived.map(_._1) shouldBe versions.tail.map(_.id)
            archived.head._2 shouldBe bytes.toSeq
