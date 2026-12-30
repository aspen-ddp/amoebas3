package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.AccessCheck
import io.github.aspen_ddp.amoebas3.codec.IndexValue
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}

import com.google.protobuf.ByteString

import java.time.Instant
import scala.concurrent.Future

/** GET and HEAD of the versions of an object */
class VersionedReadsSuite extends VersionFixtures:

  private val Null = Some(VersionIds.Null)
  private val NoVersion = "0" * 32
  private val Garbage = Array[Byte](-1, -1, -1)

  private def small(seed: Int): Array[Byte] = bytesOf(10, seed)

  private def putId(f: Fixture, key: String, seed: Int): Future[String] =
    f.put(key, small(seed)).map(_.versionId.get)

  /** `f` through another store, which a test disturbs */
  private def seamed(f: Fixture): (VersionSeams, Fixture) =
    val seams = new VersionSeams(f.gateway, f.buckets)
    (seams, f.through(seams))

  /** The failures of a GET and of a HEAD, which are the same */
  private def failure(f: Fixture, key: String, id: Option[String]): Future[Throwable] =
    for
      got <- f.get(key, id).failed
      headed <- f.head(key, id).failed
    yield
      got.toString shouldBe headed.toString
      got

  // -- Every place and form --

  for (form, size) <- Sizes do
    tested(s"GET, HEAD, a range and a part of each version, current, archived and null, of the $form"): f =>
      val range = ByteRange(3, size - 2)
      def check(id: Option[String], seed: Int): Future[Unit] =
        val bytes = bytesOf(size, seed).toSeq
        for
          info <- f.head("k", id)
          data <- f.get("k", id)
          whole <- f.bytes("k", id)
          part <- f.bytes("k", id, range = Some(range))
          first <- f.bytes("k", id, part = Some(1))
          second <- f.get("k", id, part = Some(2)).failed
        yield
          withClue(s"$id: "):
            whole shouldBe bytes
            part shouldBe bytes.slice(3, size - 1)
            first shouldBe bytes
            second shouldBe a[S3Error.InvalidPart]
            data.info shouldBe info
            for asked <- id do info.versionId shouldBe Some(asked)
          ()
      for
        _ <- f.put("k", bytesOf(size, 1))
        _ <- f.turn(Enabled)
        _ <- check(Null, 1)
        second <- f.put("k", bytesOf(size, 2)).map(_.versionId)
        third <- f.put("k", bytesOf(size, 3)).map(_.versionId)
        _ <- check(None, 3)
        _ <- check(third, 3)
        _ <- check(second, 2)
        _ <- check(Null, 1)
        _ <- f.turn(Suspended)
        _ <- f.put("k", bytesOf(size, 4))
        _ <- check(None, 4)
        _ <- check(Null, 4)
        _ <- check(third, 3)
        _ <- check(second, 2)
      yield ()

  tested("in a bucket whose versioning was never set null is the object, without an id, and no id is a version"): f =>
    for
      _ <- f.put("k", small(1))
      stored <- f.versionsOf("k")
      info <- f.head("k", Null)
      bytes <- f.bytes("k", Null)
      inner <- failure(f, "k", Some(stored.head.id.render))
      other <- failure(f, "k", Some(NoVersion))
      none <- failure(f, "none", Null)
    yield
      info.versionId shouldBe None
      bytes shouldBe small(1).toSeq
      inner shouldBe S3Error.NoSuchVersion("k", stored.head.id.render)
      other shouldBe S3Error.NoSuchVersion("k", NoVersion)
      none shouldBe S3Error.NoSuchVersion("none", "null")

  tested("a version that is not there, or a null version by the id it is stored under, is NoSuchVersion"): f =>
    for
      _ <- f.put("k", small(1))
      _ <- f.turn(Enabled)
      _ <- f.put("tombstone", small(1))
      _ <- f.remove("tombstone", Null)
      current <- f.versionsOf("k").map(_.head.id.render)
      ofCurrent <- failure(f, "k", Some(current))
      other <- putId(f, "k", 2)
      ofArchived <- failure(f, "k", Some(current))
      _ <- putId(f, "named", 1)
      missing <- each(List("k" -> NoVersion, "named" -> other, "named" -> "null", "none" -> other, "none" -> "null",
          "tombstone" -> other, "tombstone" -> "null")): (key, id) =>
        failure(f, key, Some(id)).map(_ -> S3Error.NoSuchVersion(key, id))
    yield
      ofCurrent shouldBe S3Error.NoSuchVersion("k", current)
      ofArchived shouldBe S3Error.NoSuchVersion("k", current)
      for (failed, expected) <- missing do failed shouldBe expected

  for state <- List(None, Some(Enabled)) do
    tested(s"what is no id is InvalidArgument, once access is judged, versioning ${state.getOrElse("never set")}"): f =>
      val notIds = List("", "x", "A" * 32, "0" * 31, "0" * 33, "Null")
      val refused: Authorize = _ => Left(S3Error.AccessDenied())
      for
        _ <- f.put("k", small(1))
        _ <- state.fold(Future.unit)(f.turn)
        failures <- each(notIds)(id => failure(f, "k", Some(id)).map(id -> _))
        deletes <- each(notIds)(id => f.remove("k", Some(id)).failed.map(id -> _))
        denied <- f.store.head(HeadObjectRequest(refused, Bucket, "k", Some("x"))).failed
        deniedDelete <- f.store.delete(DeleteObjectRequest(refused, Bucket, "k", Some("x"))).failed
        _ <- f.head("k")
      yield
        for (id, failed) <- failures ++ deletes do
          failed shouldBe S3Error.InvalidArgument("Invalid version id specified", Some("versionId" -> id))
        denied shouldBe a[S3Error.AccessDenied]
        deniedDelete shouldBe a[S3Error.AccessDenied]

  tested("a delete marker: NoSuchKey with its id without one, DeleteMarkerRead with its time by its id"): f =>
    def timeOf(stored: Stored) = Instant.ofEpochMilli(stored.value.getMarker.createdMillis)
    for
      _ <- f.turn(Enabled)
      _ <- f.put("k", small(1))
      made <- f.remove("k").map(_.versionId.get)
      marker <- f.versionsOf("k").map(_.head)
      plain <- failure(f, "k", None)
      byId <- failure(f, "k", Some(made))
      _ <- f.put("k", small(2))
      archived <- failure(f, "k", Some(made))
      _ <- f.turn(Suspended)
      _ <- f.remove("k")
      nullMarker <- f.versionsOf("k").map(_.head)
      plainNull <- failure(f, "k", None)
      byNull <- failure(f, "k", Null)
    yield
      plain shouldBe S3Error.NoSuchKey("k", marker = Some(made))
      byId shouldBe S3Error.DeleteMarkerRead(made, timeOf(marker))
      archived shouldBe byId
      plainNull shouldBe S3Error.NoSuchKey("k", marker = Null)
      byNull shouldBe S3Error.DeleteMarkerRead("null", timeOf(nullMarker))

  tested("only a current version says when it expires"): f =>
    val rule = LifecycleRule("r", enabled = true, LifecycleFilter(), Some(LifecycleExpiration.Days(1)))
    for
      _ <- f.turn(Enabled)
      old <- putId(f, "k", 1)
      newer <- putId(f, "k", 2)
      _ <- f.store.lifecycle.set(Bucket, new AccessCheck(Authorize.Always),
        Some(LifecycleConfiguration(Vector(rule))))
      infos <- each(List(None, Some(newer), Some(old))): id =>
        f.head("k", id).flatMap(headed => f.get("k", id).map(data => (headed, data.info)))
    yield
      infos.map((headed, got) => (headed.expiration.isDefined, got.expiration.isDefined)) shouldBe
        Vector((true, true), (true, true), (false, false))

  tested("a version read by a record from before versioning was set shows its id"): f =>
    for
      _ <- f.turn(Enabled)
      id <- putId(f, "k", 1)
      // The record as `setup` read it
      held <- f.store.versions.reads.read(Bucket, f.record, "k", None)
    yield
      held.info("k").versionId shouldBe Some(id)

  tested("every version is found, and none that is not there, by a record from before versioning was set"): f =>
    def staled(): Fixture =
      val buckets = new StaleRegistry(f.gateway.service, f.record)
      f.copy(buckets = buckets).through(new VersionSeams(f.gateway, buckets))
    for
      _ <- f.put("k", small(1))
      _ <- f.turn(Enabled)
      ids <- each(2 to 3)(putId(f, "k", _))
      asked = List("null" -> 1, ids(0) -> 2, ids(1) -> 3)
      found <- each(asked)((id, _) => staled().bytes("k", Some(id)))
      infos <- each(asked)((id, _) => staled().head("k", Some(id)))
      missing <- staled().head("k", Some(NoVersion)).failed
      missingGet <- staled().get("k", Some(NoVersion)).failed
    yield
      found shouldBe asked.map((_, seed) => small(seed).toSeq)
      infos.map(_.versionId) shouldBe asked.map((id, _) => Some(id))
      missing shouldBe S3Error.NoSuchVersion("k", NoVersion)
      missingGet shouldBe missing

  // -- The key changed between the reads of the two trees --

  /** `k` with 1 under `null` or an id, archived under 2 */
  private def archived(f: Fixture, named: Boolean): Future[(String, String)] =
    for
      _ <- if named then f.turn(Enabled) else Future.unit
      old <- f.put("k", small(1)).map(_.versionId.getOrElse("null"))
      _ <- f.turn(Enabled)
      newer <- putId(f, "k", 2)
    yield
      (old, newer)

  for named <- List(true, false) do
    val what = if named then "a version" else "the null version"

    tested(s"$what that becomes current again under its GET is found"): f =>
      for
        (old, newer) <- archived(f, named)
        (seams, racing) = seamed(f)
        _ = seams.betweenTrees = n => if n == 1 then f.remove("k", Some(newer)) else Future.unit
        bytes <- racing.bytes("k", Some(old))
      yield
        bytes shouldBe small(1).toSeq
        seams.rounds.get shouldBe 1

    tested(s"$what that becomes current again under its GET, and is archived again, is found"): f =>
      for
        (old, newer) <- archived(f, named)
        (seams, racing) = seamed(f)
        _ = seams.betweenTrees = n => if n == 1 then f.remove("k", Some(newer)) else Future.unit
        // Current while the first round reads the versions tree, archived before that round reads the index again, or
        // before the next does
        archivedAt = if named then 2 else 3
        _ = seams.beforeIndexRead = n => if n == archivedAt then f.put("k", small(3)) else Future.unit
        bytes <- racing.bytes("k", Some(old))
      yield
        bytes shouldBe small(1).toSeq
        seams.rounds.get shouldBe 2

    tested(s"$what deleted under its GET is NoSuchVersion"): f =>
      for
        (old, _) <- archived(f, named)
        (seams, racing) = seamed(f)
        _ = seams.betweenTrees = n => if n == 1 then f.remove("k", Some(old)) else Future.unit
        failed <- racing.get("k", Some(old)).failed
      yield
        failed shouldBe S3Error.NoSuchVersion("k", old)

  tested("a version deleted under its GET, once it had become current again, is NoSuchVersion"): f =>
    for
      _ <- f.turn(Enabled).flatMap(_ => putId(f, "k", 9))
      (old, newer) <- archived(f, named = true)
      (seams, racing) = seamed(f)
      _ = seams.betweenTrees = n =>
        if n == 1 then f.remove("k", Some(newer)).flatMap(_ => f.remove("k", Some(old))) else Future.unit
      failed <- racing.get("k", Some(old)).failed
    yield
      failed shouldBe S3Error.NoSuchVersion("k", old)
      // Another became current, which might have been the version asked for
      seams.rounds.get shouldBe 2

  tested("the null version replaced under its GET when Suspended: the new one is answered"): f =>
    for
      _ <- archived(f, named = false)
      _ <- f.turn(Suspended)
      (seams, racing) = seamed(f)
      _ = seams.betweenTrees = n => if n == 1 then f.put("k", small(3)) else Future.unit
      bytes <- racing.bytes("k", Null)
    yield
      bytes shouldBe small(3).toSeq

  tested("1,000 PUTs of the key under a GET of a version, there or not, do not hold it up"): f =>
    for
      (old, _) <- archived(f, named = false)
      id <- putId(f, "k", 3)
      _ <- f.put("k", small(4))
      (seams, racing) = seamed(f)
      // As many at the first round, some more at any other
      _ = seams.betweenTrees = n => each(1 to (if n == 1 then 1000 else 10))(_ => f.put("k", small(5)))
      missing <- racing.head("k", Some(NoVersion)).failed
      missingRounds = seams.rounds.getAndSet(1)
      there <- racing.bytes("k", Some(id))
      thereRounds = seams.rounds.getAndSet(1)
      ofNull <- racing.bytes("k", Some(old))
      nullRounds = seams.rounds.get
    yield
      missing shouldBe S3Error.NoSuchVersion("k", NoVersion)
      missingRounds shouldBe 1
      there shouldBe small(3).toSeq
      ofNull shouldBe small(1).toSeq
      (thereRounds, nullRounds) shouldBe (2, 2)

  // -- Damage --

  tested("a damaged current value fails a GET of null, and one of an id that is not archived, but of no other"): f =>
    for
      (old, _) <- archived(f, named = false)
      id <- putId(f, "k", 3)
      _ <- f.put("k", small(4))
      _ <- f.overwrite("k", Garbage)
      (seams, racing) = seamed(f)
      plain <- failure(racing, "k", None)
      ofNull <- failure(racing, "k", Some(old))
      there <- racing.bytes("k", Some(id))
      _ = seams.rounds.set(0)
      missing <- racing.head("k", Some(NoVersion)).failed
      rounds = seams.rounds.get
      _ <- f.put("k", small(5))
      // The damaged version is gone, and the null version archived under it back
      after <- racing.head("k", Some(NoVersion)).failed
      nullAfter <- racing.bytes("k", Null)
    yield
      plain shouldBe an[IllegalStateException]
      ofNull shouldBe an[IllegalStateException]
      there shouldBe small(3).toSeq
      missing shouldBe an[IllegalStateException]
      rounds shouldBe 1
      after shouldBe S3Error.NoSuchVersion("k", NoVersion)
      nullAfter shouldBe small(1).toSeq

  tested("a damaged version that becomes current under its GET is not said to be gone"): f =>
    for
      (old, newer) <- archived(f, named = true)
      _ <- f.overwriteArchived("k", VersionId.parse(old).get, Garbage)
      damaged <- f.head("k", Some(old)).failed
      (seams, racing) = seamed(f)
      _ = seams.betweenTrees = n => if n == 1 then f.remove("k", Some(newer)) else Future.unit
      moved <- racing.head("k", Some(old)).failed
      rounds = seams.rounds.get
      current <- racing.head("k", None).failed
      missing <- racing.head("k", Some(NoVersion)).failed
      _ <- f.remove("k", Some(old))
      gone <- f.head("k", Some(old)).failed
    yield
      current shouldBe an[IllegalStateException]
      missing shouldBe S3Error.NoSuchVersion("k", NoVersion)
      damaged shouldBe an[IllegalStateException]
      moved shouldBe an[IllegalStateException]
      rounds shouldBe 1
      gone shouldBe S3Error.NoSuchVersion("k", old)

  for overwritten <- List(false, true) do
    tested("a value damaged when a GET of a version begins, and " + (if overwritten then "overwritten" else "removed") +
        " under it: the version is looked for again"): f =>
      for
        first <- f.turn(Enabled).flatMap(_ => putId(f, "k", 1))
        _ <- f.put("k", small(2))
        _ <- f.overwrite("k", Garbage)
        (seams, racing) = seamed(f)
        _ = seams.betweenTrees = n =>
          if n > 1 then Future.unit
          else f.remove("k", Null).flatMap(_ => if overwritten then f.put("k", small(3)) else Future.unit)
        bytes <- racing.bytes("k", Some(first))
      yield
        bytes shouldBe small(1).toSeq

  tested("a value damaged in part still answers to the id that can be read in it"): f =>
    for
      _ <- f.turn(Enabled)
      id <- putId(f, "k", 1)
      stored <- f.versionsOf("k").map(_.head)
      broken = IndexValue().withEntry(stored.entry.withSegment(ByteString.copyFrom(Array[Byte](1))))
      _ <- f.overwrite("k", broken.toByteArray)
      info <- f.head("k", Some(id))
      got <- f.get("k", Some(id)).failed
      _ <- f.remove("k", Some(id))
    yield
      info.versionId shouldBe Some(id)
      got should not be an[S3Error]

  // -- Costs --

  atest("when Enabled, a version is found in at most one read of each tree, and one that is not there in three"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        f = Fixture(base.gateway, buckets, base.record)
        _ <- f.put("k", small(1))
        _ <- f.turn(Enabled)
        old <- putId(f, "k", 2)
        newer <- putId(f, "k", 3)
        costs <- each(List(None, Some(newer), Some(old), Null))(id => buckets.costOf(audit)(f.head("k", id)).map(_._1))
        (missing, _) <- buckets.costOf(audit)(f.head("k", Some(NoVersion)).failed)
      yield
        def cost(index: Int, versions: Int) = Cost(records = 1, states = 0, index, versions, uploads = 0, Nil)
        costs shouldBe Vector(cost(1, 0), cost(1, 0), cost(1, 1), cost(1, 1))
        missing shouldBe cost(2, 1)

  atest("in a bucket whose versioning was never set, GET and HEAD read what they did before there were versions"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        f = Fixture(base.gateway, buckets, base.record)
        _ <- each(Sizes)((form, size) => f.put(form, bytesOf(size, 1)))
        found = Sizes.flatMap: (form, _) =>
          List[(String, () => Future[Any])](
            s"GET $form" -> (() => f.bytes(form)), s"HEAD $form" -> (() => f.head(form)))
        missing = List[(String, () => Future[Any])](
          "GET none" -> (() => f.bytes("none").failed), "HEAD none" -> (() => f.head("none").failed))
        costs <- each(found ::: missing)((what, request) => buckets.costOf(audit)(request()).map(what -> _._1))
      yield
        // Counted before there were versions
        all(costs.map(_._2)) shouldBe Cost(records = 1, states = 0, index = 1, versions = 0, uploads = 0, Nil)
