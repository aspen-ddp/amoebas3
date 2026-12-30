package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.Buckets
import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, Versioning}
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.Value

import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future

/** What becomes of locked versions, by requests that would destroy them and by outdated or damaged records */
class LockedVersionsSuite extends VersionFixtures:
  import BulkDelete.{DeleteCurrent, KeyChange, Result}

  private val Null = Some(VersionIds.Null)
  private val OnHold = ObjectLock(hold = Some(LegalHold.On))
  private val Garbage = Array[Byte](-1, -1, -1)

  private val seeds: Map[Seq[Byte], Int] = (1 to 9).map(seed => bytesOf(10, seed).toSeq -> seed).toMap

  private def put(f: Fixture, key: String, seed: Int): Future[ObjectInfo] = f.put(key, bytesOf(10, seed))

  /** Leaves two versions of `key`, the older one the null version if the bucket's versioning was not set before */
  private def twoVersions(f: Fixture, key: String = "k"): Future[Unit] =
    for
      _ <- put(f, key, 1)
      _ <- f.turn(Enabled)
      _ <- put(f, key, 2)
      _ <- f.turnLocksOn()
    yield ()

  private def recordNow(f: Fixture): Future[BucketRecord] = f.buckets.getUnchecked(Bucket).map(_.get)

  /** `f`, whose first request goes by `record` */
  private def by(f: Fixture, record: BucketRecord): Fixture =
    val buckets = new StaleRegistry(f.gateway.service, record)
    f.copy(buckets = buckets).through(new VersionSeams(f.gateway, buckets))

  /** Damages the record: its versioning becomes `versioning`, whatever else it says */
  private def setVersioning(f: Fixture, versioning: Versioning): Future[Unit] =
    val key = Buckets.registryKey(Bucket)
    val service = f.gateway.service
    for
      held <- service.tree(ServiceTree.Buckets).get(key).map(_.get)
      changed = BucketRecord.parseFrom(held.value.bytes).withVersioning(versioning)
      _ <- client.transact: tx =>
        given Transaction = tx
        val insert = TKVLInsert(key, Value(changed.toByteArray), requiredRevision = Some(held.revision))
        service.tree(ServiceTree.Buckets, settled = false).prepareUpdates(List(insert), Nil)
    yield ()

  private def bulk(f: Fixture): SeamDelete = new SeamDelete(f)

  private val always = () => Future.successful(true)

  // -- A DELETE of a version --

  for (what, place) <- List("current" -> 0, "archived" -> 1) do
    tested(s"a DELETE of a locked $what version is AccessDenied, after its condition, and writes nothing"): f =>
      for
        _ <- twoVersions(f)
        versions <- f.versionsOf("k")
        _ <- f.lock("k", versions(place), OnHold)
        before <- f.versionsOf("k")
        id = Some(Versions.shownId(versions(place).value))
        seams = new VersionSeams(f.gateway, f.buckets)
        denied <- f.through(seams).remove("k", id).failed
        unmet <- f.through(seams).remove("k", id, Some(DeleteCondition(etag = Some("other")))).failed
        after <- f.versionsOf("k")
        // The lock ends
        _ <- f.lock("k", versions(place), ObjectLock(hold = Some(LegalHold.Off)))
        _ <- f.remove("k", id)
        left <- f.shape("k", seeds)
      yield
        denied shouldBe ObjectLockRules.refusal
        unmet shouldBe a[S3Error.PreconditionFailed]
        seams.deletes.get shouldBe 0
        after shouldBe before
        left shouldBe Vector("null" -> 1, "id" -> 2).filterNot(_._2 == 2 - place)

  tested("a retention is judged by the gateway's lock clock"): f =>
    val until = Instant.now().plusSeconds(3600)
    for
      _ <- twoVersions(f)
      versions <- f.versionsOf("k")
      _ <- f.lock("k", versions(1), ObjectLock(Some(ObjectRetention(RetentionMode.Compliance, until))))
      _ = f.gateway.lockClock = () => until.toEpochMilli - 1
      denied <- f.remove("k", Null).failed
      _ = f.gateway.lockClock = () => until.toEpochMilli
      _ <- f.remove("k", Null)
      left <- f.shape("k", seeds)
    yield
      denied shouldBe ObjectLockRules.refusal
      left shouldBe Vector("id" -> 2)

  // -- Outdated records --

  private val requests = List[(String, Fixture => Future[Any], Int)](
    ("PUT", put(_, "k", 3), 3),
    ("DELETE", _.remove("k"), 0))

  for (what, request, seed) <- requests do

    for (state, archived) <- List(None -> false, Some(Suspended) -> false, Some(Suspended) -> true) do
      tested(s"a $what that read ${state.fold("that versioning was never set")(_ => "Suspended")} does not replace " +
          s"${if archived then "an archived" else "a current"} null version that is locked once it reads the key"): f =>
        for
          _ <- put(f, "k", 1)
          _ <- if archived then f.turn(Enabled).flatMap(_ => put(f, "k", 2)) else Future.unit
          _ <- state.fold(Future.unit)(f.turn)
          versions <- f.versionsOf("k")
          seams = new VersionSeams(f.gateway, f.buckets)
          landed = new AtomicInteger
          locking = (_: Int) =>
            if landed.incrementAndGet() > 1 then
              Future.unit
            else
              for
                _ <- f.turn(Enabled)
                _ <- f.turnLocksOn()
                _ <- f.lock("k", versions.last, OnHold)
              yield ()
          // The first of them comes after the attempt's read of the record, and before that of the key
          _ = seams.beforeView = locking
          _ = seams.beforeIndexWrite = locking
          _ = seams.beforeIndexRead = locking
          _ <- request(f.through(seams))
          left <- f.shape("k", seeds)
          now <- f.versionsOf("k")
        yield
          left shouldBe (("id" -> seed) +: Option.when(archived)("id" -> 2).toVector :+ ("null" -> 1))
          now.last.entry.legalHold shouldBe codec.LegalHold.HOLD_ON

    for versioning <- List(Versioning.VERSIONING_NEVER, Versioning.VERSIONING_SUSPENDED) do
      tested(s"a $what over a locked null version fails, and ends, if the record says $versioning for good"): f =>
        for
          _ <- put(f, "k", 1)
          _ <- f.turn(Enabled)
          _ <- f.turnLocksOn()
          versions <- f.versionsOf("k")
          _ <- f.lock("k", versions.head, OnHold)
          _ <- setVersioning(f, versioning)
          err <- request(f).failed
          left <- f.shape("k", seeds)
        yield
          err shouldBe an[IllegalStateException]
          left shouldBe Vector("null" -> 1)

    atest(s"a $what over a damaged current value in a bucket with Object Lock archives its bytes as they are"):
      audited: _ =>
        for
          f <- setup()
          _ <- twoVersions(f)
          _ <- f.overwrite("k", Garbage)
          _ <- request(f)
          index <- f.index
          stored <- archivedOf(f)
          current = index.collectFirst { case ("k", value, _) => value }.get
        yield
          stored.map((_, bytes) => bytes.toList).head shouldBe Garbage.toList
          stored should have size 2
          val (id, _) = stored.head
          id.ordinal shouldBe Versions.idOf(current).ordinal - 1
          id.ordinal should be > stored(1)._1.ordinal
          Versions.nullVersion(current) shouldBe Some(stored(1)._1)

  /** The archived versions of all keys, by their tree's order, and their bytes */
  private def archivedOf(f: Fixture): Future[Vector[(VersionId, Array[Byte])]] =
    val found = Vector.newBuilder[(VersionId, Array[Byte])]
    f.buckets.versionsTree(Bucket, f.record).foreach: (_, k, vs) =>
      found += VersionId.keyParts(k)._2 -> vs.value.bytes
      Future.unit
    .map(_ => found.result())

  // -- Many at once --

  tested("a bulk removal that names a locked version does not count it as deleted, nor delete it"): f =>
    for
      _ <- each(List("a", "b", "c"))(twoVersions(f, _))
      all <- f.versions
      _ <- f.lock("b", all("b")(1), OnHold)
      changes = Vector("a", "b", "c").map(key => KeyChange(key, VersionChange.Remove(Set(all(key)(1).id))))
      result <- bulk(f).change(Bucket, f.record, changes)((_, _) => true, (), always)
      left <- each(List("a", "b", "c"))(f.shape(_, seeds))
    yield
      result shouldBe Result(2, 0, Vector("b"), stopped = false, removed = 2)
      left shouldBe Vector(Vector("id" -> 2), Vector("id" -> 2, "id" -> 1), Vector("id" -> 2))

  tested("a DeleteObjects that names a locked version answers AccessDenied for it"): f =>
    for
      _ <- each(List("a", "b"))(twoVersions(f, _))
      all <- f.versions
      _ <- f.lock("b", all("b")(1), OnHold)
      ids = Vector("a", "b").map(key => ObjectIdentifier(key, Some(Versions.shownId(all(key)(1).value))))
      answers <- f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket, ids))
      left <- each(List("a", "b"))(f.shape(_, seeds))
    yield
      answers.map(_._2) shouldBe Vector(Right(DeleteResult(ids(0).versionId)), Left(ObjectLockRules.refusal))
      left shouldBe Vector(Vector("id" -> 2), Vector("id" -> 2, "id" -> 1))

  tested("a bulk expiry by a record that says Suspended is made with a fresh one over a locked null version"): f =>
    for
      _ <- put(f, "k", 1)
      _ <- f.turn(Suspended)
      suspended <- recordNow(f)
      _ <- f.turn(Enabled)
      _ <- f.turnLocksOn()
      versions <- f.versionsOf("k")
      _ <- f.lock("k", versions.head, OnHold)
      result <- bulk(by(f, suspended)).change(Bucket, f.record, Vector(KeyChange("k", DeleteCurrent)))(
        (_, _) => true, (), always)
      left <- f.shape("k", seeds)
    yield
      result shouldBe Result(1, 0, Vector.empty, stopped = false)
      left shouldBe Vector("id" -> 0, "null" -> 1)

  tested("a bulk expiry gives up a locked null version if the record says Suspended for good, not the others"): f =>
    for
      _ <- each(List("a", "b"))(put(f, _, 1))
      _ <- f.turn(Enabled)
      _ <- f.turnLocksOn()
      versions <- f.versionsOf("b")
      _ <- f.lock("b", versions.head, OnHold)
      _ <- setVersioning(f, Versioning.VERSIONING_SUSPENDED)
      engine = bulk(f)
      result <- engine.change(Bucket, f.record, Vector("a", "b").map(KeyChange(_, DeleteCurrent)))(
        (_, _) => true, (), always)
      left <- each(List("a", "b"))(f.shape(_, seeds))
    yield
      result shouldBe Result(1, 0, Vector("b"), stopped = false)
      engine.attempts shouldBe List(Seq("a"))
      left shouldBe Vector(Vector("null" -> 0), Vector("null" -> 1))

  tested("`delete`, by a record from before versioning was set, spares an object locked since"): f =>
    for
      _ <- each(List("a", "b"))(put(f, _, 1))
      _ <- f.turn(Enabled)
      _ <- f.turnLocksOn()
      versions <- f.versionsOf("b")
      _ <- f.lock("b", versions.head, OnHold)
      items <- f.items
      result <- bulk(f).delete(Bucket, f.record, items.filter(_.key == "b"))((_, _) => true, (), always)
      left <- f.shape("b", seeds)
    yield
      result shouldBe Result(0, 1, Vector.empty, stopped = false)
      left shouldBe Vector("null" -> 1)
