package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, BucketSetting, Buckets}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.Authorize
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.transaction.SharedKeyGuard

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.jdk.CollectionConverters.*

/** `BulkDelete` in a bucket that keeps versions: `change`, which background work uses, and `delete`, which leaves
  * everything there
  */
class VersionedBulkDeleteSuite extends VersionFixtures:
  import BulkDelete.{DeleteCurrent, KeyChange, Result}

  private val Garbage = Array[Byte](-1, -1, -1)

  private val seeds: Map[Seq[Byte], Int] =
    (1 to 9).map(seed => bytesOf(10, seed).toSeq -> seed).toMap + (Seq.empty -> -1)

  private def putAll(f: Fixture, key: String, some: Seq[Int]): Future[Any] =
    each(some)(seed => f.put(key, bytesOf(10, seed)))

  private def shapes(f: Fixture, keys: Seq[String]): Future[Vector[Vector[(String, Int)]]] =
    each(keys)(f.shape(_, seeds))

  private def bulk(f: Fixture, atPrepared: (Int, Seq[String]) => Future[Any] = (_, _) => Future.unit,
                   registry: Option[BucketRegistry] = None): SeamDelete =
    val seams = new VersionSeams(f.gateway, registry.getOrElse(f.buckets))
    new SeamDelete(f, atPrepared, registry, Some(seams))

  private val always = () => Future.successful(true)

  /** Every change made, and `removed` versions removed by them */
  private def all(deleted: Int, removed: Int = 0): Result =
    Result(deleted, 0, Vector.empty, stopped = false, removed)

  /** The removal of the versions of `key` at `places`, the newest first */
  private def removal(f: Fixture, key: String, places: Int*): Future[KeyChange] =
    f.versionsOf(key).map(some => KeyChange(key, VersionChange.Remove(places.map(some(_).id).toSet)))

  // -- change --

  tested("changes of several kinds go in one transaction: markers over objects, and versions removed"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(List("a", "b", "c"))(putAll(f, _, 1 to 3))
      b <- removal(f, "b", 0, 2)
      c <- removal(f, "c", 1)
      engine = bulk(f)
      asked = new ConcurrentLinkedQueue[(KeyChange, Vector[Option[Int]])]
      result <- engine.change(Bucket, f.record, Vector(KeyChange("a", DeleteCurrent), b, c))((change, view) =>
        asked.add((change, Vector(Some(view.archived.size))))
        true, (), always)
      left <- shapes(f, List("a", "b", "c"))
      marker <- f.versionsOf("a").map(_.head)
    yield
      result shouldBe all(3, removed = 3)
      engine.attempts shouldBe List(Seq("a", "b", "c"))
      asked.asScala.toList.map(_._1) shouldBe List(KeyChange("a", DeleteCurrent), b, c)
      left shouldBe Vector(Vector("id" -> 0, "id" -> 3, "id" -> 2, "id" -> 1), Vector("id" -> 2),
        Vector("id" -> 3, "id" -> 1))
      marker.value.getMarker.owner shouldBe f.record.owner

  tested("in a suspended bucket a change puts a null marker in the place of the null version"): f =>
    for
      _ <- putAll(f, "a", List(1))
      _ <- f.turn(Enabled)
      _ <- putAll(f, "b", List(2))
      _ <- f.turn(Suspended)
      result <- bulk(f).change(Bucket, f.record, Vector("a", "b").map(KeyChange(_, DeleteCurrent)))((_, _) => true, (),
        always)
      left <- shapes(f, List("a", "b"))
    yield
      result shouldBe all(2)
      left shouldBe Vector(Vector("null" -> 0), Vector("null" -> 0, "id" -> 2))

  tested("batches hold up to 100 versions, in order, and the changes of one key go in different ones"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(List("a", "b", "c"))(putAll(f, _, (1 to 60).map(_ % 9 + 1)))
      a <- removal(f, "a", 0 until 60*)
      b <- removal(f, "b", 0 until 60*)
      c1 <- removal(f, "c", 0)
      c2 <- removal(f, "c", 1)
      engine = bulk(f)
      result <- engine.change(Bucket, f.record, Vector(a, b, c1, c2))((_, _) => true, (), always)
      left <- f.versions
    yield
      result shouldBe all(4, removed = 122)
      engine.attempts shouldBe List(Seq("a"), Seq("b", "c"), Seq("c"))
      left.view.mapValues(_.size).toMap shouldBe Map("c" -> 58)

  test("a change of more versions than a batch holds, and one that writes, are refused"):
    val many = (1 to 101).map(i => VersionId(i.toLong, 0)).toSet
    KeyChange("k", VersionChange.Remove(many)).size shouldBe 101
    KeyChange("k", VersionChange.Remove(Set.empty)).size shouldBe 1
    an[IllegalArgumentException] should be thrownBy KeyChange("k", VersionChange.Write(null))

  tested("what `wanted` refuses is left, and what is not there is not asked about, and spared"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(List("a", "b"))(putAll(f, _, 1 to 2))
      gone <- removal(f, "b", 1)
      _ <- f.change("b", gone.change)
      a <- removal(f, "a", 1)
      engine = bulk(f)
      asked = new ConcurrentLinkedQueue[String]
      result <- engine.change(Bucket, f.record, Vector(a, gone))((change, _) =>
        asked.add(change.key)
        false, (), always)
      left <- shapes(f, List("a", "b"))
    yield
      result shouldBe Result(0, 2, Vector.empty, stopped = false)
      asked.asScala.toList shouldBe List("a")
      engine.attempts shouldBe empty
      left shouldBe Vector(Vector("id" -> 2, "id" -> 1), Vector("id" -> 2))

  /** The changes under a batch by which its version, archived when it was asked for, is no longer what was judged */
  for (what, shape) <- List("became current" -> Vector("id" -> 1), "is the newest archived still, under a new object" ->
      Vector("id" -> 3, "id" -> 2, "id" -> 1)) do
    tested(s"a judge that refuses after a change under it: the version $what"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- each(List("a", "b"))(putAll(f, _, 1 to 2))
        changes <- each(List("a", "b"))(removal(f, _, 1))
        // For the noncurrent alone, and only while one object is over them
        judge = (change: KeyChange, view: KeyView) =>
          change.change match
            case VersionChange.Remove(ids) =>
              ids.forall(view.archived.contains) && view.current.exists(_.value.getEntry.size == 10)
            case _ => false
        engine = bulk(f, (n, _) =>
          if n > 1 then Future.unit
          else if what == "became current" then removal(f, "a", 0).flatMap(top => f.change("a", top.change))
          // It touches no version named, so another collision is what has it judged again
          else f.put("a", bytesOf(5000, 3)).flatMap(_ => Future.failed(failure())))
        result <- engine.change(Bucket, f.record, changes)(judge, (), always)
        left <- f.versionsOf("a")
        other <- f.shape("b", seeds)
      yield
        result shouldBe Result(1, 1, Vector.empty, stopped = false, removed = 1)
        engine.attempts shouldBe List(Seq("a", "b"), Seq("b"))
        left should have size shape.size
        other shouldBe Vector("id" -> 2)

  tested("a guard that fails keeps every change from being made, and `proceed` ends the call"): f =>
    val key = BucketSetting.Lifecycle.key
    for
      _ <- f.turn(Enabled)
      _ <- each(keys(4))(putAll(f, _, 1 to 2))
      settings = Buckets.settingsObject(f.record)
      revision = () => client.settledReader.read(settings).map(_.contents(key).revision)
      judged <- revision()
      changes <- each(keys(4))(removal(f, _, 0, 1))
      _ <- setKey(client, settings, key, Some(Array[Byte](1)))
      engine = bulk(f)
      guard = (tx: Transaction) => tx.guardKeys(settings, None, List(SharedKeyGuard.Item.Present(key, judged)))
      result <- engine.change(Bucket, f.record, changes)((_, _) => true, guard(summon[Transaction]),
        () => revision().map(_ == judged))
      left <- f.versions
    yield
      result shouldBe Result(0, 0, Vector.empty, stopped = true)
      left.values.map(_.size).toSet shouldBe Set(2)

  tested("`proceed` false in the middle: what was changed before stays so, and the rest is left"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(keys(150))(putAll(f, _, List(1)))
      engine = bulk(f, (n, _) => if n == 2 then Future.failed(failure()) else Future.unit)
      result <- engine.change(Bucket, f.record, keys(150).map(KeyChange(_, DeleteCurrent)))((_, _) => true, (),
        () => Future.successful(false))
      left <- shapes(f, keys(150))
    yield
      result shouldBe Result(100, 0, Vector.empty, stopped = true)
      left shouldBe Vector.fill(100)(Vector("id" -> 0, "id" -> 1)) ++ Vector.fill(50)(Vector("id" -> 1))

  for committed <- List(true, false) do
    tested(s"a batch of unknown outcome is counted once, and puts one marker a key, committed: $committed"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- each(List("a", "b"))(putAll(f, _, 1 to 3))
        b <- removal(f, "b", 0, 2)
        _ <- waitForTransactionsToComplete()
        _ = if committed then net.reportCommitAsUnknown(_ => true)
        engine = bulk(f, (n, _) => if n == 1 && !committed then Future.failed(unknown()) else Future.unit)
        result <- engine.change(Bucket, f.record, Vector(KeyChange("a", DeleteCurrent), b))((_, _) => true, (), always)
        left <- shapes(f, List("a", "b"))
      yield
        net.pendingUnknownCommits shouldBe 0
        result shouldBe all(2, removed = 2)
        engine.attempts should have size (if committed then 1 else 2)
        left shouldBe Vector(Vector("id" -> 0, "id" -> 3, "id" -> 2, "id" -> 1), Vector("id" -> 2))

  tested("removals alone, of unknown outcome, count as deleted once they are gone, though nothing proves it"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(List("a", "b"))(putAll(f, _, 1 to 3))
      changes <- each(List("a", "b"))(removal(f, _, 1))
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(_ => true)
      engine = bulk(f)
      result <- engine.change(Bucket, f.record, changes)((_, _) => true, (), always)
      left <- shapes(f, List("a", "b"))
    yield
      net.pendingUnknownCommits shouldBe 0
      result shouldBe all(2, removed = 2)
      engine.attempts should have size 1
      left shouldBe Vector.fill(2)(Vector("id" -> 3, "id" -> 1))

  tested("a change that always fails is given up on after 5 attempts alone, and the others are made"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(keys(4))(putAll(f, _, List(1)))
      engine = bulk(f, (_, some) => if some.contains("k002") then Future.failed(failure()) else Future.unit)
      result <- engine.change(Bucket, f.record, keys(4).map(KeyChange(_, DeleteCurrent)))((_, _) => true, (), always)
      left <- shapes(f, keys(4))
    yield
      result shouldBe Result(3, 0, Vector("k002"), stopped = false)
      engine.attempts.count(_ == Seq("k002")) shouldBe 5
      left shouldBe Vector.fill(4)(Vector("id" -> 0, "id" -> 1)).updated(2, Vector("id" -> 1))

  tested("a record that says for good that versions were never kept has the keys that have some given up on"): f =>
    for
      _ <- putAll(f, "z", List(1))
      _ <- f.turn(Enabled)
      _ <- putAll(f, "a", 1 to 2)
      registry = new BucketRegistry(f.gateway.service):
        override def getRevised(name: String, check: io.github.aspen_ddp.amoebas3.bucket.AccessCheck) =
          super.getRevised(name, check).map((_, revision) => (f.record, revision))
      result <- bulk(f, registry = Some(registry)).change(Bucket, f.record,
        Vector("a", "z").map(KeyChange(_, DeleteCurrent)))((_, _) => true, (), always)
      left <- shapes(f, List("a", "z"))
    yield
      result shouldBe Result(1, 0, Vector("a"), stopped = false)
      left shouldBe Vector(Vector("id" -> 2, "id" -> 1), Vector.empty)

  tested("a bucket being deleted gets no marker: the call fails"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- putAll(f, "a", List(1))
      _ <- f.markDeleting()
      failed <- bulk(f).change(Bucket, f.record, Vector(KeyChange("a", DeleteCurrent)))((_, _) => true, (), always)
        .failed
      _ <- f.markLive()
      left <- f.shape("a", seeds)
    yield
      failed shouldBe a[S3Error.OperationAborted]
      left shouldBe Vector("id" -> 1)

  atest("a bucket created again under the calls is left alone"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.turn(Enabled)
        _ <- each(keys(2))(putAll(f, _, List(1)))
        again = () =>
          for
            _ <- f.removeAll()
            _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
            _ <- f.buckets.create(Bucket, Owner)
            _ <- f.turn(Enabled)
            _ <- each(keys(2))(putAll(f, _, List(2)))
            _ <- Future.failed(failure())
          yield ()
        engine = bulk(f, (n, _) => if n == 1 then again() else Future.unit)
        result <- engine.change(Bucket, f.record, keys(2).map(KeyChange(_, DeleteCurrent)))((_, _) => true, (), always)
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
        left <- shapes(Fixture(f.gateway, f.buckets, record), keys(2))
      yield
        result shouldBe Result(0, 2, Vector.empty, stopped = false)
        left shouldBe Vector.fill(2)(Vector("id" -> 2))

  atest("a bucket created again before the first read, which the caller did not judge, is left alone"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        _ <- f.buckets.create(Bucket, Owner)
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
        now = Fixture(f.gateway, f.buckets, record)
        _ <- putAll(now, "a", List(1))
        engine = bulk(now)
        result <- engine.change(Bucket, f.record, Vector(KeyChange("a", DeleteCurrent)))((_, _) => true, (), always)
        left <- now.objects
      yield
        result shouldBe Result(0, 1, Vector.empty, stopped = false)
        engine.attempts shouldBe empty
        left shouldBe Vector("a")

  // -- delete, of entries already judged: lifecycle runs of a bucket that never had versioning --

  tested("`delete` leaves everything of a bucket whose versioning was set"): f =>
    for
      _ <- putAll(f, "a", List(1))
      _ <- f.turn(Enabled)
      _ <- putAll(f, "b", 1 to 2)
      items <- f.items
      latest <- f.buckets.getUnchecked(Bucket).map(_.get)
      engine = bulk(f)
      byLatest <- engine.delete(Bucket, latest, items)((_, _) => true, (), always)
      // The versions are spared by an old record too
      byOld <- engine.delete(Bucket, f.record, items.filter(_.key == "b"))((_, _) => true, (), always)
      left <- shapes(f, List("a", "b"))
    yield
      byLatest shouldBe Result(0, 2, Vector.empty, stopped = false)
      byOld shouldBe Result(0, 1, Vector.empty, stopped = false)
      engine.attempts shouldBe empty
      left shouldBe Vector(Vector("null" -> 1), Vector("id" -> 2, "id" -> 1))

  tested("`delete` leaves what got versions since it was judged, though it is wanted"): f =>
    for
      _ <- each(keys(3))(putAll(f, _, List(1)))
      items <- f.items
      engine = bulk(f, (n, _) => if n == 1 then f.turn(Enabled).flatMap(_ => putAll(f, "k001", List(2)))
        else Future.unit)
      result <- engine.delete(Bucket, f.record, items.slice(1, 2))((_, _) => true, (), always)
      left <- shapes(f, keys(3))
    yield
      result shouldBe Result(0, 1, Vector.empty, stopped = false)
      left shouldBe Vector(Vector("null" -> 1), Vector("id" -> 2, "null" -> 1), Vector("null" -> 1))
