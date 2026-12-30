package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{TieredKeyValueList, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*
import scala.util.Random

/** DeleteObjects in a bucket that keeps versions: of keys, which puts delete markers there, and of versions */
class VersionedBatchDeleteSuite extends VersionFixtures:
  import ObjectStore.UncertainDelete

  /** The tests over all races, and of thousands of versions, make many requests */
  override def testTimeout: FiniteDuration = 10.minutes

  private type Answer = Either[S3Error, DeleteResult]

  private val ok: Answer = Right(DeleteResult())
  private val internalError: Answer = Left(S3Error.InternalError())
  private val Null = Some(VersionIds.Null)
  private val NoVersion = Some("0" * 32)
  private val Garbage = Array[Byte](-1, -1, -1)
  private val Exists = Some(DeleteCondition(etag = Some("*")))
  private val OtherSize = Some(DeleteCondition(size = Some(99)))

  private val seeds: Map[Seq[Byte], Int] =
    (1 to 9).map(seed => bytesOf(10, seed).toSeq -> seed).toMap + (Seq.empty -> -1)

  private def shown(version: Stored): String = Versions.shownId(version.value)

  private def removed(id: Option[String], marker: Boolean = false): Answer = Right(DeleteResult(id, marker))

  private def mention(key: String, id: Option[String] = None, condition: Option[DeleteCondition] = None) =
    ObjectIdentifier(key, id, condition)

  private def putAll(f: Fixture, key: String, some: Seq[Int]): Future[Vector[Option[String]]] =
    each(some)(seed => f.put(key, bytesOf(10, seed)).map(_.versionId))

  /** A store whose DeleteObjects a test sees and disturbs, besides what it can of other requests: `beforeRun` before
    * each read of the index of a batch, `atBatch` once one is staged, both given its number, from 1, and `atAside` as
    * a mention goes to the single delete
    */
  private class Batches(f: Fixture, registry: Option[BucketRegistry] = None)
      extends VersionSeams(f.gateway, registry.getOrElse(f.buckets)):
    @volatile var beforeRun: Int => Future[Any] = _ => Future.unit
    @volatile var atBatch: Int => Future[Any] = _ => Future.unit
    @volatile var atAside: Int => Future[Any] = _ => Future.unit
    private val runs = new AtomicInteger
    private val singles = new ConcurrentLinkedQueue[(ObjectIdentifier, Option[UncertainDelete])]

    private val bulk = new SeamDelete(f, (n, _) => atBatch(n), registry, Some(this)):
      override private[objects] def read(tree: TieredKeyValueList, keys: Seq[Key]) =
        beforeRun(runs.incrementAndGet()).flatMap(_ => super.read(tree, keys))

    override private[objects] def bulkDelete: BulkDelete = bulk

    /** How often the keys of a batch were read, each run of neighbours by itself */
    def reads: Int = runs.get

    /** The keys of each batch staged */
    def batches: List[Seq[String]] = bulk.attempts

    /** The mentions that went to the single delete, with the attempts of unknown outcome that it went on from */
    def aside: List[(ObjectIdentifier, Option[UncertainDelete])] = singles.asScala.toList

    override private[objects] def delete(request: DeleteObjectRequest, deleteId: UUID, check: AccessCheck,
                                         uncertain: Option[UncertainDelete]): Future[DeleteResult] =
      singles.add((ObjectIdentifier(request.key, request.versionId, request.condition), uncertain))
      atAside(singles.size).flatMap(_ => super.delete(request, deleteId, check, uncertain))

  private def deleteMany(store: ObjectStore, ids: Seq[ObjectIdentifier],
                         authorize: ObjectIdentifier => Authorize = _ => Authorize.Always): Future[Vector[Answer]] =
    store.deleteMany(DeleteObjectsRequest(authorize, Bucket, ids.toVector)).map: results =>
      results.map(_._1) shouldBe ids.toVector
      results.map(_._2)

  /** `change` the first time, then nothing */
  private def once(change: => Future[Any]): Int => Future[Any] =
    val done = new AtomicBoolean
    _ => if done.compareAndSet(false, true) then change else Future.unit

  /** `change` once a batch was read `reads` times, a key at a time, before any of its keys is read again */
  private def readingAgain(store: Batches, reads: Int)(change: => Future[Any]): Unit =
    lazy val changed = change
    store.beforeRun = n => if n > reads then changed else Future.unit

  // -- Many versions --

  /** Gives `key`, which has a version, `n` more under it, older ones, whose content is that of its current one */
  private def fill(f: Fixture, key: String, n: Int): Future[Unit] =
    for
      top <- f.versionsOf(key).map(_.head)
      copies = Vector.tabulate(n): i =>
        val id = VersionId(i + 1L, i.toLong)
        val value = Versions.archived(Versions.current(top.value, id, isNull = false, None, 0), 1)
        TKVLInsert(VersionId.treeKey(key, id), Value(value.toByteArray), requireDoesNotExist = true)
      _ <- each(copies.grouped(100).toSeq): some =>
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: versions that never were")
          f.buckets.versionsTree(Bucket, f.record, settled = false).prepareUpdates(some.toList, Nil)
    yield ()

  tested("1,000 versions of 10 keys go in 10 transactions, each answered, and nothing is left"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(keys(10))(key => f.put(key, bytesOf(10, 1)).flatMap(_ => fill(f, key, 99)))
      all <- f.versions
      ids = Random(1).shuffle(all.toVector.flatMap((k, some) => some.map(v => mention(k, Some(shown(v))))))
      store = new Batches(f)
      answers <- deleteMany(store, ids)
      left <- f.versions
      _ <- f.drain()
      index <- f.index
    yield
      ids should have size 1000
      answers shouldBe ids.map(id => removed(id.versionId))
      store.batches should have size 10
      store.aside shouldBe empty
      left shouldBe empty
      index shouldBe empty

  tested("250 versions of a key and one kept go in 3 transactions, the oldest first, and one version is brought back"):
    f =>
      for
        _ <- f.turn(Enabled)
        _ <- f.put("k", bytesOf(10, 1))
        _ <- fill(f, "k", 250)
        before <- f.versionsOf("k")
        kept = before(100)
        store = new Batches(f)
        after = new ConcurrentLinkedQueue[Vector[VersionId]]
        _ = store.atBatch = _ => f.versionsOf("k").map(some => after.add(some.map(_.id)))
        ids = before.filterNot(_ == kept).map(v => mention("k", Some(shown(v))))
        answers <- deleteMany(store, ids)
        left <- f.versionsOf("k")
      yield
        answers shouldBe ids.map(id => removed(id.versionId))
        store.batches should have size 3
        // What was there as each was staged
        after.asScala.toList.map(_.size) shouldBe List(251, 151, 51)
        after.asScala.toList(1) shouldBe before.map(_.id).take(151)
        // The current one goes with the last alone
        store.inserted should have size 1
        left.map(_.id) shouldBe Vector(kept.id)

  tested("a key of up to 100 versions is not divided, one of more fills up the batch before it"): f =>
    val versions = Vector("a" -> 1, "b" -> 100, "c" -> 1, "d" -> 150)
    for
      _ <- f.turn(Enabled)
      _ <- each(versions): (key, n) =>
        f.put(key, bytesOf(10, 1)).flatMap(_ => fill(f, key, n - 1))
      before <- f.versions
      store = new Batches(f)
      sizes = new ConcurrentLinkedQueue[Int]
      _ = store.atBatch = _ => f.versions.map(some => sizes.add(some.values.map(_.size).sum))
      ids = versions.flatMap((key, _) => before(key)).map: v =>
        mention(before.find(_._2.contains(v)).get._1, Some(shown(v)))
      answers <- deleteMany(store, ids)
      left <- f.versions
    yield
      answers shouldBe ids.map(id => removed(id.versionId))
      store.batches shouldBe List(Seq("a"), Seq("b"), Seq("c", "d"), Seq("d"))
      // What was there as each was staged
      sizes.asScala.toList shouldBe List(252, 251, 151, 51)
      left shouldBe empty

  tested("10,000 versions of a key, deleted page by page as they are listed, are all gone in 10 transactions a page"):
    f =>
      val total = 10000
      def page(gone: Int): Future[Int] =
        val store = new Batches(f)
        f.store.listVersions(ListObjectVersionsRequest(Authorize.Always, Bucket)).flatMap: listed =>
          val ids = listed.versions.collect { case ListedVersion.Object(info, _) => mention(info.key, info.versionId) }
          if ids.isEmpty then Future.successful(gone)
          else
            deleteMany(store, ids).flatMap: answers =>
              answers shouldBe ids.map(id => removed(id.versionId))
              store.batches.size should be <= 12
              store.aside shouldBe empty
              page(gone + ids.size)
      for
        _ <- f.turn(Enabled)
        _ <- f.put("k", bytesOf(10, 1))
        _ <- fill(f, "k", total - 1)
        gone <- page(0)
        left <- f.versions
      yield
        gone shouldBe total
        left shouldBe empty

  // -- Keys --

  tested("100 keys get their markers in one transaction, each answered with its own, whether there was an object"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(keys(50))(key => f.put(key, bytesOf(10, 1)))
      store = new Batches(f)
      answers <- deleteMany(store, keys(100).map(mention(_)))
      versions <- f.versions
    yield
      store.batches shouldBe List(keys(100))
      answers shouldBe keys(100).map(key => removed(Some(shown(versions(key).head)), marker = true))
      answers.distinct should have size 100
      versions.values.foreach(some => some.head.value.getMarker.owner shouldBe f.record.owner)
      for (key, i) <- keys(100).zipWithIndex do versions(key) should have size (if i < 50 then 2 else 1)

  tested("when Suspended the markers are null ones, in the place of null versions, whose data goes"): f =>
    val Size = 5000
    for
      _ <- f.put("null", bytesOf(Size, 1))
      _ <- f.put("under", bytesOf(Size, 2))
      _ <- f.turn(Enabled)
      _ <- f.put("under", bytesOf(Size, 3))
      _ <- f.put("id", bytesOf(Size, 4))
      before <- f.versions
      _ <- f.turn(Suspended)
      store = new Batches(f)
      answers <- deleteMany(store, Vector("absent", "id", "null", "under").map(mention(_)))
      versions <- f.versions
      frees <- f.frees
    yield
      store.batches should have size 1
      answers shouldBe Vector.fill(4)(removed(Null, marker = true))
      versions.view.mapValues(_.map(_.id)).toMap.filter(_._2.size > 1).map((k, ids) => k -> ids.tail) shouldBe
        Map("id" -> before("id").map(_.id), "under" -> before("under").take(1).map(_.id))
      frees should contain theSameElementsAs
        List(before("null").head, before("under")(1)).flatMap(v => dataOf(v.entry))

  /** The keys of each batch, by the bytes of their entries in `sizes` */
  private def moved(batches: List[Seq[String]], sizes: Map[String, Int]): List[Int] =
    batches.map(_.map(sizes).sum)

  tested("no transaction moves more than 256 KiB of entries, and halving for that is no failure"): f =>
    val metadata = ObjectMetadata(user = Vector("x" -> "y" * 10000))
    def put(key: String) =
      val digests = BodyDigests(1, MessageDigest.getInstance("MD5").digest(Array[Byte](1)), None)
      f.store.put(PutObjectRequest(Authorize.Always, Bucket, key, 1, ByteStream(Array[Byte](1)),
        Future.successful(digests), Owner, metadata = metadata))
    def sizes(versions: Map[String, Vector[Stored]]) = versions.map((k, some) => k -> some.last.value.serializedSize)
    for
      _ <- f.turn(Enabled)
      _ <- each(keys(100))(put)
      size <- f.versions.map(sizes)
      down = new Batches(f)
      marked <- deleteMany(down, keys(100).map(mention(_)))
      versions <- f.versions
      // Each marker goes, and what is under it moves back
      up = new Batches(f)
      ids = keys(100).map(key => mention(key, Some(shown(versions(key).head))))
      back <- deleteMany(up, ids)
      left <- f.versions
    yield
      size.values.min should be > 10000
      for batches <- List(down.batches, up.batches) do
        batches.flatten.sorted shouldBe keys(100)
        batches.size should be > 3
        moved(batches, size).max should be <= BulkDelete.MaxMovedBytes
      marked.map(_.map(_.deleteMarker)) shouldBe Vector.fill(100)(Right(true))
      back shouldBe ids.map(id => removed(id.versionId, marker = true))
      left.values.map(_.size).toSet shouldBe Set(1)
      left.values.foreach(_.head.value.value.isEntry shouldBe true)

  // The record is read once for the call and once for the batch. As before there were versions, a bucket that never had
  // any has its index read once more, its versions tree not at all, and its state neither read nor guarded
  atest("what a batch of 5 keys reads, and in one transaction, by the bucket's versioning"):
    audited: audit =>
      for
        f <- setup()
        counting = new CountingRegistry(f.gateway.service)
        store = new Batches(f, Some(counting))
        _ <- each(keys(5))(putAll(f, _, List(1)))
        (never, _) <- counting.costOf(audit)(deleteMany(store, keys(5).map(mention(_))))
        _ <- f.turn(Enabled)
        _ <- each(keys(5))(putAll(f, _, 1 to 2))
        (marks, _) <- counting.costOf(audit)(deleteMany(store, keys(5).map(mention(_))))
        versions <- f.versions
        ids = keys(5).map(key => mention(key, Some(shown(versions(key)(1)))))
        (removals, _) <- counting.costOf(audit)(deleteMany(store, ids))
      yield
        val costs = List(never, marks, removals)
        costs.map(cost => (cost.records, cost.index, cost.versions, cost.transactions.size)) shouldBe
          List((2, 1, 0, 1), (3, 1, 0, 1), (2, 1, 1, 1))
        never.states shouldBe 0

  // -- What the mentions of one key are answered --

  tested("a plain key and one of its versions, in both orders, and one version twice"): f =>
    for
      _ <- f.turn(Enabled)
      ids <- each(List("a", "b", "c"))(key => putAll(f, key, 1 to 3))
      store = new Batches(f)
      answers <- deleteMany(store, Vector(mention("a"), mention("a", ids(0)(2)), mention("b", ids(1)(2)), mention("b"),
        mention("c", ids(2)(0)), mention("c", ids(2)(0))))
      shapes <- each(List("a", "b", "c"))(f.shape(_, seeds))
      markers <- each(List("a", "b"))(f.versionsOf(_).map(some => Some(shown(some.head))))
    yield
      answers shouldBe Vector(removed(markers(0), marker = true), removed(ids(0)(2)), removed(ids(1)(2)),
        removed(markers(1), marker = true), removed(ids(2)(0)), ok)
      shapes shouldBe Vector(Vector("id" -> 0, "id" -> 2, "id" -> 1), Vector("id" -> 0, "id" -> 2, "id" -> 1),
        Vector("id" -> 3, "id" -> 2))
      store.batches shouldBe List(Seq("c"))

  tested("a key named twice gets two markers, and with a condition the second fails over the first"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(List("a", "b"))(putAll(f, _, List(1)))
      answers <- deleteMany(f.store, Vector(mention("a"), mention("b", condition = Exists), mention("a"),
        mention("b", condition = Exists), mention("absent", condition = Exists), mention("absent")))
      shapes <- each(List("a", "b", "absent"))(f.shape(_, seeds))
    yield
      answers.map(_.isRight) shouldBe Vector(true, true, true, false, true, true)
      answers(3) shouldBe Left(Exists.get.overDeleteMarker)
      answers(4) shouldBe ok
      answers(5).map(_.deleteMarker) shouldBe Right(true)
      answers(0) should not be answers(2)
      shapes shouldBe Vector(Vector("id" -> 0, "id" -> 0, "id" -> 1), Vector("id" -> 0, "id" -> 1), Vector("id" -> 0))

  tested("null, an id that is none, one that is not there, and conditions, each for its own mention"): f =>
    for
      _ <- putAll(f, "k", List(1))
      _ <- f.turn(Enabled)
      ids <- putAll(f, "k", 2 to 4)
      _ <- f.remove("m")
      marker <- f.versionsOf("m").map(some => Some(shown(some.head)))
      refused = (id: ObjectIdentifier) =>
        if id.key == "refused" then (_: BucketAccess) => Left(S3Error.AccessDenied()) else Authorize.Always
      store = new Batches(f)
      answers <- deleteMany(store, Vector(mention("k", Some("nonsense")), mention("k", Null), mention("k", NoVersion),
        mention("k", ids(0), OtherSize), mention("k", ids(1), Exists), mention("k", ids(2), OtherSize),
        mention("k", ids(2), Exists), mention("m", marker, OtherSize), mention("m", Null),
        mention("refused", Some("nonsense"))), refused)
      left <- f.shape("k", seeds)
      none <- f.versionsOf("m")
    yield
      answers(0).left.toOption.get shouldBe a[S3Error.InvalidArgument]
      answers.tail shouldBe Vector(removed(Null), ok, Left(S3Error.PreconditionFailed("x-amz-if-match-size")),
        removed(ids(1)), Left(S3Error.PreconditionFailed("x-amz-if-match-size")), removed(ids(2)),
        removed(marker, marker = true), ok, Left(S3Error.AccessDenied()))
      left shouldBe Vector("id" -> 2)
      none shouldBe empty
      store.batches should have size 1
      store.aside shouldBe empty

  tested("the version that comes back is one that was named, and stays by its condition"): f =>
    for
      _ <- f.turn(Enabled)
      ids <- putAll(f, "k", 1 to 4)
      store = new Batches(f)
      answers <- deleteMany(store, Vector(mention("k", ids(3)), mention("k", ids(2), OtherSize), mention("k", ids(1))))
      left <- f.shape("k", seeds)
    yield
      answers shouldBe
        Vector(removed(ids(3)), Left(S3Error.PreconditionFailed("x-amz-if-match-size")), removed(ids(1)))
      left shouldBe Vector("id" -> 3, "id" -> 1)
      // At the first attempt
      store.reads shouldBe 1
      store.batches should have size 1
      store.aside shouldBe empty

  tested("a plain key after a mention of it that found nothing for its condition gets its marker"): f =>
    for
      _ <- f.turn(Enabled)
      store = new Batches(f)
      answers <- deleteMany(store,
        Vector(mention("k", condition = Exists), mention("k", NoVersion), mention("k"), mention("k", NoVersion)))
      left <- f.versionsOf("k")
    yield
      store.aside should have size 3
      answers shouldBe Vector(ok, ok, removed(Some(shown(left.head)), marker = true), ok)
      left should have size 1

  tested("a plain key over its current marker: with any condition it fails, without one it gets another"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(List("a", "b", "c"))(f.remove(_))
      answers <- deleteMany(f.store,
        Vector(mention("a", condition = Exists), mention("b", condition = OtherSize), mention("c")))
      shapes <- each(List("a", "b", "c"))(f.shape(_, seeds))
    yield
      answers.take(2) shouldBe Vector(Left(Exists.get.overDeleteMarker), Left(OtherSize.get.overDeleteMarker))
      answers(2).map(_.deleteMarker) shouldBe Right(true)
      shapes.map(_.size) shouldBe Vector(1, 1, 2)

  tested("no null version is removed by the id it is stored under"): f =>
    for
      _ <- each(List("a", "b"))(putAll(f, _, List(1)))
      _ <- f.turn(Enabled)
      _ <- putAll(f, "b", List(2))
      all <- f.versions
      ids = List("a", "b").map(key => mention(key, Some(all(key).last.id.render)))
      answers <- deleteMany(f.store, ids)
      left <- f.versions
    yield
      answers shouldBe Vector(ok, ok)
      left.view.mapValues(_.map(_.id)).toMap shouldBe all.view.mapValues(_.map(_.id)).toMap

  tested("in a bucket whose versioning was never set, null is the object, and another id nothing"): f =>
    for
      _ <- each(List("a", "b", "c", "d"))(putAll(f, _, List(1)))
      store = new Batches(f)
      answers <- deleteMany(store, Vector(mention("a", Null), mention("a", Null), mention("b", NoVersion),
        mention("c", Some("nonsense")), mention("d"), mention("d", Null), mention("absent", Null)))
      left <- f.objects
    yield
      answers.patch(3, Nil, 1).distinct shouldBe Vector(ok)
      answers(3).left.toOption.get shouldBe a[S3Error.InvalidArgument]
      left shouldBe Vector("b", "c")
      store.batches shouldBe List(Seq("a"))

  // -- Unknown outcomes --

  for later <- List("PUT over", "removed", "") do
    tested("a batch of markers that committed, its outcome unknown: each key is answered with its own, and gets no " +
        s"second one${if later.isEmpty then "" else s", though one was $later since"}"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- each(keys(5))(putAll(f, _, List(1)))
        store = new Batches(f)
        made = new ConcurrentLinkedQueue[Map[String, String]]
        change = () =>
          for
            versions <- f.versions
            _ = made.add(versions.map((k, some) => k -> shown(some.head)))
            _ <- later match
              case "PUT over" => putAll(f, "k001", List(2))
              case "removed" => f.remove("k001", Some(shown(versions("k001").head)))
              case _ => Future.unit
          yield ()
        _ <- waitForTransactionsToComplete()
        _ = readingAgain(store, 5)(change())
        _ = net.reportCommitAsUnknown(_ => true)
        answers <- deleteMany(store, keys(5).map(mention(_)))
        shapes <- each(keys(5))(f.shape(_, seeds))
      yield
        net.pendingUnknownCommits shouldBe 0
        store.batches should have size 1
        store.aside shouldBe empty
        answers shouldBe keys(5).map(key => removed(Some(made.peek()(key)), marker = true))
        val plain = Vector("id" -> 0, "id" -> 1)
        shapes shouldBe Vector.fill(5)(plain).updated(1, later match
          case "PUT over" => ("id" -> 2) +: plain
          case "removed" => plain.tail
          case _ => plain)

  tested("a marker of unknown outcome, alone and archived since, is found by the single delete"): f =>
    for
      _ <- f.turn(Enabled)
      store = new Batches(f)
      _ = readingAgain(store, 2)(each(List("a", "b"))(putAll(f, _, List(2))))
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(_ => true)
      answers <- deleteMany(store, Vector(mention("a"), mention("b")))
      versions <- each(List("a", "b"))(f.versionsOf)
    yield
      net.pendingUnknownCommits shouldBe 0
      store.aside.map((id, uncertain) => (id.key, uncertain.isDefined)).toSet shouldBe Set("a" -> true, "b" -> true)
      answers shouldBe versions.map(some => removed(Some(shown(some(1))), marker = true))
      versions.map(_.size) shouldBe Vector(2, 2)

  tested("a marker of unknown outcome under a condition that a later object does not meet is still the answer"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(List("a", "b"))(putAll(f, _, List(1)))
      store = new Batches(f)
      _ = readingAgain(store, 2)(each(List("a", "b"))(f.put(_, bytesOf(11, 2))))
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(_ => true)
      ten = Some(DeleteCondition(size = Some(10)))
      answers <- deleteMany(store, Vector(mention("a", condition = ten), mention("b", condition = ten)))
      versions <- each(List("a", "b"))(f.versionsOf)
    yield
      net.pendingUnknownCommits shouldBe 0
      answers shouldBe versions.map(some => removed(Some(shown(some(1))), marker = true))

  tested("a batch of removals that committed, its outcome unknown, is answered as made, and removes no more"): f =>
    for
      _ <- putAll(f, "n", List(1))
      _ <- f.turn(Enabled)
      ids <- each(List("a", "b"))(putAll(f, _, 1 to 3))
      _ <- f.turn(Suspended)
      store = new Batches(f)
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(_ => true)
      // Another null version, once the first is gone
      _ = readingAgain(store, 3)(putAll(f, "n", List(2)))
      answers <- deleteMany(store, Vector(mention("a", ids(0)(0)), mention("a", ids(0)(0)), mention("a", ids(0)(2)),
        mention("b", ids(1)(1)), mention("n", Null)))
      shapes <- each(List("a", "b", "n"))(f.shape(_, seeds))
    yield
      net.pendingUnknownCommits shouldBe 0
      store.batches should have size 1
      answers shouldBe Vector(removed(ids(0)(0)), ok, removed(ids(0)(2)), removed(ids(1)(1)), removed(Null))
      shapes shouldBe Vector(Vector("id" -> 2), Vector("id" -> 3, "id" -> 1), Vector("null" -> 2))

  tested("a null version written since an attempt of unknown outcome to remove null stays, whatever is asked"): f =>
    for
      _ <- each(List("a", "b", "c"))(putAll(f, _, List(1)))
      _ <- f.turn(Enabled)
      _ <- f.turn(Suspended)
      store = new Batches(f)
      _ = store.atBatch = once(Future.failed(unknown()))
      _ = readingAgain(store, 3)(each(List("a", "b"))(key => f.put(key, bytesOf(11, 2))))
      ten = Some(DeleteCondition(size = Some(10)))
      answers <- deleteMany(store, Vector(mention("a", Null), mention("b", Null, ten), mention("c", Null, ten)))
      left <- f.versions
    yield
      // Whether the first null version of b was removed by this, its condition holding, is not known
      answers shouldBe Vector(removed(Null), internalError, removed(Null))
      left.view.mapValues(_.map(_.entry.size)).toMap shouldBe Map("a" -> Vector(11), "b" -> Vector(11))

  tested("versioning turned on between two attempts of a batch: the next makes markers, and archives"): f =>
    for
      _ <- each(keys(3))(putAll(f, _, List(1)))
      store = new Batches(f)
      _ = store.atBatch = once(f.turn(Enabled).flatMap(_ => Future.failed(failure())))
      answers <- deleteMany(store, keys(3).map(mention(_)))
      versions <- each(keys(3))(f.versionsOf)
      shapes <- each(keys(3))(f.shape(_, seeds))
    yield
      store.batches should have size 2
      answers shouldBe versions.map(some => removed(Some(shown(some.head)), marker = true))
      shapes shouldBe Vector.fill(3)(Vector("id" -> 0, "null" -> 1))

  tested("a record read before versioning was set is read again, which is no failure"): f =>
    for
      _ <- f.turn(Enabled)
      ids <- each(keys(3))(putAll(f, _, 1 to 2))
      reads = new AtomicInteger
      registry = new BucketRegistry(f.gateway.service):
        override def get(name: String, check: AccessCheck) =
          super.get(name, check).map(now => if reads.incrementAndGet() <= 2 then f.record else now)
      store = new Batches(f, Some(registry))
      answers <- deleteMany(store, Vector(mention("k000"), mention("k001", ids(1)(0)), mention("k002", ids(2)(1))))
      shapes <- each(keys(3))(f.shape(_, seeds))
    yield
      store.batches should have size 1
      store.aside shouldBe empty
      answers.map(_.map(_.versionId)).tail shouldBe Vector(Right(ids(1)(0)), Right(ids(2)(1)))
      shapes shouldBe Vector(Vector("id" -> 0, "id" -> 2, "id" -> 1), Vector("id" -> 2), Vector("id" -> 1))

  tested("a record that says for good that versions were never kept fails the keys that have some, and no others"): f =>
    for
      _ <- putAll(f, "z", List(1))
      _ <- f.turn(Enabled)
      ids <- each(List("a", "b"))(putAll(f, _, 1 to 2))
      registry = new BucketRegistry(f.gateway.service):
        override def getRevised(name: String, check: AccessCheck) =
          super.getRevised(name, check).map((_, revision) => (f.record, revision))
      store = new Batches(f, Some(registry))
      answers <- deleteMany(store, Vector(mention("a"), mention("b", ids(1)(0)), mention("z")))
      shapes <- each(List("a", "b", "z"))(f.shape(_, seeds))
    yield
      answers shouldBe Vector(internalError, internalError, ok)
      shapes shouldBe Vector(Vector("id" -> 2, "id" -> 1), Vector("id" -> 2, "id" -> 1), Vector.empty)

  // -- Damage --

  /** `k` with 1 and 2 archived, and what replaced 3 damaged. The versions before that */
  private def damagedCurrent(f: Fixture): Future[Vector[Stored]] =
    for
      _ <- putAll(f, "k", List(1))
      _ <- f.turn(Enabled)
      _ <- putAll(f, "k", 2 to 3)
      before <- f.versionsOf("k")
      _ <- f.overwrite("k", Garbage)
    yield before

  tested("under a damaged current value versions are removed by their ids, and of others it is not said they are gone"):
    f =>
      for
        before <- damagedCurrent(f)
        answers <- deleteMany(f.store, Vector(mention("k", Some(shown(before(1)))), mention("k", NoVersion),
          mention("k", Some(shown(before(0))))))
        current <- f.inIndex("k")
        _ <- f.remove("k", Null)
        left <- f.shape("k", seeds)
      yield
        answers shouldBe Vector(removed(Some(shown(before(1)))), internalError, internalError)
        current shouldBe Garbage
        left shouldBe Vector("null" -> 1)

  tested("null names a damaged current value first, and named again the null version under it"): f =>
    for
      before <- damagedCurrent(f)
      one <- deleteMany(f.store, Vector(mention("k", Null), mention("other", Null)))
      left <- f.shape("k", seeds)
      _ <- f.overwrite("k", Garbage)
      two <- deleteMany(f.store, Vector(mention("k", Null), mention("k", Null)))
      none <- f.versionsOf("k")
    yield
      one shouldBe Vector(removed(Null), ok)
      left shouldBe Vector("id" -> 2, "null" -> 1)
      two shouldBe Vector(removed(Null), removed(Null))
      none shouldBe empty

  tested("a damaged version is removed by its id, archived or current again, and a plain key puts a marker over one"):
    f =>
      for
        _ <- f.turn(Enabled)
        ids <- each(List("a", "b", "c"))(putAll(f, _, 1 to 3))
        all <- f.versions
        _ <- each(List("a", "b"))(key => f.overwriteArchived(key, all(key)(1).id, Garbage))
        _ <- f.remove("b", ids(1)(2))
        _ <- f.overwrite("c", Garbage)
        answers <- deleteMany(f.store, Vector(mention("a", ids(0)(1)), mention("b", ids(1)(1)), mention("c")))
        shapes <- each(List("a", "b", "c"))(f.shape(_, seeds))
      yield
        answers.take(2) shouldBe Vector(removed(ids(0)(1)), removed(ids(1)(1)))
        answers(2).map(_.deleteMarker) shouldBe Right(true)
        shapes shouldBe Vector(Vector("id" -> 3, "id" -> 1), Vector("id" -> 1), Vector("id" -> 0, "id" -> 2, "id" -> 1))

  /** Makes the write id of the current value of `key` 3 bytes long: it is damaged, and its version can still be read */
  private def damageWriteId(f: Fixture, key: String, before: Vector[Stored]): Future[Unit] =
    val entry = before.head.entry
    f.overwrite(key, before.head.value.withEntry(entry.copy(writeId = entry.writeId.substring(0, 3))).toByteArray)

  /** Keys whose null version, the oldest, has two names, or may be thought to: how they are made, of 1 to `n`, and
    * then damaged, given the versions before that
    */
  private val aliases = List[(String, Int, (Fixture, String, Vector[Stored]) => Future[Any])](
    ("the readable id of a damaged current value", 2, damageWriteId),
    ("the readable id of a damaged current value, a version between them", 3, damageWriteId),
    ("the id of the archived null version", 2, (_, _, _) => Future.unit),
    ("the id of the archived null version, damaged", 2, (f, k, before) =>
      f.overwriteArchived(k, before.last.id, Garbage)),
    ("the id of the null version, damaged and current again", 2, (f, k, before) =>
      for
        _ <- f.overwriteArchived(k, before.last.id, Garbage)
        _ <- f.remove(k, Some(shown(before.head)))
      yield ()))

  tested("null and the readable id of a damaged current value, where a batch is full after one of them"): f =>
    // 99 names before those of `k`, or of `l`
    val fillers = Vector.tabulate(99)(i => mention(f"a$i%02d", NoVersion))
    for
      _ <- each(List("k", "l"))(putAll(f, _, List(1)))
      _ <- f.turn(Enabled)
      _ <- each(List("k", "l"))(putAll(f, _, List(2)))
      made <- f.versions
      _ <- each(List("k", "l"))(k => damageWriteId(f, k, made(k)))
      readable = (k: String) => mention(k, Some(made(k).head.id.render))
      nullFirst <- deleteMany(f.store, fillers ++ Vector(mention("k", Null), readable("k")))
      idFirst <- deleteMany(f.store, fillers ++ Vector(readable("l"), mention("l", Null)))
      left <- each(List("k", "l"))(f.shape(_, seeds))
    yield
      // Null is the damaged value while that is there, and then the version under it
      nullFirst.drop(99) shouldBe Vector(removed(Null), ok)
      idFirst.drop(99) shouldBe Vector(removed(readable("l").versionId), removed(Null))
      left shouldBe Vector(Vector("null" -> 1), Vector.empty)

  for (what, n, damage) <- aliases; nullFirst <- List(false, true) do
    tested(s"null ${if nullFirst then "before" else "after"} $what: answered, and left, as by single DELETEs"): f =>
      val outcomes = List("known", "unknown, committed", "unknown, not committed")
      val ks = "single" :: outcomes
      for
        _ <- each(ks)(putAll(f, _, List(1)))
        _ <- f.turn(Enabled)
        _ <- each(ks)(putAll(f, _, 2 to n))
        made <- f.versions
        _ <- each(ks)(k => damage(f, k, made(k)))
        mentions = (k: String) =>
          val id = if what.contains("current value") then made(k).head.id else made(k).last.id
          val both = Vector(mention(k, Some(id.render)), mention(k, Null))
          if nullFirst then both.reverse else both
        singles <- each(mentions("single"))(id => f.remove(id.key, id.versionId))
        answered <- each(outcomes): outcome =>
          val store = new Batches(f)
          for
            _ <- waitForTransactionsToComplete()
            _ = outcome match
              case "unknown, committed" => net.reportCommitAsUnknown(_ => true)
              case "unknown, not committed" =>
                val failing = once(Future.failed(unknown()))
                store.atBatch = failing
                store.atPrepared = failing
              case _ => ()
            answers <- deleteMany(store, mentions(outcome))
          yield
            net.pendingUnknownCommits shouldBe 0
            answers
        left <- f.versions
      yield
        // By version, null or an id, as the ids themselves are of another key
        def named(answer: DeleteResult) = answer.versionId.map(_ == VersionIds.Null)
        def leftOf(k: String) = left.getOrElse(k, Vector.empty).map(v => Versions.isNull(v.value))
        for (outcome, answers) <- outcomes.zip(answered) do
          withClue(s"$outcome, $answers: "):
            answers.map(_.map(named)) shouldBe singles.map(one => Right(named(one)))
            leftOf(outcome) shouldBe leftOf("single")

  tested("versions of an attempt of unknown outcome that did not commit, the current one damaged since: none is said " +
    "to be gone, and none goes"): f =>
    for
      _ <- putAll(f, "k", List(1))
      _ <- f.turn(Enabled)
      ids <- putAll(f, "k", 2 to 3)
      store = new Batches(f)
      _ = store.atBatch = once(Future.failed(unknown()))
      before <- f.versionsOf("k")
      _ = readingAgain(store, 1)(damageWriteId(f, "k", before))
      answers <- deleteMany(store, Vector(mention("k", ids(1)), mention("k", Null)))
      _ <- f.remove("k", Null)
      left <- f.shape("k", seeds)
    yield
      answers shouldBe Vector(internalError, internalError)
      left shouldBe Vector("id" -> 2, "null" -> 1)

  // -- The bucket --

  tested("in a bucket being deleted versions are removed though a marker of their batch is refused"): f =>
    for
      _ <- f.turn(Enabled)
      ids <- putAll(f, "k", 1 to 3)
      _ <- f.markDeleting()
      answers <- deleteMany(f.store, Vector(mention("a"), mention("k", ids(0)), mention("k", ids(2)),
        mention("k", NoVersion)))
      _ <- f.markLive()
      left <- f.shape("k", seeds)
      none <- f.versionsOf("a")
    yield
      answers shouldBe Vector(Left(S3Error.OperationAborted()), removed(ids(0)), removed(ids(2)), ok)
      left shouldBe Vector("id" -> 2)
      none shouldBe empty

  tested("no marker goes into a bucket being deleted, and removals alone need no live bucket"): f =>
    for
      _ <- f.turn(Enabled)
      ids <- putAll(f, "k", 1 to 2)
      _ <- f.markDeleting()
      marked <- deleteMany(f.store, Vector(mention("a"), mention("b")))
      gone <- deleteMany(f.store, Vector(mention("k", ids(0)), mention("absent", Null)))
      _ <- f.markLive()
      left <- f.shape("k", seeds)
      none <- f.versionsOf("a")
    yield
      marked.foreach(_.left.toOption.get shouldBe a[S3Error.OperationAborted])
      gone shouldBe Vector(removed(ids(0)), ok)
      left shouldBe Vector("id" -> 2)
      none shouldBe empty

  // Its registry is its own: `tested` looks at the bucket that is gone
  for isUnknown <- List(false, true) do
    atest(s"the bucket deleted and created again under a batch of markers and removals, unknown outcome: $isUnknown"):
      audited: _ =>
        for
          base <- setup()
          f = base.through(new VersionSeams(base.gateway, base.buckets))
          _ <- f.turn(Enabled)
          ids <- putAll(f, "k", 1 to 2)
          store = new Batches(f)
          again = () =>
            for
              _ <- f.removeAll()
              _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
              _ <- f.buckets.create(Bucket, Owner)
              _ <- f.turn(Enabled)
              _ <- each(List("a", "k"))(putAll(f, _, List(3)))
              _ <- Future.failed(if isUnknown then unknown() else failure())
            yield ()
          _ = store.atBatch = once(again())
          answers <- deleteMany(store, Vector(mention("a"), mention("k", ids(0)), mention("k", ids(1))))
          record <- f.buckets.getUnchecked(Bucket).map(_.get)
          now = Fixture(f.gateway, f.buckets, record)
          shapes <- each(List("a", "k"))(now.shape(_, seeds))
        yield
          if isUnknown then
            // All of it went with the bucket
            answers shouldBe Vector(ok, ok, ok)
            shapes shouldBe Vector(Vector("id" -> 3), Vector("id" -> 3))
          else
            // Judged by the new bucket, as a request that comes now would be
            answers(0).map(_.deleteMarker) shouldBe Right(true)
            answers.tail shouldBe Vector(ok, ok)
            shapes shouldBe Vector(Vector("id" -> 0, "id" -> 3), Vector("id" -> 3))

  // -- Races --

  /** What else happens to `k`, and which of its versions it removes, by place; it may put any number there */
  private case class Race(name: String, removes: Set[Int])(val run: (Fixture, String, Vector[String]) => Future[Any])

  private val races = List(
    Race("a PUT", Set.empty)((f, k, _) => putAll(f, k, List(4))),
    Race("a DELETE", Set.empty)((f, k, _) => f.remove(k)),
    Race("the removal of the current version", Set(0))((f, k, ids) => f.remove(k, Some(ids(0)))),
    Race("the removal of the second", Set(1))((f, k, ids) => f.remove(k, Some(ids(1)))),
    Race("a PUT, and the removal of the current version", Set(0)): (f, k, ids) =>
      putAll(f, k, List(4)).flatMap(_ => f.remove(k, Some(ids(0)))),
    Race("the removal of the null version", Set(2))((f, k, ids) => f.remove(k, Some(ids(2)))),
    // None has any over a marker
    Race("a change of tags", Set.empty): (f, k, _) =>
      f.tagged(k, None, "a" -> "b").recover { case _: S3Error.NoSuchKey => None })

  /** What is asked of `k`, by the places of its versions, None the key itself */
  private val asked: List[List[Option[Int]]] = List(List(None), List(Some(0)), List(Some(1)), List(Some(2)),
    List(Some(0), Some(1)), List(Some(0), Some(1), Some(2)), List(None, Some(1)), List(Some(0), None))

  private val moments = List[(String, Batches => (Int => Future[Any]) => Unit)](
    "before the read" -> (s => race => s.beforeRun = race),
    "between the reads" -> (s => race => { s.betweenTrees = race; s.beforeWalk = race }),
    "before it is staged" -> (s => race => { s.beforeIndexWrite = race; s.beforeArchiveWrite = race }),
    "once it is staged" -> (s => race => { s.atBatch = race; s.atPrepared = race }))

  for
    state <- List(Enabled, Suspended)
    (when, set) <- moments
    outcome <- List("known", "unknown, committed", "unknown, not committed")
  do
    tested(s"$state, every race $when, the first outcome $outcome: what is named goes, and nothing else does"): f =>
      val cases = for what <- asked; race <- races yield (what, race)
      val ran = new AtomicInteger
      for
        _ <- each(cases.indices)(i => putAll(f, s"k$i", List(1)))
        _ <- f.turn(Enabled)
        _ <- each(cases.indices)(i => putAll(f, s"k$i", 2 to 3))
        _ <- f.turn(state)
        _ <- each(cases.zipWithIndex):
          case ((what, race), i) =>
            val k = s"k$i"
            for
              before <- f.versionsOf(k)
              ids = before.map(shown)
              store = new Batches(f)
              raced = new AtomicBoolean
              _ <- waitForTransactionsToComplete()
              _ = set(store)(once { raced.set(true); race.run(f, k, ids) })
              _ =
                if outcome == "unknown, not committed" then
                  val first = store.atBatch
                  val failing = once(Future.failed(unknown()))
                  store.atBatch = n => first(n).flatMap(_ => failing(n))
                else if outcome == "unknown, committed" then
                  // Of the batch, and not of the race
                  net.reportCommitAsUnknown(writes(s"other$i"))
              mentions = what.map(place => mention(k, place.map(ids))) :+ mention(s"other$i")
              answers <- deleteMany(store, mentions)
              _ = if raced.get then ran.incrementAndGet()
              after <- f.versionsOf(k)
              shape <- f.shape(k, seeds)
              other <- f.versionsOf(s"other$i")
            yield
              withClue(s"$k, $what under ${race.name}, answered $answers, left $shape: "):
                checkRace(state, what, if raced.get then Some(race) else None, before, after, answers.init,
                  isUncertain = outcome != "known")
                other should have size 1
                answers.last shouldBe removed(Some(shown(other.head)), marker = true)
      yield
        net.pendingUnknownCommits shouldBe 0
        // A key alone is not read between the reads, but for a null version that goes
        if state == Enabled || when != "between the reads" then
          ran.get shouldBe (if when == "between the reads" then cases.size - races.size else cases.size)

  /** Checks what `answers` say of `what`, asked of a key that had the versions `before`, and what is there `after`. A
    * null version may be another by then: a write when Suspended replaces it. A marker of unknown outcome that would
    * replace one is then an InternalError, as in a single DELETE, and destroys nothing
    */
  private def checkRace(state: BucketVersioning, what: List[Option[Int]], race: Option[Race], before: Vector[Stored],
                        after: Vector[Stored], answers: Vector[Answer], isUncertain: Boolean): Unit =
    val isNull = (v: Stored) => Versions.isNull(v.value)
    val removedByRace = race.fold(Set.empty[Int])(_.removes)
    val gone = what.flatten.toSet ++ removedByRace
    val puts = race.count(_.name.startsWith("a PUT"))
    val marks = race.count(_.name == "a DELETE")
    val isUnknown = state == Suspended && isUncertain && answers.head == internalError && what == List(None)
    for (place, answer) <- what.zip(answers) if !isUnknown do
      answer.isRight shouldBe true
      place match
        case None => answer.map(_.deleteMarker) shouldBe Right(true)
        case Some(at) if !removedByRace(at) && !isNull(before(at)) =>
          answer shouldBe removed(Some(shown(before(at))))
        case _ => ()
    for (version, place) <- before.zipWithIndex if state == Enabled || !isNull(version) do
      after.exists(_.id == version.id) shouldBe !gone(place)
    val news = after.filterNot(v => before.exists(_.id == v.id))
    if state == Enabled then
      news.count(_.value.value.isMarker) shouldBe what.count(_.isEmpty) + marks
      news.count(_.value.value.isEntry) shouldBe puts
      for (place, answer) <- what.zip(answers) if place.isEmpty do
        after.map(v => Some(shown(v))) should contain (answer.toOption.get.versionId)
    else
      news.count(!isNull(_)) shouldBe 0
      val asksForNull = what.contains(None) || what.flatten.exists(at => isNull(before(at)))
      if !asksForNull then
        news.map(v => v.value.value.isMarker) shouldBe Vector.fill(puts)(false) ++ Vector.fill(marks)(true)
        if puts + marks == 0 then after.exists(isNull) shouldBe !removedByRace(2)
      else if isUnknown then
        // What the race put there stays
        news.count(_.value.value.isEntry) shouldBe puts
      else if what.last.isEmpty then
        after.count(isNull) shouldBe 1

  tested("two DeleteObjects of the same versions at once: both are answered, and what neither named stays"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(keys(10))(putAll(f, _, 1 to 5))
      before <- f.versions
      // The current one, and every other one of the rest
      ids = keys(10).flatMap(key => before(key).zipWithIndex.collect { case (v, i) if i % 2 == 0 =>
        mention(key, Some(shown(v))) })
      stores = Vector.fill(2)(new Batches(f))
      staged = new AtomicInteger
      both = scala.concurrent.Promise[Unit]()
      _ = stores.foreach(_.atBatch = _ =>
        if staged.incrementAndGet() == 2 then both.trySuccess(())
        both.future)
      answers <- Future.traverse(stores)(deleteMany(_, ids))
      after <- f.versions
    yield
      for of <- answers; (answer, id) <- of.zip(ids) do List(ok, removed(id.versionId)) should contain (answer)
      // Each was removed by one of them at least
      for i <- ids.indices do answers.map(_(i)) should contain (removed(ids(i).versionId))
      for key <- keys(10) do after(key).map(_.id) shouldBe before(key).zipWithIndex.filter(_._2 % 2 == 1).map(_._1.id)

  tested("two DeleteObjects of the same keys at once put a marker each"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(keys(10))(putAll(f, _, List(1)))
      answers <- Future.traverse(Vector(1, 2))(_ => deleteMany(new Batches(f), keys(10).map(mention(_))))
      shapes <- each(keys(10))(f.shape(_, seeds))
    yield
      answers.flatten.toSet should have size 20
      shapes shouldBe Vector.fill(10)(Vector("id" -> 0, "id" -> 0, "id" -> 1))

  tested("the version that comes back as the current one goes is among those of the next batch, a PUT landing first"):
    f =>
      for
        _ <- f.turn(Enabled)
        _ <- f.put("k", bytesOf(10, 1))
        _ <- fill(f, "k", 149)
        before <- f.versionsOf("k")
        store = new Batches(f)
        // Another request takes the newest 20 first, so the second batch finds its current version gone, and another
        _ = store.atBatch = n =>
          if n == 2 then f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket,
            before.take(20).map(v => mention("k", Some(shown(v)))))).flatMap(_ => putAll(f, "k", List(2)))
          else Future.unit
        ids = before.map(v => mention("k", Some(shown(v))))
        answers <- deleteMany(store, ids)
        left <- f.shape("k", seeds)
      yield
        answers.zip(ids).foreach((answer, id) => List(ok, removed(id.versionId)) should contain (answer))
        left shouldBe Vector("id" -> 2)
