package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, BucketSetting, Buckets}
import io.github.aspen_ddp.amoebas3.cleanup.{CleanupDrainer, CleanupFixtures, CleanupHandlers, Finish}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.tree.HostEntryGone
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.SharedKeyGuard

import com.google.protobuf.ByteString

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

/** `BulkDelete`: what it deletes, spares and gives up on, and what its cleanup leaves once the queue has drained */
class BulkDeleteSuite extends AmoebaS3Suite with CleanupFixtures:
  import BulkDelete.{Item, Result}

  private val Bucket = "bucket-a"
  private val Segment = 8 * 1024

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  /** A bulk delete that notes the keys of every attempt staged and runs `atPrepared`, given the attempt's number, from
    * 1, and its keys, before the commit
    */
  private class SeamDelete(f: Fixture, atPrepared: (Int, Seq[String]) => Future[Any] = (_, _) => Future.unit,
                           registry: Option[BucketRegistry] = None)
      extends BulkDelete(f.gateway, registry.getOrElse(f.buckets), f.store):
    private val staged = new ConcurrentLinkedQueue[Seq[String]]
    def attempts: List[Seq[String]] = staged.asScala.toList
    override private[amoebas3] def prepared(keys: Seq[String]): Future[Unit] =
      staged.add(keys)
      atPrepared(staged.size, keys).map(_ => ())

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry, record: BucketRecord):
    val store = new SmallTreeStore(gateway, buckets, Segment, 256)

    def put(key: String, bytes: Array[Byte]): Future[ObjectInfo] =
      val digests = BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)
      store.put(PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
        Future.successful(digests), Owner))

    def putAll(keys: Seq[String], size: Int = 10): Future[Unit] =
      keys.grouped(10).foldLeft(Future.unit): (done, some) =>
        done.flatMap(_ => Future.traverse(some)(put(_, new Array[Byte](size))).map(_ => ()))

    def copy(from: String, to: String): Future[ObjectInfo] =
      store.copy(CopyObjectRequest(Authorize.Always, Authorize.Always, Bucket, to, CopySource(Bucket, from), Owner,
        None, _ => Right(()), None))

    def tag(key: String, tags: (String, String)*): Future[Unit] =
      store.putTags(PutObjectTagsRequest(Authorize.Always, Bucket, key, ObjectTags.stored(tags)))

    def delete(key: String): Future[Unit] =
      store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key)).map(_ => ())

    /** Every value of the index, in key order */
    def index: Future[Vector[(String, IndexValue, ObjectRevision)]] =
      // By `foreach`, as `queued` walks, parsing after it
      val values = Vector.newBuilder[(Key, Array[Byte], ObjectRevision)]
      buckets.indexTree(Bucket, record).foreach: (_, k, vs) =>
        values += ((k, vs.value.bytes, vs.revision))
        Future.unit
      .map: _ =>
        values.result().map((k, bytes, revision) => (new String(k.bytes, "UTF-8"), IndexEntries.parse(bytes), revision))
          .sortBy(_._1)

    def items: Future[Vector[Item]] =
      index.map(_.collect { case (key, IndexValue(IndexValue.Value.Entry(e), _), revision) => Item(key, e, revision) })

    def objects: Future[Vector[String]] = items.map(_.map(_.key))

    /** The delete id of each tombstone */
    def tombstones: Future[Map[String, ByteString]] =
      index.map(_.collect { case (key, IndexValue(IndexValue.Value.Tombstone(t), _), _) => key -> t.deleteId }.toMap)

    def purges: Future[List[CleanupEntry.PurgeTombstone]] =
      queued(gateway).map(_.flatMap(_._2.entry.purgeTombstone))

    /** Every object the data of `item` takes */
    def objectsOf(item: Item): Future[List[ObjectPointer]] =
      IndexEntries.rootObject(item.entry) match
        case None => Future.successful(IndexEntries.segment(item.entry).toList)
        case Some(root) => segmentTree(client, root).map(tree => root :: tree.segments ++ tree.nodes)

    /** Writes `bytes` over the value at `key` */
    def overwrite(key: String, bytes: Array[Byte]): Future[Unit] =
      val indexKey = IndexEntries.indexKey(key)
      for
        held <- buckets.indexTree(Bucket, record).get(indexKey).map(_.get)
        _ <- client.transact: tx =>
          given Transaction = tx
          buckets.indexTree(Bucket, record, settled = false)
            .prepareUpdates(List(TKVLInsert(indexKey, Value(bytes), requiredRevision = Some(held.revision))), Nil)
      yield ()

    /** Passes over the queue, every entry due, until it is empty */
    def drain(): Future[Unit] =
      @volatile var now = System.currentTimeMillis() + 1.day.toMillis
      val drainer = CleanupDrainer.create(gateway, buckets, () => now)
      def round(left: Int): Future[Unit] =
        for
          _ <- waitForTransactionsToComplete()
          _ <- drainer.drainOnce()
          queue <- queued(gateway)
          _ <-
            if queue.isEmpty then Future.unit
            else if left == 0 then fail(s"the queue does not drain: $queue")
            else
              // Past any backoff of an entry whose handler collided
              now += CleanupDrainer.MaxBackoff.toMillis
              round(left - 1)
        yield ()
      round(20)

  private def setup(): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID(), repackMinSavings = 100))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
      record <- buckets.getUnchecked(Bucket).map(_.get)
    yield Fixture(started, buckets, record)

  private def keys(n: Int): Vector[String] = Vector.tabulate(n)(i => f"k$i%03d")

  /** Deletes `items` with nothing to guard, whatever became of them but for `wanted` */
  private def run(bulk: BulkDelete, f: Fixture, items: Vector[Item],
                  wanted: (String, IndexValue.ObjectEntry) => Boolean = (_, _) => false,
                  proceed: () => Future[Boolean] = () => Future.successful(true)): Future[Result] =
    bulk.delete(Bucket, f.record, items)(wanted, (), proceed)

  private def freed(pointers: Seq[ObjectPointer]): Future[Seq[Boolean]] =
    Future.traverse(pointers)(provenDeleted(client, _))

  atest("250 items go in 3 transactions, each batch under one delete id, and nothing of them is left once drained"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(248))
        _ <- f.put("k248", new Array[Byte](5000))
        _ <- f.put("k249", new Array[Byte](3 * Segment))
        items <- f.items
        data <- Future.traverse(items)(f.objectsOf).map(_.flatten)
        _ <- f.drain()
        bulk = new SeamDelete(f)
        result <- run(bulk, f, items)
        left <- f.objects
        tombstones <- f.tombstones
        purges <- f.purges
        _ <- f.drain()
        after <- f.index
        gone <- freed(data)
      yield
        items.map(_.key) shouldBe keys(250)
        result shouldBe Result(250, 0, Vector.empty, stopped = false)
        bulk.attempts shouldBe keys(250).grouped(100).toList
        left shouldBe empty
        tombstones.keySet shouldBe keys(250).toSet
        val ids = keys(250).grouped(100).map(_.map(tombstones).distinct).toList
        ids.map(_.size) shouldBe List(1, 1, 1)
        ids.flatten.distinct.size shouldBe 3
        purges.flatMap(p => p.keys.map(k => (k.toStringUtf8, p.deleteId))).sortBy(_._1) shouldBe
          tombstones.toList.sortBy(_._1)
        after shouldBe empty
        data.size should be > 5
        gone.distinct shouldBe Seq(true)

  // S3's longest key is 1,024 bytes: the batch spans many leaves of the index, and its purges many entries of the queue
  atest("a batch of 100 keys of 1,000 bytes goes in one transaction, and nothing of it is left once drained"):
    audited: _ =>
      val long = keys(100).map(_ + "x" * 996)
      for
        f <- setup()
        _ <- f.putAll(long, size = 5000)
        items <- f.items
        data <- Future.traverse(items)(f.objectsOf).map(_.flatten)
        _ <- f.drain()
        bulk = new SeamDelete(f)
        result <- run(bulk, f, items)
        left <- f.objects
        tombstones <- f.tombstones
        purges <- f.purges
        _ <- f.drain()
        after <- f.index
        gone <- freed(data)
      yield
        items.map(_.key) shouldBe long
        result shouldBe Result(100, 0, Vector.empty, stopped = false)
        bulk.attempts shouldBe List(long)
        left shouldBe empty
        tombstones.keySet shouldBe long.toSet
        purges.flatMap(_.keys).map(_.toStringUtf8).sorted shouldBe long
        purges.size should be > 1
        after shouldBe empty
        data should have size 100
        gone.distinct shouldBe Seq(true)

  atest("an object overwritten since it was judged stays with its new content, and the others go"):
    audited: _ =>
      val content = Array[Byte](1, 2, 3)
      for
        f <- setup()
        _ <- f.putAll(keys(10))
        items <- f.items
        bulk = new SeamDelete(f, (n, _) => if n == 1 then f.put("k004", content) else Future.unit)
        result <- run(bulk, f, items)
        left <- f.objects
        data <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, "k004", _ => Right(None)))
        bytes <- ByteStream.readAll(data.body, 100)
        _ <- f.drain()
        after <- f.objects
      yield
        result shouldBe Result(9, 1, Vector.empty, stopped = false)
        left shouldBe Vector("k004")
        bytes shouldBe content
        after shouldBe Vector("k004")

  atest("an object overwritten before its deletion is staged stays: the revision it was judged at is required"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(3))
        items <- f.items
        _ <- f.put("k001", Array[Byte](1, 2, 3))
        result <- run(new SeamDelete(f), f, items)
        left <- f.objects
      yield
        result shouldBe Result(2, 1, Vector.empty, stopped = false)
        left shouldBe Vector("k001")

  atest("an object whose tags changed is judged again: it stays if they no longer match, else it goes"):
    audited: _ =>
      def temporary(key: String, entry: IndexValue.ObjectEntry): Boolean =
        IndexEntries.info(key, entry).tags.entries.contains("keep" -> "no")
      for
        f <- setup()
        _ <- f.putAll(keys(10))
        _ <- Future.traverse(keys(10))(f.tag(_, "keep" -> "no"))
        items <- f.items
        change = () =>
          for
            _ <- f.tag("k004", "keep" -> "yes")
            _ <- f.tag("k005", "keep" -> "no", "more" -> "tags")
          yield ()
        bulk = new SeamDelete(f, (n, _) => if n == 1 then change() else Future.unit)
        result <- run(bulk, f, items, temporary)
        left <- f.objects
      yield
        result shouldBe Result(9, 1, Vector.empty, stopped = false)
        left shouldBe Vector("k004")

  atest("an overwritten object still wanted goes, with its new data"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(3), size = 5000)
        old <- f.items
        bulk = new SeamDelete(f, (n, _) => if n == 1 then f.put("k001", new Array[Byte](6000)) else Future.unit)
        // The new object, before it is deleted
        seen = new ConcurrentLinkedQueue[IndexValue.ObjectEntry]
        result <- run(bulk, f, old, (_, entry) => seen.add(entry))
        left <- f.objects
        _ <- f.drain()
        gone <- freed(old.map(_.entry).concat(seen.asScala).flatMap(IndexEntries.segment))
      yield
        result shouldBe Result(3, 0, Vector.empty, stopped = false)
        left shouldBe empty
        gone shouldBe Seq.fill(4)(true)

  atest("a key deleted, overwritten and deleted again gets a second delete id, and its first purge leaves it"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(3))
        items <- f.items
        _ <- waitForTransactionsToComplete()
        _ = net.reportCommitAsUnknown(_ => true)
        // The first attempt commits, its outcome unknown; the second, of the new object, likewise
        bulk = new SeamDelete(f, (n, _) =>
          Future.successful(if n == 2 then net.reportCommitAsUnknown(_ => true)))
        overwritten = new AtomicBoolean
        overwrite = () =>
          if overwritten.getAndSet(true) then Future.successful(true)
          else f.put("k001", Array[Byte](1, 2, 3)).map(_ => true)
        result <- run(bulk, f, items, (_, _) => true, overwrite)
        tombstones <- f.tombstones
        purges <- f.purges
        first = purges.find(_.keys.size == 3).get
        _ <- new CleanupHandlers(f.gateway, f.buckets)
          .handle(CleanupEntry(CleanupEntry.Entry.PurgeTombstone(first)), Finish.Nested)
        afterFirst <- f.tombstones
        _ <- f.drain()
        after <- f.index
      yield
        net.pendingUnknownCommits shouldBe 0
        result shouldBe Result(3, 0, Vector.empty, stopped = false)
        bulk.attempts shouldBe List(keys(3), Seq("k001"))
        tombstones("k000") shouldBe first.deleteId
        tombstones("k001") should not be first.deleteId
        purges.filterNot(_ == first).map(p => (p.keys.map(_.toStringUtf8), p.deleteId)) shouldBe
          List((Seq("k001"), tombstones("k001")))
        afterFirst shouldBe Map("k001" -> tombstones("k001"))
        after shouldBe empty

  atest("an object deleted since it was judged is spared, and the others go"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(10))
        items <- f.items
        bulk = new SeamDelete(f, (n, _) => if n == 1 then f.delete("k004") else Future.unit)
        result <- run(bulk, f, items, (_, _) => true)
        left <- f.objects
        tombstones <- f.tombstones
        purges <- f.purges
        _ <- f.drain()
        after <- f.index
      yield
        result shouldBe Result(9, 1, Vector.empty, stopped = false)
        left shouldBe empty
        tombstones.values.toSet.size shouldBe 2
        purges.map(_.keys.size).sorted shouldBe List(1, 9)
        after shouldBe empty

  atest("an entry damaged since it was judged is spared"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(3))
        items <- f.items
        damaged = IndexValue().withEntry(items(1).entry.copy(writeId = ByteString.copyFrom(Array[Byte](1))))
        bulk = new SeamDelete(f, (n, _) => if n == 1 then f.overwrite("k001", damaged.toByteArray) else Future.unit)
        result <- run(bulk, f, items, (_, _) => true)
        index <- f.index
      yield
        result shouldBe Result(2, 1, Vector.empty, stopped = false)
        index.collect { case (key, value, _) if value.value.isEntry => (key, value) } shouldBe Vector("k001" -> damaged)

  atest("a batch that committed with an unknown outcome is counted, and its cleanup queued once"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(keys(10), size = 5000)
        items <- f.items
        _ <- waitForTransactionsToComplete()
        _ = net.reportCommitAsUnknown(_ => true)
        bulk = new SeamDelete(f)
        result <- run(bulk, f, items)
        left <- f.objects
        queue <- queued(f.gateway)
      yield
        net.pendingUnknownCommits shouldBe 0
        result shouldBe Result(10, 0, Vector.empty, stopped = false)
        bulk.attempts.size shouldBe 1
        left shouldBe empty
        queue.flatMap(_._2.entry.purgeTombstone).flatMap(_.keys).map(_.toStringUtf8) shouldBe keys(10)
        queue.flatMap(_._2.entry.freeData).flatMap(_.segments).size shouldBe 10

  atest("an item that always fails is given up on after 5 attempts alone, and the others go"):
    audited: _ =>
      val bad = "k006"
      for
        f <- setup()
        _ <- f.putAll(keys(10))
        items <- f.items
        bulk = new SeamDelete(f, (_, keys) =>
          if keys.contains(bad) then Future.failed(new RuntimeException("a test's failure")) else Future.unit)
        result <- run(bulk, f, items)
        left <- f.objects
      yield
        result shouldBe Result(9, 0, Vector(bad), stopped = false)
        left shouldBe Vector(bad)
        bulk.attempts.count(_ == Seq(bad)) shouldBe 5
        // Halved after two failures each: 10, 5, then 3 or 2, and so on
        bulk.attempts.filter(_.contains(bad)).map(_.size) shouldBe List(10, 10, 5, 5, 3, 3, 2, 2, 1, 1, 1, 1, 1)

  atest("once the guard no longer holds and `proceed` says no, nothing more is deleted"):
    audited: _ =>
      val key = BucketSetting.Lifecycle.key
      for
        f <- setup()
        _ <- f.putAll(keys(30))
        items <- f.items
        settings = Buckets.settingsObject(f.record)
        revision = () => client.settledReader.read(settings).map(_.contents(key).revision)
        judged <- revision()
        change = () => setKey(client, settings, key, Some(Array[Byte](1)))
        bulk = new SeamDelete(f, (n, _) => if n == 2 then change() else Future.unit)
        guard = (tx: Transaction) =>
          tx.guardKeys(settings, None, List(SharedKeyGuard.Item.Present(key, judged)))
        result <- bulk.delete(Bucket, f.record, items, batch = 10)((_, _) => true, guard(summon[Transaction]),
          () => revision().map(_ == judged))
        left <- f.objects
        purges <- f.purges
      yield
        result shouldBe Result(10, 0, Vector.empty, stopped = true)
        bulk.attempts.size shouldBe 2
        left shouldBe keys(30).drop(10)
        purges.flatMap(_.keys).size shouldBe 10

  atest("a failure of `proceed` fails the call, with no further attempt"):
    audited: _ =>
      val unreadable = new RuntimeException("unreadable")
      for
        f <- setup()
        _ <- f.putAll(keys(2))
        items <- f.items
        bulk = new SeamDelete(f, (_, _) => Future.failed(new RuntimeException("a test's failure")))
        failed <- run(bulk, f, items, proceed = () => Future.failed(unreadable)).failed
        left <- f.objects
      yield
        failed shouldBe unreadable
        bulk.attempts.size shouldBe 1
        left shouldBe keys(2)

  atest("a failure to read the items again fails the call, with no further attempt"):
    audited: _ =>
      val unreadable = new RuntimeException("unreadable")
      for
        f <- setup()
        _ <- f.putAll(keys(2))
        items <- f.items
        reads = new AtomicInteger
        // The re-read is the only one that is settled
        registry = new BucketRegistry(f.gateway.service):
          override def indexTree(name: String, record: BucketRecord, settled: Boolean, deadlinePerRead: Boolean) =
            if settled then
              reads.incrementAndGet()
              throw unreadable
            super.indexTree(name, record, settled, deadlinePerRead)
        bulk = new SeamDelete(f, (_, _) => Future.failed(new RuntimeException("a test's failure")), Some(registry))
        failed <- run(bulk, f, items).failed
        left <- f.objects
      yield
        failed shouldBe unreadable
        reads.get shouldBe 1
        bulk.attempts.size shouldBe 1
        left shouldBe keys(2)

  atest("a tree found gone is tried again if the bucket is live, and fails the call if it is not"):
    audited: _ =>
      def treeGone = HostEntryGone(Buckets.registryKey(Bucket))
      val once = (n: Int, _: Seq[String]) => if n == 1 then Future.failed(treeGone) else Future.unit
      for
        f <- setup()
        _ <- f.putAll(keys(4))
        items <- f.items
        live <- run(new SeamDelete(f, once), f, items.take(2))
        deleting = new SeamDelete(f, (_, _) =>
          for
            _ <- Future.traverse(items.drop(2))(item => f.delete(item.key))
            _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
          yield throw treeGone)
        failed <- run(deleting, f, items.drop(2)).failed
        // The tree of a bucket that is gone reads empty: nothing is left to delete
        later <- run(new SeamDelete(f), f, items)
      yield
        live shouldBe Result(2, 0, Vector.empty, stopped = false)
        failed shouldBe S3Error.NoSuchBucket(Bucket)
        later shouldBe Result(0, 4, Vector.empty, stopped = false)

  atest("inline, one segment, a root object, and two copies of another: each reference is dropped once"):
    audited: _ =>
      def rootOf(items: Vector[Item], key: String): KeyValueObjectPointer =
        IndexEntries.rootObject(items.find(_.key == key).get.entry).get
      for
        f <- setup()
        _ <- f.put("inline", new Array[Byte](10))
        _ <- f.put("segment", new Array[Byte](5000))
        _ <- f.put("rooted", new Array[Byte](3 * Segment))
        _ <- f.put("shared", new Array[Byte](3 * Segment))
        _ <- f.copy("shared", "copy-1")
        _ <- f.copy("shared", "copy-2")
        _ <- waitForTransactionsToComplete()
        all <- f.items
        shared <- f.objectsOf(all.find(_.key == "shared").get)
        others <- Future.traverse(all.filter(i => i.key == "segment" || i.key == "rooted"))(f.objectsOf).map(_.flatten)
        // `shared` stays: its data has one reference left of three
        result <- run(new SeamDelete(f), f, all.filterNot(_.key == "shared"))
        queue <- queued(f.gateway)
        _ <- f.drain()
        info <- RootObjects.read(client, rootOf(all, "shared"), client.settledReader)
        othersFreed <- freed(others)
        sharedFreed <- freed(shared)
        body <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, "shared", _ => Right(None)))
        bytes <- ByteStream.readAll(body.body, 100000)
        last <- f.items
        _ <- run(new SeamDelete(f), f, last)
        _ <- f.drain()
        lastFreed <- freed(shared)
      yield
        result shouldBe Result(5, 0, Vector.empty, stopped = false)
        queue.count(_._2.entry.isFreeObject) shouldBe 3
        info.count shouldBe 1
        othersFreed.distinct shouldBe Seq(true)
        sharedFreed.distinct shouldBe Seq(false)
        bytes.length shouldBe 3 * Segment
        lastFreed.distinct shouldBe Seq(true)

  private def item(key: String, data: IndexValue.ObjectEntry.Data): Item =
    Item(key, IndexValue.ObjectEntry(owner = AccountIds.encode(Owner), data = data), ObjectRevision.Null)

  private val record = BucketRecord(creationId = ByteString.copyFrom(new Array[Byte](16)))

  test("cleanup cuts its entries at MaxCleanupBytes, each key once"):
    val long = Vector.tabulate(100)(i => f"$i%04d" + "x" * 996)
    val inline = IndexValue.ObjectEntry.Data.Inline(ByteString.EMPTY)
    def keysOf(names: Vector[String]) =
      val cleanup = BulkDelete.cleanup("b", record, names.map(item(_, inline)), UUID.randomUUID(), 5L, 1.minute)
      all(cleanup.map(_._2)) shouldBe 5L + IndexEntries.TombstonePurgeDelay.toMillis
      cleanup.map(_._1).foreach: entry =>
        if entry.getPurgeTombstone.keys.size > 1 then
          entry.toByteArray.length should be <= BulkDelete.MaxCleanupBytes
      cleanup.map(_._1.getPurgeTombstone.keys.map(_.toStringUtf8))
    val cut = keysOf(long)
    cut.flatten shouldBe long
    cut.map(_.size) shouldBe List.fill(25)(4)
    // The keys of a whole batch share one entry, if short
    keysOf(keys(100)).map(_.size) shouldBe List(100)

  test("cleanup gathers segments, and leaves each root object an entry of its own"):
    def bytes(i: Int, size: Int) = ByteString.copyFrom(Array.fill[Byte](size)(i.toByte))
    val segments = Vector.tabulate(60)(i => item(s"s$i", IndexValue.ObjectEntry.Data.Segment(bytes(i, 100))))
    // Two copies of one root object
    val rooted = Vector.fill(2)(item("r", IndexValue.ObjectEntry.Data.RootObject(bytes(9, 100))))
    val cleanup = BulkDelete.cleanup("b", record, segments ++ rooted, UUID.randomUUID(), 5L, 1.minute)
      .filterNot(_._1.entry.isPurgeTombstone)
    all(cleanup.map(_._2)) shouldBe 60005L
    val data = cleanup.flatMap(_._1.entry.freeData)
    data.flatMap(_.segments) shouldBe Vector.tabulate(60)(bytes(_, 100))
    data.size shouldBe 2
    cleanup.flatMap(_._1.entry.freeObject).map(_.rootObject) shouldBe List.fill(2)(bytes(9, 100))

  atest("held finds keys over many leaves, and leaves out the absent ones"):
    for
      f <- setup()
      _ <- f.putAll(keys(60), size = 1000)
      wanted = Vector("a", "k000", "k031", "k0315", "k032", "k059", "z")
      tree = f.buckets.indexTree(Bucket, f.record, deadlinePerRead = true)
      found <- BulkDelete.held(tree, wanted.map(IndexEntries.indexKey))
      none <- BulkDelete.held(tree, Nil)
    yield
      found.keySet.map((k: Key) => new String(k.bytes, "UTF-8")) shouldBe Set("k000", "k031", "k032", "k059")
      none shouldBe empty
