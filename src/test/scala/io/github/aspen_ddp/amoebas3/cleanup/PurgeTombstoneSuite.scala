package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{BulkDelete, IndexEntries, ObjectStore, Versions}
import io.github.aspen_ddp.amoebas3.uploads.{UploadKeys, Uploads}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.{AbortUploadRequest, Authorize, CompleteUploadRequest, CompletedPart,
  CreateUploadRequest, DeleteObjectRequest, ListObjectsRequest, PutObjectRequest, UploadPartRequest}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectId, Value}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.DataUpdate
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.google.protobuf.ByteString

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.Future
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.jdk.CollectionConverters.*

class PurgeTombstoneSuite extends AmoebaS3Suite with CleanupFixtures:

  private val Bucket = "bucket-a"
  private val Delay = IndexEntries.TombstonePurgeDelay.toMillis

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry):
    val store = new ObjectStore(gateway, buckets)
    val uploads = new Uploads(gateway, buckets, store)

    @volatile var now: Long = System.currentTimeMillis()

    def drainer(handlers: Option[CleanupHandlers] = None): CleanupDrainer =
      CleanupDrainer.create(gateway, buckets, () => now, handlers)

    def record: Future[BucketRecord] = buckets.getUnchecked(Bucket).map(_.get)

    def indexValue(key: String): Future[Option[Array[Byte]]] =
      record.flatMap(r => buckets.indexTree(Bucket, r).get(IndexEntries.indexKey(key)).map(_.map(_.value.bytes)))

    def uploadsKeys: Future[List[Key]] =
      record.flatMap: r =>
        buckets.uploadsTree(Bucket, r).foldLeft(List.empty[Key])((acc, contents) => acc ++ contents.keys)

    def listed: Future[List[String]] =
      store.list(ListObjectsRequest(Authorize.Always, Bucket)).map(_.objects.map(_.key).toList)

    /** The queue's purges of tombstones */
    def purges: Future[List[CleanupEntry.PurgeTombstone]] =
      queued(gateway).map(_.collect { case (_, CleanupEntry(CleanupEntry.Entry.PurgeTombstone(p), _)) => p })

  private def setup(): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield Fixture(started, buckets)

  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)

  private def put(f: Fixture, key: String, bytes: Array[Byte]): Future[Unit] =
    f.store.put(PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
      Future.successful(BodyDigests(bytes.length, md5(bytes), None)), Owner)).map(_ => ())

  private def delete(f: Fixture, key: String): Future[Unit] =
    f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key)).map(_ => ())

  /** Handlers that note the keys of every purge's transaction, which fails if it holds one of `bad` */
  private class SeamHandlers(f: Fixture, limit: FiniteDuration = CleanupHandlers.PurgeLimit)
      extends CleanupHandlers(f.gateway, f.buckets):
    @volatile var bad: Set[String] = Set.empty
    private val staged = new ConcurrentLinkedQueue[Seq[String]]
    def transactions: List[Seq[String]] = staged.asScala.toList
    override private[cleanup] def purgeLimit: FiniteDuration = limit
    override private[cleanup] def purging(keys: Seq[Key]): Future[Unit] =
      val names = keys.map(k => new String(k.bytes, "UTF-8")).sorted
      staged.add(names)
      if names.exists(bad) then Future.failed(new RuntimeException("a test's failure")) else Future.unit

  private def keys(n: Int): Vector[String] = Vector.tabulate(n)(i => f"k$i%03d")

  /** Puts `keys` and deletes them together, leaving one purge of them all in the queue, and nothing else */
  private def deletedTogether(f: Fixture, keys: Vector[String], size: Int = 1): Future[Unit] =
    for
      _ <- keys.grouped(10).foldLeft(Future.unit)((done, some) =>
        done.flatMap(_ => Future.traverse(some)(put(f, _, new Array[Byte](size))).map(_ => ())))
      _ <- deleteTogether(f, keys)
    yield ()

  private def deleteTogether(f: Fixture, keys: Vector[String]): Future[Unit] =
    for
      record <- f.record
      held <- BulkDelete.held(f.buckets.indexTree(Bucket, record), keys.map(IndexEntries.indexKey))
      items = keys.map: key =>
        val vs = held(IndexEntries.indexKey(key))
        BulkDelete.Item(key, IndexEntries.parse(vs.value.bytes).getEntry, vs.revision)
      _ <- new BulkDelete(f.gateway, f.buckets, f.store).delete(Bucket, record, items)((_, _) => false, (),
        () => Future.successful(true))
      _ <- waitForTransactionsToComplete()
    yield ()

  /** The keys the index still holds, tombstones included */
  private def held(f: Fixture): Future[List[String]] =
    f.record.flatMap: r =>
      f.buckets.indexTree(Bucket, r).foldLeft(List.empty[String]): (acc, contents) =>
        acc ++ contents.keys.map(k => new String(k.bytes, "UTF-8"))
    .map(_.sorted)

  /** The queue holds only purges of tombstones after the in-flight and data cleanups are drained */
  private def drainOthers(f: Fixture): Future[Int] =
    f.now = System.currentTimeMillis() + Delay
    f.drainer().drainOnce()

  atest("a deleted object's tombstone is purged"):
    audited: _ =>
      for
        f <- setup()
        _ <- put(f, "k", Array[Byte](1))
        _ <- put(f, "other", Array[Byte](2))
        _ <- delete(f, "k")
        listedBefore <- f.listed
        before <- f.indexValue("k")
        queuedPurges <- f.purges
        _ = f.now = System.currentTimeMillis()
        early <- f.drainer().drainOnce()
        stillThere <- f.indexValue("k")
        _ = f.now += Delay
        _ <- f.drainer().drainOnce()
        after <- f.indexValue("k")
        listedAfter <- f.listed
        queue <- queued(f.gateway)
      yield
        before should not be empty
        queuedPurges.size shouldBe 1
        early should be < 2
        stillThere should not be empty
        after shouldBe None
        listedAfter shouldBe listedBefore
        listedAfter shouldBe List("other")
        queue shouldBe empty

  atest("a tombstone replaced by a PUT is left and the entry dropped"):
    audited: _ =>
      for
        f <- setup()
        _ <- put(f, "k", Array[Byte](1))
        _ <- delete(f, "k")
        _ <- put(f, "k", Array[Byte](2))
        _ <- drainOthers(f)
        value <- f.indexValue("k")
        listed <- f.listed
        queue <- queued(f.gateway)
      yield
        value should not be empty
        listed shouldBe List("k")
        queue.filter(_._2.entry.isPurgeTombstone) shouldBe empty

  atest("a delete marker in the tombstone's place is left and the entry dropped"):
    val marker = Versions.marker(Owner, UUID.randomUUID(), 1).toByteArray
    audited: _ =>
      for
        f <- setup()
        _ <- put(f, "k", Array[Byte](1))
        _ <- delete(f, "k")
        purges <- f.purges
        record <- f.record
        key = IndexEntries.indexKey("k")
        tree = f.buckets.indexTree(Bucket, record, settled = false)
        held <- tree.get(key)
        _ <- client.transact: tx =>
          given Transaction = tx
          tree.prepareUpdates(List(TKVLInsert(key, Value(marker), requiredRevision = Some(held.get.revision))), Nil)
        _ <- drainOthers(f)
        value <- f.indexValue("k")
        queue <- queued(f.gateway)
      yield
        purges should have size 1
        value.map(_.toList) shouldBe Some(marker.toList)
        queue.filter(_._2.entry.isPurgeTombstone) shouldBe empty

  atest("a later tombstone (deleted again) is left for its own entry"):
    audited: _ =>
      for
        f <- setup()
        _ <- put(f, "k", Array[Byte](1))
        _ <- delete(f, "k")
        _ <- Future.unit
        firstDue = System.currentTimeMillis() + Delay
        _ <- put(f, "k", Array[Byte](2))
        _ <- delete(f, "k")
        both <- f.purges
        // Only the first entry is due
        _ = f.now = firstDue
        drainer = f.drainer()
        _ <- drainer.drainOnce()
        afterFirst <- f.indexValue("k")
        remaining <- f.purges
        _ = f.now = System.currentTimeMillis() + Delay
        _ <- drainer.drainOnce()
        afterSecond <- f.indexValue("k")
        queue <- queued(f.gateway)
      yield
        both.size shouldBe 2
        afterFirst should not be empty
        remaining.size shouldBe 1
        afterSecond shouldBe None
        queue shouldBe empty

  atest("the bucket deleted: the entry is dropped"):
    audited: _ =>
      for
        f <- setup()
        _ <- put(f, "k", Array[Byte](1))
        _ <- delete(f, "k")
        record <- f.record
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        gone <- f.buckets.getUnchecked(Bucket)
        _ = f.now = System.currentTimeMillis() + Delay
        _ <- f.drainer().drainOnce()
        queue <- queued(f.gateway)
      yield
        gone shouldBe None
        queue.filter(_._2.entry.isPurgeTombstone) shouldBe empty

  atest("the bucket deleted and recreated: the entry is dropped and the new bucket's key untouched"):
    audited: _ =>
      for
        f <- setup()
        _ <- put(f, "k", Array[Byte](1))
        _ <- delete(f, "k")
        old <- queued(f.gateway).map(_.filter(_._2.entry.isPurgeTombstone))
        // Leaves the bucket's own entries in the queue; the purge is made by hand below
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        _ <- f.buckets.create(Bucket, Owner)
        _ <- put(f, "k", Array[Byte](9))
        _ <- delete(f, "k")
        tombstone <- f.indexValue("k")
        // Only the old entry (of the older creation) is due: it must not remove the new tombstone
        _ = f.now = old.head._1
        drainer = f.drainer()
        _ <- drainer.drainOnce()
        mid <- f.indexValue("k")
        _ = f.now = System.currentTimeMillis() + Delay
        _ <- drainer.drainOnce()
        queue <- queued(f.gateway)
        after <- f.indexValue("k")
      yield
        old.size shouldBe 1
        tombstone should not be empty
        mid.map(_.toSeq) shouldBe tombstone.map(_.toSeq)
        // The new bucket's own tombstone purged by its own entry
        queue.filter(_._2.entry.isPurgeTombstone) shouldBe empty
        after shouldBe None

  atest("an aborted upload's record tombstone is purged"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(CreateUploadRequest(Authorize.Always, Bucket, "k", Owner))
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", info.uploadId))
        before <- f.uploadsKeys
        // The remainder, which queues the purge
        _ = f.now = System.currentTimeMillis()
        _ <- f.drainer().drainOnce()
        queuedPurges <- f.purges
        kept <- f.uploadsKeys
        _ = f.now = System.currentTimeMillis() + Delay
        _ <- f.drainer().drainOnce()
        after <- f.uploadsKeys
        queue <- queued(f.gateway)
      yield
        before.size shouldBe 1
        queuedPurges.map(_.uploads) shouldBe List(true)
        kept shouldBe before
        after shouldBe empty
        queue.filter(_._2.entry.isPurgeTombstone) shouldBe empty

  atest("a completed upload's record tombstone is purged"):
    audited: _ =>
      val bytes = Array[Byte](1, 2, 3)
      for
        f <- setup()
        info <- f.uploads.create(CreateUploadRequest(Authorize.Always, Bucket, "k", Owner))
        part <- f.uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, "k", info.uploadId, 1, bytes.length,
          ByteStream(bytes), Future.successful(BodyDigests(bytes.length, md5(bytes), None))))
        _ <- f.uploads.complete(CompleteUploadRequest(Authorize.Always, Bucket, "k", info.uploadId,
          Vector(CompletedPart(1, part.etag))))
        // The remainder, which queues the purge
        _ = f.now = System.currentTimeMillis()
        _ <- f.drainer().drainOnce()
        keysBefore <- f.uploadsKeys
        _ = f.now = System.currentTimeMillis() + Delay
        _ <- f.drainer().drainOnce()
        queue <- queued(f.gateway)
        // The upload's record itself is gone
        keysAfter <- f.uploadsKeys
      yield
        keysBefore should contain (UploadKeys.uploadKey("k", UploadKeys.parseId(info.uploadId).get))
        keysAfter should not contain UploadKeys.uploadKey("k", UploadKeys.parseId(info.uploadId).get)
        queue.filter(_._2.entry.isPurgeTombstone) shouldBe empty

  atest("an unknown outcome on the purge transaction: the entry ends removed and the key absent"):
    audited: _ =>
      for
        f <- setup()
        _ <- put(f, "k", Array[Byte](1))
        _ <- delete(f, "k")
        _ <- waitForTransactionsToComplete()
        _ = f.now = System.currentTimeMillis() + Delay
        // The purge commits, its outcome reported Unknown
        _ = net.reportCommitAsUnknown(txd => !txd.requirements.exists(_.isInstanceOf[DataUpdate]), count = 1)
        drainer = f.drainer()
        _ <- drainer.drainOnce()
        _ <- waitForTransactionsToComplete()
        value <- f.indexValue("k")
        _ = f.now += CleanupDrainer.FirstBackoff.toMillis
        second <- drainer.drainOnce()
        queue <- queued(f.gateway)
      yield
        value shouldBe None
        second shouldBe 0
        queue.filter(_._2.entry.isPurgeTombstone) shouldBe empty

  atest("a key already absent: the next pass drops the entry"):
    audited: _ =>
      for
        f <- setup()
        _ <- put(f, "k", Array[Byte](1))
        _ <- delete(f, "k")
        record <- f.record
        key = IndexEntries.indexKey("k")
        held <- f.buckets.indexTree(Bucket, record).get(key)
        // The tombstone removed alone (as an earlier, unrecognised pass left it)
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: a tombstone removed by hand")
          f.buckets.indexTree(Bucket, record, settled = false)
            .prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> held.get.revision))
        _ = f.now = System.currentTimeMillis() + Delay
        removed <- f.drainer().drainOnce()
        queue <- queued(f.gateway)
      yield
        removed should be >= 1
        queue.filter(_._2.entry.isPurgeTombstone) shouldBe empty

  atest("a purge of many keys removes those that still hold its tombstone in one transaction, and leaves the others"):
    audited: audit =>
      def tombstoneOf(f: Fixture, key: String): Future[ByteString] =
        f.indexValue(key).map(v => IndexEntries.parse(v.get).getTombstone.deleteId)
      for
        f <- setup()
        _ <- Future.traverse(List("mine-1", "mine-2", "object", "other"))(put(f, _, Array[Byte](1)))
        record <- f.record
        items <- Future.traverse(Vector("mine-1", "mine-2", "object")): key =>
          f.buckets.indexTree(Bucket, record).get(IndexEntries.indexKey(key)).map: held =>
            BulkDelete.Item(key, IndexEntries.parse(held.get.value.bytes).getEntry, held.get.revision)
        _ <- new BulkDelete(f.gateway, f.buckets, f.store).delete(Bucket, record, items)((_, _) => false, (),
          () => Future.successful(true))
        deleteId <- tombstoneOf(f, "mine-1")
        // `object` moves on; `other` is deleted by another request
        _ <- put(f, "object", Array[Byte](2))
        _ <- delete(f, "other")
        otherBefore <- f.indexValue("other")
        purge = CleanupEntry.PurgeTombstone(Bucket, record.creationId,
          List("absent", "mine-1", "mine-2", "object", "other").map(ByteString.copyFromUtf8), deleteId)
        _ <- waitForTransactionsToComplete()
        before = audit.builtExceptMarks.size
        _ <- new CleanupHandlers(f.gateway, f.buckets)
          .handle(CleanupEntry(CleanupEntry.Entry.PurgeTombstone(purge)), Finish.Nested)
        transactions = audit.builtExceptMarks.size - before
        left <- Future.traverse(List("absent", "mine-1", "mine-2"))(f.indexValue)
        listed <- f.listed
        otherAfter <- f.indexValue("other")
      yield
        transactions shouldBe 1
        left shouldBe List(None, None, None)
        listed shouldBe List("object")
        otherAfter.map(_.toSeq) shouldBe otherBefore.map(_.toSeq)

  atest("an undisturbed purge of 100 keys is one transaction, which ends the entry too"):
    audited: audit =>
      for
        f <- setup()
        _ <- deletedTogether(f, keys(100))
        purges <- f.purges
        handlers = new SeamHandlers(f)
        _ = f.now = System.currentTimeMillis() + Delay
        before = audit.builtExceptMarks.size
        removed <- f.drainer(Some(handlers)).drainOnce()
        transactions = audit.builtExceptMarks.size - before
        left <- held(f)
        queue <- queued(f.gateway)
      yield
        purges.map(_.keys.size) shouldBe List(100)
        removed shouldBe 1
        handlers.transactions shouldBe List(keys(100))
        transactions shouldBe 1
        left shouldBe empty
        queue shouldBe empty

  atest("a purge that fails whenever one key is in it purges all others at once, and ends once that key can go"):
    audited: _ =>
      val bad = "k037"
      for
        f <- setup()
        _ <- deletedTogether(f, keys(100))
        handlers = new SeamHandlers(f)
        _ = handlers.bad = Set(bad)
        _ = f.now = System.currentTimeMillis() + Delay
        drainer = f.drainer(Some(handlers))
        first <- drainer.drainOnce()
        leftFirst <- held(f)
        kept <- f.purges
        tries = handlers.transactions
        // Still failing: only that key is tried again
        _ = f.now += CleanupDrainer.MaxBackoff.toMillis
        second <- drainer.drainOnce()
        retried = handlers.transactions.drop(tries.size)
        _ = handlers.bad = Set.empty
        _ = f.now += CleanupDrainer.MaxBackoff.toMillis
        third <- drainer.drainOnce()
        leftThird <- held(f)
        queue <- queued(f.gateway)
      yield
        first shouldBe 0
        leftFirst shouldBe List(bad)
        kept.map(_.keys.size) shouldBe List(100)
        // Halved each time: every other key goes in the largest group without it
        tries.filter(_.contains(bad)).map(_.size) shouldBe List(100, 50, 25, 13, 6, 3, 1)
        tries.filterNot(_.contains(bad)).flatten.sorted shouldBe keys(100).filterNot(_ == bad)
        second shouldBe 0
        retried.distinct shouldBe List(Seq(bad))
        third shouldBe 1
        leftThird shouldBe empty
        queue shouldBe empty

  atest("a purge that failed only once is split, and ends in the same handling"):
    audited: _ =>
      for
        f <- setup()
        _ <- deletedTogether(f, keys(4))
        handlers = new SeamHandlers(f):
          override private[cleanup] def purging(keys: Seq[Key]): Future[Unit] =
            bad = if transactions.isEmpty then Set("k000") else Set.empty
            super.purging(keys)
        _ = f.now = System.currentTimeMillis() + Delay
        removed <- f.drainer(Some(handlers)).drainOnce()
        left <- held(f)
        queue <- queued(f.gateway)
      yield
        handlers.transactions.map(_.size) shouldBe List(4, 2, 2)
        removed shouldBe 1
        left shouldBe empty
        queue shouldBe empty

  atest("the halves of a failed purge are neighbours in the tree, whatever the order of the entry's keys"):
    audited: _ =>
      for
        f <- setup()
        _ <- deletedTogether(f, Vector(5, 0, 7, 2, 4, 1, 6, 3).map(keys(8)))
        purges <- f.purges
        handlers = new SeamHandlers(f)
        _ = handlers.bad = Set("k000")
        _ = f.now = System.currentTimeMillis() + Delay
        _ <- f.drainer(Some(handlers)).drainOnce()
      yield
        val named = purges.flatMap(_.keys.map(_.toStringUtf8))
        named should not be named.sorted
        val all = keys(8)
        handlers.transactions shouldBe
          List(all, all.take(4), all.drop(4), all.take(2), all.slice(2, 4), Seq("k000"), Seq("k001"))

  atest("past its time limit a handling tries no further group"):
    audited: _ =>
      for
        f <- setup()
        _ <- deletedTogether(f, keys(4))
        handlers = new SeamHandlers(f, limit = Duration.Zero)
        _ = handlers.bad = Set("k000")
        _ = f.now = System.currentTimeMillis() + Delay
        removed <- f.drainer(Some(handlers)).drainOnce()
        left <- held(f)
        kept <- f.purges
      yield
        handlers.transactions.map(_.size) shouldBe List(4)
        removed shouldBe 0
        left shouldBe keys(4)
        kept.size shouldBe 1

  // Nothing repairs a copy here: a transaction over both leaves has one vote of three to commit, for ever
  atest("a purge over two leaves, each with a stale copy on another store, goes leaf by leaf"):
    audited: _ =>
      val all = keys(60)
      val ends = Vector(all.head, all.last)
      for
        f <- setup()
        _ <- Future.traverse(ends)(put(f, _, Array[Byte](1)))
        _ <- all.init.tail.foldLeft(Future.unit)((done, key) => done.flatMap(_ => put(f, key, new Array[Byte](1000))))
        _ <- waitForTransactionsToComplete()
        record <- f.record
        tree = f.buckets.indexTree(Bucket, record)
        leaves <- Future.traverse(ends): key =>
          tree.getContainingNode(IndexEntries.indexKey(key)).map(node => ObjectId(node.get.nodeUUID))
        deleteId = UUID.randomUUID()
        // Store `i` misses the tombstone written at `ends(i)`
        bury = (i: Int) =>
          val key = IndexEntries.indexKey(ends(i))
          net.withStoreBehind(StoreId(radicle.poolId, i.toByte), leaves(i)):
            tree.get(key).flatMap: held =>
              client.transact: tx =>
                given Transaction = tx
                val tombstone = Value(IndexEntries.tombstone(deleteId, 0L).toByteArray)
                f.buckets.indexTree(Bucket, record, settled = false)
                  .prepareUpdates(List(TKVLInsert(key, tombstone, requiredRevision = Some(held.get.revision))), Nil)
        _ <- bury(0)
        _ <- bury(1)
        _ <- waitForTransactionsToComplete()
        purge = CleanupEntry.PurgeTombstone(Bucket, record.creationId, ends.map(ByteString.copyFromUtf8),
          ByteString.copyFrom(uuid2byte(deleteId)))
        handlers = new SeamHandlers(f)
        _ <- handlers.handle(CleanupEntry(CleanupEntry.Entry.PurgeTombstone(purge)), Finish.Nested)
        left <- held(f)
      yield
        leaves.distinct.size shouldBe 2
        handlers.transactions shouldBe List(ends, ends.take(1), ends.drop(1))
        left shouldBe all.init.tail

  atest("a damaged value is left, and does not keep the tombstones beside it"):
    audited: _ =>
      for
        f <- setup()
        _ <- put(f, "k", Array[Byte](1))
        _ <- put(f, "damaged", Array[Byte](1))
        _ <- delete(f, "k")
        record <- f.record
        purge <- f.purges.map(_.head)
        key = IndexEntries.indexKey("damaged")
        tree = f.buckets.indexTree(Bucket, record, settled = false)
        held <- tree.get(key)
        _ <- client.transact: tx =>
          given Transaction = tx
          tree.prepareUpdates(List(TKVLInsert(key, Value(Array[Byte](-1, -1)),
            requiredRevision = Some(held.get.revision))), Nil)
        both = purge.copy(keys = List("damaged", "k").map(ByteString.copyFromUtf8))
        _ <- new CleanupHandlers(f.gateway, f.buckets)
          .handle(CleanupEntry(CleanupEntry.Entry.PurgeTombstone(both)), Finish.Nested)
        k <- f.indexValue("k")
        damaged <- f.indexValue("damaged")
      yield
        k shouldBe None
        damaged.map(_.toList) shouldBe Some(List[Byte](-1, -1))
