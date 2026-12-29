package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, InFlightEntries}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, ObjectStore, RootObjects, SmallTreeStore, TreeSlot}
import io.github.aspen_ddp.amoebas3.uploads.{RacingUploads, Uploads}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, CompleteUploadRequest, CompletedPart, CreateUploadRequest,
  DeleteObjectRequest, PutObjectRequest, UploadPartRequest}
import io.github.aspen_ddp.aspen.client.{AbortCause, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, RefcountUpdate}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.google.protobuf.ByteString

import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{Duration, DurationInt, DurationLong, FiniteDuration}
import scala.jdk.CollectionConverters.*
import scala.util.Random

class CleanupDrainerSuite extends AmoebaS3Suite with CleanupFixtures:

  private val Bucket = "bucket-a"
  /** Above the inline limit: an object of one `Segment` is one segment, of several a tree of segments */
  private val Segment = 4096 + 1
  /** A few entries to a node of a tree of segments, so 40 segments make a tree of several tiers */
  private val NodeSize = 256
  private val Grace = GatewayConfig("s3-test", UUID.randomUUID()).dataGracePeriod.toMillis

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry):
    val store = new SmallTreeStore(gateway, buckets, Segment, NodeSize)

    /** The drainer's clock */
    @volatile var now: Long = System.currentTimeMillis()

    def drainer(handlers: Option[CleanupHandlers] = None,
                handlerLimit: FiniteDuration = CleanupDrainer.HandlerLimit): CleanupDrainer =
      CleanupDrainer.create(gateway, buckets, () => now, handlers, handlerLimit)

    def record: Future[BucketRecord] = buckets.getUnchecked(Bucket).map(_.get)

    def entry(key: String): Future[IndexValue.ObjectEntry] =
      record.flatMap: r =>
        buckets.indexTree(Bucket, r).get(IndexEntries.indexKey(key)).map: ovs =>
          IndexEntries.parse(ovs.get.value.bytes).value.entry.getOrElse(fail(s"no object entry at $key"))

    /** The root object of `key`'s tree of segments */
    def rootObject(key: String): Future[KeyValueObjectPointer] =
      entry(key).map(e => IndexEntries.rootObject(e).getOrElse(fail(s"$key is no tree")))

  private def setup(configure: GatewayConfig => GatewayConfig = identity): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, configure(GatewayConfig("s3-test", UUID.randomUUID())))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      Fixture(started, buckets)

  private def bytesOf(n: Int, seed: Int = 1): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)

  private def put(store: ObjectStore, key: String, bytes: Array[Byte]): Future[Unit] =
    store.put(PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
      Future.successful(BodyDigests(bytes.length, md5(bytes), None)), Owner)).map(_ => ())

  private def freeData(segments: Seq[ObjectPointer]): CleanupEntry =
    CleanupEntry(CleanupEntry.Entry.FreeData(CleanupEntry.FreeData(segments.map(p => ByteString.copyFrom(p.toArray)))))

  /** Allocates a data object for each due time, nothing referring to it but the `FreeData` queued with it, due then */
  private def queueFreeData(g: Gateway, dues: Seq[Long]): Future[List[DataObjectPointer]] =
    queueFrees(g, dues.map(1 -> _)).map(_.flatten)

  /** For each (count, due time), `count` data objects allocated and one `FreeData` of them queued, due then */
  private def queueFrees(g: Gateway, entries: Seq[(Int, Long)]): Future[List[List[DataObjectPointer]]] =
    for
      allocator <- client.getAllocator(g.service.dataAllocatorId)
      pointers <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: objects queued for their free")
        for
          pointers <- Future.traverse(entries.toList)((n, _) => Future.traverse((1 to n).toList)(_ =>
            allocator.allocateDataObject()))
          _ <- g.prepareQueueAll(pointers.map(freeData).zip(entries.map(_._2)))
        yield pointers
    yield pointers

  /** Queues `bytes` as they are, due at `due`; answers its key */
  private def queueRaw(g: Gateway, due: Long, bytes: Array[Byte]): Future[Key] = queueRawIn(g, 0, due, bytes)

  private def queueRawIn(g: Gateway, queue: Int, due: Long, bytes: Array[Byte]): Future[Key] =
    val key = Key(ByteBuffer.allocate(24).putLong(due).put(uuid2byte(UUID.randomUUID())).array())
    client.transact: tx =>
      given Transaction = tx
      tx.replaySafe("test: a raw queue entry")
      g.cleanupQueue(queue, settled = false)
        .prepareUpdates(List(TKVLInsert(key, Value(bytes), requireDoesNotExist = true)), Nil)
        .map(_ => key)

  /** Queues `entry`, due at `due`, in the cleanup queue `queue`; answers its key */
  private def queueIn(g: Gateway, queue: Int, due: Long, entry: CleanupEntry): Future[Key] =
    queueRawIn(g, queue, due, entry.toByteArray)

  /** An entry whose handling only removes it */
  private def nothing(g: Gateway): CleanupEntry = InFlightEntries.purge(g.id, UUID.randomUUID())

  /** `queueIn` of each of `entries`, one after another */
  private def queueEach(g: Gateway, entries: Seq[(Int, Long, CleanupEntry)]): Future[List[Key]] =
    entries.foldLeft(Future.successful(List.empty[Key])): (done, entry) =>
      done.flatMap(keys => queueIn(g, entry._1, entry._2, entry._3).map(keys :+ _))

  /** Handlers that add each entry they are given to `handled` first */
  private def recording(f: Fixture, handled: ConcurrentLinkedQueue[CleanupEntry]): CleanupHandlers =
    new CleanupHandlers(f.gateway, f.buckets):
      override def handle(entry: CleanupEntry, finish: Finish): Future[Unit] =
        handled.add(entry)
        super.handle(entry, finish)

  /** Handlers whose handling number n of an entry, from 1, first asks `fails(n)` for a failure to end with. `tries`
    * counts the handlings
    */
  private class FailingHandlers(f: Fixture, fails: Int => Option[Throwable])
    extends CleanupHandlers(f.gateway, f.buckets):
    val tries = new AtomicInteger(0)
    override def handle(entry: CleanupEntry, finish: Finish): Future[Unit] =
      fails(tries.incrementAndGet()) match
        case Some(err) => Future.failed(err)
        case None => super.handle(entry, finish)

  /** An abort as a handler's commit fails with it. The drainer looks at its class only, not at the transaction */
  private val aborted = TransactionAborted(null, AbortCause.Other)

  /** The cleanup queues' keys */
  private def queueKeys(g: Gateway): Future[List[Key]] =
    allQueued(g).map(_.map(_._2.key))

  private def allProvenDeleted(pointers: Seq[ObjectPointer]): Future[List[Boolean]] =
    Future.traverse(pointers.toList)(provenDeleted(client, _))

  /** A 40-segment object at "k", its splits finalized: its root object and its tree */
  private def segmented(f: Fixture): Future[(KeyValueObjectPointer, Walked)] =
    for
      _ <- put(f.store, "k", bytesOf(40 * Segment))
      _ <- waitForTransactionsToComplete()
      rootObject <- f.rootObject("k")
      tree <- segmentTree(client, rootObject)
    yield
      (rootObject, tree)

  /** Waits (real time, up to `limit`) until `cond` holds */
  private def eventually(what: String, limit: FiniteDuration)(cond: => Future[Boolean]): Future[Unit] =
    val until = System.nanoTime() + limit.toNanos
    def loop(): Future[Unit] =
      cond.flatMap: holds =>
        if holds then Future.unit
        else if System.nanoTime() > until then Future.failed(new AssertionError(s"Never happened: $what"))
        else client.after(20.millis).flatMap(_ => loop())
    loop()

  atest("FreeData frees its segments and removes the entry"):
    audited: _ =>
      for
        f <- setup()
        _ <- put(f.store, "k", bytesOf(Segment, 1))
        old <- f.entry("k").map(e => IndexEntries.segment(e).getOrElse(fail("not one segment")))
        _ <- put(f.store, "k", bytesOf(Segment, 2))
        _ = f.now = System.currentTimeMillis()
        queuedBefore <- queued(f.gateway)
        drainer = f.drainer()
        early <- drainer.drainOnce()
        liveEarly <- provenDeleted(client, old)
        _ = f.now += Grace
        due <- drainer.drainOnce()
        freed <- provenDeleted(client, old)
        queue <- queued(f.gateway)
      yield
        queuedBefore.map(_._2) shouldBe List(freeData(List(old)))
        early shouldBe 0
        liveEarly shouldBe false
        due shouldBe 1
        freed shouldBe true
        queue shouldBe empty

  atest("FreeObject frees a large object's tree, segments and root object"):
    audited: _ =>
      for
        f <- setup()
        (rootObject, tree) <- segmented(f)
        _ <- f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "k"))
        _ = f.now = System.currentTimeMillis() + Grace
        removed <- f.drainer().drainOnce()
        segments <- allProvenDeleted(tree.segments)
        nodes <- allProvenDeleted(tree.nodes)
        root <- provenDeleted(client, rootObject)
        queue <- queued(f.gateway)
      yield
        tree.tier should be >= 2
        // The FreeObject, the PUT's PurgeInFlight and the DELETE's PurgeTombstone
        removed shouldBe 3
        segments should contain only true
        nodes should contain only true
        root shouldBe true
        queue.map(_._2.entry).filter(_.isFreeObject) shouldBe empty

  atest("FreeObject frees a multipart object's part table in its root object's transaction; run again, it finds " +
    "both freed"):
    audited: audit =>
      val bytes = bytesOf(30 * Segment)
      for
        f <- setup()
        uploads = new Uploads(f.gateway, f.buckets, f.store)
        created <- uploads.create(CreateUploadRequest(Authorize.Always, Bucket, "k", Owner))
        part <- uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, "k", created.uploadId, 1, bytes.length,
          ByteStream(bytes), Future.successful(BodyDigests(bytes.length, md5(bytes), None))))
        _ <- uploads.complete(CompleteUploadRequest(Authorize.Always, Bucket, "k", created.uploadId,
          Vector(CompletedPart(1, part.etag))))
        _ <- waitForTransactionsToComplete()
        rootObject <- f.rootObject("k")
        tree <- segmentTree(client, rootObject)
        root <- RootObjects.read(client, rootObject, client.settledReader)
        table = root.partTable.getOrElse(fail("no part table"))
        handlers = new CleanupHandlers(f.gateway, f.buckets)
        free = CleanupEntry(CleanupEntry.Entry.FreeObject(
          CleanupEntry.FreeObject(ByteString.copyFrom(rootObject.toArray))))
        _ <- handlers.handle(free, Finish.Nested)
        freed <- allProvenDeleted(tree.segments ++ tree.nodes :+ rootObject :+ table)
        _ <- handlers.handle(free, Finish.Nested)
      yield
        freed should contain only true
        val freedTogether = audit.built.map(_.description.requirements.collect:
          case u: RefcountUpdate if u.newRefcount.count == 0 => u.objectPointer.id)
        freedTogether.filter(_.contains(table.id)).map(_.toSet) shouldBe List(Set(rootObject.id, table.id))

  atest("FreeTree frees an assembly's tree without the parts' segments"):
    audited: _ =>
      val raced = Promise[Unit]()
      @volatile var reupload: () => Future[Unit] = () => Future.unit
      def race(): Future[Unit] =
        if raced.trySuccess(()) then reupload() else Future.unit
      def partRequest(id: String, bytes: Array[Byte]) =
        UploadPartRequest(Authorize.Always, Bucket, "k", id, 1, bytes.length, ByteStream(bytes),
          Future.successful(BodyDigests(bytes.length, md5(bytes), None)))
      for
        f <- setup()
        uploads = new RacingUploads(f.gateway, f.buckets, f.store, () => race())
        created <- uploads.create(CreateUploadRequest(Authorize.Always, Bucket, "k", Owner))
        part <- uploads.uploadPart(partRequest(created.uploadId, bytesOf(30 * Segment, 1)))
        _ = reupload = () => uploads.uploadPart(partRequest(created.uploadId, bytesOf(30 * Segment, 2))).map(_ => ())
        queuedBefore <- queued(f.gateway)
        err <- uploads.complete(CompleteUploadRequest(Authorize.Always, Bucket, "k", created.uploadId,
          Vector(CompletedPart(1, part.etag)))).failed
        _ <- waitForTransactionsToComplete()
        added <- queued(f.gateway).map(_.filterNot(queuedBefore.contains))
        assembled = added.collect { case (_, CleanupEntry(CleanupEntry.Entry.FreeTree(t), _)) =>
          KeyValueObjectPointer(t.rootObject.toByteArray) }
        tree <- segmentTree(client, assembled.head)
        _ = f.now = System.currentTimeMillis()
        removed <- f.drainer().drainOnce()
        segments <- allProvenDeleted(tree.segments)
        nodes <- allProvenDeleted(tree.nodes)
        root <- provenDeleted(client, assembled.head)
      yield
        err shouldBe a [S3Error.InvalidPart]
        assembled.size shouldBe 1
        tree.nodes should not be empty
        tree.entries.size shouldBe 30
        removed shouldBe 1
        segments should contain only false
        nodes should contain only true
        root shouldBe true

  atest("PurgeInFlight removes the in-flight tombstone"):
    audited: _ =>
      for
        f <- setup()
        _ <- segmented(f)
        before <- f.gateway.inFlight().foldLeft(0)((n, contents) => n + contents.size)
        _ = f.now = System.currentTimeMillis() + IndexEntries.TombstonePurgeDelay.toMillis
        drainer = f.drainer()
        purged <- drainer.drainOnce()
        after <- f.gateway.inFlight().foldLeft(0)((n, contents) => n + contents.size)
        // A PurgeInFlight whose key holds a live entry
        writeId = UUID.randomUUID()
        live = InFlightEntries.objectUpload(f.gateway.stateObject)
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: a live in-flight entry and a purge of it")
          for
            _ <- f.gateway.inFlight(settled = false).prepareUpdates(List(TKVLInsert(InFlightEntries.key(writeId),
              Value(live.toByteArray), requireDoesNotExist = true)), Nil)
            _ <- f.gateway.prepareQueue(InFlightEntries.purge(f.gateway.id, writeId), f.now)
          yield ()
        dropped <- drainer.drainOnce()
        kept <- f.gateway.inFlight().get(InFlightEntries.key(writeId))
        queue <- queued(f.gateway)
      yield
        before shouldBe 1
        purged shouldBe 1
        after shouldBe 0
        dropped shouldBe 1
        kept.map(vs => InFlightEntries.parse(vs.value.bytes)) shouldBe Some(live)
        queue shouldBe empty

  atest("entries are handled in due order and only when due"):
    audited: _ =>
      for
        f <- setup(_.copy(cleanupParallelism = 1))
        t = f.now
        pointers <- queueFreeData(f.gateway, List(t + 1, t + 2, t + 3))
        _ = f.now = t + 2
        removed <- f.drainer().drainOnce()
        freed <- allProvenDeleted(pointers)
        queue <- queued(f.gateway)
      yield
        removed shouldBe 2
        freed shouldBe List(true, true, false)
        queue shouldBe List(t + 3 -> freeData(List(pointers(2))))

  atest("more due entries than cleanupBatch are all drained in one pass"):
    audited: _ =>
      for
        f <- setup(_.copy(cleanupBatch = 4))
        pointers <- queueFreeData(f.gateway, (1 to 10).map(f.now - _))
        removed <- f.drainer().drainOnce()
        freed <- allProvenDeleted(pointers)
        queue <- queued(f.gateway)
      yield
        removed shouldBe 10
        freed should contain only true
        queue shouldBe empty

  atest("an unparsable entry is skipped and does not block the next"):
    audited: _ =>
      for
        f <- setup()
        t = f.now
        bad <- queueRaw(f.gateway, t - 1, Array(0xff.toByte))
        pointers <- queueFreeData(f.gateway, List(t))
        drainer = f.drainer()
        removed <- drainer.drainOnce()
        freed <- provenDeleted(client, pointers.head)
        keys <- queueKeys(f.gateway)
        skipped = drainer.skipped
        _ = f.now = t + 1000
        again <- drainer.drainOnce()
      yield
        removed shouldBe 1
        freed shouldBe true
        keys shouldBe List(bad)
        skipped shouldBe Map(bad -> (t + CleanupDrainer.FirstBackoff.toMillis))
        again shouldBe 0
        drainer.skipped shouldBe skipped

  atest("a PurgeInFlight of another gateway is skipped"):
    audited: _ =>
      for
        f <- setup()
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: a purge of another gateway's entry")
          f.gateway.prepareQueue(InFlightEntries.purge(UUID.randomUUID(), UUID.randomUUID()), f.now)
        drainer = f.drainer()
        removed <- drainer.drainOnce()
        keys <- queueKeys(f.gateway)
      yield
        removed shouldBe 0
        keys.size shouldBe 1
        drainer.skipped.keySet shouldBe keys.toSet

  atest("unknown outcomes: the entry is handled again and ends removed"):
    audited: _ =>
      @volatile var firstPass = true
      for
        f <- setup()
        (rootObject, tree) <- segmented(f)
        // Replaced by an inline object: a FreeObject of the tree, and no tombstone
        _ <- put(f.store, "k", bytesOf(100))
        // Three FreeData of one segment, and one of more segments than a batch
        data <- queueFrees(f.gateway, List(1, 1, 1, Frees.Batch + 5).map(_ -> f.now)).map(_.flatten)
        _ <- waitForTransactionsToComplete()
        _ = f.now = System.currentTimeMillis() + Grace
        // Every transaction of the first pass is reported Unknown though it commits, but the rewrites of the tree's
        // nodes, which Aspen's deleteTree retries itself, slowly
        _ = net.reportCommitAsUnknown(txd => firstPass && !txd.requirements.exists(_.isInstanceOf[DataUpdate]),
          count = Int.MaxValue)
        drainer = f.drainer()
        first <- drainer.drainOnce()
        _ = firstPass = false
        _ <- waitForTransactionsToComplete()
        afterFirst <- queueKeys(f.gateway)
        skippedFirst = drainer.skipped.keySet
        _ = f.now += CleanupDrainer.FirstBackoff.toMillis
        second <- drainer.drainOnce()
        queue <- queueKeys(f.gateway)
        freed <- allProvenDeleted(tree.segments ++ tree.nodes ++ data :+ rootObject)
      yield
        // Each entry's handling failed Unknown, so none counts as removed: those whose last transaction committed are
        // gone, the others skipped
        first shouldBe 0
        afterFirst.toSet shouldBe skippedFirst
        second shouldBe afterFirst.size
        queue shouldBe empty
        freed should contain only true

  atest("an entry whose transaction aborts is handled again in the same pass, and not skipped"):
    audited: _ =>
      for
        f <- setup()
        _ <- queueIn(f.gateway, 0, f.now, nothing(f.gateway))
        handlers = new FailingHandlers(f, n => Option.when(n <= 2)(aborted))
        drainer = f.drainer(handlers = Some(handlers))
        removed <- drainer.drainOnce()
        left <- queueKeys(f.gateway)
      yield
        removed shouldBe 1
        handlers.tries.get shouldBe 3
        left shouldBe empty
        drainer.skipped shouldBe empty

  atest("an entry that aborts at every try is skipped after the last one, and tried as often once its backoff ends"):
    audited: _ =>
      for
        f <- setup()
        key <- queueIn(f.gateway, 0, f.now, nothing(f.gateway))
        handlers = new FailingHandlers(f, _ => Some(aborted))
        drainer = f.drainer(handlers = Some(handlers))
        _ = drainer.retryPause = _ => Duration.Zero
        first <- drainer.drainOnce()
        triesFirst = handlers.tries.get
        skippedFirst = drainer.skipped
        t = f.now
        _ = f.now += CleanupDrainer.FirstBackoff.toMillis
        second <- drainer.drainOnce()
      yield
        (first, second) shouldBe (0, 0)
        triesFirst shouldBe CleanupDrainer.AbortTries
        skippedFirst shouldBe Map(key -> (t + CleanupDrainer.FirstBackoff.toMillis))
        handlers.tries.get shouldBe 2 * CleanupDrainer.AbortTries
        drainer.skipped shouldBe Map(key -> (f.now + 2 * CleanupDrainer.FirstBackoff.toMillis))

  for (what, err) <- List("an unknown outcome" -> TransactionOutcomeUnknown(null), "a failed read" -> new Exception("test"))
  do
    atest(s"$what is not tried again before its backoff ends"):
      audited: _ =>
        for
          f <- setup()
          key <- queueIn(f.gateway, 0, f.now, nothing(f.gateway))
          handlers = new FailingHandlers(f, _ => Some(err))
          drainer = f.drainer(handlers = Some(handlers))
          removed <- drainer.drainOnce()
        yield
          removed shouldBe 0
          handlers.tries.get shouldBe 1
          drainer.skipped shouldBe Map(key -> (f.now + CleanupDrainer.FirstBackoff.toMillis))

  atest("an aborted PurgeTombstone, which has tried its keys in groups itself, is not tried again at once"):
    audited: _ =>
      for
        f <- setup()
        purge = CleanupEntry(CleanupEntry.Entry.PurgeTombstone(CleanupEntry.PurgeTombstone(Bucket)))
        key <- queueIn(f.gateway, 0, f.now, purge)
        handlers = new FailingHandlers(f, _ => Some(aborted))
        drainer = f.drainer(handlers = Some(handlers))
        removed <- drainer.drainOnce()
      yield
        removed shouldBe 0
        handlers.tries.get shouldBe 1
        drainer.skipped.keySet shouldBe Set(key)

  atest("an abort after the pass gave the handler up, or after the drainer stopped, is not tried again"):
    audited: _ =>
      val release = Promise[Unit]()
      for
        f <- setup()
        key <- queueIn(f.gateway, 0, f.now, nothing(f.gateway))
        tries = new AtomicInteger(0)
        late = new CleanupHandlers(f.gateway, f.buckets):
          override def handle(entry: CleanupEntry, finish: Finish): Future[Unit] =
            tries.incrementAndGet()
            release.future.flatMap(_ => Future.failed(aborted))
        drainer = f.drainer(handlers = Some(late), handlerLimit = 100.millis)
        _ <- drainer.drainOnce()
        _ = release.success(())
        _ <- eventually("the late abort is recorded", 10.seconds)(Future.successful(drainer.skipped.contains(key)))
        triesLate = tries.get
        stopping = new FailingHandlers(f, _ => { f.gateway.stop(); Some(aborted) })
        _ <- f.drainer(handlers = Some(stopping)).drainOnce()
      yield
        triesLate shouldBe 1
        stopping.tries.get shouldBe 1

  atest("a FreeObject interrupted and restarted completes"):
    audited: _ =>
      val calls = new AtomicInteger(0)
      for
        f <- setup()
        (rootObject, tree) <- segmented(f)
        _ <- put(f.store, "k", bytesOf(100))
        _ = f.now = System.currentTimeMillis() + Grace
        failing = new CleanupHandlers(f.gateway, f.buckets):
          override private[cleanup] def freeTree(rootObject: KeyValueObjectPointer, segments: Boolean, slot: TreeSlot) =
            TreeFrees.deleteSegmentTree(client, rootObject, slot, Some: (_, v) =>
              if calls.incrementAndGet() == 2 then Future.failed(new Exception("test: interrupted"))
              else TreeFrees.freeSegment(client, v))
        first <- f.drainer(handlers = Some(failing)).drainOnce()
        partly <- allProvenDeleted(tree.segments)
        _ = f.gateway.stop()
        restarted <- Gateway.start(client, f.gateway.config)
        _ = gateway = Some(restarted)
        second <- CleanupDrainer.create(restarted, f.buckets, () => f.now + 5.minutes.toMillis).drainOnce()
        freed <- allProvenDeleted(tree.segments ++ tree.nodes :+ rootObject)
        queue <- queued(restarted)
      yield
        // The PUT's PurgeInFlight
        first shouldBe 1
        partly.count(identity) shouldBe 1
        second shouldBe 1
        freed should contain only true
        queue shouldBe empty

  atest("a slow handler holds up only its own worker: the entries after it are drained meanwhile"):
    audited: _ =>
      val release = Promise[Unit]()
      for
        f <- setup(_.copy(cleanupBatch = 2))
        pointers <- queueFreeData(f.gateway, (0 to 6).map(f.now - 10 + _))
        held = new CleanupHandlers(f.gateway, f.buckets):
          override def handle(entry: CleanupEntry, finish: Finish): Future[Unit] =
            if entry == freeData(List(pointers.head)) then release.future.flatMap(_ => super.handle(entry, finish))
            else super.handle(entry, finish)
        pass = f.drainer(handlers = Some(held)).drainOnce()
        _ <- eventually("the entries after the held one are drained", 10.seconds):
          queueKeys(f.gateway).map(_.size == 1)
        doneWhileHeld = pass.isCompleted
        liveWhileHeld <- provenDeleted(client, pointers.head)
        _ = release.success(())
        removed <- pass
        freed <- allProvenDeleted(pointers)
        queue <- queueKeys(f.gateway)
      yield
        doneWhileHeld shouldBe false
        liveWhileHeld shouldBe false
        removed shouldBe 7
        freed should contain only true
        queue shouldBe empty

  atest("a handler that does not complete does not hold up the pass"):
    audited: _ =>
      for
        f <- setup()
        pointers <- queueFreeData(f.gateway, List(f.now - 1, f.now))
        hanging = new CleanupHandlers(f.gateway, f.buckets):
          override def handle(entry: CleanupEntry, finish: Finish): Future[Unit] =
            if entry == freeData(List(pointers.head)) then Promise[Unit]().future
            else super.handle(entry, finish)
        drainer = f.drainer(handlers = Some(hanging), handlerLimit = 1.second)
        removed <- drainer.drainOnce()
        _ = f.now += CleanupDrainer.MaxBackoff.toMillis
        again <- drainer.drainOnce()
        freed <- allProvenDeleted(pointers)
      yield
        removed shouldBe 1
        // Still running: not handled again
        again shouldBe 0
        freed shouldBe List(false, true)

  atest("the loop drains without drainOnce"):
    audited: _ =>
      for
        f <- setup(_.copy(cleanupPollInterval = 100.millis))
        _ = CleanupDrainer.start(f.gateway, f.buckets)
        _ <- client.after(300.millis)
        pointers <- queueFreeData(f.gateway, List(System.currentTimeMillis()))
        _ <- eventually("the queue is drained", 10.seconds)(queueKeys(f.gateway).map(_.isEmpty))
        freed <- provenDeleted(client, pointers.head)
        _ = f.gateway.stop()
        _ <- queueFreeData(f.gateway, List(System.currentTimeMillis()))
        _ <- client.after(1.second)
        left <- queueKeys(f.gateway)
      yield
        freed shouldBe true
        left.size shouldBe 1

  atest("two passes run at once never handle one entry twice"):
    audited: _ =>
      val handled = scala.collection.concurrent.TrieMap.empty[CleanupEntry, AtomicInteger]
      for
        f <- setup()
        pointers <- queueFreeData(f.gateway, (0 until 20).map(f.now - 20 + _))
        counting = new CleanupHandlers(f.gateway, f.buckets):
          override def handle(entry: CleanupEntry, finish: Finish): Future[Unit] =
            handled.getOrElseUpdate(entry, new AtomicInteger(0)).incrementAndGet()
            super.handle(entry, finish)
        drainer = f.drainer(handlers = Some(counting))
        passes <- Future.sequence(List(drainer.drainOnce(), drainer.drainOnce()))
        freed <- allProvenDeleted(pointers)
        queue <- queueKeys(f.gateway)
      yield
        passes.sum shouldBe 20
        handled.size shouldBe 20
        handled.values.map(_.get) should contain only 1
        freed should contain only true
        queue shouldBe empty

  atest("the loop goes on after a pass that fails synchronously"):
    audited: _ =>
      val calls = new AtomicInteger(0)
      // The first read of the clock, inside the first pass's first read of the queue, throws
      val clock = () =>
        if calls.incrementAndGet() == 1 then throw new IllegalStateException("the clock fails once")
        System.currentTimeMillis()
      for
        f <- setup(_.copy(cleanupPollInterval = 100.millis))
        pointers <- queueFreeData(f.gateway, List(System.currentTimeMillis()))
        _ = CleanupDrainer.start(f.gateway, f.buckets, clock)
        _ <- eventually("the queue is drained", 10.seconds)(queueKeys(f.gateway).map(_.isEmpty))
        freed <- provenDeleted(client, pointers.head)
      yield
        calls.get should be > 1
        freed shouldBe true

  // Several queues

  atest("one pass drains every queue, the oldest entry of all first"):
    audited: _ =>
      val handled = new ConcurrentLinkedQueue[CleanupEntry]()
      for
        f <- setup(_.copy(cleanupParallelism = 1))
        // Due in another order than that of the queues
        entries = (0 until 16).map(queue => (queue, f.now - 100 + (queue * 7) % 16, nothing(f.gateway)))
        _ <- queueEach(f.gateway, entries)
        removed <- f.drainer(handlers = Some(recording(f, handled))).drainOnce()
        left <- queueKeys(f.gateway)
      yield
        removed shouldBe 16
        handled.asScala.toList shouldBe entries.sortBy(_._2).map(_._3).toList
        left shouldBe empty

  atest("a failing and an unparsable entry block neither their queue nor another"):
    audited: _ =>
      for
        f <- setup()
        t = f.now
        unparsable <- queueRawIn(f.gateway, 3, t - 10, Array(0xff.toByte))
        foreign <- queueIn(f.gateway, 4, t - 10, InFlightEntries.purge(UUID.randomUUID(), UUID.randomUUID()))
        _ <- queueEach(f.gateway, List(3, 4, 11).map(queue => (queue, t - 5, nothing(f.gateway))))
        drainer = f.drainer()
        removed <- drainer.drainOnce()
        left <- queueKeys(f.gateway)
        // Seen in queues that hold nothing else, they stay skipped
        again <- drainer.drainOnce()
      yield
        removed shouldBe 3
        left shouldBe List(unparsable, foreign)
        again shouldBe 0
        drainer.skipped.keySet shouldBe Set(unparsable, foreign)

  atest("a backlog in one queue does not hold up older entries of another"):
    audited: _ =>
      val handled = new ConcurrentLinkedQueue[CleanupEntry]()
      for
        f <- setup(_.copy(cleanupParallelism = 1, cleanupBatch = 4))
        older = nothing(f.gateway)
        backlog = (0 until 12).map(i => (0, f.now - 100 + i, nothing(f.gateway)))
        _ <- queueEach(f.gateway, backlog :+ (9, f.now - 200, older))
        removed <- f.drainer(handlers = Some(recording(f, handled))).drainOnce()
      yield
        removed shouldBe 13
        handled.asScala.toList shouldBe older :: backlog.map(_._3).toList

  atest("a queue that cannot be read: the others are drained, and the pass, which reads it once, fails"):
    audited: _ =>
      val reads = TrieMap.empty[Int, AtomicInteger]
      val unreadable = new Exception("test: a queue that cannot be read")
      for
        f <- setup(_.copy(cleanupBatch = 2))
        _ <- queueEach(f.gateway, (0 until 5).map(i => (0, f.now - 100 + i, nothing(f.gateway))))
        kept <- queueIn(f.gateway, 9, f.now - 10, nothing(f.gateway))
        drainer = f.drainer()
        _ = drainer.beforeQueueRead = queue =>
          reads.getOrElseUpdate(queue, new AtomicInteger(0)).incrementAndGet()
          if queue == 9 then Future.failed(unreadable) else Future.unit
        failure <- drainer.drainOnce().failed
        left <- queueKeys(f.gateway)
        _ = drainer.beforeQueueRead = _ => Future.unit
        removed <- drainer.drainOnce()
      yield
        failure shouldBe unreadable
        left shouldBe List(kept)
        reads(9).get shouldBe 1
        reads(0).get should be > 1
        removed shouldBe 1

  atest("the loop waits between passes while a queue cannot be read, though an entry of it is known to be due"):
    audited: _ =>
      val reads = new AtomicInteger(0)
      for
        f <- setup(_.copy(cleanupPollInterval = 500.millis))
        due = System.currentTimeMillis() + 1000
        _ <- queueIn(f.gateway, 9, due, nothing(f.gateway))
        drainer = CleanupDrainer.start(f.gateway, f.buckets)
        // Until a pass saw the entry, and when it falls due
        _ <- eventually("the entry is seen", 10.seconds)(Future.successful(drainer.lagAt(due + 1) > Duration.Zero))
        _ = drainer.beforeQueueRead = queue =>
          if queue == 9 then
            reads.incrementAndGet()
            Future.failed(new Exception("test: a queue that cannot be read"))
          else Future.unit
        _ <- client.after((due - System.currentTimeMillis()).max(0).millis)
        _ = reads.set(0)
        _ <- client.after(2.seconds)
        failed = reads.get
        _ = drainer.beforeQueueRead = _ => Future.unit
        _ <- eventually("the queue is drained", 10.seconds)(queueKeys(f.gateway).map(_.isEmpty))
      yield
        // One read a pass, 500 ms apart: about 4, more if the machine ends the 2 s late. Without the wait, thousands
        failed should (be >= 1 and be <= 40)

  atest("an entry of a queue other than the first is handled again after an interruption, and ends removed by a " +
    "commit of unknown outcome"):
    audited: _ =>
      val handled = new ConcurrentLinkedQueue[CleanupEntry]()
      for
        f <- setup()
        fails = new AtomicInteger(1)
        entry = nothing(f.gateway)
        _ <- queueIn(f.gateway, 7, f.now, entry)
        // The first handling is interrupted before its commit
        handlers = new CleanupHandlers(f.gateway, f.buckets):
          override def handle(entry: CleanupEntry, finish: Finish): Future[Unit] =
            handled.add(entry)
            if fails.getAndDecrement() > 0 then Future.failed(new Exception("test: interrupted"))
            else super.handle(entry, finish)
        drainer = f.drainer(handlers = Some(handlers))
        first <- drainer.drainOnce()
        between <- queueKeys(f.gateway)
        _ = f.now += CleanupDrainer.FirstBackoff.toMillis
        // Its commit takes effect, but is reported unknown: the next pass finds nothing left
        _ = net.reportCommitAsUnknown(_ => true, count = 1)
        second <- drainer.drainOnce()
        _ <- waitForTransactionsToComplete()
        left <- queueKeys(f.gateway)
        _ = f.now += CleanupDrainer.MaxBackoff.toMillis
        third <- drainer.drainOnce()
      yield
        (first, second, third) shouldBe (0, 0, 0)
        between.size shouldBe 1
        left shouldBe empty
        handled.asScala.toList shouldBe List(entry, entry)
        drainer.skipped shouldBe empty

  atest("concurrent first DELETEs on a fresh gateway, none of whose queues has a node, all succeed"):
    audited: _ =>
      val keys = (0 until 32).map(i => s"k$i").toList
      for
        f <- setup()
        _ <- Future.traverse(keys)(put(f.store, _, bytesOf(10)))
        // Nothing was queued yet: these are the first entries of every queue
        before <- queueKeys(f.gateway)
        _ <- Future.traverse(keys)(k => f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, k)))
        entries <- allQueued(f.gateway)
        _ = f.now = System.currentTimeMillis() + 1.day.toMillis
        removed <- f.drainer().drainOnce()
        record <- f.record
        left <- f.buckets.indexTree(Bucket, record).foldLeft(0)((n, contents) => n + contents.size)
      yield
        before shouldBe empty
        entries.size shouldBe 32
        entries.map(_._1).toSet.size shouldBe Gateway.CleanupQueues
        removed shouldBe 32
        left shouldBe 0

  atest("a gateway stopped with entries in every queue drains them all after a restart"):
    audited: _ =>
      for
        f <- setup()
        _ <- queueEach(f.gateway, (0 until 16).map(queue => (queue, f.now, nothing(f.gateway))))
        _ = f.gateway.stop()
        again <- Gateway.start(client, f.gateway.config)
        _ = gateway = Some(again)
        restarted = Fixture(again, new BucketRegistry(again.service))
        removed <- restarted.drainer().drainOnce()
        left <- queueKeys(again)
      yield
        removed shouldBe 16
        left shouldBe empty

  // How far the cleanup is behind

  atest("the lag is how long the oldest entry has been due that is neither running nor backed off"):
    audited: _ =>
      val begun = Promise[Unit]()
      val release = Promise[Unit]()
      for
        f <- setup(_.copy(cleanupParallelism = 1))
        t = f.now
        unset = f.gateway.cleanupLag()
        failing = new CleanupHandlers(f.gateway, f.buckets):
          override def handle(entry: CleanupEntry, finish: Finish): Future[Unit] =
            begun.trySuccess(())
            release.future
        drainer = f.drainer(handlers = Some(failing))
        lag = () => f.gateway.cleanupLag()
        _ <- drainer.drainOnce()
        nothing = lag()
        _ <- queueFreeData(f.gateway, List(t + 1000))
        _ <- drainer.drainOnce()
        early = lag()
        _ = f.now = t + 1000 + 60000
        due = lag()
        pass = drainer.drainOnce()
        _ <- begun.future
        running = lag()
        _ = release.failure(new Exception("test: a handler that fails"))
        _ <- pass
        backedOff = lag()
        // It fails again and again: not even once its backoff has ended does it count
        _ = f.now += CleanupDrainer.MaxBackoff.toMillis
        ended = lag()
      yield
        List(unset, nothing, early) shouldBe List.fill(3)(Duration.Zero)
        due shouldBe 1.minute
        List(running, backedOff, ended) shouldBe List.fill(3)(Duration.Zero)

  atest("entries that wait behind a running one count, those past the end of a read included"):
    audited: _ =>
      val begun = Promise[Unit]()
      val second = Promise[Unit]()
      val gates = List.fill(2)(Promise[Unit]())
      val calls = new AtomicInteger(0)
      for
        f <- setup(_.copy(cleanupParallelism = 1, cleanupBatch = 2))
        t = f.now
        _ <- queueFreeData(f.gateway, List(t - 50000, t - 40000, t - 30000))
        held = new CleanupHandlers(f.gateway, f.buckets):
          override def handle(entry: CleanupEntry, finish: Finish): Future[Unit] =
            val call = calls.getAndIncrement()
            if call == 0 then begun.trySuccess(())
            if call == 1 then second.trySuccess(())
            gates.lift(call).fold(Future.unit)(_.future).flatMap(_ => super.handle(entry, finish))
        drainer = f.drainer(handlers = Some(held))
        pass = drainer.drainOnce()
        _ <- begun.future
        first = f.gateway.cleanupLag()
        _ = gates(0).success(())
        _ <- second.future
        // The third was not read yet: it is due since the second is, at most
        beyond = f.gateway.cleanupLag()
        _ = gates(1).success(())
        _ <- pass
        drained = f.gateway.cleanupLag()
      yield
        first shouldBe 40.seconds
        beyond shouldBe 40.seconds
        drained shouldBe Duration.Zero

  atest("the lag is that of the oldest entry due in any queue, one past the end of a read included"):
    audited: _ =>
      val begun = List.fill(3)(Promise[Unit]())
      val gates = List.fill(2)(Promise[Unit]())
      val calls = new AtomicInteger(0)
      for
        f <- setup(_.copy(cleanupParallelism = 1, cleanupBatch = 2))
        t = f.now
        _ <- queueEach(f.gateway, List((0, t + 1000), (2, t - 20000), (12, t - 50000), (12, t - 40000), (12, t - 30000))
          .map((queue, due) => (queue, due, nothing(f.gateway))))
        held = new CleanupHandlers(f.gateway, f.buckets):
          override def handle(entry: CleanupEntry, finish: Finish): Future[Unit] =
            val call = calls.getAndIncrement()
            begun.lift(call).foreach(_.trySuccess(()))
            gates.lift(call).fold(Future.unit)(_.future).flatMap(_ => super.handle(entry, finish))
        pass = f.drainer(handlers = Some(held)).drainOnce()
        _ <- begun(0).future
        first = f.gateway.cleanupLag()
        _ = gates(0).success(())
        _ <- begun(1).future
        // Queue 12's third entry was not read yet: it is due since the second is, at most
        beyond = f.gateway.cleanupLag()
        _ = gates(1).success(())
        removed <- pass
        drained = f.gateway.cleanupLag()
        _ = f.now = t + 6000
        later = f.gateway.cleanupLag()
      yield
        first shouldBe 40.seconds
        beyond shouldBe 40.seconds
        removed shouldBe 4
        drained shouldBe Duration.Zero
        later shouldBe 5.seconds
