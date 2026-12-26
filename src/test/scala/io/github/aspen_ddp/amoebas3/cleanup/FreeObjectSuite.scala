package io.github.aspen_ddp.amoebas3.cleanup

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.{CleanupEntry, RootLayout}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, RootObjects, SmallTreeStore, TreeSlot}
import io.github.aspen_ddp.amoebas3.uploads.Uploads
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.{Authorize, CompleteUploadRequest, CompletedPart, CreateUploadRequest,
  GetObjectRequest, UploadPartRequest}
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.client.tkvl.{Root, TreeKind}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyValueObjectPointer, ObjectPointer,
  Value}
import io.github.aspen_ddp.aspen.common.transaction.RefcountUpdate

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*
import scala.util.Random

/** `FreeObject`, which drops one reference to a root object, and frees its data with the last. The count is written
  * directly, as a copy would raise it
  */
class FreeObjectSuite extends AmoebaS3Suite with CleanupFixtures:

  private val Bucket = "bucket-a"
  private val Segment = 4096 + 1
  /** The preferred size of the nodes of a tree of segments */
  private val NodeSize = 256
  /** Past any backoff of an entry skipped */
  private val Backoff = CleanupDrainer.MaxBackoff.toMillis

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  /** A multipart object at "k" of `bytes`, whose root object is `root`; `data` is every object its data takes: root
    * object, segments, nodes and part table. The cleanup queue is empty
    */
  private case class Fixture(gateway: Gateway, buckets: BucketRegistry, store: SmallTreeStore, bytes: Array[Byte],
                             root: KeyValueObjectPointer, data: List[ObjectPointer]):
    /** The drainer's clock */
    @volatile var now: Long = System.currentTimeMillis()

    def drainer(handlers: CleanupHandlers = CleanupHandlers(gateway, buckets)): CleanupDrainer =
      CleanupDrainer.create(gateway, buckets, () => now, Some(handlers))

    def count: Future[Long] = RootObjects.read(client, root, client.settledReader).map(_.count)

    def read: Future[Seq[Byte]] =
      store.get(GetObjectRequest(Authorize.Always, Bucket, "k"))
        .flatMap(d => ByteStream.readAll(d.body, 1 << 20)).map(_.toSeq)

    val free: CleanupEntry =
      CleanupEntry(CleanupEntry.Entry.FreeObject(CleanupEntry.FreeObject(ByteString.copyFrom(root.toArray))))

    /** Queues `n` `FreeObject`s of the root object, due now */
    def queue(n: Int = 1): Future[Unit] =
      client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: references dropped")
        gateway.prepareQueueAll(List.fill(n)(free -> (now - 1)))

    /** The queue's entries, as a pass reads them */
    def entries: Future[List[QueueEntry]] =
      gateway.cleanupQueue().foldLeft(List.empty[QueueEntry]): (acc, contents) =>
        acc ++ contents.toList.map((k, vs) => QueueEntry(k, vs.revision, Gateway.dueOf(k), vs.value.bytes))

    /** Of each of `data`, whether it is proven deleted */
    def freed: Future[List[Boolean]] = Future.traverse(data)(provenDeleted(client, _))

  private def setup(): Future[Fixture] =
    val bytes = new Array[Byte](30 * Segment)
    new Random(1).nextBytes(bytes)
    val md5 = MessageDigest.getInstance("MD5").digest(bytes)
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
      store = new SmallTreeStore(started, buckets, Segment, NodeSize)
      uploads = new Uploads(started, buckets, store)
      created <- uploads.create(CreateUploadRequest(Authorize.Always, Bucket, "k", Owner))
      part <- uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, "k", created.uploadId, 1, bytes.length,
        ByteStream(bytes), Future.successful(BodyDigests(bytes.length, md5, None))))
      _ <- uploads.complete(CompleteUploadRequest(Authorize.Always, Bucket, "k", created.uploadId,
        Vector(CompletedPart(1, part.etag))))
      _ <- waitForTransactionsToComplete()
      // The upload's own cleanups, so that a test's queue holds its references only
      later = System.currentTimeMillis() + 1.day.toMillis
      _ <- CleanupDrainer.create(started, buckets, () => later).drainOnce()
      left <- queued(started)
      _ = left shouldBe empty
      record <- buckets.getUnchecked(Bucket).map(_.get)
      held <- buckets.indexTree(Bucket, record).get(IndexEntries.indexKey("k"))
      root = IndexEntries.rootObject(IndexEntries.parse(held.get.value.bytes).getEntry).get
      tree <- segmentTree(client, root)
      info <- RootObjects.read(client, root, client.settledReader)
    yield
      tree.nodes should not be empty
      tree.segments.size shouldBe 30
      info.partTable should not be empty
      Fixture(started, buckets, store, bytes, root, root :: tree.segments ++ tree.nodes ++ info.partTable)

  atest("above 1, the count is lowered by one and the queue entry goes; the data stays readable"):
    audited: _ =>
      for
        f <- setup()
        _ <- setCount(client, f.root, 3)
        _ <- f.queue()
        removed <- f.drainer().drainOnce()
        count <- f.count
        queue <- queued(f.gateway)
        freed <- f.freed
        read <- f.read
      yield
        removed shouldBe 1
        count shouldBe 2
        queue shouldBe empty
        freed should contain only false
        read shouldBe f.bytes.toSeq

  atest("at 1, the segments, the nodes, the root object and the part table are freed; run again, the root object " +
    "proven deleted ends the entry"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.queue()
        removed <- f.drainer().drainOnce()
        freed <- f.freed
        queue <- queued(f.gateway)
        _ <- f.queue()
        again <- f.drainer().drainOnce()
        queueAgain <- queued(f.gateway)
      yield
        removed shouldBe 1
        freed should contain only true
        queue shouldBe empty
        again shouldBe 1
        queueAgain shouldBe empty

  atest("two references dropped at once from a count of 2: one collides and is handled again, the data freed once"):
    audited: audit =>
      val arrived = new AtomicInteger(0)
      val both = Promise[Unit]()
      for
        f <- setup()
        _ <- setCount(client, f.root, 2)
        _ <- f.queue(2)
        // The first two last transactions commit only once both are staged, so both read a count of 2
        meeting = new CleanupHandlers(f.gateway, f.buckets):
          override def prepareFinish(finish: Finish)(using Transaction): Future[Unit] =
            if arrived.incrementAndGet() == 2 then both.success(())
            both.future.flatMap(_ => super.prepareFinish(finish))
        first <- f.drainer(meeting).drainOnce()
        count <- f.count
        between <- queued(f.gateway)
        freedBetween <- f.freed
        _ = f.now += Backoff
        second <- f.drainer().drainOnce()
        freed <- f.freed
        queue <- queued(f.gateway)
      yield
        first shouldBe 1
        count shouldBe 1
        between.size shouldBe 1
        freedBetween should contain only false
        second shouldBe 1
        freed should contain only true
        queue shouldBe empty
        audit.built.count(_.description.requirements.exists:
          case u: RefcountUpdate => u.objectPointer.id == f.root.id && u.newRefcount.count == 0
          case _ => false) shouldBe 1

  atest("a queue entry handled again after it dropped its reference frees nothing, though the count is 1"):
    audited: _ =>
      for
        f <- setup()
        _ <- setCount(client, f.root, 2)
        _ <- f.queue()
        q <- f.entries.map(_.head)
        handlers = CleanupHandlers(f.gateway, f.buckets)
        _ <- handlers.handle(f.free, Finish.Remove(q))
        // As a process does that read the entry before it was removed
        _ <- handlers.handle(f.free, Finish.Remove(q))
        count <- f.count
        freed <- f.freed
        read <- f.read
      yield
        count shouldBe 1
        freed should contain only false
        read shouldBe f.bytes.toSeq

  atest("another handler dropping the same entry's reference between the two reads frees nothing: the count is read " +
    "before the entry is looked for"):
    audited: _ =>
      val reads = new AtomicInteger(0)
      for
        f <- setup()
        _ <- setCount(client, f.root, 2)
        _ <- f.queue()
        q <- f.entries.map(_.head)
        // Handles the entry, lowering 2 to 1, right after the first of the two reads, whichever it is. Looked for
        // first, the entry would be there, and the count then be read as 1: the reference of the live object
        raced = new CleanupHandlers(f.gateway, f.buckets):
          private def afterFirst[T](read: Future[T]): Future[T] =
            read.flatMap: found =>
              if reads.incrementAndGet() > 1 then Future.successful(found)
              else CleanupHandlers(f.gateway, f.buckets).handle(f.free, Finish.Remove(q)).map(_ => found)
          override private[cleanup] def readRoot(rootObject: KeyValueObjectPointer) =
            afterFirst(super.readRoot(rootObject))
          override private[cleanup] def stillQueued(finish: Finish) = afterFirst(super.stillQueued(finish))
        _ <- raced.handle(f.free, Finish.Remove(q)).failed
        count <- f.count
        queue <- queued(f.gateway)
        freed <- f.freed
        read <- f.read
      yield
        reads.get should be >= 1
        count shouldBe 1
        queue shouldBe empty
        freed should contain only false
        read shouldBe f.bytes.toSeq

  atest("a root object whose count or layout is missing or damaged frees nothing and keeps its entry"):
    audited: _ =>
      val unparsable = Array[Byte](-1)
      for
        f <- setup()
        _ <- f.queue()
        outcomes <- List[(String, Key, Option[Array[Byte]])](
          ("no count", RootObjects.CountKey, None),
          ("an unparsable count", RootObjects.CountKey, Some(unparsable)),
          ("no layout", RootObjects.LayoutKey, None),
          ("an unparsable layout", RootObjects.LayoutKey, Some(unparsable))
        ).foldLeft(Future.successful(List.empty[(String, Int, Int, List[Boolean])])):
          case (done, (what, key, damage)) =>
            for
              acc <- done
              sound <- client.settledReader.read(f.root).map(_.contents(key).value.bytes)
              _ <- setKey(client, f.root, key, damage)
              removed <- f.drainer().drainOnce()
              queue <- queued(f.gateway)
              freed <- f.freed
              _ <- setKey(client, f.root, key, Some(sound))
            yield acc :+ (what, removed, queue.size, freed)
        repaired <- f.drainer().drainOnce()
        freed <- f.freed
      yield
        outcomes.size shouldBe 4
        outcomes.foreach: (what, removed, queue, freed) =>
          withClue(s"$what: "):
            removed shouldBe 0
            queue shouldBe 1
            freed should contain only false
        repaired shouldBe 1
        freed should contain only true

  atest("a count changed between its read and the commit keeps the entry, and the next pass finishes"):
    audited: _ =>
      val raised = new AtomicBoolean(false)
      for
        f <- setup()
        _ <- setCount(client, f.root, 2)
        _ <- f.queue()
        racing = new CleanupHandlers(f.gateway, f.buckets):
          override def prepareFinish(finish: Finish)(using Transaction): Future[Unit] =
            val copy = if raised.compareAndSet(false, true) then setCount(client, f.root, 3) else Future.unit
            copy.flatMap(_ => super.prepareFinish(finish))
        drainer = f.drainer(racing)
        first <- drainer.drainOnce()
        countBetween <- f.count
        between <- queued(f.gateway)
        _ = f.now += Backoff
        second <- drainer.drainOnce()
        count <- f.count
        queue <- queued(f.gateway)
        freed <- f.freed
      yield
        first shouldBe 0
        countBetween shouldBe 3
        between.size shouldBe 1
        second shouldBe 1
        count shouldBe 2
        queue shouldBe empty
        freed should contain only false

  atest("a free interrupted after the tree, then before its last transaction commits, finishes when run again"):
    audited: _ =>
      val trees = new AtomicInteger(0)
      val finishes = new AtomicInteger(0)
      def interruptedAt(first: AtomicInteger): Future[Unit] =
        if first.incrementAndGet() == 1 then Future.failed(new Exception("test: interrupted")) else Future.unit
      for
        f <- setup()
        _ <- f.queue()
        failing = new CleanupHandlers(f.gateway, f.buckets):
          override private[cleanup] def freeTree(rootObject: KeyValueObjectPointer, segments: Boolean, slot: TreeSlot) =
            super.freeTree(rootObject, segments, slot).flatMap(_ => interruptedAt(trees))
          override def prepareFinish(finish: Finish)(using Transaction): Future[Unit] =
            super.prepareFinish(finish).flatMap(_ => interruptedAt(finishes))
        drainer = f.drainer(failing)
        afterTree <- drainer.drainOnce()
        rootAfterTree <- f.count
        _ = f.now += Backoff
        beforeLast <- drainer.drainOnce()
        rootBeforeLast <- f.count
        between <- queued(f.gateway)
        _ = f.now += Backoff
        last <- drainer.drainOnce()
        freed <- f.freed
        queue <- queued(f.gateway)
      yield
        afterTree shouldBe 0
        rootAfterTree shouldBe 1
        beforeLast shouldBe 0
        rootBeforeLast shouldBe 1
        between.size shouldBe 1
        last shouldBe 1
        trees.get shouldBe 3
        finishes.get shouldBe 2
        freed should contain only true
        queue shouldBe empty

  /** Fills the second slot of `f`'s root object with a tree of segments of its own, of several nodes, and names
    * `live` in the layout. Answers the second tree's segments and nodes
    */
  private def fillSecondSlot(f: Fixture, live: TreeSlot = TreeSlot.First): Future[List[ObjectPointer]] =
    def allocate(allocator: PoolObjectAllocator): Future[Value] =
      client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: a segment nothing names yet")
        allocator.allocateDataObject(DataBuffer(new Array[Byte](Segment))).map(p => Value(p.toArray))
    for
      pool <- client.getStoragePool(radicle.poolId)
      allocator = new PoolObjectAllocator(client, pool)
      first <- allocate(allocator)
      root <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: a node nothing names yet")
        Root.create(client, ByteArrayKeyOrdering, RootObjects.nodeAllocator(client, allocator, NodeSize),
          Map(RootObjects.offsetKey(0) -> first), TreeKind.DataObjects)
      _ <- setKey(client, f.root, RootObjects.SecondTreeKey, Some(root.encode()))
      _ <- (1 until 30).foldLeft(Future.unit): (done, i) =>
        for
          _ <- done
          segment <- allocate(allocator)
          _ <- client.transact: tx =>
            given Transaction = tx
            tx.replaySafe("test: a key written if absent")
            RootObjects.tree(client, f.root, None, TreeSlot.Second)
              .set(RootObjects.offsetKey(i.toLong * Segment), segment, requireDoesNotExist = true)
          _ <- waitForTransactionsToComplete()
        yield ()
      _ <- setKey(client, f.root, RootObjects.LayoutKey,
        Some(RootLayout(Segment, uniform = true, second = live == TreeSlot.Second).toByteArray))
      state <- client.settledReader.read(f.root)
      tree <- walk(client, Root(client, state.contents(RootObjects.SecondTreeKey).value.bytes))
    yield
      tree.segments.size shouldBe 30
      tree.nodes.size should be > 1
      tree.segments ++ tree.nodes

  private def allProvenDeleted(pointers: List[ObjectPointer]): Future[List[Boolean]] =
    Future.traverse(pointers)(provenDeleted(client, _))

  for live <- TreeSlot.values do
    atest(s"the last reference frees the segments and nodes of both slots, the $live being live"):
      audited: _ =>
        for
          f <- setup()
          second <- fillSecondSlot(f, live)
          _ <- f.queue()
          removed <- f.drainer().drainOnce()
          freed <- f.freed
          freedSecond <- allProvenDeleted(second)
          queue <- queued(f.gateway)
        yield
          removed shouldBe 1
          freed should contain only true
          freedSecond should contain only true
          queue shouldBe empty

  atest("the last reference to an object whose first slot is an emptied tree frees the second and the root object"):
    audited: _ =>
      for
        f <- setup()
        second <- fillSecondSlot(f, TreeSlot.Second)
        _ <- TreeFrees.freeSegmentTree(client, f.root, segments = true)
        _ <- f.queue()
        removed <- f.drainer().drainOnce()
        freed <- f.freed
        freedSecond <- allProvenDeleted(second)
        queue <- queued(f.gateway)
      yield
        removed shouldBe 1
        freed should contain only true
        freedSecond should contain only true
        queue shouldBe empty

  atest("a free interrupted between the two slots is finished by running it again"):
    audited: _ =>
      val interrupted = new AtomicBoolean(false)
      for
        f <- setup()
        second <- fillSecondSlot(f)
        _ <- f.queue()
        failing = new CleanupHandlers(f.gateway, f.buckets):
          override private[cleanup] def freeTree(rootObject: KeyValueObjectPointer, segments: Boolean,
                                                 slot: TreeSlot) =
            if slot == TreeSlot.Second && interrupted.compareAndSet(false, true) then
              Future.failed(new Exception("test: interrupted"))
            else
              super.freeTree(rootObject, segments, slot)
        drainer = f.drainer(failing)
        first <- drainer.drainOnce()
        count <- f.count
        freedBetween <- allProvenDeleted(second)
        _ = f.now += Backoff
        last <- drainer.drainOnce()
        freed <- f.freed
        freedSecond <- allProvenDeleted(second)
        queue <- queued(f.gateway)
      yield
        interrupted.get shouldBe true
        first shouldBe 0
        count shouldBe 1
        freedBetween should contain only false
        last shouldBe 1
        freed should contain only true
        freedSecond should contain only true
        queue shouldBe empty

  atest("inside another handler, a count above 1 is left as it is and logged as an error"):
    audited: _ =>
      val lines = new ConcurrentLinkedQueue[String]()
      val errors = scribe.handler.LogHandler(scribe.Level.Error)(r => lines.add(r.logOutput.plainText))
      for
        f <- setup()
        _ <- setCount(client, f.root, 2)
        _ <- LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.cleanup.CleanupHandlers", errors):
          CleanupHandlers(f.gateway, f.buckets).handle(f.free, Finish.Nested)
        count <- f.count
        freed <- f.freed
      yield
        count shouldBe 2
        freed should contain only false
        lines.asScala.filter(_.contains(f.root.id.toString)) should have size 1
