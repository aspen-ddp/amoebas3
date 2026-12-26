package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{BucketDeletionTask, BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.cleanup.TreeFrees
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, InFlightEntry, IndexValue,
  RootLayout}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, InFlightEntries}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.{InvalidObject, ObjectAllocator, RangeReadNotSupported, ReadTimeout,
  Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{Root, SplitFinalizationAction, TKVLInsert, TreeKind}
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.{IDA, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, DataObjectPointer, Insert, Key,
  KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, FinalizationActionId, KeyValueUpdate,
  TransactionDescription, TransactionId}
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import org.scalatest.Assertion
import org.scalatest.Inspectors.forAll

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import java.util.concurrent.{Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{Future, Promise}
import scala.util.{Failure, Random, Success}

class LargeObjectSuite extends AmoebaS3Suite:

  private val Bucket = "bucket-a"
  private val Segment = 8192

  private var gateway: Option[Gateway] = None

  /** A test whose name mentions Reed-Solomon runs on a pool of that IDA, which supports no range reads */
  override def testIdaFor(name: String): IDA =
    if name.contains("Reed-Solomon") then
      ReedSolomon(5, 3, 4)
    else
      super.testIdaFor(name)

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  /** An ObjectStore of small segments and tree nodes, recording each segment's commit */
  private class SmallSegments(gateway: Gateway, buckets: BucketRegistry, nodeSize: Int = 16 * 1024,
                                   segment: Int = Segment)
      extends ObjectStore(gateway, buckets):
    val committed = new AtomicLong(0)
    override def segmentSize(record: BucketRecord): Future[Int] = Future.successful(segment)
    override private[amoebas3] def segmentTreeNodeSize: Int = nodeSize
    override private[objects] def staged(offset: Long): Unit =
      committed.accumulateAndGet(offset + segment, math.max)

    // Runs before each recognition of a commit's outcome: a test writes or fails there
    @volatile var beforeStagingCommitted: KeyValueObjectPointer => Future[Unit] = _ => Future.unit
    override private[objects] def stagingCommitted(rootObject: KeyValueObjectPointer,
                                                   required: ObjectRevision): Future[Boolean] =
      beforeStagingCommitted(rootObject).flatMap(_ => super.stagingCommitted(rootObject, required))

    // Run inside the prepare of each transaction that allocates a segment, and of the commit's index write: a test
    // fails a transaction there, before it is sent
    @volatile var inDataAllocator: () => Future[Unit] = () => Future.unit
    override private[amoebas3] def dataAllocator(record: BucketRecord): Future[ObjectAllocator] =
      inDataAllocator().flatMap(_ => super.dataAllocator(record))
    @volatile var inIndexWrite: () => Future[Unit] = () => Future.unit
    override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                              (using Transaction): Future[Option[ValueState]] =
      inIndexWrite().flatMap(_ => super.indexWrite(name, record, insert))

    // The segment reads issued, those handed to a consumer (counted by the test), and the most issued ahead of them
    @volatile var deadline: Option[FiniteDuration] = None
    override private[objects] def readDeadline: FiniteDuration = deadline.getOrElse(super.readDeadline)
    val issued = new AtomicInteger(0)
    val consumed = new AtomicInteger(0)
    val mostAhead = new AtomicInteger(0)
    override private[amoebas3] def readSegment(pointer: DataObjectPointer, offset: Int, length: Int,
                                               segmentBytes: Int): Future[ByteBuffer] =
      val ahead = issued.incrementAndGet() - consumed.get
      mostAhead.accumulateAndGet(ahead, math.max)
      super.readSegment(pointer, offset, length, segmentBytes)

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry, store: SmallSegments):
    def record: Future[BucketRecord] = buckets.getUnchecked(Bucket).map(_.get)

    def entry(key: String): Future[IndexValue.ObjectEntry] =
      record.flatMap: r =>
        buckets.indexTree(Bucket, r).get(IndexEntries.indexKey(key)).map:
          _.map(vs => IndexEntries.parse(vs.value.bytes).value) match
            case Some(IndexValue.Value.Entry(e)) => e
            case other => fail(s"no object entry at $key: $other")

    /** The root object of `key`'s tree of segments */
    def rootOf(key: String): Future[KeyValueObjectPointer] =
      entry(key).map(e => IndexEntries.rootObject(e).getOrElse(fail(s"$key is not a tree: ${e.data}")))

    def rootInfo(key: String): Future[RootInfo] =
      rootOf(key).flatMap(RootObjects.read(client, _, client.settledReader))

    /** Rewrites the layout of `key`'s root object as not of one segment size; answers the root object */
    def markNonUniform(key: String): Future[KeyValueObjectPointer] =
      for
        rootObject <- rootOf(key)
        held <- client.settledReader.read(rootObject).map(_.contents(RootObjects.LayoutKey))
        layout = RootLayout.parseFrom(held.value.bytes).withUniform(false)
        _ <- client.transact: tx =>
          tx.update(rootObject, None, None, List(KeyValueUpdate.KeyRevision(RootObjects.LayoutKey, held.revision)),
            List(Insert(RootObjects.LayoutKey, layout.toByteArray)))
          Future.unit
      yield
        rootObject

    /** Writes the bytes of `key`'s object, whose first slot is live, again as segments of `sizes`, puts their tree in
      * the second slot and switches the layout to it
      */
    def rewriteAs(key: String, sizes: Seq[Int]): Future[Unit] = writeTree(key, sizes, TreeSlot.Second)

    /** Lays the first slot of `key`'s object, which is live, out as segments of `sizes`; the old ones leak */
    def layOutAs(key: String, sizes: Seq[Int]): Future[Unit] = writeTree(key, sizes, TreeSlot.First)

    private def writeTree(key: String, sizes: Seq[Int], slot: TreeSlot): Future[Unit] =
      val offsets = sizes.scanLeft(0)(_ + _)
      val uniform = sizes.init.forall(_ == sizes.head) && sizes.last <= sizes.head
      for
        rootObject <- rootOf(key)
        held <- client.settledReader.read(rootObject).map(_.contents)
        bytes <- treeBytes(key)
        _ = offsets.last shouldBe bytes.length
        allocator <- record.flatMap(store.dataAllocator)
        entries <- Future.traverse(offsets.zip(sizes)): (offset, size) =>
          client.transact: tx =>
            given Transaction = tx
            tx.replaySafe("test: a segment nothing names yet")
            allocator.allocateDataObject(DataBuffer(bytes.slice(offset, offset + size)))
              .map(p => RootObjects.offsetKey(offset) -> Value(p.toArray))
        _ <- client.transact: tx =>
          given Transaction = tx
          Root.create(client, ByteArrayKeyOrdering, RootObjects.nodeAllocator(client, allocator, 16 * 1024),
            entries.toMap, TreeKind.DataObjects).map: root =>
              val slotAsRead: KeyValueUpdate.KeyRequirement = held.get(slot.key) match
                case Some(vs) => KeyValueUpdate.KeyRevision(slot.key, vs.revision)
                case None => KeyValueUpdate.DoesNotExist(slot.key)
              val layoutAsRead =
                KeyValueUpdate.KeyRevision(RootObjects.LayoutKey, held(RootObjects.LayoutKey).revision)
              tx.update(rootObject, None, None, List(slotAsRead, layoutAsRead),
                List(Insert(slot.key, root.encode()), Insert(RootObjects.LayoutKey,
                  RootLayout(sizes.head, uniform, second = slot == TreeSlot.Second).toByteArray)))
      yield ()

    /** Frees the tree in the first slot of `key`'s root object with its segments; the slot's key stays */
    def freeFirst(key: String): Future[Unit] =
      rootOf(key).flatMap(TreeFrees.freeSegmentTree(client, _, segments = true))

    /** Frees the segment at `offset` of the tree in `slot` of `key`'s root object; its entry stays */
    def loseSegment(key: String, offset: Long, slot: TreeSlot = TreeSlot.First): Future[Unit] =
      for
        rootObject <- rootOf(key)
        value <- RootObjects.tree(client, rootObject, Some(client.settledReader), slot)
          .get(RootObjects.offsetKey(offset))
        state <- client.read(DataObjectPointer(value.get.bytes))
        _ <- client.transact: tx =>
          tx.setRefcount(state.pointer, state.refcount, state.refcount.decrement())
          Future.unit
      yield ()

    /** The segments of `key`'s tree in key order: (offset, bytes), from settled reads */
    def segments(key: String): Future[Vector[(Long, Array[Byte])]] =
      rootOf(key).flatMap: rootObject =>
        RootObjects.tree(client, rootObject, Some(client.settledReader))
          .foldLeft(Vector.empty[(Key, DataObjectPointer)]): (acc, contents) =>
            acc ++ contents.map((k, v) => k -> DataObjectPointer(v.bytes))
          .flatMap: pairs =>
            val sorted = pairs.sortBy((k, _) => RootObjects.offsetOf(k))
            Future.sequence(sorted.map: (k, p) =>
              client.read(p).map(s => RootObjects.offsetOf(k) -> s.data.getByteArray))

    def treeBytes(key: String): Future[Array[Byte]] =
      segments(key).map(_.flatMap(_._2).toArray)

    def rootObjectContents(key: String): Future[Map[Key, Array[Byte]]] =
      rootOf(key).flatMap: rootObject =>
        client.settledReader.read(rootObject).map:
          _.contents.map((k, vs) => k -> vs.value.bytes)

    def inFlight(writeId: UUID): Future[Option[InFlightEntry]] =
      gateway.inFlight().get(InFlightEntries.key(writeId)).map(_.map(vs => InFlightEntries.parse(vs.value.bytes)))

    def queued: Future[List[(Long, CleanupEntry)]] =
      gateway.cleanupQueue().foldLeft(List.empty[(Long, CleanupEntry)]): (acc, contents) =>
        acc ++ contents.toList.map: (k, vs) =>
          (ByteBuffer.wrap(k.bytes).getLong, CleanupEntry.parseFrom(vs.value.bytes))

  private def setup(nodeSize: Int = 16 * 1024, segment: Int = Segment): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      Fixture(started, buckets, new SmallSegments(started, buckets, nodeSize, segment))

  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)

  private def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xFF}%02x").mkString

  private def bytesOf(n: Int, seed: Int = 1): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  /** A body that records its reads and whether it was cancelled */
  private class RecordingStream(bytes: Array[Byte]) extends ByteStream:
    private val inner = ByteStream(bytes)
    val reads = new AtomicInteger(0)
    @volatile var cancelled = false
    def read(): Future[Option[ByteBuffer]] =
      reads.incrementAndGet()
      inner.read()
    def cancel(): Unit =
      cancelled = true
      inner.cancel()

  private def putRequest(key: String, bytes: Array[Byte], body: Option[ByteStream] = None,
                         precondition: Option[WritePrecondition] = None): PutObjectRequest =
    PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, body.getOrElse(ByteStream(bytes)),
      Future.successful(BodyDigests(bytes.length, md5(bytes), None)), Owner, precondition = precondition)

  private def freeObjects(queue: List[(Long, CleanupEntry)]): List[(Long, KeyValueObjectPointer)] =
    queue.collect:
      case (due, CleanupEntry(CleanupEntry.Entry.FreeObject(fo), _)) =>
        (due, KeyValueObjectPointer(fo.rootObject.toByteArray))

  private def freeData(queue: List[(Long, CleanupEntry)]): List[(Long, Seq[DataObjectPointer])] =
    queue.collect:
      case (due, CleanupEntry(CleanupEntry.Entry.FreeData(fd), _)) =>
        (due, fd.segments.map(b => DataObjectPointer(b.toByteArray)))

  private def inFlightPurges(queue: List[(Long, CleanupEntry)]): List[(Long, CleanupEntry.PurgeInFlight)] =
    queue.collect:
      case (due, CleanupEntry(CleanupEntry.Entry.PurgeInFlight(p), _)) => (due, p)

  /** The keys of a committed object's root object: no Staging key, and no part table unless multipart */
  private val CommittedKeys = Set(RootObjects.TreeKey, RootObjects.CountKey, RootObjects.LayoutKey)

  atest("objects of segment+1, 2 and 3 segments, and 2 segments + 1 byte store their bytes in that many segments"):
    audited: _ =>
      val cases = List((8193, 2, 1), (16384, 2, 8192), (24576, 3, 8192), (16385, 3, 1))
      for
        f <- setup()
        results <- cases.foldLeft(Future.successful(0)): (prev, c) =>
          prev.flatMap: done =>
            val (n, count, lastSize) = c
            val bytes = bytesOf(n, n)
            val key = s"object-$n"
            val writeId = UUID.randomUUID()
            val before = System.currentTimeMillis()
            for
              queuedBefore <- f.queued
              info <- f.store.put(putRequest(key, bytes), writeId)
              after = System.currentTimeMillis()
              segments <- f.segments(key)
              root <- f.rootInfo(key)
              rootContents <- f.rootObjectContents(key)
              inFlight <- f.inFlight(writeId)
              queue <- f.queued
            yield
              withClue(s"$n bytes: "):
                info.etag shouldBe hex(md5(bytes))
                info.size shouldBe n
                segments.flatMap(_._2).toArray shouldBe bytes
                segments.size shouldBe count
                segments.map(_._1) shouldBe (0 until count).map(_ * Segment.toLong)
                segments.init.foreach(_._2.length shouldBe Segment)
                segments.last._2.length shouldBe lastSize
                root shouldBe RootInfo(1, root.countRevision, Segment, true, None, root.layoutRevision,
                  TreeSlot.First, false, None)
                rootContents.keySet shouldBe CommittedKeys
                inFlight.map(_.value.tombstone.map(_.committed)) shouldBe Some(Some(true))
                val added = queue.filterNot(queuedBefore.contains)
                added.size shouldBe 1
                val purges = inFlightPurges(added)
                purges.size shouldBe 1
                val (due, purge) = purges.head
                byte2uuid(purge.gatewayId.toByteArray) shouldBe f.gateway.id
                byte2uuid(purge.writeId.toByteArray) shouldBe writeId
                due should be >= before + IndexEntries.TombstonePurgeDelay.toMillis
                due should be <= after + IndexEntries.TombstonePurgeDelay.toMillis
              done + 1
      yield
        results shouldBe cases.size

  atest("a body of 7-byte and 3*segment+5-byte buffers cuts at exact offsets"):
    audited: _ =>
      val bytes = bytesOf(10 * Segment + 3)
      val sizes = Iterator.continually(List(7, 3 * Segment + 5)).flatten
      val chunks = ArrayBuffer.empty[Array[Byte]]
      var at = 0
      while at < bytes.length do
        val n = math.min(sizes.next(), bytes.length - at)
        chunks += bytes.slice(at, at + n)
        at += n
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytes, Some(ByteStream(chunks.toSeq*))))
        segments <- f.segments("k")
      yield
        segments.map(_._1) shouldBe (0 to 10).map(_ * Segment.toLong)
        segments.map((offset, data) => data.toSeq) shouldBe
          segments.map((offset, _) => bytes.slice(offset.toInt, offset.toInt + Segment).toSeq)

  atest("no more than two segments of the body are read ahead of the last committed segment"):
    audited: _ =>
      val bytes = bytesOf(10 * Segment)
      for
        f <- setup()
        inner = ByteStream(bytes.grouped(1000).toSeq*)
        readBytes = new AtomicLong(0)
        worst = new AtomicLong(0)
        body = new ByteStream:
          def read(): Future[Option[ByteBuffer]] =
            worst.accumulateAndGet(readBytes.get - f.store.committed.get, math.max)
            inner.read().map: b =>
              b.foreach(buf => readBytes.addAndGet(buf.remaining()))
              b
          def cancel(): Unit = inner.cancel()
        _ <- f.store.put(putRequest("k", bytes, Some(body)))
        stored <- f.treeBytes("k")
      yield
        stored shouldBe bytes
        readBytes.get shouldBe bytes.length
        worst.get should be <= 2L * Segment

  atest("an object of exactly one segment still takes A3's path"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(Segment)))
        entry <- f.entry("k")
        queue <- f.queued
      yield
        entry.data.isSegment shouldBe true
        queue shouldBe empty

  atest("overwrites queue the replaced data: large over inline, inline over large, large over single-segment, " +
    "large over large"):
    audited: _ =>
      for
        f <- setup()
        g = f.gateway.config.dataGracePeriod.toMillis
        _ <- f.store.put(putRequest("k", bytesOf(100, 1)))
        _ <- f.store.put(putRequest("k", bytesOf(2 * Segment + 10, 2)))
        afterLargeOverInline <- f.queued
        first <- f.rootOf("k")
        before1 = System.currentTimeMillis()
        _ <- f.store.put(putRequest("k", bytesOf(50, 3)))
        after1 = System.currentTimeMillis()
        afterInlineOverLarge <- f.queued
        _ <- f.store.put(putRequest("k", bytesOf(Segment, 4)))
        single <- f.entry("k").map(IndexEntries.segment(_).get)
        before2 = System.currentTimeMillis()
        _ <- f.store.put(putRequest("k", bytesOf(3 * Segment, 5)))
        after2 = System.currentTimeMillis()
        afterLargeOverSingle <- f.queued
        second <- f.rootOf("k")
        before3 = System.currentTimeMillis()
        _ <- f.store.put(putRequest("k", bytesOf(2 * Segment + 1, 6)))
        after3 = System.currentTimeMillis()
        afterLargeOverLarge <- f.queued
        stored <- f.treeBytes("k")
      yield
        freeObjects(afterLargeOverInline) shouldBe empty
        afterLargeOverInline.size shouldBe 1
        freeObjects(afterInlineOverLarge).map(_._2) shouldBe List(first)
        freeObjects(afterInlineOverLarge).head._1 should (be >= before1 + g and be <= after1 + g)
        val freedData = freeData(afterLargeOverSingle)
        freedData.map(_._2) shouldBe List(Seq(single))
        freedData.head._1 should (be >= before2 + g and be <= after2 + g)
        val freed = freeObjects(afterLargeOverLarge)
        freed.map(_._2).toSet shouldBe Set(first, second)
        freed.find(_._2 == second).get._1 should (be >= before3 + g and be <= after3 + g)
        inFlightPurges(afterLargeOverLarge).size shouldBe 3
        stored shouldBe bytesOf(2 * Segment + 1, 6)

  atest("DELETE of a large object queues FreeObject and the tombstone's purge"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(2 * Segment + 1)))
        root <- f.rootOf("k")
        queuedBefore <- f.queued
        before = System.currentTimeMillis()
        _ <- f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "k"))
        after = System.currentTimeMillis()
        queue <- f.queued
      yield
        val added = queue.filterNot(queuedBefore.contains)
        added.size shouldBe 2
        freeObjects(added).map(_._2) shouldBe List(root)
        val g = f.gateway.config.dataGracePeriod.toMillis
        freeObjects(added).head._1 should (be >= before + g and be <= after + g)
        added.count(_._2.entry.isPurgeTombstone) shouldBe 1

  atest("two racing large PUTs of one key both succeed; the survivor reads whole and the loser's root object is " +
    "queued once"):
    audited: _ =>
      val one = bytesOf(3 * Segment + 1, 1)
      val two = bytesOf(3 * Segment + 1, 2)
      for
        f <- setup()
        first = f.store.put(putRequest("k", one))
        second = f.store.put(putRequest("k", two))
        a <- first
        b <- second
        stored <- f.treeBytes("k")
        surviving <- f.rootOf("k")
        queue <- f.queued
      yield
        a.etag shouldBe hex(md5(one))
        b.etag shouldBe hex(md5(two))
        Seq(one.toSeq, two.toSeq) should contain (stored.toSeq)
        val freed = freeObjects(queue)
        freed.size shouldBe 1
        freed.head._2 should not be surviving

  atest("stagingCommitted is true once the commit removed the Staging key"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(2 * Segment)))
        root <- f.rootOf("k")
        gone <- f.store.stagingCommitted(root, new ObjectRevision(UUID.randomUUID()))
      yield
        gone shouldBe true

  atest("a large body shorter or longer than its length fails IncompleteBody and is cancelled"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment)
      val short = RecordingStream(bytes.take(2 * Segment + 5))
      val long = RecordingStream(bytes ++ Array[Byte](1))
      for
        f <- setup()
        shortErr <- f.store.put(putRequest("short", bytes, Some(short))).failed
        longErr <- f.store.put(putRequest("long", bytes, Some(long))).failed
      yield
        shortErr shouldBe a [S3Error.IncompleteBody]
        longErr shouldBe a [S3Error.IncompleteBody]
        short.cancelled shouldBe true
        long.cancelled shouldBe true

  atest("a large PUT whose bucket is deleted and recreated under its name mid-body fails NoSuchBucket and writes " +
    "nothing into the new bucket"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      val reading = Promise[Unit]()
      val gate = Promise[Unit]()
      val body = new ByteStream:
        private val inner = ByteStream(bytes.grouped(Segment).toSeq*)
        private val reads = new AtomicLong(0)
        def read(): Future[Option[ByteBuffer]] =
          // The first two segments flow, so the start is issued in the old bucket; then the body waits
          if reads.incrementAndGet() <= 2 then
            inner.read()
          else
            reading.trySuccess(())
            gate.future.flatMap(_ => inner.read())
        def cancel(): Unit = inner.cancel()
      for
        f <- setup()
        oldRecord <- f.record
        put = f.store.put(putRequest("k", bytes, Some(body)))
        _ <- reading.future
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        _ <- f.buckets.create(Bucket, Owner)
        newRecord <- f.record
        _ = gate.success(())
        err <- put.failed
        stored <- f.buckets.indexTree(Bucket, newRecord).get(IndexEntries.indexKey("k"))
      yield
        newRecord.creationId should not be oldRecord.creationId
        err shouldBe S3Error.NoSuchBucket(Bucket)
        stored shouldBe None

  private val timer = Executors.newSingleThreadScheduledExecutor: r =>
    val t = new Thread(r, "large-object-suite-timer")
    t.setDaemon(true)
    t

  private def pause(millis: Long): Future[Unit] =
    val p = Promise[Unit]()
    timer.schedule((() => p.success(())): Runnable, millis, TimeUnit.MILLISECONDS)
    p.future

  private def get(f: Fixture, key: String, range: Option[ByteRange] = None,
                  partNumber: Option[Int] = None): Future[ObjectData] =
    f.store.get(GetObjectRequest(Authorize.Always, Bucket, key, _ => Right(range), partNumber = partNumber))

  /** Reads `body` to its end; every buffer is read-only and no larger than one segment */
  private def readAll(body: ByteStream): Future[Array[Byte]] =
    val out = new ByteArrayOutputStream()
    def loop(): Future[Array[Byte]] =
      body.read().flatMap:
        case None => Future.successful(out.toByteArray)
        case Some(buf) =>
          buf.isReadOnly shouldBe true
          buf.remaining() should be <= Segment
          val chunk = new Array[Byte](buf.remaining())
          buf.get(chunk)
          out.write(chunk)
          loop()
    loop()

  atest("GET of a large object: whole, partNumber 1, the first and last byte, a range inside one segment, one " +
    "across a boundary, one across three segments"):
    audited: _ =>
      val size = 5 * Segment + 3
      val bytes = bytesOf(size)
      val ranges = List(
        "first byte" -> ByteRange(0, 0),
        "last byte" -> ByteRange(size - 1L, size - 1L),
        "the last two segments' edge" -> ByteRange(5L * Segment - 2, size - 1L),
        "inside one segment" -> ByteRange(100, 5000),
        "the second segment whole" -> ByteRange(Segment, 2L * Segment - 1),
        "across a boundary" -> ByteRange(Segment - 100L, Segment + 200L),
        "across three segments" -> ByteRange(Segment - 1L, 2L * Segment + 10))
      for
        f <- setup()
        info <- f.store.put(putRequest("k", bytes))
        whole <- get(f, "k")
        wholeBytes <- readAll(whole.body)
        part <- get(f, "k", partNumber = Some(1))
        partBytes <- readAll(part.body)
        results <- Future.sequence(ranges.map: (name, range) =>
          get(f, "k", Some(range)).flatMap(d => readAll(d.body).map(b => (name, range, d.range, b))))
      yield
        whole.info shouldBe info
        whole.range shouldBe None
        wholeBytes shouldBe bytes
        part.range shouldBe None
        partBytes shouldBe bytes
        results.foreach: (name, range, served, read) =>
          withClue(s"$name: "):
            served shouldBe Some(range)
            read shouldBe bytes.slice(range.first.toInt, range.last.toInt + 1)
        succeed

  atest("a GET reads at most one segment ahead of its consumer"):
    audited: _ =>
      val bytes = bytesOf(8 * Segment + 5)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytes))
        data <- get(f, "k")
        out = new ByteArrayOutputStream()
        _ <-
          def loop(): Future[Unit] =
            data.body.read().flatMap:
              case None => Future.unit
              case Some(buf) =>
                f.store.consumed.incrementAndGet()
                val chunk = new Array[Byte](buf.remaining())
                buf.get(chunk)
                out.write(chunk)
                pause(100).flatMap(_ => loop())
          loop()
      yield
        out.toByteArray shouldBe bytes
        f.store.issued.get shouldBe 9
        f.store.mostAhead.get should be <= 2

  atest("a cancelled GET reads no further segments"):
    audited: _ =>
      val bytes = bytesOf(8 * Segment)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytes))
        data <- get(f, "k")
        first <- data.body.read()
        _ = data.body.cancel()
        issuedAtCancel = f.store.issued.get
        _ <- pause(300)
        err <- data.body.read().failed
      yield
        first.map(_.remaining()) shouldBe Some(Segment)
        issuedAtCancel should be <= 2
        f.store.issued.get shouldBe issuedAtCancel
        err shouldBe a [StreamAborted]

  atest("a segment freed under a GET fails the stream"):
    audited: _ =>
      val bytes = bytesOf(5 * Segment)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytes))
        data <- get(f, "k")
        first <- data.body.read()
        pointers <- f.rootOf("k").flatMap: root =>
          RootObjects.tree(client, root, Some(client.settledReader)).get(RootObjects.offsetKey(2L * Segment))
        _ <- client.read(DataObjectPointer(pointers.get.bytes)).flatMap: state =>
          client.transact: tx =>
            tx.setRefcount(state.pointer, state.refcount, state.refcount.decrement())
            Future.unit
        second <- data.body.read()
        failure <- readAll(data.body).failed
      yield
        first.map(_.remaining()) shouldBe Some(Segment)
        second.map(_.remaining()) shouldBe Some(Segment)
        failure shouldBe a [InvalidObject]

  atest("a GET whose consumer pauses longer than the read deadline between segments is served whole"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment + 7)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytes))
        _ = f.store.deadline = Some(300.millis)
        data <- get(f, "k")
        out = new ByteArrayOutputStream()
        _ <-
          def loop(): Future[Unit] =
            data.body.read().flatMap:
              case None => Future.unit
              case Some(buf) =>
                val chunk = new Array[Byte](buf.remaining())
                buf.get(chunk)
                out.write(chunk)
                pause(700).flatMap(_ => loop())
          loop()
      yield
        out.toByteArray shouldBe bytes

  atest("a read issued before the previous one completed fails IllegalStateException; a read pending at cancel " +
    "fails StreamAborted"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytes))
        data <- get(f, "k")
        one = data.body.read()
        two = data.body.read()
        _ = data.body.cancel()
        twoErr <- two.failed
        _ <- one.transform(r => scala.util.Success(r))
        later <- data.body.read().failed
      yield
        twoErr shouldBe a [IllegalStateException]
        later shouldBe a [StreamAborted]

  atest("a read pending when the stream is cancelled fails StreamAborted"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytes))
        data <- get(f, "k")
        pending = data.body.read()
        _ = data.body.cancel()
        err <- pending.failed
      yield
        err shouldBe a [StreamAborted]

  atest("a tree missing a segment's key fails the stream with IllegalStateException"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytes))
        root <- f.rootOf("k")
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: removes a tree entry")
          RootObjects.tree(client, root, None).delete(RootObjects.offsetKey(2L * Segment))
        data <- get(f, "k")
        failure <- readAll(data.body).failed
      yield
        failure shouldBe a [IllegalStateException]

  atest("a segment whose size disagrees with the layout fails the stream with IllegalStateException"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytes))
        root <- f.rootOf("k")
        pointer <- RootObjects.tree(client, root, Some(client.settledReader))
          .get(RootObjects.offsetKey(Segment.toLong)).map(v => DataObjectPointer(v.get.bytes))
        state <- client.read(pointer)
        _ <- client.transact: tx =>
          tx.overwrite(pointer, state.revision, DataBuffer(bytesOf(Segment - 1)))
          Future.unit
        data <- get(f, "k")
        failure <- readAll(data.body).failed
      yield
        failure shouldBe a [IllegalStateException]

  // Downloads of an object whose data is rewritten

  /** `size` cut into segments of `segment` bytes, the last one shorter if need be */
  private def uniformSizes(size: Int, segment: Int): Seq[Int] =
    Seq.fill(size / segment)(segment) ++ Option(size % segment).filter(_ > 0)

  private val RewrittenSize = 5 * Segment + 3
  private val UnevenSizes = Seq(3000, Segment, 1, 7000, 4096, Segment, 5000, RewrittenSize - 2 * Segment - 19097)

  /** What an object's data is laid out as before and after its rewrite */
  private val Rewrites = List(
    "non-uniform to uniform" -> (UnevenSizes, uniformSizes(RewrittenSize, Segment)),
    "uniform to uniform of smaller segments" ->
      (uniformSizes(RewrittenSize, Segment), uniformSizes(RewrittenSize, 5000)),
    "uniform to uniform of larger segments" ->
      (uniformSizes(RewrittenSize, 5000), uniformSizes(RewrittenSize, Segment)))

  /** Puts `bytes` at `key`, its tree laid out as `sizes` */
  private def putAs(f: Fixture, key: String, bytes: Array[Byte], sizes: Seq[Int]): Future[Unit] =
    f.store.put(putRequest(key, bytes)).flatMap(_ => f.layOutAs(key, sizes))

  /** The bytes of the next `n` buffers of `body` */
  private def readBuffers(body: ByteStream, n: Int): Future[Array[Byte]] =
    (0 until n).foldLeft(Future.successful(Array.emptyByteArray)): (read, _) =>
      for
        before <- read
        buffer <- body.read()
      yield
        val chunk = new Array[Byte](buffer.get.remaining())
        buffer.get.get(chunk)
        before ++ chunk

  /** Reads `range` of an object laid out as `before`, which is rewritten as `after` and its first tree freed once
    * `handedOut` buffers were read
    */
  private def readAcrossRewrite(f: Fixture, key: String, bytes: Array[Byte], before: Seq[Int], after: Seq[Int],
                                handedOut: Int, range: Option[ByteRange] = None): Future[Array[Byte]] =
    for
      _ <- putAs(f, key, bytes, before)
      data <- get(f, key, range)
      head <- readBuffers(data.body, handedOut)
      _ <- f.rewriteAs(key, after)
      _ <- f.freeFirst(key)
      rest <- readAll(data.body)
    yield
      head ++ rest

  atest("a download begun before a switch reads the old tree to its end"):
    audited: _ =>
      val bytes = bytesOf(RewrittenSize)
      def bufferSizes(body: ByteStream): Future[Vector[Int]] =
        body.read().flatMap:
          case None => Future.successful(Vector.empty)
          case Some(buffer) => bufferSizes(body).map(buffer.remaining() +: _)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytes))
        old <- get(f, "k")
        first <- old.body.read()
        _ <- f.rewriteAs("k", uniformSizes(RewrittenSize, 5000))
        rest <- bufferSizes(old.body)
        begunAfter <- get(f, "k")
        sizesAfter <- bufferSizes(begunAfter.body)
        bytesAfter <- get(f, "k").flatMap(d => readAll(d.body))
      yield
        first.get.remaining() +: rest shouldBe uniformSizes(RewrittenSize, Segment)
        sizesAfter shouldBe uniformSizes(RewrittenSize, 5000)
        bytesAfter shouldBe bytes

  for
    (what, (before, after)) <- Rewrites
    handedOut <- 0 to 2
  do
    atest(s"a download whose old tree is freed under it goes on in the new tree, every byte once: $what, after " +
      s"$handedOut buffers"):
      audited: _ =>
        val bytes = bytesOf(RewrittenSize)
        for
          f <- setup()
          read <- readAcrossRewrite(f, "k", bytes, before, after, handedOut)
        yield
          read shouldBe bytes

  atest("a range starting and ending inside segments goes on in the new tree with exactly its bytes"):
    audited: _ =>
      val bytes = bytesOf(RewrittenSize)
      val ranges = List(ByteRange(100, 4L * Segment + 77), ByteRange(3500, 3600), ByteRange(Segment + 5L, 30001))
      val cases =
        for
          (what, (before, after)) <- Rewrites
          range <- ranges
          handedOut <- 0 to (if range.length > Segment then 2 else 0)
        yield (what, before, after, range, handedOut)
      for
        f <- setup()
        _ <- cases.zipWithIndex.foldLeft(Future.unit): (done, c) =>
          val ((what, before, after, range, handedOut), i) = c
          for
            _ <- done
            read <- readAcrossRewrite(f, s"k$i", bytes, before, after, handedOut, Some(range))
          yield
            withClue(s"$what, $range, after $handedOut buffers: "):
              read shouldBe bytes.slice(range.first.toInt, range.last.toInt + 1)
      yield succeed

  atest("a segment lost from an object that was not rewritten fails the download"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(RewrittenSize)))
        data <- get(f, "k")
        _ <- f.loseSegment("k", 2L * Segment)
        _ <- readBuffers(data.body, 2)
        failure <- data.body.read().failed
        issued = f.store.issued.get
        again <- data.body.read().failed
      yield
        failure shouldBe a [InvalidObject]
        again should be theSameInstanceAs failure
        f.store.issued.get shouldBe issued

  atest("a segment lost from the tree a download went on in fails the download"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(RewrittenSize)))
        data <- get(f, "k")
        _ <- f.rewriteAs("k", uniformSizes(RewrittenSize, 5000))
        _ <- f.freeFirst("k")
        _ <- f.loseSegment("k", 10000, TreeSlot.Second)
        _ <- readBuffers(data.body, 2)
        failure <- data.body.read().failed
      yield
        failure shouldBe a [InvalidObject]

  /** A stream of the whole of `key`'s object from its first slot, asking `moved` */
  private def firstSlotStream(f: Fixture, key: String, size: Int)
                             (moved: () => Future[Option[SegmentStream.Layout]]): Future[SegmentStream] =
    f.rootOf(key).map: rootObject =>
      val layout = SegmentStream.Uniform(() => RootObjects.tree(client, rootObject, Some(client.settledReader)),
        Segment, size)
      SegmentStream(f.store, layout, 0, size - 1L, moved)

  atest("a download cancelled while it changes trees issues no further read"):
    audited: _ =>
      val asked = Promise[Unit]()
      val answer = Promise[Option[SegmentStream.Layout]]()
      val lookups = new AtomicInteger(0)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(RewrittenSize)))
        rootObject <- f.rootOf("k")
        _ <- f.rewriteAs("k", uniformSizes(RewrittenSize, 5000))
        _ <- f.freeFirst("k")
        body <- firstSlotStream(f, "k", RewrittenSize): () =>
          asked.trySuccess(())
          answer.future
        pending = body.read()
        _ <- asked.future
        // The read-ahead of the freed tree ends
        _ <- pause(300)
        issued = f.store.issued.get
        _ = body.cancel()
        _ = answer.success(Some(SegmentStream.Uniform(() =>
          lookups.incrementAndGet()
          RootObjects.tree(client, rootObject, Some(client.settledReader), TreeSlot.Second), 5000, RewrittenSize)))
        aborted <- pending.failed
        _ <- pause(300)
        later <- body.read().failed
      yield
        aborted shouldBe a [StreamAborted]
        later shouldBe a [StreamAborted]
        lookups.get shouldBe 0
        f.store.issued.get shouldBe issued

  atest("a download whose root object cannot be read after a failure fails with the original failure"):
    audited: _ =>
      val asked = new AtomicInteger(0)
      val unreadable = new Exception("test: the root object cannot be read")
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(RewrittenSize)))
        _ <- f.loseSegment("k", 0)
        body <- firstSlotStream(f, "k", RewrittenSize): () =>
          asked.incrementAndGet()
          throw unreadable
        failure <- body.read().failed
        again <- body.read().failed
      yield
        failure shouldBe a [InvalidObject]
        again should be theSameInstanceAs failure
        failure.getSuppressed.toList shouldBe List(unreadable)
        asked.get shouldBe 1

  // Retries and failure

  /** The key requirements of `txd`'s updates of KV objects */
  private def keyRequirements(txd: TransactionDescription): List[KeyValueUpdate.KeyRequirement] =
    txd.requirements.collect { case u: KeyValueUpdate => u.requirements }.flatten

  /** Whether `txd` inserts `key` under DoesNotExist */
  private def insertsAbsent(txd: TransactionDescription, key: Key): Boolean =
    keyRequirements(txd).exists:
      case KeyValueUpdate.DoesNotExist(k) => k == key
      case _ => false

  /** Whether `txd` writes `key` under its revision */
  private def requiresRevision(txd: TransactionDescription, key: Key): Boolean =
    keyRequirements(txd).exists:
      case KeyValueUpdate.KeyRevision(k, _) => k == key
      case _ => false

  /** A large PUT's start inserts its in-flight entry (into an in-flight tree that has a node: the first insert
    * creates one instead)
    */
  private def isStart(writeId: UUID)(txd: TransactionDescription): Boolean =
    insertsAbsent(txd, InFlightEntries.key(writeId))

  /** The first transaction after the start of `writeId` to write an object the start allocated (a node of the tree
    * of segments, data objects): the first staging step
    */
  private def isFirstStep(writeId: UUID): TransactionDescription => Boolean =
    val started = new AtomicReference[TransactionDescription]()
    txd =>
      if isStart(writeId)(txd) then
        started.set(txd)
        false
      else
        Option(started.get).exists: s =>
          txd.requirements.exists:
            case DataUpdate(pointer, _, _) => s.allocatingObjects.contains(pointer.id)
            case _ => false

  /** The commit deletes the Staging key under its revision */
  private def isCommit(txd: TransactionDescription): Boolean = requiresRevision(txd, RootObjects.StagingKey)

  /** The failure transaction tombstones the in-flight entry, and leaves the Staging key */
  private def isFailure(writeId: UUID)(txd: TransactionDescription): Boolean =
    requiresRevision(txd, InFlightEntries.key(writeId)) && !isCommit(txd)

  /** Reports the next transaction `matching` Unknown though it commits, once the others completed, and answers the
    * description of the one reported
    */
  private def nextReportedUnknown(matching: TransactionDescription => Boolean): Future[() => TransactionDescription] =
    val reported = new AtomicReference[TransactionDescription]()
    waitForTransactionsToComplete().map: _ =>
      net.reportCommitAsUnknown: txd =>
        val m = matching(txd)
        if m then
          reported.set(txd)
        m
      () => Option(reported.get).getOrElse(fail("no transaction was reported Unknown"))

  private def inFlightTombstone(entry: Option[InFlightEntry]): Option[Boolean] =
    entry.flatMap(_.value.tombstone).map(_.committed)

  atest("a start reported Unknown is recognised: one root object, one in-flight entry"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment + 5)
      val writeId = UUID.randomUUID()
      for
        f <- setup()
        // The in-flight tree's first node is created by its first insert
        _ <- f.store.put(putRequest("other", bytesOf(2 * Segment)))
        reported <- nextReportedUnknown(isStart(writeId))
        info <- f.store.put(putRequest("k", bytes), writeId)
        root <- f.rootOf("k")
        stored <- f.treeBytes("k")
        inFlight <- f.inFlight(writeId)
        inFlightCount <- f.gateway.inFlight().foldLeft(0)((n, contents) => n + contents.size)
        queue <- f.queued
      yield
        net.pendingUnknownCommits shouldBe 0
        info.etag shouldBe hex(md5(bytes))
        stored shouldBe bytes
        reported().allocatingObjects should contain (root.id)
        inFlightTombstone(inFlight) shouldBe Some(true)
        inFlightCount shouldBe 2
        queue.size shouldBe 2
        inFlightPurges(queue).size shouldBe 2

  atest("a staging step reported Unknown stages its segment once"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      val writeId = UUID.randomUUID()
      for
        f <- setup()
        _ <- f.store.put(putRequest("other", bytesOf(2 * Segment)))
        reported <- nextReportedUnknown(isFirstStep(writeId))
        info <- f.store.put(putRequest("k", bytes), writeId)
        segments <- f.segments("k")
        root <- f.rootOf("k")
        pointer <- RootObjects.tree(client, root, Some(client.settledReader))
          .get(RootObjects.offsetKey(Segment.toLong)).map(v => DataObjectPointer(v.get.bytes))
        inFlight <- f.inFlight(writeId)
      yield
        net.pendingUnknownCommits shouldBe 0
        info.etag shouldBe hex(md5(bytes))
        segments.map(_._1) shouldBe (0 until 4).map(_ * Segment.toLong)
        segments.flatMap(_._2).toArray shouldBe bytes
        reported().allocatingObjects should contain (pointer.id)
        inFlightTombstone(inFlight) shouldBe Some(true)

  atest("a commit reported Unknown answers success and queues once"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment, 2)
      val writeId = UUID.randomUUID()
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(Segment, 1)))
        single <- f.entry("k").map(IndexEntries.segment(_).get)
        queuedBefore <- f.queued
        _ <- nextReportedUnknown(isCommit)
        info <- f.store.put(putRequest("k", bytes), writeId)
        entry <- f.entry("k")
        stored <- f.treeBytes("k")
        inFlight <- f.inFlight(writeId)
        queue <- f.queued
      yield
        net.pendingUnknownCommits shouldBe 0
        info.etag shouldBe hex(md5(bytes))
        info shouldBe IndexEntries.info("k", entry)
        IndexEntries.writeId(entry) shouldBe writeId
        stored shouldBe bytes
        inFlightTombstone(inFlight) shouldBe Some(true)
        val added = queue.filterNot(queuedBefore.contains)
        added.size shouldBe 2
        inFlightPurges(added).size shouldBe 1
        freeData(added).map(_._2) shouldBe List(Seq(single))

  atest("a commit reported Unknown whose key was overwritten before the retry answers success"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment, 2)
      val others = bytesOf(100, 3)
      val writeId = UUID.randomUUID()
      val overwritten = new AtomicBoolean(false)
      for
        f <- setup()
        _ = f.store.beforeStagingCommitted = _ =>
          if overwritten.compareAndSet(false, true) then
            f.store.put(putRequest("k", others)).map(_ => ())
          else
            Future.unit
        _ <- nextReportedUnknown(isCommit)
        info <- f.store.put(putRequest("k", bytes), writeId)
        entry <- f.entry("k")
        inFlight <- f.inFlight(writeId)
        queue <- f.queued
      yield
        net.pendingUnknownCommits shouldBe 0
        overwritten.get shouldBe true
        info.etag shouldBe hex(md5(bytes))
        info.size shouldBe bytes.length
        entry.data.inline.map(_.toByteArray.toSeq) shouldBe Some(others.toSeq)
        inFlightTombstone(inFlight) shouldBe Some(true)
        // The large object's root object, queued once, by the overwrite
        freeObjects(queue).size shouldBe 1
        inFlightPurges(queue).size shouldBe 1

  atest("a commit whose outcome cannot be read answers ServiceUnavailable and runs no failure transaction"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment, 2)
      val writeId = UUID.randomUUID()
      val body = RecordingStream(bytes)
      for
        f <- setup()
        _ = f.store.beforeStagingCommitted = rootObject => Future.failed(new ReadTimeout(rootObject))
        _ <- nextReportedUnknown(isCommit)
        err <- f.store.put(putRequest("k", bytes, Some(body)), writeId).failed
        inFlight <- f.inFlight(writeId)
        queue <- f.queued
      yield
        net.pendingUnknownCommits shouldBe 0
        err shouldBe a [S3Error.ServiceUnavailable]
        // No failure transaction: the entry is the commit's own (the attempt did commit), not the failure's
        inFlightTombstone(inFlight) shouldBe Some(true)
        freeObjects(queue) shouldBe empty

  /** A body serving `bytes` one segment per read, failing with `err` once `segments` were served */
  private class FailingStream(bytes: Array[Byte], segments: Int, err: Throwable) extends ByteStream:
    private val inner = ByteStream(bytes.grouped(Segment).toSeq*)
    private val reads = new AtomicInteger(0)
    @volatile var cancelled = false
    def read(): Future[Option[ByteBuffer]] =
      if reads.incrementAndGet() <= segments then
        inner.read()
      else
        Future.failed(err)
    def cancel(): Unit =
      cancelled = true
      inner.cancel()

  /** What a failed large PUT left: its error, its in-flight entry and the cleanup entries it queued */
  private case class Failed(err: Throwable, inFlight: Option[InFlightEntry], added: List[(Long, CleanupEntry)],
                            before: Long, after: Long)

  private def failedPut(f: Fixture, request: PutObjectRequest, writeId: UUID): Future[Failed] =
    for
      queuedBefore <- f.queued
      before = System.currentTimeMillis()
      err <- f.store.put(request, writeId).failed
      after = System.currentTimeMillis()
      inFlight <- f.inFlight(writeId)
      queue <- f.queued
    yield
      Failed(err, inFlight, queue.filterNot(queuedBefore.contains), before, after)

  /** The failure transaction's work: a failure tombstone, FreeObject of the upload's root object due at once and the
    * tombstone's purge
    */
  private def cleanedUp(f: Fixture, failed: Failed, writeId: UUID): Future[Unit] =
    val freed = freeObjects(failed.added)
    freed.size shouldBe 1
    val (due, rootObject) = freed.head
    due should (be >= failed.before and be <= failed.after)
    val purges = inFlightPurges(failed.added)
    purges.size shouldBe 1
    byte2uuid(purges.head._2.writeId.toByteArray) shouldBe writeId
    purges.head._1 should be >= failed.before + IndexEntries.TombstonePurgeDelay.toMillis
    inFlightTombstone(failed.inFlight) shouldBe Some(false)
    client.settledReader.read(rootObject).map: kvos =>
      val staging = RootObjects.parseStaging(kvos.contents(RootObjects.StagingKey).value.bytes)
      byte2uuid(staging.writeId.toByteArray) shouldBe writeId

  atest("a body error after the start, a client cancel, a digest mismatch and a body one byte short each tombstone " +
    "the in-flight entry (committed = false), queue FreeObject due at once, keep the previous object and fail with " +
    "their error"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment, 2)
      val previous = bytesOf(100, 1)
      val broken = new java.io.IOException("connection reset")
      val cancelled = StreamAborted("client cancelled")
      def digestsOf(length: Long) = Future.successful(BodyDigests(length, md5(bytes), None))
      def request(key: String, body: ByteStream, digests: Future[BodyDigests] = digestsOf(bytes.length)) =
        PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, body, digests, Owner)
      val cases: List[(String, () => (ByteStream, Future[BodyDigests]), Throwable => Unit)] = List(
        // Segment 1's read fails while the start is in flight: the failure waits for the start's outcome
        ("body error during the start", () => (FailingStream(bytes, 1, broken), digestsOf(bytes.length)),
          _ shouldBe broken),
        ("body error during a step", () => (FailingStream(bytes, 2, broken), digestsOf(bytes.length)),
          _ shouldBe broken),
        ("client cancel", () => (FailingStream(bytes, 2, cancelled), digestsOf(bytes.length)), _ shouldBe cancelled),
        ("digest mismatch", () => (RecordingStream(bytes), Future.failed(S3Error.BadDigest())),
          _ shouldBe a [S3Error.BadDigest]),
        ("one byte short", () => (RecordingStream(bytes.dropRight(1)), digestsOf(bytes.length - 1)),
          _ shouldBe a [S3Error.IncompleteBody]),
        ("length mismatch", () => (RecordingStream(bytes), digestsOf(bytes.length - 1)),
          _ shouldBe a [S3Error.IncompleteBody]))
      for
        f <- setup()
        done <- cases.foldLeft(Future.successful(0)): (prev, c) =>
          prev.flatMap: n =>
            val (name, make, check) = c
            val key = s"k-$n"
            val writeId = UUID.randomUUID()
            val (body, digests) = make()
            for
              _ <- f.store.put(putRequest(key, previous))
              failed <- failedPut(f, request(key, body, digests), writeId)
              _ <- withClue(s"$name: ")(cleanedUp(f, failed, writeId))
              entry <- f.entry(key)
            yield
              withClue(s"$name: "):
                check(failed.err)
                body match
                  case b: FailingStream => b.cancelled shouldBe true
                  case b: RecordingStream => b.cancelled shouldBe true
                  case _ => fail("unexpected body")
                entry.data.inline.map(_.toByteArray.toSeq) shouldBe Some(previous.toSeq)
              n + 1
      yield
        done shouldBe cases.size

  /** A body serving two segments, then waiting for `gate`; `reading` completes once it waits */
  private class PausingStream(bytes: Array[Byte], reading: Promise[Unit], gate: Future[Unit]) extends ByteStream:
    private val inner = ByteStream(bytes.grouped(Segment).toSeq*)
    private val reads = new AtomicLong(0)
    def read(): Future[Option[ByteBuffer]] =
      if reads.incrementAndGet() <= 2 then
        inner.read()
      else
        reading.trySuccess(())
        gate.flatMap(_ => inner.read())
    def cancel(): Unit = inner.cancel()

  atest("a large PUT into a bucket deleted mid-body fails NoSuchBucket; into one marked deleting, OperationAborted; " +
    "both clean up"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      def paused(f: Fixture, writeId: UUID)(between: () => Future[Unit]): Future[Failed] =
        val reading = Promise[Unit]()
        val gate = Promise[Unit]()
        val failed = failedPut(f, putRequest("k", bytes, Some(PausingStream(bytes, reading, gate.future))), writeId)
        for
          _ <- reading.future
          _ <- between()
          _ = gate.success(())
          result <- failed
        yield
          result
      val deletedId = UUID.randomUUID()
      val markedId = UUID.randomUUID()
      for
        f <- setup()
        deleted <- paused(f, deletedId)(() => f.buckets.delete(Bucket, f.gateway, Authorize.Always))
        _ <- cleanedUp(f, deleted, deletedId)
        _ <- f.buckets.create(Bucket, Owner)
        marked <- paused(f, markedId): () =>
          for
            record <- f.record
            (_, revision) <- f.buckets.readState(record)
            _ <- client.transact: tx =>
              given Transaction = tx
              Buckets.prepareSetState(record, BucketDeletionTask.deleting(UUID.randomUUID()), revision)
              Future.unit
          yield ()
        _ <- cleanedUp(f, marked, markedId)
      yield
        deleted.err shouldBe S3Error.NoSuchBucket(Bucket)
        marked.err shouldBe a [S3Error.OperationAborted]

  // Conditional PUTs

  atest("a large PUT refused early cancels its body unread and stages nothing"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment, 2)
      val body = RecordingStream(bytes)
      val writeId = UUID.randomUUID()
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(100, 1)))
        failed <- failedPut(f, putRequest("k", bytes, Some(body), Some(WritePrecondition.IfNoneMatch)), writeId)
      yield
        failed.err shouldBe a [S3Error.PreconditionFailed]
        body.cancelled shouldBe true
        body.reads.get shouldBe 0
        failed.inFlight shouldBe None
        failed.added shouldBe empty
        f.store.committed.get shouldBe 0

  atest("a large PUT whose condition turns false at its commit cleans up"):
    audited: _ =>
      val others = bytesOf(100, 3)
      val writeId = UUID.randomUUID()
      val stored = new AtomicBoolean(false)
      for
        f <- setup()
        // Another request stores the key while the commit is prepared, before it reads the index
        _ = f.store.inIndexWrite = () =>
          if stored.compareAndSet(false, true) then
            f.store.put(putRequest("k", others)).map(_ => ())
          else
            Future.unit
        failed <- failedPut(f, putRequest("k", bytesOf(3 * Segment, 2),
          precondition = Some(WritePrecondition.IfNoneMatch)), writeId)
        _ <- cleanedUp(f, failed, writeId)
        entry <- f.entry("k")
      yield
        stored.get shouldBe true
        failed.err shouldBe a [S3Error.PreconditionFailed]
        entry.data.inline.map(_.toByteArray.toSeq) shouldBe Some(others.toSeq)

  atest("a large conditional PUT reported Unknown at its commit answers success, though overwritten since"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment, 2)
      val others = bytesOf(100, 3)
      val writeId = UUID.randomUUID()
      val overwritten = new AtomicBoolean(false)
      for
        f <- setup()
        _ = f.store.beforeStagingCommitted = _ =>
          if overwritten.compareAndSet(false, true) then
            f.store.put(putRequest("k", others)).map(_ => ())
          else
            Future.unit
        _ <- nextReportedUnknown(isCommit)
        info <- f.store.put(putRequest("k", bytes, precondition = Some(WritePrecondition.IfNoneMatch)), writeId)
        entry <- f.entry("k")
        inFlight <- f.inFlight(writeId)
        queue <- f.queued
      yield
        net.pendingUnknownCommits shouldBe 0
        overwritten.get shouldBe true
        info.etag shouldBe hex(md5(bytes))
        entry.data.inline.map(_.toByteArray.toSeq) shouldBe Some(others.toSeq)
        inFlightTombstone(inFlight) shouldBe Some(true)
        freeObjects(queue).size shouldBe 1

  atest("a large conditional PUT whose commit fails Unknown without committing, another PUT taking the key before " +
    "the retry, fails PreconditionFailed and cleans up"):
    audited: _ =>
      val others = bytesOf(100, 3)
      val writeId = UUID.randomUUID()
      // The index writes: the commit's first attempt, which fails before it is sent, the other PUT's, the retry's
      val (indexWrites, written) = failingCalls(Set(1))
      val recognitions = new AtomicInteger(0)
      for
        f <- setup()
        _ = f.store.inIndexWrite = indexWrites
        _ = f.store.beforeStagingCommitted = _ =>
          if recognitions.incrementAndGet() == 1 then
            f.store.put(putRequest("k", others)).map(_ => ())
          else
            Future.unit
        failed <- failedPut(f, putRequest("k", bytesOf(3 * Segment, 2),
          precondition = Some(WritePrecondition.IfNoneMatch)), writeId)
        _ <- cleanedUp(f, failed, writeId)
        entry <- f.entry("k")
      yield
        failed.err shouldBe a [S3Error.PreconditionFailed]
        recognitions.get shouldBe 1
        written.get should be >= 3
        failed.added.size shouldBe 2
        entry.data.inline.map(_.toByteArray.toSeq) shouldBe Some(others.toSeq)

  /** Large PUTs of "k" with distinct contents, racing under `precondition`: each passed its early check, and staged a
    * segment or more, before any commits. One succeeds and is what the key holds; the others fail PreconditionFailed,
    * and their root objects, not the winner's, are queued to be freed
    */
  private def raceLarge(f: Fixture, precondition: WritePrecondition): Future[Assertion] =
    val objects = Vector.tabulate(4)(i => bytesOf(4 * Segment, 10 + i))
    val gate = Promise[Unit]()
    val readings = objects.map(_ => Promise[Unit]())
    val puts = objects.zip(readings).map: (bytes, reading) =>
      f.store.put(putRequest("k", bytes, Some(PausingStream(bytes, reading, gate.future)), Some(precondition)))
        .transform(Success(_))
    for
      _ <- Future.sequence(readings.map(_.future))
      _ = gate.success(())
      outcomes <- Future.sequence(puts)
      stored <- f.treeBytes("k")
      surviving <- f.rootOf("k")
      queue <- f.queued
    yield
      val winners = outcomes.zip(objects).collect { case (Success(_), bytes) => bytes }
      winners.size shouldBe 1
      stored shouldBe winners.head
      forAll(outcomes.collect { case Failure(err) => err })(_ shouldBe a [S3Error.PreconditionFailed])
      val freed = freeObjects(queue).map(_._2)
      freed.toSet.size shouldBe 3
      freed.size shouldBe 3
      freed should not contain surviving

  atest("4 large If-None-Match: * PUTs of one key: one succeeds"):
    audited: _ =>
      setup().flatMap(raceLarge(_, WritePrecondition.IfNoneMatch))

  atest("4 large If-Match PUTs of distinct contents on one ETag: one succeeds, the others' root objects are freed"):
    audited: _ =>
      for
        f <- setup()
        old <- f.store.put(putRequest("k", bytesOf(100, 1)))
        raced <- raceLarge(f, WritePrecondition.IfMatch(old.etag))
      yield
        raced

  atest("a failure transaction reported Unknown is recognised by its tombstone"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment)
      val broken = new java.io.IOException("connection reset")
      val writeId = UUID.randomUUID()
      for
        f <- setup()
        _ <- nextReportedUnknown(isFailure(writeId))
        failed <- failedPut(f, PutObjectRequest(Authorize.Always, Bucket, "k", bytes.length,
          FailingStream(bytes, 2, broken),
          Future.successful(BodyDigests(bytes.length, md5(bytes), None)), Owner), writeId)
        _ <- cleanedUp(f, failed, writeId)
      yield
        net.pendingUnknownCommits shouldBe 0
        failed.err shouldBe broken

  /** Whether `txd` carries a tree split's finalization action, which adds a split's new node to the tier above */
  private def splits(txd: TransactionDescription): Boolean =
    txd.finalizationActions.exists(_.typeId == FinalizationActionId(SplitFinalizationAction.typeUUID))

  /** Runs heartbeats, which start failed finalizers again after their backoff, until no transaction is left */
  private def finishTransactions(): Future[Unit] =
    val until = System.nanoTime() + 60.seconds.toNanos
    def loop(): Future[Unit] =
      if !net.hasTransactions then
        Future.unit
      else if System.nanoTime() > until then
        Future.failed(new AssertionError(s"transactions did not complete:\n${net.transactionStatus()}"))
      else
        pause(10).flatMap: _ =>
          net.heartbeat()
          loop()
    loop()

  atest("a tree split several tiers deep reads whole while its splits are unfinalized and after they land"):
    audited: _ =>
      val segment = 4096 + 1
      val bytes = bytesOf(300 * segment, 7)
      def tier(f: Fixture): Future[Int] =
        f.rootObjectContents("deep").map(contents => Root(client, contents(RootObjects.TreeKey)).tier)
      for
        f <- setup(nodeSize = 256, segment = segment)
        _ <- waitForTransactionsToComplete()
        // Every split's finalization fails, and is started again only by a heartbeat: the tree's upper tiers wait
        _ = net.FinalizerFactory.failing = splits
        _ <- f.store.put(putRequest("deep", bytes))
        pendingTier <- tier(f)
        unfinalized <- get(f, "deep").flatMap(d => readAll(d.body))
        _ = net.FinalizerFactory.failing = _ => false
        _ <- finishTransactions()
        finalTier <- tier(f)
        settled <- get(f, "deep").flatMap(d => readAll(d.body))
        stored <- f.segments("deep")
      yield
        pendingTier should be < finalTier
        finalTier should be >= 2
        unfinalized.toSeq shouldBe bytes.toSeq
        settled.toSeq shouldBe bytes.toSeq
        stored.size shouldBe 300

  /** An Unknown outcome for a transaction never sent */
  private def unknown(): TransactionOutcomeUnknown =
    TransactionOutcomeUnknown(TransactionDescription(TransactionId(UUID.randomUUID()), HLCTimestamp.now, radicle, 0,
      Nil, Nil, primaryObjectIDA = Replication(3, 2), poolIDAMap = Map.empty))

  /** Fails with an Unknown outcome the calls of `seam` whose (1-based) numbers are in `failing` */
  private def failingCalls(failing: Set[Int]): (() => Future[Unit], AtomicInteger) =
    val calls = new AtomicInteger(0)
    val seam = () =>
      if failing.contains(calls.incrementAndGet()) then
        Future.failed(unknown())
      else
        Future.unit
    (seam, calls)

  atest("a start, a step and a commit that fail Unknown before they are sent are found not committed and run again"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment, 4)
      val writeId = UUID.randomUUID()
      // Segment allocations: the start's (1, 2 its rerun), the step's (3, 4 its rerun), the commit's (5, 6)
      val (allocations, allocated) = failingCalls(Set(1, 3))
      // The commit's index write: its first attempt fails
      val (indexWrites, written) = failingCalls(Set(1))
      val recognitions = new AtomicInteger(0)
      for
        f <- setup()
        queuedBefore <- f.queued
        _ = f.store.inDataAllocator = allocations
        _ = f.store.inIndexWrite = indexWrites
        _ = f.store.beforeStagingCommitted = _ =>
          recognitions.incrementAndGet()
          Future.unit
        info <- f.store.put(putRequest("k", bytes), writeId)
        entry <- f.entry("k")
        stored <- f.segments("k")
        rootContents <- f.rootObjectContents("k")
        inFlight <- f.inFlight(writeId)
        inFlightCount <- f.gateway.inFlight().foldLeft(0)((n, contents) => n + contents.size)
        queue <- f.queued
      yield
        allocated.get shouldBe 6
        written.get shouldBe 2
        // The commit's rerun came after a recognition that found the Staging key still at its revision
        recognitions.get shouldBe 1
        info.etag shouldBe hex(md5(bytes))
        IndexEntries.writeId(entry) shouldBe writeId
        stored.map(_._1) shouldBe (0 until 3).map(_ * Segment.toLong)
        stored.flatMap(_._2).toArray shouldBe bytes
        rootContents.keySet shouldBe CommittedKeys
        inFlightTombstone(inFlight) shouldBe Some(true)
        inFlightCount shouldBe 1
        val added = queue.filterNot(queuedBefore.contains)
        added.size shouldBe 1
        inFlightPurges(added).size shouldBe 1

  atest("a tree of segments read as not of one size serves the same bytes, whole and by range; a key removed from " +
    "it fails the stream with IllegalStateException"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment + 7)
      val range = ByteRange(Segment - 3L, 3L * Segment + 2)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytes))
        root <- f.markNonUniform("k")
        whole <- get(f, "k").flatMap(d => readAll(d.body))
        ranged <- get(f, "k", Some(range)).flatMap(d => readAll(d.body))
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: removes a tree entry")
          RootObjects.tree(client, root, None).delete(RootObjects.offsetKey(2L * Segment))
        failure <- get(f, "k").flatMap(d => readAll(d.body)).failed
      yield
        whole shouldBe bytes
        ranged shouldBe bytes.slice(range.first.toInt, range.last.toInt + 1)
        failure shouldBe a [IllegalStateException]

  atest("a tree of segments of many nodes read as not of one size serves the same bytes, whole and by range"):
    audited: _ =>
      val segment = 4096 + 1
      val bytes = bytesOf(40 * segment + 9, 8)
      val range = ByteRange(5L * segment + 17, 33L * segment + 3)
      for
        f <- setup(nodeSize = 256, segment = segment)
        _ <- f.store.put(putRequest("k", bytes))
        _ <- finishTransactions()
        root <- f.markNonUniform("k")
        nodes <- RootObjects.tree(client, root, Some(client.settledReader)).foldLeft(0)((n, _) => n + 1)
        whole <- get(f, "k").flatMap(d => readAll(d.body))
        ranged <- get(f, "k", Some(range)).flatMap(d => readAll(d.body))
      yield
        nodes should be > 5
        whole.toSeq shouldBe bytes.toSeq
        ranged.toSeq shouldBe bytes.slice(range.first.toInt, range.last.toInt + 1).toSeq

  atest("ranged GETs over a Reed-Solomon pool read the segment whole and cut it: single-segment and large"):
    audited: _ =>
      val single = bytesOf(Segment, 5)
      val large = bytesOf(3 * Segment + 11, 6)
      val ranges = List(ByteRange(10, 20), ByteRange(Segment - 5L, Segment - 1L))
      val largeRanges =
        List(ByteRange(Segment - 100L, 2L * Segment + 50), ByteRange(3L * Segment + 1, 3L * Segment + 10))
      def ranged(f: Fixture, key: String, range: ByteRange): Future[Array[Byte]] =
        get(f, key, Some(range)).flatMap(d => readAll(d.body))
      for
        f <- setup()
        _ <- f.store.put(putRequest("single", single))
        _ <- f.store.put(putRequest("large", large))
        singleRead <- Future.sequence(ranges.map(r => ranged(f, "single", r).map(r -> _)))
        largeRead <- Future.sequence(largeRanges.map(r => ranged(f, "large", r).map(r -> _)))
        segment <- f.entry("single").map(e => IndexEntries.segment(e).get)
        refused <- client.readRange(segment, 0, Some(1)).failed
      yield
        // The pool's IDA reads no ranges: every ranged read above took the fallback
        refused shouldBe a [RangeReadNotSupported]
        singleRead.foreach: (r, read) =>
          read shouldBe single.slice(r.first.toInt, r.last.toInt + 1)
        largeRead.foreach: (r, read) =>
          read shouldBe large.slice(r.first.toInt, r.last.toInt + 1)
        succeed
