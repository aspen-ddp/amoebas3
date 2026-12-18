package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, InFlightEntry, IndexValue, TreeData}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, InFlightEntries}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.{InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import java.util.concurrent.{Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{Future, Promise}
import scala.util.Random

class LargeObjectSuite extends AmoebaS3Suite:

  private val Bucket = "bucket-a"
  private val Owner = "AKEY"
  private val Segment = 8192

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  /** An ObjectStore of small segments and tree nodes, recording each segment's commit */
  private class SmallSegments(gateway: Gateway, buckets: BucketRegistry, nodeSize: Int = 16 * 1024)
      extends ObjectStore(gateway, buckets):
    val committed = new AtomicLong(0)
    override def segmentSize(record: BucketRecord): Future[Int] = Future.successful(Segment)
    override private[objects] def segmentTreeNodeSize: Int = nodeSize
    override private[objects] def staged(offset: Long): Unit =
      committed.accumulateAndGet(offset + Segment, math.max)

    // The segment reads issued, those handed to a consumer (counted by the test), and the most issued ahead of them
    @volatile var deadline: Option[FiniteDuration] = None
    override private[objects] def readDeadline: FiniteDuration = deadline.getOrElse(super.readDeadline)
    val issued = new AtomicInteger(0)
    val consumed = new AtomicInteger(0)
    val mostAhead = new AtomicInteger(0)
    override private[objects] def readSegment(pointer: DataObjectPointer, offset: Int, length: Int,
                                              segmentBytes: Int): Future[ByteBuffer] =
      val ahead = issued.incrementAndGet() - consumed.get
      mostAhead.accumulateAndGet(ahead, math.max)
      super.readSegment(pointer, offset, length, segmentBytes)

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry, store: SmallSegments):
    def record: Future[BucketRecord] = buckets.get(Bucket).map(_.get)

    def entry(key: String): Future[IndexValue.ObjectEntry] =
      record.flatMap: r =>
        buckets.indexTree(Bucket, r).get(IndexEntries.indexKey(key)).map:
          _.map(vs => IndexEntries.parse(vs.value.bytes).value) match
            case Some(IndexValue.Value.Entry(e)) => e
            case other => fail(s"no object entry at $key: $other")

    def treeOf(key: String): Future[TreeData] =
      entry(key).map(e => IndexEntries.tree(e).getOrElse(fail(s"$key is not a tree: ${e.data}")))

    /** The segments of `key`'s tree in key order: (offset, bytes), from settled reads */
    def segments(key: String): Future[Vector[(Long, Array[Byte])]] =
      treeOf(key).flatMap: t =>
        val rootObject = KeyValueObjectPointer(t.rootObject.toByteArray)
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
      treeOf(key).flatMap: t =>
        client.settledReader.read(KeyValueObjectPointer(t.rootObject.toByteArray)).map:
          _.contents.map((k, vs) => k -> vs.value.bytes)

    def inFlight(writeId: UUID): Future[Option[InFlightEntry]] =
      gateway.inFlight().get(InFlightEntries.key(writeId)).map(_.map(vs => InFlightEntries.parse(vs.value.bytes)))

    def queued: Future[List[(Long, CleanupEntry)]] =
      gateway.cleanupQueue().foldLeft(List.empty[(Long, CleanupEntry)]): (acc, contents) =>
        acc ++ contents.map((k, vs) => (ByteBuffer.wrap(k.bytes).getLong, CleanupEntry.parseFrom(vs.value.bytes)))

  private def setup(nodeSize: Int = 16 * 1024): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      Fixture(started, buckets, new SmallSegments(started, buckets, nodeSize))

  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)

  private def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xFF}%02x").mkString

  private def bytesOf(n: Int, seed: Int = 1): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  /** A body that records whether it was cancelled */
  private class RecordingStream(bytes: Array[Byte]) extends ByteStream:
    private val inner = ByteStream(bytes)
    @volatile var cancelled = false
    def read(): Future[Option[ByteBuffer]] = inner.read()
    def cancel(): Unit =
      cancelled = true
      inner.cancel()

  private def putRequest(key: String, bytes: Array[Byte], body: Option[ByteStream] = None): PutObjectRequest =
    PutObjectRequest(Bucket, key, bytes.length, body.getOrElse(ByteStream(bytes)),
      Future.successful(BodyDigests(bytes.length, md5(bytes), None)), Owner)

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

  private def rootObjectOf(t: TreeData): KeyValueObjectPointer = KeyValueObjectPointer(t.rootObject.toByteArray)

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
              tree <- f.treeOf(key)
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
                tree.segmentSize shouldBe Segment
                tree.uniform shouldBe true
                rootContents.keySet shouldBe Set(RootObjects.TreeKey)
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
        first <- f.treeOf("k")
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
        second <- f.treeOf("k")
        before3 = System.currentTimeMillis()
        _ <- f.store.put(putRequest("k", bytesOf(2 * Segment + 1, 6)))
        after3 = System.currentTimeMillis()
        afterLargeOverLarge <- f.queued
        stored <- f.treeBytes("k")
      yield
        freeObjects(afterLargeOverInline) shouldBe empty
        afterLargeOverInline.size shouldBe 1
        freeObjects(afterInlineOverLarge).map(_._2) shouldBe List(rootObjectOf(first))
        freeObjects(afterInlineOverLarge).head._1 should (be >= before1 + g and be <= after1 + g)
        val freedData = freeData(afterLargeOverSingle)
        freedData.map(_._2) shouldBe List(Seq(single))
        freedData.head._1 should (be >= before2 + g and be <= after2 + g)
        val freed = freeObjects(afterLargeOverLarge)
        freed.map(_._2).toSet shouldBe Set(rootObjectOf(first), rootObjectOf(second))
        freed.find(_._2 == rootObjectOf(second)).get._1 should (be >= before3 + g and be <= after3 + g)
        inFlightPurges(afterLargeOverLarge).size shouldBe 3
        stored shouldBe bytesOf(2 * Segment + 1, 6)

  atest("DELETE of a large object queues FreeObject and the tombstone's purge"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(2 * Segment + 1)))
        tree <- f.treeOf("k")
        queuedBefore <- f.queued
        before = System.currentTimeMillis()
        _ <- f.store.delete(DeleteObjectRequest(Bucket, "k"))
        after = System.currentTimeMillis()
        queue <- f.queued
      yield
        val added = queue.filterNot(queuedBefore.contains)
        added.size shouldBe 2
        freeObjects(added).map(_._2) shouldBe List(rootObjectOf(tree))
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
        surviving <- f.treeOf("k")
        queue <- f.queued
      yield
        a.etag shouldBe hex(md5(one))
        b.etag shouldBe hex(md5(two))
        Seq(one.toSeq, two.toSeq) should contain (stored.toSeq)
        val freed = freeObjects(queue)
        freed.size shouldBe 1
        freed.head._2 should not be rootObjectOf(surviving)

  atest("stagingCommitted is true once the commit removed the Staging key"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(2 * Segment)))
        tree <- f.treeOf("k")
        gone <- f.store.stagingCommitted(rootObjectOf(tree), new ObjectRevision(UUID.randomUUID()))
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
        _ <- f.buckets.delete(Bucket, f.gateway)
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
    f.store.get(GetObjectRequest(Bucket, key, _ => Right(range), partNumber = partNumber))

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
        pointers <- f.treeOf("k").flatMap: t =>
          RootObjects.tree(client, rootObjectOf(t), Some(client.settledReader)).get(RootObjects.offsetKey(2L * Segment))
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
        t <- f.treeOf("k")
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: removes a tree entry")
          RootObjects.tree(client, rootObjectOf(t), None).delete(RootObjects.offsetKey(2L * Segment))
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
        t <- f.treeOf("k")
        pointer <- RootObjects.tree(client, rootObjectOf(t), Some(client.settledReader))
          .get(RootObjects.offsetKey(Segment.toLong)).map(v => DataObjectPointer(v.get.bytes))
        state <- client.read(pointer)
        _ <- client.transact: tx =>
          tx.overwrite(pointer, state.revision, DataBuffer(bytesOf(Segment - 1)))
          Future.unit
        data <- get(f, "k")
        failure <- readAll(data.body).failed
      yield
        failure shouldBe a [IllegalStateException]
