package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, InFlightEntry}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, InFlightEntries, Liveness, StampFixtures,
  StampRole}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, SmallTreeStore}
import io.github.aspen_ddp.amoebas3.uploads.{HeldCommitUploads, Uploads}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, CompleteUploadRequest, CompletedPart, CreateUploadRequest,
  GetObjectRequest, HeadObjectRequest, PutObjectRequest, UploadPartRequest}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import java.io.IOException
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, DurationLong, FiniteDuration}
import scala.util.Random

class InFlightSweepSuite extends AmoebaS3Suite with CleanupFixtures:

  private val Bucket = "bucket-a"
  /** Above the inline limit, so an object of several is a tree of segments */
  private val Segment = 4096 + 1
  /** A few entries to a node of a tree of segments */
  private val NodeSize = 256
  private val PurgeDelay = IndexEntries.TombstonePurgeDelay.toMillis

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  /** A SmallTreeStore whose commits' index writes and failure transactions wait for seams */
  private class SeamedStore(gateway: Gateway, buckets: BucketRegistry)
      extends SmallTreeStore(gateway, buckets, Segment, NodeSize):
    @volatile var inIndexWrite: () => Future[Unit] = () => Future.unit
    @volatile var inFailure: () => Future[Unit] = () => Future.unit
    override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                              (using Transaction): Future[Option[ValueState]] =
      inIndexWrite().flatMap(_ => super.indexWrite(name, record, insert))
    override private[amoebas3] def failurePrepared(): Future[Unit] = inFailure().flatMap(_ => super.failurePrepared())

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry):
    val store = new SeamedStore(gateway, buckets)

    /** The drainer's clock */
    @volatile var now: Long = System.currentTimeMillis()

    def drainer(): CleanupDrainer = CleanupDrainer.create(gateway, buckets, () => now)

    def inFlightAt(key: Key): Future[Option[InFlightEntry]] =
      gateway.inFlight().get(key).map(_.map(vs => InFlightEntries.parse(vs.value.bytes)))

    /** The in-flight tree's entries */
    def inFlight: Future[List[(Key, InFlightEntry)]] =
      gateway.inFlight().foldLeft(List.empty[(Key, InFlightEntry)]): (acc, contents) =>
        acc ++ contents.map((k, vs) => k -> InFlightEntries.parse(vs.value.bytes))

    /** The one live in-flight entry: its key and root object */
    def live: Future[(Key, KeyValueObjectPointer)] =
      inFlight.map: entries =>
        val live = entries.collect:
          case (k, e) if e.value.isObject => k -> KeyValueObjectPointer(e.value.`object`.get.rootObject.toByteArray)
          case (k, e) if e.value.isAssembly =>
            k -> KeyValueObjectPointer(e.value.assembly.get.rootObject.toByteArray)
        live.size shouldBe 1
        live.head

  private def setup(stampInterval: FiniteDuration = 5.seconds): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID(), stampInterval = stampInterval))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      Fixture(started, buckets)

  /** The gateway stopped as a crash would, and started again */
  private def restart(f: Fixture): Future[Fixture] =
    f.gateway.stop()
    Gateway.start(client, f.gateway.config).map: started =>
      gateway = Some(started)
      Fixture(started, f.buckets)

  private def bytesOf(n: Int, seed: Int = 1): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)

  private def digests(bytes: Array[Byte]): Future[BodyDigests] =
    Future.successful(BodyDigests(bytes.length, md5(bytes), None))

  private def putRequest(key: String, bytes: Array[Byte], body: ByteStream): PutObjectRequest =
    PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, body, digests(bytes), Owner)

  /** A body serving two segments, then waiting for `gate`; `reading` completes once it waits */
  private class PausingStream(bytes: Array[Byte]) extends ByteStream:
    val reading = Promise[Unit]()
    val gate = Promise[Unit]()
    private val inner = ByteStream(bytes.grouped(Segment).toSeq*)
    private val reads = new AtomicLong(0)
    def read(): Future[Option[ByteBuffer]] =
      if reads.incrementAndGet() <= 2 then
        inner.read()
      else
        reading.trySuccess(())
        gate.future.flatMap(_ => inner.read())
    def cancel(): Unit = inner.cancel()

  /** A body serving `segments` segments, then failing with `err` */
  private class FailingStream(bytes: Array[Byte], segments: Int, err: Throwable) extends ByteStream:
    private val inner = ByteStream(bytes.grouped(Segment).toSeq*)
    private val reads = new AtomicInteger(0)
    def read(): Future[Option[ByteBuffer]] =
      if reads.incrementAndGet() <= segments then inner.read()
      else Future.failed(err)
    def cancel(): Unit = inner.cancel()

  private val TestOver = new IOException("the test is over")

  private def readAll(f: Fixture, key: String): Future[Array[Byte]] =
    f.store.get(GetObjectRequest(Authorize.Always, Bucket, key)).flatMap(d => ByteStream.readAll(d.body, 16 << 20))

  /** Waits (real time, up to `limit`) until `cond` holds */
  private def eventually(what: String, limit: FiniteDuration)(cond: => Future[Boolean]): Future[Unit] =
    val until = System.nanoTime() + limit.toNanos
    def loop(): Future[Unit] =
      cond.flatMap: holds =>
        if holds then Future.unit
        else if System.nanoTime() > until then Future.failed(new AssertionError(s"Never happened: $what"))
        else client.after(20.millis).flatMap(_ => loop())
    loop()

  private def freeObjects(queue: List[(Long, CleanupEntry)]): List[(Long, KeyValueObjectPointer)] =
    queue.collect { case (due, CleanupEntry(CleanupEntry.Entry.FreeObject(o), _)) =>
      due -> KeyValueObjectPointer(o.rootObject.toByteArray) }

  private def freeTrees(queue: List[(Long, CleanupEntry)]): List[(Long, KeyValueObjectPointer)] =
    queue.collect { case (due, CleanupEntry(CleanupEntry.Entry.FreeTree(t), _)) =>
      due -> KeyValueObjectPointer(t.rootObject.toByteArray) }

  private def purges(queue: List[(Long, CleanupEntry)]): List[(Long, CleanupEntry.PurgeInFlight)] =
    queue.collect { case (due, CleanupEntry(CleanupEntry.Entry.PurgeInFlight(p), _)) => due -> p }

  private def failureTombstone(entry: Option[InFlightEntry]): Boolean =
    entry.flatMap(_.value.tombstone).exists(!_.committed)

  /** What a sweep that retired the entry at `key` (whose staging is `tree` in `rootObject`), after `before`, left:
    * a failure tombstone, `FreeTree` (an assembly) or `FreeObject` of the root object due at once, and its purge due
    * `TombstonePurgeDelay` later. Then a drain frees the root object and the tree's nodes, and its segments unless
    * an assembly's, and the tombstone is purged once its purge is due
    */
  private def retiredAndDrained(f: Fixture, key: Key, rootObject: KeyValueObjectPointer, tree: Walked, before: Long,
                                assembly: Boolean): Future[Unit] =
    for
      entry <- f.inFlightAt(key)
      queue <- queued(f.gateway)
      after = System.currentTimeMillis()
      _ = f.now = after
      drainer = f.drainer()
      removed <- drainer.drainOnce()
      root <- provenDeleted(client, rootObject)
      nodes <- Future.traverse(tree.nodes)(provenDeleted(client, _))
      segments <- Future.traverse(tree.segments)(provenDeleted(client, _))
      kept <- f.inFlightAt(key)
      _ = f.now += PurgeDelay
      _ <- drainer.drainOnce()
      purged <- f.inFlightAt(key)
    yield
      failureTombstone(entry) shouldBe true
      val freed = if assembly then freeTrees(queue) else freeObjects(queue)
      freed.map(_._2) shouldBe List(rootObject)
      freed.head._1 should (be >= before and be <= after)
      val purge = purges(queue).filter(p => InFlightEntries.key(byte2uuid(p._2.writeId.toByteArray)) == key)
      purge.size shouldBe 1
      purge.head._1 should be >= before + PurgeDelay
      removed shouldBe 1
      root shouldBe true
      tree.nodes should not be empty
      nodes should contain only true
      tree.segments should not be empty
      segments should contain only !assembly
      failureTombstone(kept) shouldBe true
      purged shouldBe None

  atest("a gateway stopped during a large PUT: the restart's sweep frees its staging"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      val body = PausingStream(bytes)
      for
        f <- setup()
        put = f.store.put(putRequest("k", bytes, body))
        _ <- body.reading.future
        _ <- waitForTransactionsToComplete()
        (key, rootObject) <- f.live
        tree <- segmentTree(client, rootObject)
        restarted <- restart(f)
        before = System.currentTimeMillis()
        retired <- InFlightSweep(restarted.gateway).sweepOnce()
        _ <- retiredAndDrained(restarted, key, rootObject, tree, before, assembly = false)
        _ = body.gate.failure(TestOver)
        err <- put.failed
      yield
        retired shouldBe 1
        tree.segments.size shouldBe 2
        err shouldBe TestOver

  atest("a gateway stopped during a staged part: the restart's sweep frees its staging"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      val body = PausingStream(bytes)
      for
        f <- setup()
        uploads = new Uploads(f.gateway, f.buckets, f.store)
        created <- uploads.create(CreateUploadRequest(Authorize.Always, Bucket, "k", Owner))
        part = uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, "k", created.uploadId, 1, bytes.length,
          body, digests(bytes)))
        _ <- body.reading.future
        _ <- waitForTransactionsToComplete()
        (key, rootObject) <- f.live
        tree <- segmentTree(client, rootObject)
        restarted <- restart(f)
        before = System.currentTimeMillis()
        retired <- InFlightSweep(restarted.gateway).sweepOnce()
        _ <- retiredAndDrained(restarted, key, rootObject, tree, before, assembly = false)
        _ = body.gate.failure(TestOver)
        err <- part.failed
      yield
        retired shouldBe 1
        err shouldBe TestOver

  atest("a gateway stopped during an assembly: the restart's sweep frees its tree, not the parts' segments"):
    audited: _ =>
      val bytes = bytesOf(30 * Segment)
      val atCommit = Promise[Unit]()
      val gate = Promise[Unit]()
      for
        f <- setup()
        uploads = new HeldCommitUploads(f.gateway, f.buckets, f.store, () =>
          atCommit.trySuccess(())
          gate.future)
        created <- uploads.create(CreateUploadRequest(Authorize.Always, Bucket, "k", Owner))
        part <- uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, "k", created.uploadId, 1, bytes.length,
          ByteStream(bytes), digests(bytes)))
        complete = uploads.complete(CompleteUploadRequest(Authorize.Always, Bucket, "k", created.uploadId,
          Vector(CompletedPart(1, part.etag))))
        _ <- atCommit.future
        _ <- waitForTransactionsToComplete()
        (key, rootObject) <- f.live
        tree <- segmentTree(client, rootObject)
        restarted <- restart(f)
        before = System.currentTimeMillis()
        retired <- InFlightSweep(restarted.gateway).sweepOnce()
        _ <- retiredAndDrained(restarted, key, rootObject, tree, before, assembly = true)
        _ = gate.failure(TestOver)
        err <- complete.failed
      yield
        retired shouldBe 1
        tree.segments.size shouldBe 30
        err shouldBe TestOver

  atest("a running staged write is not swept"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      val body = PausingStream(bytes)
      for
        f <- setup()
        put = f.store.put(putRequest("k", bytes, body))
        _ <- body.reading.future
        (key, _) <- f.live
        retired <- InFlightSweep(f.gateway).sweepOnce()
        held <- f.inFlightAt(key)
        _ = body.gate.success(())
        _ <- put
        stored <- readAll(f, "k")
        done <- f.inFlightAt(key)
      yield
        retired shouldBe 0
        held.exists(_.value.isObject) shouldBe true
        stored shouldBe bytes
        done.flatMap(_.value.tombstone).map(_.committed) shouldBe Some(true)
        f.gateway.liveWrites shouldBe empty

  atest("a running staged write retired before its commit fails Retired and its object is not reachable"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      val body = PausingStream(bytes)
      for
        f <- setup()
        put = f.store.put(putRequest("k", bytes, body))
        _ <- body.reading.future
        (key, rootObject) <- f.live
        // Another process's sweep: the write is not among its live writes
        retired <- new InFlightSweep(f.gateway, () => Set.empty).sweepOnce()
        _ = body.gate.success(())
        err <- put.failed
        missing <- f.store.head(HeadObjectRequest(Authorize.Always, Bucket, "k")).failed
        entry <- f.inFlightAt(key)
        _ = f.now = System.currentTimeMillis()
        _ <- f.drainer().drainOnce()
        root <- provenDeleted(client, rootObject)
      yield
        retired shouldBe 1
        err shouldBe S3Error.ServiceUnavailable()
        missing shouldBe a[S3Error.NoSuchKey]
        failureTombstone(entry) shouldBe true
        root shouldBe true

  atest("an entry whose failure transaction could not commit is swept while the gateway runs"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      val broken = new IOException("connection reset")
      for
        f <- setup()
        _ = f.store.inFailure = () => Future.failed(new IOException("the failure transaction fails"))
        err <- f.store.put(putRequest("k", bytes, FailingStream(bytes, 2, broken))).failed
        _ <- waitForTransactionsToComplete()
        (key, rootObject) <- f.live
        tree <- segmentTree(client, rootObject)
        liveAfter = f.gateway.liveWrites.toSet
        before = System.currentTimeMillis()
        retired <- InFlightSweep(f.gateway).sweepOnce()
        _ <- retiredAndDrained(f, key, rootObject, tree, before, assembly = false)
        again <- InFlightSweep(f.gateway).sweepOnce()
      yield
        err shouldBe broken
        liveAfter shouldBe empty
        retired shouldBe 1
        again shouldBe 0

  /** An entry left live by a PUT of `name` whose failure transaction could not commit: its key */
  private def abandoned(f: Fixture, name: String): Future[Key] =
    val bytes = bytesOf(4 * Segment)
    def liveKeys = f.inFlight.map(_.collect { case (k, e) if e.value.isObject => k }.toSet)
    f.store.inFailure = () => Future.failed(new IOException("the failure transaction fails"))
    for
      before <- liveKeys
      _ <- f.store.put(putRequest(name, bytes, FailingStream(bytes, 2, new IOException("connection reset")))).failed
      _ <- waitForTransactionsToComplete()
      after <- liveKeys
    yield
      val added = after -- before
      added.size shouldBe 1
      added.head

  atest("a sweep of the stamp's holder retires under its stamp"):
    audited: _ =>
      for
        f <- setup()
        _ <- Liveness(f.gateway, StampRole.Own(force = false), _ => ()).start(() => ())
        key <- abandoned(f, "k")
        retired <- InFlightSweep(f.gateway).sweepOnce()
        entry <- f.inFlightAt(key)
        // Its Liveness stops with the gateway: nothing stamps after the test
        _ = f.gateway.stop()
      yield
        f.gateway.stampGuard should not be None
        retired shouldBe 1
        failureTombstone(entry) shouldBe true

  atest("a sweep of a taken-over process retires nothing"):
    for
      f <- setup()
      _ <- Liveness(f.gateway, StampRole.Own(force = false), _ => ()).start(() => ())
      first <- abandoned(f, "k1")
      second <- abandoned(f, "k2")
      _ <- StampFixtures.foreignStamp(f.gateway, 5.seconds)
      retired <- InFlightSweep(f.gateway).sweepOnce()
      entries <- Future.traverse(List(first, second))(f.inFlightAt)
      // Its Liveness stops with the gateway: nothing stamps after the test
      _ = f.gateway.stop()
    yield
      f.gateway.stampGuard should not be None
      retired shouldBe 0
      entries.map(_.exists(_.value.isObject)) shouldBe List(true, true)

  atest("a long sweep does not make the stamp's holder exit"):
    val Sample = 500
    val Interval = 500L
    val exits = new AtomicInteger(0)
    // Sweeps until all entries are retired: a retirement whose guard a stamp moved first is left for the next sweep
    def sweepAll(sweep: InFlightSweep, entries: Int, retired: Int, passes: Int): Future[Int] =
      if retired >= entries || passes == 0 then Future.successful(retired)
      else sweep.sweepOnce().flatMap(n => sweepAll(sweep, entries, retired + n, passes - 1))
    // Abandoned entries as a crash leaves them; their root objects are only queued, never freed here
    // One batch after another: batches inserting into one node at once would collide
    def abandon(f: Fixture, entries: Int): Future[Unit] =
      (0 until entries).grouped(25).foldLeft(Future.unit): (prior, batch) =>
        prior.flatMap: _ =>
          client.transact: tx =>
            given Transaction = tx
            tx.replaySafe("the test's entries are new keys")
            val inserts = batch.toList.map: _ =>
              TKVLInsert(InFlightEntries.key(UUID.randomUUID()),
                Value(InFlightEntries.objectUpload(f.gateway.stateObject).toByteArray), requireDoesNotExist = true)
            f.gateway.inFlight(settled = false).prepareUpdates(inserts, Nil)
    def timed(sweep: InFlightSweep): Future[(Int, Long)] =
      val t0 = System.nanoTime()
      sweep.sweepOnce().map(n => (n, (System.nanoTime() - t0) / 1000000))
    for
      f <- setup(stampInterval = Interval.millis)
      sweep = InFlightSweep(f.gateway)
      // So many entries that their sweep would take 16 intervals at the speed of this one, however fast the machine is.
      // It takes about half of that, as the code is warm by then
      _ <- abandon(f, Sample)
      (_, sampleMillis) <- timed(sweep)
      entries = (Sample * 16 * Interval / math.max(sampleMillis, 1L)).toInt.min(40000)
      _ <- abandon(f, entries)
      _ <- Liveness(f.gateway, StampRole.Own(force = false), _ => exits.incrementAndGet()).start(() => ())
      (first, sweptMillis) <- timed(sweep)
      retired <- sweepAll(sweep, entries, first, 10)
      // Its Liveness stops with the gateway: nothing stamps after the test
      _ = f.gateway.stop()
    yield
      exits.get shouldBe 0
      // The first sweep spans many intervals, so its retirements' guards meet many stamps
      sweptMillis should be > 4 * Interval
      retired shouldBe entries

  atest("a commit racing the sweep: whichever commits first changes the entry, the other changes nothing"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      // A sweep that does not see the write as live, as if its request had ended
      def blind(g: Gateway): InFlightSweep = InFlightSweep(g, () => Set.empty)
      def held(f: Fixture): (Promise[Unit], Promise[Unit]) =
        val atCommit = Promise[Unit]()
        val gate = Promise[Unit]()
        f.store.inIndexWrite = () =>
          atCommit.trySuccess(())
          gate.future
        (atCommit, gate)
      for
        f <- setup()
        // The sweep commits first: the commit fails ServiceUnavailable and writes nothing
        (atFirst, firstGate) = held(f)
        first = f.store.put(putRequest("first", bytes, ByteStream(bytes)))
        _ <- atFirst.future
        sweptFirst <- blind(f.gateway).sweepOnce()
        _ = firstGate.success(())
        firstErr <- first.failed
        firstEntry <- f.store.head(HeadObjectRequest(Authorize.Always, Bucket, "first")).failed
        entries <- f.inFlight
        // Released as the sweep runs: exactly one of them commits
        (atSecond, secondGate) = held(f)
        second = f.store.put(putRequest("second", bytes, ByteStream(bytes)))
        _ <- atSecond.future
        (key, _) <- f.live
        sweep = blind(f.gateway).sweepOnce()
        _ = secondGate.success(())
        sweptSecond <- sweep
        outcome <- second.transform(t => scala.util.Success(t))
        entry <- f.inFlightAt(key)
        stored <- if outcome.isSuccess then readAll(f, "second").map(Some(_)) else Future.successful(None)
      yield
        sweptFirst shouldBe 1
        firstErr shouldBe a [S3Error.ServiceUnavailable]
        firstEntry shouldBe a [S3Error.NoSuchKey]
        entries.count((_, e) => failureTombstone(Some(e))) shouldBe 1
        if outcome.isSuccess then
          sweptSecond shouldBe 0
          entry.flatMap(_.value.tombstone).map(_.committed) shouldBe Some(true)
          stored.map(_.toSeq) shouldBe Some(bytes.toSeq)
        else
          sweptSecond shouldBe 1
          outcome.failed.get shouldBe a [S3Error.ServiceUnavailable]
          failureTombstone(entry) shouldBe true

  atest("the drainer runs the sweep at start"):
    audited: _ =>
      val bytes = bytesOf(4 * Segment)
      val body = PausingStream(bytes)
      for
        f <- setup()
        put = f.store.put(putRequest("k", bytes, body))
        _ <- body.reading.future
        _ <- waitForTransactionsToComplete()
        (key, rootObject) <- f.live
        restarted <- restart(f)
        _ = CleanupDrainer.start(restarted.gateway, restarted.buckets)
        _ <- eventually("the entry is retired and its root object freed", 10.seconds):
          for
            entry <- restarted.inFlightAt(key)
            freed <- provenDeleted(client, rootObject)
          yield
            failureTombstone(entry) && freed
        _ = body.gate.failure(TestOver)
        err <- put.failed
      yield
        err shouldBe TestOver
