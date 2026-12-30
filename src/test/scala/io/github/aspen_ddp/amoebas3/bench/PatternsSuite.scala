package io.github.aspen_ddp.amoebas3.bench

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.accounts.{AccountBeingRemoved, AccountFixtures, Accounts}
import io.github.aspen_ddp.amoebas3.cleanup.CleanupFixtures
import io.github.aspen_ddp.amoebas3.codec.CleanupEntry
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, InFlightEntries}
import io.github.aspen_ddp.asyncs3.storage.{
  Authorize, ListedVersion, ListObjectsRequest, ListObjectVersionsRequest, ListUploadsRequest
}
import io.github.aspen_ddp.aspen.client.Transaction

import com.google.protobuf.ByteString

import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.{Duration, DurationInt, DurationLong, FiniteDuration}

/** Each pattern for a moment at concurrency 2 on the in-memory system, sizes small */
class PatternsSuite extends AmoebaS3Suite with CleanupFixtures with AccountFixtures:
  private val ServiceName = "s3-test"

  /** Above the inline limit where the table's size is (queue, parts, large objects), so the pattern's data path runs */
  private val small = Sizes(small = 1024, part = 8 * 1024, queue = 5 * 1024, large = 64 * 1024, keys = 2000,
    deleteBatch = 50, overwritten = 4)

  /** Gateways that settle, free data and drain quickly: a gateway settles for three stamp intervals. One whose stamps
    * do not commit for two exits, and its point with it, which `prefilling` is for
    */
  private val quick: GatewayConfig => GatewayConfig =
    _.copy(stampInterval = 500.millis, dataGracePeriod = 500.millis, cleanupPollInterval = 200.millis)

  /** `quick`, for a pattern that prefills its keys. The 64 writers of the prefill and the in-memory hosts share the
    * test's one thread, so a stamp waits there for its turn, for a second or more on a loaded machine. The stamp
    * interval is the bench's own
    */
  private val prefilling: GatewayConfig => GatewayConfig = quick.andThen(_.copy(stampInterval = 2.seconds))

  private val EveryPattern = "every pattern runs: hot and control points are valid"

  /** `EveryPattern` waits for the settle periods of 16 points, 60 s in all */
  override def testTimeoutFor(testName: String): FiniteDuration =
    if testName == EveryPattern then 240.seconds else testTimeout

  private def patterns(name: String, partLimit: Int = 10000, sizes: Sizes = small,
                       tuning: Option[GatewayConfig => GatewayConfig] = None): (Variant, Variant) =
    Patterns(name, client, ServiceName, Owner, 1, sizes, partLimit,
      tuning.getOrElse(if Prefilled(name) then prefilling else quick), drainBound = 20.seconds)

  /** The keys of `bucket`, read through `v`'s gateways */
  private def keysOf(v: BenchVariant): Future[Vector[String]] =
    v.gateways.backend(0).listObjects(ListObjectsRequest(Authorize.Always, v.bucket)).map(_.objects.map(_.key))

  /** The window is one in which a pause of the JVM leaves time for an operation: a point without one is invalid */
  private val settings = BenchSettings(concurrency = List(2), warmup = 100.millis, duration = 2.seconds, repeat = 1)

  private def sleep(millis: Long): Future[Unit] = client.after(millis.millis)

  private def sequentially(n: Int)(f: Int => Future[Long]): Future[Unit] =
    (0 until n).foldLeft(Future.unit)((acc, i) => acc.flatMap(_ => f(i).map(_ => ())))

  private val KeysRunOut = Set("delete-objects", "bulk-delete", "delete-beside")

  /** The patterns that write their keys before the point */
  private val Prefilled = KeysRunOut + "overwrite"

  test("the patterns whose keys run out take no warm-up"):
    Patterns.names.map(n => n -> Patterns.warmup(n, 5.seconds)) shouldBe
      Patterns.names.map(n => n -> (if KeysRunOut(n) then Duration.Zero else 5.seconds))

  atest("the bench's account is created once, and found from then on; one being removed is refused"):
    for
      service <- newService(ServiceName)
      accounts = new Accounts(service)
      together <- Future.traverse(List.fill(4)(()))(_ => Patterns.account(service))
      later <- Patterns.account(service)
      account <- accounts.find("amoebas3-bench")
      _ <- mark(service, account.id)
      removing <- Patterns.account(service).failed
    yield
      (later :: together).distinct shouldBe List(account.id)
      removing shouldBe AccountBeingRemoved("amoebas3-bench")

  atest(EveryPattern):
    def run(name: String): Future[List[Point]] =
      val (hot, control) = patterns(name)
      // A consumable pattern takes no warm-up. delete-objects measures a longer window, as the bench does
      // (BenchSettings.ShortestWindows): under a loaded suite a request of 50 keys can outlast 500 ms, and so can a
      // bulk-delete's of 100. delete-beside's DELETEs run beside such a request
      val s = settings.copy(warmup = Patterns.warmup(name, settings.warmup),
        duration = if KeysRunOut(name) then 3.seconds else settings.duration)
      for
        h <- Runner.point(name, hot, 1, 2, 1, s)
        c <- Runner.point(name, control, 1, Patterns.controlConcurrency(name, 2), 1, s)
      yield List(h, c)
    for
      _ <- newService(ServiceName)
      points <- Patterns.names.foldLeft(Future.successful(List.empty[Point])): (acc, name) =>
        acc.flatMap(ps => run(name).map(ps ++ _))
    yield
      points.map(p => (p.pattern, p.variant)) shouldBe Patterns.names.flatMap(n => List((n, "hot"), (n, "control")))
      points.filter(p => p.invalid.isDefined || p.ops == 0) shouldBe empty

  atest("a run records split counts over its window"):
    val (hot, _) = patterns("rising-keys")
    // A split depends on how many keys a window gets in, which depends on the load. The window is not what a
    // test can bound, so points of 3 s run until one holds a split, at most 5 (a point is valid whatever its keys)
    def untilSplit(left: Int): Future[Point] =
      Runner.point("rising-keys", hot, 1, 2, 1, settings.copy(duration = 3.seconds)).flatMap: p =>
        p.invalid shouldBe None
        if p.splits.end + p.splits.balanced > 0L || left <= 1 then Future.successful(p)
        else untilSplit(left - 1)
    for
      _ <- newService(ServiceName)
      p <- untilSplit(5)
    yield
      (p.splits.end + p.splits.balanced) should be > 0L
      Report.jsonLine(p) should include (""""splits":{""")

  atest("two-gateway runs start distinct gateways"):
    val gateways = new BenchGateways(client, ServiceName, 2, drainer = true, quick)
    val run =
      for
        _ <- newService(ServiceName)
        _ <- gateways.start()
      yield
        gateways.gateway(0).id should not be gateways.gateway(1).id
        gateways.gateway(2).id shouldBe gateways.gateway(0).id
        gateways.gateway(3).id shouldBe gateways.gateway(1).id
    run.andThen(_ => gateways.stop())

  atest("the shared upload rolls over at the part limit"):
    val (hot, _) = patterns("one-upload", partLimit = 3)
    val v = hot.asInstanceOf[BenchVariant]
    val run =
      for
        _ <- newService(ServiceName)
        _ <- v.setup(2)
        keys <- Future.sequence((0 until 10).map(i => v.op(i % 2)))
        uploads <- v.gateways.backend(0).listMultipartUploads(ListUploadsRequest(Authorize.Always, v.bucket))
      yield
        keys.sum shouldBe 10
        uploads.uploads.size should be >= 3
    run.transformWith(r => v.teardown().transform(_ => r))

  atest("the queue control starts no drainer"):
    val (_, control) = patterns("queue")
    val v = control.asInstanceOf[BenchVariant]
    val run =
      for
        _ <- newService(ServiceName)
        _ <- v.setup(2)
        g = v.gateways.gateway(0)
        // Due at once: a running drainer would retire it within its poll interval
        purge = InFlightEntries.purge(g.id, UUID.randomUUID())
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: a purge of no entry, due at once")
          g.prepareQueue(purge, System.currentTimeMillis())
        // 20 PUTs over 4 keys: at least 16 overwrites, each queueing its replaced data's free
        _ <- sequentially(20)(i => v.op(i % 2))
        _ <- sleep(1000)
        entries <- queued(g)
      yield
        entries.map(_._2) should contain(purge)
        entries.size should be >= 17
    run.transformWith(r => v.teardown().transform(_ => r))

  atest("the bench sees the entries of every cleanup queue"):
    for
      _ <- newService(ServiceName)
      g <- Gateway.start(client, BenchGateways.config(ServiceName, UUID.randomUUID()))
      free = CleanupEntry(CleanupEntry.Entry.FreeData(CleanupEntry.FreeData()))
      purge = CleanupEntry(CleanupEntry.Entry.PurgeTombstone(
        CleanupEntry.PurgeTombstone(keys = Seq("a", "b").map(ByteString.copyFromUtf8))))
      none <- BenchGateways.holdsTombstones(g)
      _ <- Future.traverse(List(0, 15)): queue =>
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: queue entries under fresh random keys")
          g.cleanupQueue(queue, settled = false)
            .prepareUpdates(g.queueInserts(free -> 0L :: (if queue == 15 then List(purge -> 0L) else Nil)), Nil)
      frees <- BenchGateways.dataEntries(g)
      tombstones <- BenchGateways.queuedTombstones(g)
      some <- BenchGateways.holdsTombstones(g)
    yield
      g.stop()
      (none, some) shouldBe (false, true)
      frees shouldBe 2
      tombstones shouldBe 2

  atest("the queue control's teardown drains the data its point replaced"):
    val (_, control) = patterns("queue")
    val v = control.asInstanceOf[BenchVariant]
    val run =
      for
        _ <- newService(ServiceName)
        _ <- v.setup(2)
        g = v.gateways.gateway(0)
        // At least 16 overwrites, each queueing its replaced data's free
        _ <- sequentially(20)(i => v.op(i % 2))
        queuedFrees <- BenchGateways.dataEntries(g)
        _ <- v.teardown()
        left <- BenchGateways.dataEntries(g)
      yield
        queuedFrees should be >= 16L
        left shouldBe 0L
    run.transformWith(r => v.teardown().transform(_ => r))

  atest("a point's teardown waits until its gateways have freed the data it replaced"):
    // Frees due well after the overwrites, so none is freed before they are counted; the teardown waits for them
    val (hot, _) = patterns("queue", tuning = Some(quick.andThen(_.copy(dataGracePeriod = 5.seconds))))
    val v = hot.asInstanceOf[BenchVariant]
    val run =
      for
        _ <- newService(ServiceName)
        _ <- v.setup(2)
        g = v.gateways.gateway(0)
        // At least 16 overwrites, each queueing its replaced data's free
        _ <- sequentially(20)(i => v.op(i % 2))
        queuedFrees <- BenchGateways.dataEntries(g)
        _ <- v.teardown()
        left <- BenchGateways.dataEntries(g)
      yield
        queuedFrees should be >= 16L
        left shouldBe 0L
    run.transformWith(r => v.teardown().transform(_ => r))

  test("the patterns whose keys run out, and no others, have a largest concurrency, 8"):
    Patterns.names.map(n => n -> Patterns.maxConcurrency(n)) shouldBe
      Patterns.names.map(n => n -> (if KeysRunOut(n) then Some(8) else None))

  test("delete-objects prefills its keys, or 10 batches per hot writer when that is more"):
    Patterns.prefillKeys("delete-objects", Sizes(keys = 20000, deleteBatch = 1000), 1) shouldBe 20000
    Patterns.prefillKeys("delete-objects", Sizes(keys = 20000, deleteBatch = 1000), 8) shouldBe 80000

  test("bulk-delete prefills its keys, or 10 of its own batches per hot writer when that is more"):
    Patterns.prefillKeys("bulk-delete", Sizes(keys = 5000, deleteBatch = 1000), 1) shouldBe 5000
    Patterns.prefillKeys("bulk-delete", Sizes(keys = 5000, deleteBatch = 1000), 8) shouldBe 8000

  atest("delete-objects' hot and control prefill the same keys for a hot concurrency"):
    // 10 batches of 10 per hot writer: 200 keys at hot concurrency 2, more than `keys`
    val sizes = small.copy(keys = 50, deleteBatch = 10)
    val (hot, control) = patterns("delete-objects", sizes = sizes)
    def prefilled(v: Variant, concurrency: Int): Future[Int] =
      val b = v.asInstanceOf[BenchVariant]
      b.setup(concurrency).flatMap(_ => keysOf(b)).map(_.size).transformWith(r => b.teardown().transform(_ => r))
    for
      _ <- newService(ServiceName)
      h <- prefilled(hot, 2)
      c <- prefilled(control, Patterns.controlConcurrency("delete-objects", 2))
    yield
      h shouldBe 200
      c shouldBe 200

  atest("a bulk-delete operation deletes 100 neighbouring keys, and the teardown drains their tombstones"):
    val (hot, _) = patterns("bulk-delete", sizes = small.copy(keys = 250))
    val v = hot.asInstanceOf[BenchVariant]
    val run =
      for
        _ <- newService(ServiceName)
        _ <- v.setup(1)
        // 10 batches of 100 for the one writer, more than `keys`
        before <- keysOf(v)
        n <- v.op(0)
        after <- keysOf(v)
        tombstones <- BenchGateways.queuedTombstones(v.gateways.gateway(0))
        _ <- v.teardown()
        left <- BenchGateways.queuedTombstones(v.gateways.gateway(0))
      yield
        n shouldBe 100L
        after shouldBe before.drop(100)
        tombstones shouldBe 100L
        left shouldBe 0L
    run.transformWith(r => v.teardown().transform(_ => r))

  atest("delete-beside: the hot side's other client deletes batches meanwhile, and the point ends with its keys"):
    val (hot, control) = patterns("delete-beside", sizes = small.copy(keys = 200))
    val Seq(h, c) = Seq(hot, control).map(_.asInstanceOf[BenchVariant])
    // The DELETEs that answered 1 before one answered 0, within `left` calls. Paused between, so that under a loaded
    // suite too the batches' keys run out long before the single DELETEs' do
    def untilNone(left: Int, deleted: Int): Future[Int] =
      h.op(0).flatMap: n =>
        if n == 0L then Future.successful(deleted)
        else
          n shouldBe 1L
          left should be > 1
          sleep(100).flatMap(_ => untilNone(left - 1, deleted + 1))
    // 200 keys for the batches and 100 for the single DELETEs on both sides
    def hotRun =
      for
        _ <- h.setup(1)
        before <- keysOf(h)
        ones <- untilNone(200, 0)
        after <- keysOf(h)
      yield
        before.size shouldBe 300
        // The batches' 200 keys are gone, and the point ended with them, not with the single DELETEs' keys
        ones should (be > 0 and be < 100)
        after.size shouldBe 100 - ones
    def controlRun =
      for
        _ <- c.setup(1)
        _ <- sequentially(5)(_ => c.op(0).map { n => n shouldBe 1L; n })
        after <- keysOf(c)
      yield after.size shouldBe 295
    newService(ServiceName)
      .flatMap(_ => hotRun.transformWith(r => h.teardown().transform(_ => r)))
      .flatMap(_ => controlRun.transformWith(r => c.teardown().transform(_ => r)))

  atest("delete-beside's teardown stops the batch client and waits for its request"):
    // 30 batches of 10, of which the teardown finds few sent
    val (hot, _) = patterns("delete-beside", sizes = small.copy(keys = 300, deleteBatch = 10))
    val v = hot.asInstanceOf[BenchVariant]
    val run =
      for
        _ <- newService(ServiceName)
        _ <- v.setup(1)
        _ <- v.op(0)
        _ <- v.teardown()
        stopped <- keysOf(v)
        _ <- sleep(1000)
        later <- keysOf(v)
      yield
        // 150 keys of single DELETEs, less one, and batches it never sent, but not all 30
        stopped.size should be > 149
        stopped.size should be < 449
        later shouldBe stopped
    run.transformWith(r => v.teardown().transform(_ => r))

  atest("an overwrite operation replaces one of the prefilled keys, and only the hot side keeps what it replaces"):
    val (hot, control) = patterns("overwrite")
    /** After 6 operations, each version's key, whether it is the latest and whether it is the null version */
    def versions(side: Variant): Future[Vector[(String, Boolean, Boolean)]] =
      val v = side.asInstanceOf[BenchVariant]
      val run =
        for
          _ <- v.setup(2)
          prefilled <- keysOf(v)
          _ = prefilled shouldBe (0 until 4).map(i => s"k000$i")
          _ <- sequentially(6)(i => v.op(i % 2).map { n => n shouldBe 1L; n })
          listed <- v.gateways.backend(0).listObjectVersions(ListObjectVersionsRequest(Authorize.Always, v.bucket))
        yield
          listed.versions.map:
            case ListedVersion.Object(info, isLatest) => (info.key, isLatest, info.versionId.contains("null"))
            case marker => fail(s"a delete marker: $marker")
      run.transformWith(r => v.teardown().transform(_ => r))
    for
      _ <- newService(ServiceName)
      kept <- versions(hot)
      replaced <- versions(control)
    yield
      kept.size shouldBe 10
      kept.count(_._2) shouldBe 4
      kept.filter(_._3) shouldBe empty
      replaced shouldBe (0 until 4).map(i => (s"k000$i", true, true))

  atest("a queue point and a large-puts point leave no live objects in their bucket after teardown"):
    def leftOver(name: String): Future[(Vector[String], Long)] =
      val (hot, _) = patterns(name)
      val v = hot.asInstanceOf[BenchVariant]
      val run =
        for
          _ <- v.setup(2)
          _ <- sequentially(10)(i => v.op(i % 2))
          written <- keysOf(v)
          _ = written should not be empty
          _ <- v.teardown()
          left <- keysOf(v)
          entries <- BenchGateways.dataEntries(v.gateways.gateway(0))
        yield (left, entries)
      run.transformWith(r => v.teardown().transform(_ => r))
    for
      _ <- newService(ServiceName)
      queue <- leftOver("queue")
      large <- leftOver("large-puts")
    yield
      queue shouldBe (Vector.empty, 0L)
      large shouldBe (Vector.empty, 0L)

  atest("a drain wait whose queue reads keep failing answers unknown"):
    val gateways = new BenchGateways(client, ServiceName, 1, drainer = true, quick)
    val run =
      for
        _ <- newService(ServiceName)
        _ <- gateways.start()
        left <- gateways.drained(1.second, _ => Future.failed(new RuntimeException("unreadable")))
      yield left shouldBe None
    run.andThen(_ => gateways.stop())
