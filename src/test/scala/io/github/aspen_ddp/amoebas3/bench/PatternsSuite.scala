package io.github.aspen_ddp.amoebas3.bench

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.cleanup.CleanupFixtures
import io.github.aspen_ddp.amoebas3.gateway.{GatewayConfig, InFlightEntries}
import io.github.aspen_ddp.asyncs3.storage.ListUploadsRequest
import io.github.aspen_ddp.aspen.client.Transaction

import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.{Duration, DurationInt, DurationLong}

/** Each pattern for a moment at concurrency 2 on the in-memory system, sizes small */
class PatternsSuite extends AmoebaS3Suite with CleanupFixtures:
  private val ServiceName = "s3-test"

  /** Above the inline limit where the table's size is (queue, parts, large objects), so the pattern's data path runs */
  private val small = Sizes(small = 1024, part = 8 * 1024, queue = 5 * 1024, large = 64 * 1024, keys = 2000,
    deleteBatch = 50, queueKeys = 4)

  /** Gateways that settle, free data and drain quickly */
  private val quick: GatewayConfig => GatewayConfig =
    _.copy(stampInterval = 300.millis, dataGracePeriod = 500.millis, cleanupPollInterval = 200.millis)

  private def patterns(name: String, partLimit: Int = 10000): (Variant, Variant) =
    Patterns(name, client, ServiceName, 1, small, partLimit, quick, drainBound = 20.seconds)

  private val settings = BenchSettings(concurrency = List(2), warmup = 100.millis, duration = 500.millis, repeat = 1)

  private def sleep(millis: Long): Future[Unit] = client.after(millis.millis)

  private def sequentially(n: Int)(f: Int => Future[Long]): Future[Unit] =
    (0 until n).foldLeft(Future.unit)((acc, i) => acc.flatMap(_ => f(i).map(_ => ())))

  test("only delete-objects, whose keys run out, takes no warm-up"):
    Patterns.names.map(n => n -> Patterns.warmup(n, 5.seconds)) shouldBe
      Patterns.names.map(n => n -> (if n == "delete-objects" then Duration.Zero else 5.seconds))

  atest("every pattern runs: hot and control points are valid"):
    def run(name: String): Future[List[Point]] =
      val (hot, control) = patterns(name)
      // A consumable pattern takes no warm-up
      val s = settings.copy(warmup = Patterns.warmup(name, settings.warmup))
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
        uploads <- v.gateways.backend(0).listMultipartUploads(ListUploadsRequest(v.bucket))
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
    val (hot, _) = patterns("queue")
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
