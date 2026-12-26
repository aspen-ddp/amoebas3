package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import com.github.benmanes.caffeine.cache.Ticker

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, DurationLong, FiniteDuration}

/** Timings: lower bounds are asserted as the rules give them, upper bounds with a margin for a loaded machine */
class LivenessSuite extends AmoebaS3Suite:

  /** The gateways of a test, stopped (with the stamping of their Livenesses) when it ends */
  private val gateways = new ConcurrentLinkedQueue[Gateway]()

  override def subFixtureTeardown(): Unit = stopAll()

  /** Stops every gateway of the test, siblings included. A sibling's `stop` also releases its id's claim in this
    * process, which the gateway it mirrors holds: safe only here, as the test ends
    */
  private def stopAll(): Unit =
    Iterator.continually(gateways.poll()).takeWhile(_ != null).foreach(_.stop())

  /** `body`, whose gateways stop once it completes: no stamp runs while the test waits for its transactions */
  private def ending[A](body: => Future[A]): Future[A] =
    Future.delegate(body).transform: outcome =>
      stopAll()
      outcome

  /** An `exit` that records when it was first called, with what, and how many times */
  private class Exits extends (String => Unit):
    val first = Promise[(Long, String)]()
    val calls = new AtomicInteger(0)
    def apply(message: String): Unit =
      calls.incrementAndGet()
      first.trySuccess((System.nanoTime(), message))

  private def started(interval: FiniteDuration): Future[Gateway] =
    for
      _ <- newService()
      gateway <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID(), stampInterval = interval))
    yield
      gateways.add(gateway)
      gateway

  /** Another process's view of `gateway`, stamping every `interval`. Stopped by `stopAll` only (see there) */
  private def sibling(gateway: Gateway, interval: FiniteDuration): Gateway =
    val s = new Gateway(gateway.service, gateway.config.copy(stampInterval = interval), gateway.stateObject,
      gateway.waitingList, gateway.executor, Ticker.systemTicker())
    gateways.add(s)
    s

  private def millisSince(nanos: Long): Long = (System.nanoTime() - nanos) / 1000000

  private def millisBetween(from: Long, to: Long): Long = (to - from) / 1000000

  private def sleep(millis: Long): Future[Unit] = client.after(math.max(millis, 0).millis)

  private def storedProcess(gateway: Gateway): Future[Option[UUID]] =
    Liveness.read(gateway.service, gateway.stateObject).map(_.map(s => byte2uuid(s._1.processId.toByteArray)))

  atest("a first start stamps at once and settles after three intervals"):
    ending:
      val exits = Exits()
      val settled = Promise[Long]()
      for
        gateway <- started(400.millis)
        liveness = Liveness(gateway, force = false, exits)
        t0 = System.nanoTime()
        _ <- liveness.start(() => settled.trySuccess(System.nanoTime()))
        startedIn = millisSince(t0)
        _ <- sleep(1000 - startedIn)
        early = settled.isCompleted
        at <- settled.future
        stamp <- Liveness.read(gateway.service, gateway.stateObject)
      yield
        // A watch would take 800 ms
        startedIn should be < 800L
        early shouldBe false
        millisBetween(t0, at) should (be >= 1200L and be <= 1800L)
        stamp.map(s => byte2uuid(s._1.processId.toByteArray)) shouldBe Some(liveness.processId)
        stamp.map(_._1.intervalMillis) shouldBe Some(400L)
        gateway.stampGuard should not be None
        exits.calls.get shouldBe 0

  atest("a start over a still stamp stamps after the watch"):
    ending:
      val exits = Exits()
      for
        gateway <- started(200.millis)
        _ <- StampFixtures.foreignStamp(gateway, 200.millis)
        liveness = Liveness(gateway, force = false, exits)
        t0 = System.nanoTime()
        _ <- liveness.start(() => ())
        startedIn = millisSince(t0)
        stamped <- storedProcess(gateway)
      yield
        startedIn should be >= 400L
        stamped shouldBe Some(liveness.processId)
        exits.calls.get shouldBe 0

  atest("a read of the watch that fails is tried again"):
    ending:
      val exits = Exits()
      val reads = new AtomicInteger(0)
      for
        gateway <- started(200.millis)
        _ <- StampFixtures.foreignStamp(gateway, 200.millis)
        liveness = Liveness(gateway, force = false, exits)
        // The first read, and the first read after the watch's wait, fail
        _ = liveness.beforeWatchRead = () =>
          val n = reads.incrementAndGet()
          if n == 1 || n == 3 then Future.failed(new RuntimeException(s"test: read $n fails")) else Future.unit
        _ <- liveness.start(() => ())
        stamped <- storedProcess(gateway)
      yield
        reads.get shouldBe 4
        stamped shouldBe Some(liveness.processId)
        exits.calls.get shouldBe 0

  atest("a start over a moving stamp is refused"):
    ending:
      val holderExits = Exits()
      val starterExits = Exits()
      val starterSettled = Promise[Unit]()
      for
        gateway <- started(200.millis)
        holding = Liveness(gateway, force = false, holderExits)
        _ <- holding.start(() => ())
        starter = Liveness(sibling(gateway, 200.millis), force = false, starterExits)
        err <- starter.start(() => starterSettled.success(())).failed
        _ <- sleep(400)
        stamped <- storedProcess(gateway)
        (_, message) <- starterExits.first.future
      yield
        err shouldBe GatewayRunning(gateway.id)
        message should include(gateway.id.toString)
        message should include("--force")
        starterExits.calls.get shouldBe 1
        starterSettled.isCompleted shouldBe false
        holderExits.calls.get shouldBe 0
        stamped shouldBe Some(holding.processId)

  atest("the watch waits on the longer of the two intervals"):
    ending:
      val starterExits = Exits()
      for
        gateway <- started(400.millis)
        holding = Liveness(gateway, force = false, Exits())
        // Just stamped: its next stamp comes an interval (400 ms) later, after a watch on the starter's own interval
        _ <- holding.start(() => ())
        starter = Liveness(sibling(gateway, 100.millis), force = false, starterExits)
        t0 = System.nanoTime()
        err <- starter.start(() => ()).failed
        watched = millisSince(t0)
      yield
        err shouldBe GatewayRunning(gateway.id)
        watched should be >= 800L
        starterExits.calls.get shouldBe 1

  atest("--force takes over at once and the old holder exits within one interval"):
    ending:
      val holderExits = Exits()
      val forcedExits = Exits()
      val settled = Promise[Long]()
      for
        gateway <- started(1600.millis)
        holding = Liveness(gateway, force = false, holderExits)
        _ <- holding.start(() => ())
        // The holder's next stamp is then about 1200 ms after the forced start: 400 ms of margin for its exit
        _ <- sleep(400)
        forced = Liveness(sibling(gateway, 400.millis), force = true, forcedExits)
        t0 = System.nanoTime()
        _ <- forced.start(() => settled.success(System.nanoTime()))
        startedIn = millisSince(t0)
        (exitedAt, message) <- holderExits.first.future
        settledAt <- settled.future
        stamped <- storedProcess(gateway)
      yield
        // A watch would take 3200 ms
        startedIn should be < 800L
        millisBetween(t0, exitedAt) should be <= 1600L
        message should include("taken over")
        holderExits.calls.get shouldBe 1
        millisBetween(t0, settledAt) should be >= 4800L
        forcedExits.calls.get shouldBe 0
        stamped shouldBe Some(forced.processId)

  atest("a holder whose stamps cannot commit exits after two intervals"):
    ending:
      val exits = Exits()
      val stamps = new AtomicInteger(0)
      for
        gateway <- started(200.millis)
        liveness = Liveness(gateway, force = false, exits)
        _ = liveness.beforeStamp = () =>
          if stamps.incrementAndGet() == 1 then Future.unit
          else Future.failed(new IllegalStateException("the stamp cannot commit"))
        t0 = System.nanoTime()
        _ <- liveness.start(() => ())
        (exitedAt, message) <- exits.first.future
        // After `exit`, nothing stamps, even once stamps could commit again
        _ = liveness.beforeStamp = () => Future.unit
        before <- Liveness.read(gateway.service, gateway.stateObject)
        _ <- sleep(600)
        after <- Liveness.read(gateway.service, gateway.stateObject)
      yield
        millisBetween(t0, exitedAt) should (be >= 400L and be <= 800L)
        message should include("no stamp")
        exits.calls.get shouldBe 1
        after.map(_._2) shouldBe before.map(_._2)

  /** A holder whose stamps commit `committing` times (its first stamp included) and then fail: it exits two
    * intervals after its last commit, by the deadline, not at a later tick
    */
  private def exitsByTheDeadline(committing: Int): Future[org.scalatest.Assertion] =
    ending:
      val exits = Exits()
      val stamps = new AtomicInteger(0)
      // When the last attempt that could commit began: its commit, and so the deadline's start, is later
      @volatile var lastAllowed = 0L
      for
        gateway <- started(500.millis)
        liveness = Liveness(gateway, force = false, exits)
        _ = liveness.beforeStamp = () =>
          if stamps.incrementAndGet() <= committing then
            lastAllowed = System.nanoTime()
            Future.unit
          else
            Future.failed(new IllegalStateException("the stamp cannot commit"))
        _ <- liveness.start(() => ())
        (exitedAt, message) <- exits.first.future
      yield
        stamps.get should be > committing
        message should include("no stamp")
        // By ticks alone, the exit came at the third tick after the last commit's: up to 1500 ms after it
        millisBetween(lastAllowed, exitedAt) should (be >= 950L and be <= 1400L)

  atest("a holder whose second stamp fails exits two intervals after its first"):
    exitsByTheDeadline(1)

  atest("a holder whose third stamp fails exits two intervals after its second"):
    exitsByTheDeadline(2)

  atest("a stamp that fails while this process holds the stamp is tried again before the next tick"):
    ending:
      val exits = Exits()
      val attempts = new AtomicInteger(0)
      for
        gateway <- started(400.millis)
        liveness = Liveness(gateway, force = false, exits)
        // After the first stamp, two attempts of every three fail: a holder waiting for its next tick to try again
        // would miss two stamps in a row, and exit
        _ = liveness.beforeStamp = () =>
          val n = attempts.incrementAndGet()
          if n == 1 || n % 3 == 1 then Future.unit
          else Future.failed(new IllegalStateException("the stamp collided"))
        _ <- liveness.start(() => ())
        _ <- sleep(3000)
        stamped <- storedProcess(gateway)
      yield
        exits.calls.get shouldBe 0
        attempts.get should be >= 3 * 4
        stamped shouldBe Some(liveness.processId)

  atest("stamps pass PinAudit"):
    ending:
      for
        gateway <- started(100.millis)
        n <- audited: audit =>
          for
            _ <- Liveness(gateway, force = false, Exits()).start(() => ())
            _ <- sleep(350)
            _ <- Liveness(sibling(gateway, 100.millis), force = true, Exits()).start(() => ())
            _ <- sleep(250)
          yield
            audit.touching(gateway.stateObject).size
      yield
        n should be >= 4
