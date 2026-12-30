package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.{AmoebaS3Suite, RetryCounters}
import io.github.aspen_ddp.amoebas3.codec.GatewayStamp
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import com.github.benmanes.caffeine.cache.Ticker
import com.google.protobuf.ByteString

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, DurationLong, FiniteDuration}
import scala.jdk.CollectionConverters.*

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

  /** The caretaker the gateway's stamp names; None also if it has no stamp */
  private def storedCaretaker(gateway: Gateway): Future[Option[UUID]] =
    Liveness.read(gateway.service, gateway.stateObject).map(_.flatMap(s => Liveness.caretakerOf(s._1)))

  private def exitsCounted(site: String): Long =
    RetryCounters.snapshot().getOrElse((site, RetryCounters.Kind.Other), 0L)

  /** Has `f` run once, before the first stamp transaction of `liveness` is sent */
  private def beforeFirstStamp(liveness: Liveness)(f: => Future[Any]): Unit =
    val stamps = new AtomicInteger(0)
    liveness.beforeStamp = () =>
      if stamps.incrementAndGet() == 1 then f.map(_ => ()) else Future.unit

  atest("a first start stamps at once and settles after three intervals"):
    ending:
      val exits = Exits()
      val settled = Promise[Long]()
      for
        // Each time below is then further than a pause of the JVM from the one it is told from
        gateway <- started(1.second)
        liveness = Liveness(gateway, StampRole.Own(force = false), exits)
        t0 = System.nanoTime()
        _ <- liveness.start(() => settled.trySuccess(System.nanoTime()))
        startedIn = millisSince(t0)
        _ <- sleep(2500 - startedIn)
        early = settled.isCompleted
        at <- settled.future
        stamp <- Liveness.read(gateway.service, gateway.stateObject)
      yield
        // A watch would take 2000 ms
        startedIn should be < 2000L
        early shouldBe false
        millisBetween(t0, at) should (be >= 3000L and be <= 4500L)
        stamp.map(s => byte2uuid(s._1.processId.toByteArray)) shouldBe Some(liveness.processId)
        stamp.map(_._1.intervalMillis) shouldBe Some(1000L)
        gateway.stampGuard should not be None
        exits.calls.get shouldBe 0

  atest("a start over a still stamp stamps after the watch"):
    ending:
      val exits = Exits()
      for
        gateway <- started(200.millis)
        _ <- StampFixtures.foreignStamp(gateway, 200.millis)
        liveness = Liveness(gateway, StampRole.Own(force = false), exits)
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
        liveness = Liveness(gateway, StampRole.Own(force = false), exits)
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
        // The holder must not exit when the JVM pauses for most of an interval
        gateway <- started(1.second)
        holding = Liveness(gateway, StampRole.Own(force = false), holderExits)
        _ <- holding.start(() => ())
        starter = Liveness(sibling(gateway, 1.second), StampRole.Own(force = false), starterExits)
        err <- starter.start(() => starterSettled.success(())).failed
        _ <- sleep(2000)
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
        holding = Liveness(gateway, StampRole.Own(force = false), Exits())
        // Just stamped: its next stamp comes an interval (400 ms) later, after a watch on the starter's own interval
        _ <- holding.start(() => ())
        starter = Liveness(sibling(gateway, 100.millis), StampRole.Own(force = false), starterExits)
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
        holding = Liveness(gateway, StampRole.Own(force = false), holderExits)
        _ <- holding.start(() => ())
        // The holder's next stamp is then about 1200 ms after the forced start: 400 ms of margin for its exit
        _ <- sleep(400)
        forced = Liveness(sibling(gateway, 400.millis), StampRole.Own(force = true), forcedExits)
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
        liveness = Liveness(gateway, StampRole.Own(force = false), exits)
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
        liveness = Liveness(gateway, StampRole.Own(force = false), exits)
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
        // An interval that a pause of the JVM does not use up
        gateway <- started(1.second)
        liveness = Liveness(gateway, StampRole.Own(force = false), exits)
        // After the first stamp, two attempts of every three fail: a holder waiting for its next tick to try again
        // would miss two stamps in a row, and exit
        _ = liveness.beforeStamp = () =>
          val n = attempts.incrementAndGet()
          if n == 1 || n % 3 == 1 then Future.unit
          else Future.failed(new IllegalStateException("the stamp collided"))
        _ <- liveness.start(() => ())
        _ <- sleep(7500)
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
            _ <- Liveness(gateway, StampRole.Own(force = false), Exits()).start(() => ())
            _ <- sleep(350)
            _ <- Liveness(sibling(gateway, 100.millis), StampRole.Own(force = true), Exits()).start(() => ())
            _ <- sleep(250)
          yield
            audit.touching(gateway.stateObject).size
      yield
        n should be >= 4

  atest("a start over a caretaker's stamp takes it at once, and settles three intervals later"):
    ending:
      val exits = Exits()
      val settled = Promise[Long]()
      for
        gateway <- started(400.millis)
        _ <- StampFixtures.foreignStamp(gateway, 400.millis, Some(UUID.randomUUID()))
        liveness = Liveness(gateway, StampRole.Own(force = false), exits)
        t0 = System.nanoTime()
        _ <- liveness.start(() => settled.success(System.nanoTime()))
        startedIn = millisSince(t0)
        at <- settled.future
        stamped <- storedProcess(gateway)
        caretaker <- storedCaretaker(gateway)
      yield
        // A watch would take 800 ms
        startedIn should be < 800L
        millisBetween(t0, at) should be >= 1200L
        stamped shouldBe Some(liveness.processId)
        caretaker shouldBe None
        exits.calls.get shouldBe 0

  atest("a caretaker's stamp written during the watch is taken, not refused"):
    ending:
      val exits = Exits()
      for
        gateway <- started(200.millis)
        _ <- StampFixtures.foreignStamp(gateway, 200.millis)
        liveness = Liveness(gateway, StampRole.Own(force = false), exits)
        reads = new AtomicInteger(0)
        // The caretaker stamps just before the read that ends the watch
        _ = liveness.beforeWatchRead = () =>
          if reads.incrementAndGet() == 2 then
            StampFixtures.foreignStamp(gateway, 200.millis, Some(UUID.randomUUID())).map(_ => ())
          else
            Future.unit
        _ <- liveness.start(() => ())
        stamped <- storedProcess(gateway)
        caretaker <- storedCaretaker(gateway)
      yield
        reads.get shouldBe 2
        stamped shouldBe Some(liveness.processId)
        caretaker shouldBe None
        exits.calls.get shouldBe 0

  atest("a caretaker that stamps between the read and the first stamp does not refuse the start"):
    ending:
      val exits = Exits()
      val settled = Promise[Long]()
      for
        // The start must hold the stamp until it settles, also when the JVM pauses for most of an interval
        gateway <- started(1.second)
        by = UUID.randomUUID()
        _ <- StampFixtures.foreignStamp(gateway, 1.second, Some(by))
        liveness = Liveness(gateway, StampRole.Own(force = false), exits)
        _ = beforeFirstStamp(liveness)(StampFixtures.foreignStamp(gateway, 1500.millis, Some(by)))
        t0 = System.nanoTime()
        _ <- liveness.start(() => settled.success(System.nanoTime()))
        stamped <- storedProcess(gateway)
        at <- settled.future
      yield
        stamped shouldBe Some(liveness.processId)
        // The longer interval, of the caretaker's second stamp, counts
        millisBetween(t0, at) should be >= 4500L
        exits.calls.get shouldBe 0

  atest("a start whose first stamp collides with the caretaker's sweep tries again soon, not an interval later"):
    ending:
      val exits = Exits()
      val attempts = new AtomicInteger(0)
      for
        gateway <- started(5.seconds)
        _ <- StampFixtures.foreignStamp(gateway, 5.seconds, Some(UUID.randomUUID()))
        liveness = Liveness(gateway, StampRole.Own(force = false), exits)
        // The sweep guards the stamp key, which it leaves as it is
        _ = liveness.beforeStamp = () =>
          if attempts.incrementAndGet() <= 3 then Future.failed(new IllegalStateException("the stamp collided"))
          else Future.unit
        t0 = System.nanoTime()
        _ <- liveness.start(() => ())
        startedIn = millisSince(t0)
        stamped <- storedProcess(gateway)
      yield
        startedIn should be < 5000L
        attempts.get shouldBe 4
        stamped shouldBe Some(liveness.processId)
        exits.calls.get shouldBe 0

  atest("a start that cannot stamp over a caretaker's for an interval then tries every interval"):
    ending:
      val attempts = new ConcurrentLinkedQueue[Long]()
      val now = new AtomicLong(0)
      for
        gateway <- started(300.millis)
        _ <- StampFixtures.foreignStamp(gateway, 300.millis, Some(UUID.randomUUID()))
        // By this clock the interval is over after the second attempt
        liveness = new Liveness(gateway, StampRole.Own(force = false), Exits(), () => now.get)
        _ = liveness.beforeStamp = () =>
          attempts.add(System.nanoTime())
          if attempts.size == 2 then
            now.set(300)
          if attempts.size <= 4 then Future.failed(new IllegalStateException("the stamp cannot commit"))
          else Future.unit
        _ <- liveness.start(() => ())
        times = attempts.asScala.toList
        gaps = times.zip(times.tail).map(millisBetween)
      yield
        gaps.size shouldBe 4
        gaps.tail.foreach(_ should be >= 300L)
        succeed

  atest("of two starts over a caretaker's stamp one runs and the other is refused"):
    ending:
      val exits = List(Exits(), Exits())
      for
        gateway <- started(200.millis)
        _ <- StampFixtures.foreignStamp(gateway, 200.millis, Some(UUID.randomUUID()))
        both = List(gateway, sibling(gateway, 200.millis)).zip(exits).map: (g, e) =>
          Liveness(g, StampRole.Own(force = false), e)
        // Neither writes its first stamp before both have read the caretaker's
        reached = List.fill(2)(Promise[Unit]())
        _ = both.zip(reached).foreach: (l, r) =>
          l.beforeStamp = () =>
            r.trySuccess(())
            Future.sequence(reached.map(_.future)).map(_ => ())
        outcomes <- Future.traverse(both)(_.start(() => ()).transform(o => scala.util.Success(o)))
        stamped <- storedProcess(gateway)
      yield
        outcomes.count(_.isSuccess) shouldBe 1
        val winner = outcomes.indexWhere(_.isSuccess)
        outcomes(1 - winner).failed.get shouldBe GatewayRunning(gateway.id)
        stamped shouldBe Some(both(winner).processId)
        exits(winner).calls.get shouldBe 0
        exits(1 - winner).calls.get shouldBe 1

  atest("a caretaker stamps at once with its id, and its exit is called when the gateway returns"):
    ending:
      val caretakerExit = Exits()
      val ownExits = Exits()
      val by = UUID.randomUUID()
      for
        gateway <- started(400.millis)
        over <- StampFixtures.foreignStamp(gateway, 400.millis)
        caretaken = sibling(gateway, 400.millis)
        // `stamp.exit` as the stamp that finds the gateway returned begins, and at the exit: other suites, running
        // beside this one, count there too, so the time between is kept short
        atLastStamp = new AtomicLong(0)
        atExit = new AtomicLong(-1)
        caretaker = Liveness(caretaken, StampRole.Caretaker(by, Some(over)), message =>
          atExit.set(exitsCounted("stamp.exit"))
          caretakerExit(message))
        _ = caretaker.beforeStamp = () =>
          atLastStamp.set(exitsCounted("stamp.exit"))
          Future.unit
        t0 = System.nanoTime()
        _ <- caretaker.start(() => ())
        startedIn = millisSince(t0)
        // Past its second stamp, which names the caretaker too
        _ <- sleep(600)
        named <- storedCaretaker(gateway)
        stamped <- storedProcess(gateway)
        exitsBefore = exitsCounted("caretaker.exit")
        own = Liveness(gateway, StampRole.Own(force = false), ownExits)
        t1 = System.nanoTime()
        _ <- own.start(() => ())
        (exitedAt, _) <- caretakerExit.first.future
        returned <- storedProcess(gateway)
      yield
        // A watch would take 800 ms
        startedIn should be < 800L
        named shouldBe Some(by)
        stamped shouldBe Some(caretaker.processId)
        caretaken.stampGuard should not be None
        millisBetween(t1, exitedAt) should be <= 800L
        caretakerExit.calls.get shouldBe 1
        exitsCounted("caretaker.exit") should be > exitsBefore
        atExit.get shouldBe atLastStamp.get
        returned shouldBe Some(own.processId)
        ownExits.calls.get shouldBe 0

  atest("a caretaker whose stamp moved before its first stamp fails StampMoved without exit"):
    ending:
      val exits = Exits()
      for
        gateway <- started(200.millis)
        // Before its read: a stamp where it saw none, then a later one than it saw
        first <- StampFixtures.foreignStamp(gateway, 200.millis)
        sawNone <- Liveness(sibling(gateway, 200.millis), StampRole.Caretaker(UUID.randomUUID(), None), exits)
          .start(() => ()).failed
        second <- StampFixtures.foreignStamp(gateway, 200.millis)
        sawFirst <- Liveness(sibling(gateway, 200.millis), StampRole.Caretaker(UUID.randomUUID(), Some(first)), exits)
          .start(() => ()).failed
        // Between its read and its write, by another caretaker
        raced = Liveness(sibling(gateway, 200.millis), StampRole.Caretaker(UUID.randomUUID(), Some(second)), exits)
        written = Promise[ObjectRevision]()
        _ = beforeFirstStamp(raced):
          val stamping = StampFixtures.foreignStamp(gateway, 200.millis, Some(UUID.randomUUID()))
          written.completeWith(stamping)
          stamping
        sawSecond <- raced.start(() => ()).failed
        third <- written.future
        _ <- sleep(500)
        stored <- Liveness.read(gateway.service, gateway.stateObject)
      yield
        List(sawNone, sawFirst, sawSecond) shouldBe List.fill(3)(StampMoved(gateway.id))
        stored.map(_._2) shouldBe Some(third)
        exits.calls.get shouldBe 0

  atest("a caretaker whose first stamp fails while the stamp is unmoved tries again an interval later"):
    ending:
      val exits = Exits()
      for
        gateway <- started(200.millis)
        over <- StampFixtures.foreignStamp(gateway, 200.millis)
        liveness = Liveness(gateway, StampRole.Caretaker(UUID.randomUUID(), Some(over)), exits)
        _ = beforeFirstStamp(liveness)(Future.failed(new IllegalStateException("the stamp cannot commit")))
        t0 = System.nanoTime()
        _ <- liveness.start(() => ())
        startedIn = millisSince(t0)
        stamped <- storedProcess(gateway)
      yield
        startedIn should be >= 200L
        stamped shouldBe Some(liveness.processId)
        exits.calls.get shouldBe 0

  atest("a caretaker whose stamps cannot commit exits after two intervals"):
    ending:
      val exits = Exits()
      val stamps = new AtomicInteger(0)
      for
        gateway <- started(200.millis)
        liveness = Liveness(gateway, StampRole.Caretaker(UUID.randomUUID(), None), exits)
        _ = liveness.beforeStamp = () =>
          if stamps.incrementAndGet() == 1 then Future.unit
          else Future.failed(new IllegalStateException("the stamp cannot commit"))
        t0 = System.nanoTime()
        _ <- liveness.start(() => ())
        (exitedAt, message) <- exits.first.future
      yield
        millisBetween(t0, exitedAt) should (be >= 400L and be <= 800L)
        message should include("no stamp")
        exits.calls.get shouldBe 1

  atest("a first stamp over a state object without its id fails GatewayRemoved, also with --force"):
    ending:
      // `duringStart`: the id goes between the start's read and its first stamp, which only the guard can notice
      def removedUnder(role: StampRole, duringStart: Boolean): Future[(Throwable, Exits, Boolean)] =
        val exits = Exits()
        for
          gateway <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID(), stampInterval = 200.millis))
          _ = gateways.add(gateway)
          liveness = Liveness(gateway, role, exits)
          _ <-
            if duringStart then
              beforeFirstStamp(liveness)(StampFixtures.removeId(gateway))
              Future.unit
            else
              StampFixtures.removeId(gateway)
          err <- liveness.start(() => ()).failed
          stored <- Liveness.read(gateway.service, gateway.stateObject)
        yield
          err shouldBe GatewayRemoved(gateway.id)
          (err, exits, stored.isDefined)
      for
        _ <- newService()
        own <- removedUnder(StampRole.Own(force = false), duringStart = false)
        ownRaced <- removedUnder(StampRole.Own(force = false), duringStart = true)
        forced <- removedUnder(StampRole.Own(force = true), duringStart = false)
        forcedRaced <- removedUnder(StampRole.Own(force = true), duringStart = true)
        caretaker <- removedUnder(StampRole.Caretaker(UUID.randomUUID(), None), duringStart = false)
        caretakerRaced <- removedUnder(StampRole.Caretaker(UUID.randomUUID(), None), duringStart = true)
        messages <- Future.traverse(List(own, ownRaced, forced, forcedRaced))(_._2.first.future.map(_._2))
      yield
        val owns = List(own, ownRaced, forced, forcedRaced)
        val caretakers = List(caretaker, caretakerRaced)
        (owns ++ caretakers).map(_._3) should contain only false
        owns.map(_._2.calls.get) should contain only 1
        messages.foreach(_ should include("removed"))
        caretakers.map(_._2.calls.get) should contain only 0

  atest("a first stamp over a deleted state object fails GatewayRemoved"):
    ending:
      val exits = Exits()
      for
        gateway <- started(200.millis)
        _ <- StampFixtures.deleteStateObject(gateway)
        _ <- waitForTransactionsToComplete()
        err <- Liveness(gateway, StampRole.Own(force = false), exits).start(() => ()).failed
        (_, message) <- exits.first.future
      yield
        err shouldBe GatewayRemoved(gateway.id)
        message should include("removed")
        exits.calls.get shouldBe 1

  atest("a caretaker's stamps, and the gateway's over them, pass PinAudit"):
    ending:
      for
        gateway <- started(100.millis)
        n <- audited: audit =>
          for
            _ <- Liveness(sibling(gateway, 100.millis), StampRole.Caretaker(UUID.randomUUID(), None), Exits())
              .start(() => ())
            _ <- sleep(250)
            _ <- Liveness(gateway, StampRole.Own(force = false), Exits()).start(() => ())
            _ <- sleep(250)
          yield
            audit.touching(gateway.stateObject).size
      yield
        n should be >= 4

  atest("a stamp's caretaker is read from 16 bytes only"):
    val by = UUID.randomUUID()
    Liveness.caretakerOf(GatewayStamp(caretaker = ByteString.copyFrom(uuid2byte(by)))) shouldBe Some(by)
    Liveness.caretakerOf(GatewayStamp()) shouldBe None
    Liveness.caretakerOf(GatewayStamp(caretaker = ByteString.copyFrom(Array[Byte](1, 2, 3)))) shouldBe None
    Future.successful(succeed)
