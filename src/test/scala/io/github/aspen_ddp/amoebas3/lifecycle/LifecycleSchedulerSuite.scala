package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSettings, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, LifecycleRun}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, LifecycleLimits}
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.google.protobuf.ByteString

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{Duration, DurationInt}
import scala.jdk.CollectionConverters.*

/** Which buckets are due a run, and the looks that claim them */
class LifecycleSchedulerSuite extends LifecycleFixtures:
  private val All = expire("all", "")

  private def idBytes(id: UUID): ByteString = ByteString.copyFrom(uuid2byte(id))

  private val Names = Vector.tabulate(5)(n => s"bucket-$n")
  private val Seven = Vector.tabulate(7)(n => s"bucket-$n")

  /** Buckets `names` with rules, beside `Bucket`, which has none, and the gateway's cleanup behind: every run claimed
    * pauses until `goOn`
    */
  private def due(names: Seq[String] = Names)
                 (configure: GatewayConfig => GatewayConfig = identity): Future[LifecycleFixture] =
    for
      f <- lifecycleSetup()(configure)
      _ = pausing(f.gateway)
      _ <- names.foldLeft(Future.unit): (done, name) =>
        for
          _ <- done
          _ <- f.buckets.create(name, Owner)
          _ <- f.rules.set(name, new AccessCheck(Authorize.Always), Some(rulesOf(All)))
        yield ()
    yield f

  private def pausing(gateway: Gateway): Unit = gateway.cleanupLag = () => 1.day
  private def goOn(gateway: Gateway): Unit = gateway.cleanupLag = () => Duration.Zero

  /** The state of the run key of the bucket `name` */
  private def runOf(f: LifecycleFixture, name: String): Future[Option[LifecycleRun]] =
    for
      record <- f.buckets.getUnchecked(name)
      held <- client.settledReader.read(Buckets.settingsObject(record.get))
    yield LifecycleRuns.read(held)

  /** The gateways whose runs are under way in the buckets `names`, by the bucket */
  private def runners(f: LifecycleFixture, names: Seq[String] = Names): Future[Map[String, ByteString]] =
    Future.traverse(names)(n => runOf(f, n).map(_.flatMap(_.state.running).map(n -> _.gatewayId))).map(_.flatten.toMap)

  /** Waits until the last run of each of the buckets `names` is over */
  private def allDone(f: LifecycleFixture, names: Seq[String]): Future[Unit] =
    eventually("every bucket had its run"):
      Future.traverse(names)(runOf(f, _)).map(_.forall(_.exists(_.state.isDone)))

  private def ended(gateways: Gateway*): Future[Unit] =
    gateways.foreach(goOn)
    eventuallySo("the runs have ended")(gateways.forall(_.lifecycleRunning == 0))

  // What is due

  private val Today = 20000L
  private val Rules = idBytes(new UUID(1, 1))
  private val OtherRules = idBytes(new UUID(2, 2))
  private val Registered = new UUID(3, 3)

  private def isDue(run: Option[LifecycleRun]): Boolean =
    LifecycleScheduler.isDue(run, Today, Rules, _ == Registered)

  private def done(day: Long, rulesId: ByteString = Rules): Option[LifecycleRun] =
    Some(LifecycleRun().withDone(LifecycleRun.Done(day, rulesId)))

  private def running(gatewayId: UUID): Option[LifecycleRun] =
    Some(LifecycleRun().withRunning(LifecycleRun.Running(idBytes(UUID.randomUUID()), idBytes(gatewayId))))

  test("a bucket without a run is due, and one whose last run began on an earlier day or went by other rules"):
    isDue(None) shouldBe true
    isDue(done(Today - 1)) shouldBe true
    isDue(done(Today - 100)) shouldBe true
    isDue(done(Today)) shouldBe false
    isDue(done(Today, OtherRules)) shouldBe true
    isDue(done(Today + 1, OtherRules)) shouldBe true

  test("a run under way keeps a bucket from being due while its gateway is registered"):
    isDue(running(Registered)) shouldBe false
    isDue(running(new UUID(4, 4))) shouldBe true

  test("a run done tomorrow is that of a clock a little ahead, and one done later that of a wrong one"):
    isDue(done(Today + 1)) shouldBe false
    isDue(done(Today + 2)) shouldBe true
    isDue(done(Today + 100)) shouldBe true

  // The looks

  /** `f`, given the lines that the scheduler has logged meanwhile so far, warnings and errors, about `about` */
  private def logged[A](f: (String => List[String]) => Future[A]): Future[A] =
    val lines = new ConcurrentLinkedQueue[String]()
    val handler = scribe.handler.LogHandler(scribe.Level.Warn)(r => lines.add(r.logOutput.plainText))
    LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.lifecycle.LifecycleScheduler", handler):
      f(about => lines.asScala.toList.filter(_.contains(about)))

  atest("a turn that fails, or throws at once, fails its caller alone, and the next look claims"):
    ending: _ =>
      val broken = new RuntimeException("a test's failure")
      for
        f <- due(Names.take(1))()
        scheduler = new LifecycleScheduler(f.gateway, f.buckets)
        failed <- scheduler.turn(Future.failed(broken)).failed
        thrown <- scheduler.turn(throw broken).failed
        claimed <- scheduler.lookOnce()
        _ <- ended(f.gateway)
      yield
        List(failed, thrown) shouldBe List(broken, broken)
        claimed shouldBe Names.take(1)

  atest("a run done later than tomorrow is logged, as a clock is wrong, and followed by another"):
    ending: _ =>
      logged: lines =>
        for
          f <- due(Names.take(2))()
          today = LifecycleRuns.today(f.gateway)
          _ <- Future.traverse(Names.take(2).zip(List(today + 2, today + 1))): (name, day) =>
            for
              record <- f.buckets.getUnchecked(name).map(_.get)
              _ <- setKey(client, Buckets.settingsObject(record), BucketSettings.RunKey,
                Some(done(day, record.lifecycleId).get.toByteArray))
            yield ()
          claimed <- new LifecycleScheduler(f.gateway, f.buckets).lookOnce()
          _ <- ended(f.gateway)
        yield
          claimed shouldBe Names.take(1)
          val about = lines(f.gateway.id.toString)
          about should have size 1
          about.head should (include(Names(0)) and include((today + 2).toString) and include("clock"))

  atest("a look claims due buckets while the gateway has room, and none once each had its run today"):
    ending: _ =>
      for
        f <- due()()
        scheduler = new LifecycleScheduler(f.gateway, f.buckets)
        first <- scheduler.lookOnce()
        runs <- runners(f)
        second <- scheduler.lookOnce()
        _ = goOn(f.gateway)
        _ <- allDone(f, Names)
        third <- scheduler.lookOnce()
      yield
        first should have size 2
        runs shouldBe first.map(_ -> idBytes(f.gateway.id)).toMap
        second shouldBe empty
        third shouldBe empty

  atest("one look has all due buckets run, one after another as runs end, never more at once than there is room for"):
    ending: _ =>
      val running = new ConcurrentLinkedQueue[Int]()
      for
        f <- due(Seven)()
        count = () =>
          running.add(f.gateway.lifecycleRunning)
          Future.unit
        _ = f.gateway.beforeLifecyclePage = _ => count()
        _ = f.gateway.beforeLifecycleEnd = count
        claimed <- new LifecycleScheduler(f.gateway, f.buckets).lookOnce()
        _ = goOn(f.gateway)
        _ <- allDone(f, Seven)
      yield
        claimed should have size 2
        running.size should be >= 14
        running.asScala.max shouldBe 2

  atest("looks that coincide with the ends of runs begin no more runs than there is room for"):
    ending: _ =>
      val running = new ConcurrentLinkedQueue[Int]()
      for
        f <- due(Seven)()
        scheduler = new LifecycleScheduler(f.gateway, f.buckets)
        looks = new AtomicInteger
        _ = f.gateway.beforeLifecyclePage = _ =>
          running.add(f.gateway.lifecycleRunning)
          Future.unit
        // Not waited for: the look is under way as the run ends
        _ = f.gateway.beforeLifecycleEnd = () =>
          scheduler.lookOnce().foreach(_ => looks.incrementAndGet())
          Future.unit
        _ <- scheduler.lookOnce()
        _ = goOn(f.gateway)
        _ <- allDone(f, Seven)
        _ <- eventuallySo("the looks have ended")(looks.get >= 7)
      yield
        running.asScala.max shouldBe 2

  atest("once the gateway has stopped, none of the buckets left over is claimed"):
    ending: _ =>
      for
        f <- due(Seven)()
        claimed <- new LifecycleScheduler(f.gateway, f.buckets).lookOnce()
        _ = f.gateway.stop()
        _ <- eventuallySo("the runs have stopped")(f.gateway.lifecycleRunning == 0)
        _ <- client.after(500.millis)
        runs <- Future.traverse(Seven)(n => runOf(f, n).map(n -> _))
      yield
        claimed should have size 2
        runs.collect { case (name, Some(_)) => name }.toSet shouldBe claimed.toSet

  atest("a claim that does not end holds up neither the other buckets nor later looks, and is not made twice"):
    ending: _ =>
      val hanging = Names.head
      val others = Names.drop(1)
      logged: lines =>
        for
          f <- due()(_.copy(lifecycleParallelism = 1))
          _ = goOn(f.gateway)
          _ = f.gateway.lifecycleLimits = LifecycleLimits(claimWithin = 300.millis)
          reads = new AtomicInteger
          release = Promise[Unit]()
          // The scheduler reads the record first, then the claim
          registry = new BucketRegistry(f.gateway.service):
            override def getUnchecked(name: String): Future[Option[BucketRecord]] =
              val before = if name == hanging && reads.incrementAndGet() == 2 then release.future else Future.unit
              before.flatMap(_ => super.getUnchecked(name))
          scheduler = new LifecycleScheduler(f.gateway, registry)
          _ <- scheduler.lookOnce()
          _ <- allDone(f, others)
          first <- runOf(f, others.head)
          _ <- eventuallySo("the claim hangs")(reads.get == 2)
          // The next day every bucket is due again
          _ = f.gateway.lifecycleClock = () => ThreeDaysOn() + 1.day.toMillis
          _ <- scheduler.lookOnce()
          _ <- eventually("the others run again"):
            Future.traverse(others)(runOf(f, _)).map(_.forall(r => r.exists(_.state.isDone) && r != first))
          _ <- eventuallySo("the look that skipped the bucket said so"):
            lines(hanging).exists(_.contains("still under way"))
          hung <- runOf(f, hanging)
          readsThen = reads.get
          // The abandoned claim goes on, and its run is one as any other
          _ = release.success(())
          _ <- allDone(f, Seq(hanging))
        yield
          hung shouldBe None
          readsThen shouldBe 2

  atest("a gateway of lifecycleParallelism 0 claims nothing"):
    ending: _ =>
      for
        f <- due(Names.take(1))(_.copy(lifecycleParallelism = 0))
        claimed <- new LifecycleScheduler(f.gateway, f.buckets).lookOnce()
        run <- runOf(f, Names.head)
      yield
        claimed shouldBe empty
        run shouldBe None

  atest("a stopped gateway claims nothing"):
    ending: _ =>
      for
        f <- due(Names.take(1))()
        scheduler = new LifecycleScheduler(f.gateway, f.buckets)
        _ = f.gateway.stop()
        claimed <- scheduler.lookOnce()
        run <- runOf(f, Names.head)
      yield
        claimed shouldBe empty
        run shouldBe None

  atest("the settings of a bucket without rules are not read, and a damaged record is left out"):
    ending: _ =>
      val reads = new ConcurrentLinkedQueue[String]()
      for
        f <- due(Names.take(2))()
        settings = new BucketSettings(f.gateway.service, f.buckets):
          override def settingsRead(bucket: String): Unit = reads.add(bucket)
        _ <- overwrite(f.gateway.service.tree(ServiceTree.Buckets, settled = false), Buckets.registryKey(Names(1)),
          Array[Byte](-1, -1))
        found <- f.buckets.withLifecycle()
        claimed <- new LifecycleScheduler(f.gateway, f.buckets, settings).lookOnce()
        _ <- ended(f.gateway)
      yield
        found.map(_._1) shouldBe Vector(Names.head)
        claimed shouldBe Vector(Names.head)
        reads.asScala.toSet shouldBe Set(Names.head)

  atest("a bucket whose settings object is lost is logged, and the others are claimed"):
    ending: _ =>
      val lines = new ConcurrentLinkedQueue[String]()
      val handler = scribe.handler.LogHandler(scribe.Level.Warn)(r => lines.add(r.logOutput.plainText))
      LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.lifecycle.LifecycleScheduler", handler):
        for
          f <- due(Names.take(3))(_.copy(lifecycleParallelism = 5))
          record <- f.buckets.getUnchecked(Names(1)).map(_.get)
          settings = Buckets.settingsObject(record)
          _ <- client.transact: tx =>
            given Transaction = tx
            client.read(settings).map: kvos =>
              tx.setRefcount(settings, kvos.refcount, kvos.refcount.decrement())
          _ <- waitForTransactionsToComplete()
          claimed <- new LifecycleScheduler(f.gateway, f.buckets).lookOnce()
          _ <- ended(f.gateway)
        yield
          claimed.sorted shouldBe Vector(Names(0), Names(2))
          lines.asScala.count(l => l.contains(f.gateway.id.toString) && l.contains(Names(1))) shouldBe 1

  atest("two gateways that look at once run different buckets, each as many as it has room for"):
    ending: _ =>
      for
        f <- due()()
        other <- startGateway()
        _ = pausing(other)
        gateways = List(f.gateway, other)
        claims <- Future.traverse(gateways)(g => new LifecycleScheduler(g, new BucketRegistry(g.service)).lookOnce())
        // A claim that lost may take up room for a little longer, and the next one then follows the look
        _ <- eventually("each has two runs"):
          runners(f).map(runs => gateways.forall(g => runs.values.count(_ == idBytes(g.id)) == 2))
        runs <- runners(f)
        _ = gateways.foreach(goOn)
        _ <- allDone(f, Names)
        _ <- ended(gateways*)
      yield
        claims.flatten.distinct shouldBe claims.flatten
        runs should contain allElementsOf gateways.zip(claims).flatMap((g, names) => names.map(_ -> idBytes(g.id)))

  atest("a bucket whose run in another gateway began and ended since it was judged is not claimed again"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        winner <- startGateway().map(f.over)
        looks = new AtomicInteger
        // The scheduler reads the record first, then the claim
        slow = new BucketRegistry(f.gateway.service):
          override def getUnchecked(name: String): Future[Option[BucketRecord]] =
            val before =
              if looks.incrementAndGet() == 2 then winner.claim().flatMap(_ => winner.done()).map(_ => ())
              else Future.unit
            before.flatMap(_ => super.getUnchecked(name))
        claimed <- new LifecycleScheduler(f.gateway, slow).lookOnce()
      yield
        looks.get shouldBe 2
        claimed shouldBe empty

  atest("a claim that failed gives its place to the next bucket once its run no longer counts"):
    ending: _ =>
      for
        f <- due(Names.take(2))(_.copy(lifecycleParallelism = 1))
        _ = goOn(f.gateway)
        reads = new AtomicInteger
        counted = Promise[Unit]()
        failing = new BucketRegistry(f.gateway.service):
          override def getUnchecked(name: String): Future[Option[BucketRecord]] =
            if reads.incrementAndGet() == 2 then
              f.gateway.trackLifecycleRun(UUID.randomUUID(), counted.future)
              Future.failed(StopRetrying(new Exception("test: a claim that fails")))
            else
              super.getUnchecked(name)
        claimed <- new LifecycleScheduler(f.gateway, failing).lookOnce()
        _ = counted.success(())
        _ <- eventually("the other bucket had its run"):
          Future.traverse(Names.take(2))(runOf(f, _)).map(_.count(_.exists(_.state.isDone)) == 1)
      yield
        claimed shouldBe empty

  atest("the run of a gateway no longer registered is replaced"):
    ending: _ =>
      for
        f <- due(Names.take(1))()
        record <- f.buckets.getUnchecked(Names.head).map(_.get)
        _ <- setKey(client, Buckets.settingsObject(record), BucketSettings.RunKey,
          Some(running(UUID.randomUUID()).get.toByteArray))
        claimed <- new LifecycleScheduler(f.gateway, f.buckets).lookOnce()
        runs <- runners(f, Names.take(1))
        _ <- ended(f.gateway)
      yield
        claimed shouldBe Names.take(1)
        runs shouldBe Map(Names.head -> idBytes(f.gateway.id))

  atest("a started scheduler looks at once, and again, until its gateway stops"):
    ending: _ =>
      for
        f <- due(Names.take(1))(_.copy(lifecycleDay = 2.seconds))
        _ = goOn(f.gateway)
        _ = LifecycleScheduler.start(f.gateway, f.buckets)
        _ <- eventually("a run is done")(runOf(f, Names.head).map(_.exists(_.state.isDone)))
        first <- runOf(f, Names.head).map(_.get)
        _ <- eventually("a later day's is")(runOf(f, Names.head).map(_.exists(r => r.state.isDone && r != first)))
        _ = f.gateway.stop()
        _ <- eventuallySo("the runs have stopped")(f.gateway.lifecycleRunning == 0)
        _ <- waitForTransactionsToComplete()
        last <- runOf(f, Names.head)
        _ <- client.after(3.seconds)
        after <- runOf(f, Names.head)
      yield
        after shouldBe last
