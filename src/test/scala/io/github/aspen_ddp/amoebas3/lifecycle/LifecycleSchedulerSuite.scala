package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSettings, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, LifecycleRun}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.google.protobuf.ByteString

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.{Duration, DurationInt}
import scala.jdk.CollectionConverters.*

/** Which buckets are due a run, and the looks that claim them */
class LifecycleSchedulerSuite extends LifecycleFixtures:
  private val All = expire("all", "")

  private def idBytes(id: UUID): ByteString = ByteString.copyFrom(uuid2byte(id))

  private val Names = Vector.tabulate(5)(n => s"bucket-$n")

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

  atest("a look claims due buckets while the gateway has room, and once their runs are done none of today's"):
    ending: _ =>
      for
        f <- due()()
        scheduler = new LifecycleScheduler(f.gateway, f.buckets)
        first <- scheduler.lookOnce()
        runs <- runners(f)
        second <- scheduler.lookOnce()
        _ <- ended(f.gateway)
        _ = f.gateway.cleanupLag = () => 1.day
        third <- scheduler.lookOnce()
        _ <- ended(f.gateway)
        fourth <- scheduler.lookOnce()
        _ <- ended(f.gateway)
        fifth <- scheduler.lookOnce()
      yield
        first should have size 2
        runs shouldBe first.map(_ -> idBytes(f.gateway.id)).toMap
        second shouldBe empty
        third should have size 2
        fourth should have size 1
        (first ++ third ++ fourth).sorted shouldBe Names
        fifth shouldBe empty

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

  atest("two gateways that look at once claim different buckets, each as many as it has room for"):
    ending: _ =>
      for
        f <- due()()
        other <- startGateway()
        _ = pausing(other)
        gateways = List(f.gateway, other)
        claims <- Future.traverse(gateways)(g => new LifecycleScheduler(g, new BucketRegistry(g.service)).lookOnce())
        runs <- runners(f)
        _ <- ended(gateways*)
      yield
        claims.map(_.size) shouldBe List(2, 2)
        claims.flatten.distinct should have size 4
        runs shouldBe gateways.zip(claims).flatMap((g, names) => names.map(_ -> idBytes(g.id))).toMap

  atest("a bucket whose run in another gateway began and ended since it was judged is not claimed again"):
    ending: _ =>
      for
        f <- lifecycleSetup(All)()
        winner <- startGateway().map(f.over)
        looks = new AtomicInteger
        // The look itself reads no record by name: the first to is the claim
        slow = new BucketRegistry(f.gateway.service):
          override def getUnchecked(name: String): Future[Option[BucketRecord]] =
            val before =
              if looks.incrementAndGet() == 1 then winner.claim().flatMap(_ => winner.done()).map(_ => ())
              else Future.unit
            before.flatMap(_ => super.getUnchecked(name))
        claimed <- new LifecycleScheduler(f.gateway, slow).lookOnce()
      yield
        looks.get shouldBe 1
        claimed shouldBe empty

  atest("a claim that failed takes no room from the next, though its run still counts"):
    ending: _ =>
      for
        f <- due(Names.take(2))(_.copy(lifecycleParallelism = 1))
        calls = new AtomicInteger
        failing = new BucketRegistry(f.gateway.service):
          override def getUnchecked(name: String): Future[Option[BucketRecord]] =
            if calls.incrementAndGet() == 1 then
              f.gateway.trackLifecycleRun(UUID.randomUUID(), Future.never)
              Future.failed(StopRetrying(new Exception("test: a claim that fails")))
            else
              super.getUnchecked(name)
        claimed <- new LifecycleScheduler(f.gateway, failing).lookOnce()
        runs <- runners(f, Names.take(2))
        _ = goOn(f.gateway)
        _ <- eventuallySo("the run has ended")(f.gateway.lifecycleRunning == 1)
      yield
        claimed should have size 1
        runs.keySet shouldBe claimed.toSet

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
