package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.cleanup.InFlightSweep
import io.github.aspen_ddp.amoebas3.codec.InFlightEntry
import io.github.aspen_ddp.amoebas3.objects.SeamStore
import io.github.aspen_ddp.amoebas3.repack.RepackFixtures
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, GetObjectRequest, PutObjectRequest}
import io.github.aspen_ddp.aspen.PinAudit
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, DurationLong, FiniteDuration}
import scala.util.{Random, Success}

/** The looks are made by hand, by a clock that only the tests move, but for the settle periods, which are real. A
  * gateway without a `Liveness` stands for a dead process, or with stamps of `foreignStamp` for one that lives. Dead
  * gateways recorded an interval of 200 ms; a caretaker stamps every 2 s, as one that stalls for two intervals, on a
  * loaded machine, gives the gateway up
  */
class CaretakerSuite extends RepackFixtures:
  private val DeadInterval = 200.millis
  private val TakeOverAfter = 1000L
  /** Above the inline limit, so an object of several is staged across transactions */
  private val Segment = 4096 + 1

  private val NoWork: (Gateway, BucketRegistry) => Unit = (_, _) => ()

  /** The gateways a test started, stopped as it ends */
  private val started = new ConcurrentLinkedQueue[Gateway]()

  /** `body` under an audit, its gateways stopped once it completes: no stamp runs while the test waits for its
    * transactions
    */
  private def ending[A](body: PinAudit => Future[A]): Future[A] =
    audited(body).transform: outcome =>
      Iterator.continually(started.poll()).takeWhile(_ != null).foreach(_.stop())
      outcome

  /** A caretaker of `gateway` by a clock of its own, its loop not started */
  private class Watcher(val gateway: Gateway,
                        background: (Gateway, BucketRegistry) => Unit = NoWork,
                        startGateway: Option[GatewayConfig => Future[Gateway]] = None):
    @volatile var now = 0L
    val caretaker: Caretaker = startGateway match
      case Some(start) => new Caretaker(gateway, background, () => now, start)
      case None => new Caretaker(gateway, background, () => now)

    /** A look `millis` later */
    def lookAfter(millis: Long): Future[Option[UUID]] =
      now += millis
      caretaker.look()

    def keeps: Set[UUID] = caretaker.caretaken.keySet

    /** Waits until this caretaker's stamp is on `other` */
    def holds(other: Gateway): Future[Unit] =
      eventually(s"${gateway.id} holds the stamp of ${other.id}"):
        caretakerOf(other).map(_.contains(gateway.id))

  /** Sweeps every second: a retirement that collides with a stamp is left for the next sweep */
  private def configured(c: GatewayConfig): GatewayConfig =
    c.copy(stampInterval = 2.seconds, takeOverAfter = TakeOverAfter.millis, dataGracePeriod = 500.millis,
      cleanupPollInterval = 100.millis, inFlightSweepInterval = 1.second)

  private def newGateway(f: RepackFixture, id: UUID = UUID.randomUUID()): Future[Gateway] =
    f.another(c => configured(c).copy(gatewayId = id)).map: g =>
      started.add(g.gateway)
      g.gateway

  /** The gateway of a process that died: stamped, unless `stamped` is false, and stopped */
  private def deadGateway(f: RepackFixture, id: UUID = UUID.randomUUID(), stamped: Boolean = true): Future[Gateway] =
    for
      g <- newGateway(f, id)
      _ <- if stamped then StampFixtures.foreignStamp(g, DeadInterval) else Future.unit
    yield
      g.stop()
      g

  /** The first gateway of a service, which a test ends with: `setup` started it */
  private def service(): Future[RepackFixture] =
    setup(configure = configured).map: f =>
      started.add(f.gateway)
      f

  private def caretakerOf(g: Gateway): Future[Option[UUID]] =
    Liveness.read(g.service, g.stateObject).map(_.flatMap(s => Liveness.caretakerOf(s._1)))

  /** Waits (real time, up to `limit`) until `cond` holds */
  private def eventually(what: String, limit: FiniteDuration = 30.seconds)(cond: => Future[Boolean]): Future[Unit] =
    val until = System.nanoTime() + limit.toNanos
    def loop(): Future[Unit] =
      cond.flatMap: holds =>
        if holds then Future.unit
        else if System.nanoTime() > until then Future.failed(new AssertionError(s"Never happened: $what"))
        else client.after(20.millis).flatMap(_ => loop())
    loop()

  private def eventuallySo(what: String)(cond: => Boolean): Future[Unit] = eventually(what)(Future.successful(cond))

  /** An id that comes before those of a larger `rank` in the registry */
  private def idOfRank(rank: Int): UUID = new UUID(rank.toLong, UUID.randomUUID().getLeastSignificantBits)

  private def bytesOf(n: Int): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(1).nextBytes(b)
    b

  /** A body serving two segments, then waiting for `gate`; `reading` completes once it waits */
  private class PausingStream(bytes: Array[Byte]) extends ByteStream:
    val reading = Promise[Unit]()
    val gate = Promise[Unit]()
    private val inner = ByteStream(bytes.grouped(Segment).toSeq*)
    private val reads = new AtomicInteger(0)
    def read(): Future[Option[ByteBuffer]] =
      if reads.incrementAndGet() <= 2 then
        inner.read()
      else
        reading.trySuccess(())
        gate.future.flatMap(_ => inner.read())
    def cancel(): Unit = inner.cancel()

  private def putRequest(key: String, bytes: Array[Byte], body: ByteStream): PutObjectRequest =
    val md5 = MessageDigest.getInstance("MD5").digest(bytes)
    PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, body,
      Future.successful(BodyDigests(bytes.length, md5, None)), Owner)

  private def store(g: Gateway, f: RepackFixture): SeamStore = new SeamStore(g, f.buckets, Segment, 256)

  private def inFlight(g: Gateway): Future[List[InFlightEntry]] =
    g.inFlight().foldLeft(List.empty[InFlightEntry]): (acc, contents) =>
      acc ++ contents.values.map(vs => InFlightEntries.parse(vs.value.bytes))

  private def liveEntries(g: Gateway): Future[Int] = inFlight(g).map(_.count(!_.value.isTombstone))

  /** Queues in `g` a purge of no entry, due at once */
  private def queuePurge(g: Gateway): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      tx.replaySafe("test: a purge of no entry under a new key")
      g.prepareQueue(InFlightEntries.purge(g.id, UUID.randomUUID()), System.currentTimeMillis())

  private def nothingDue(g: Gateway): Future[Boolean] =
    queued(g).map(_.forall(_._1 > System.currentTimeMillis()))

  atest("a gateway that stamps is never taken over"):
    ending: _ =>
      for
        f <- service()
        other <- newGateway(f)
        w = Watcher(f.gateway)
        looks <- (1 to 8).foldLeft(Future.successful(List.empty[Option[UUID]])): (done, _) =>
          for
            acc <- done
            _ <- StampFixtures.foreignStamp(other, DeadInterval)
            found <- w.lookAfter(10 * TakeOverAfter)
          yield acc :+ found
      yield
        looks should contain only None
        w.keeps shouldBe empty

  atest("a still stamp is taken over after takeOverAfter, and not before"):
    ending: _ =>
      for
        f <- service()
        dead <- deadGateway(f)
        w = Watcher(f.gateway)
        first <- w.lookAfter(0)
        before <- w.lookAfter(TakeOverAfter - 1)
        at <- w.lookAfter(1)
        _ <- w.holds(dead)
        kept = w.keeps
        again <- w.lookAfter(100 * TakeOverAfter)
      yield
        first shouldBe None
        before shouldBe None
        at shouldBe Some(dead.id)
        kept shouldBe Set(dead.id)
        // Already looked after
        again shouldBe None

  atest("a stamp that records a long interval is given three of them"):
    ending: _ =>
      for
        f <- service()
        dead <- newGateway(f)
        _ <- StampFixtures.foreignStamp(dead, 2.seconds)
        _ = dead.stop()
        w = Watcher(f.gateway)
        first <- w.lookAfter(0)
        before <- w.lookAfter(5999)
        at <- w.lookAfter(1)
      yield
        List(first, before, at) shouldBe List(None, None, Some(dead.id))

  atest("a gateway that never stamped is taken over"):
    ending: _ =>
      for
        f <- service()
        dead <- deadGateway(f, stamped = false)
        w = Watcher(f.gateway)
        first <- w.lookAfter(0)
        before <- w.lookAfter(TakeOverAfter - 1)
        at <- w.lookAfter(1)
        _ <- w.holds(dead)
      yield
        List(first, before, at) shouldBe List(None, None, Some(dead.id))

  atest("a dead gateway's queue, abandoned upload, bucket deletion and waiting rewrite are finished"):
    ending: _ =>
      val sizes = Seq(5 * MiB, 5 * MiB, 1000)
      val body = PausingStream(bytesOf(4 * Segment))
      val scanning = Promise[Unit]()
      for
        f <- service()
        dying = f.gateway
        _ <- f.upload("k", sizes*)
        _ <- queuePurge(dying)
        _ = store(dying, f).put(putRequest("abandoned", bytesOf(4 * Segment), body))
        _ <- body.reading.future
        _ <- f.buckets.create("bucket-b", Owner)
        _ = dying.beforeScanPage = _ =>
          scanning.trySuccess(())
          Future.never
        _ = f.buckets.delete("bucket-b", dying, Authorize.Always)
        _ <- scanning.future
        _ = dying.stop()
        waiting <- f.waitingEntries
        live <- liveEntries(dying)
        w <- newGateway(f).map(Watcher(_, BackgroundWork.start))
        _ <- w.lookAfter(0)
        taken <- w.lookAfter(TakeOverAfter)
        _ <- eventually("the dead gateway's work is finished", 60.seconds):
          for
            bucket <- f.buckets.getUnchecked("bucket-b")
            rewrites <- f.waitingEntries
            uploads <- liveEntries(dying)
            drained <- nothingDue(dying)
          yield bucket.isEmpty && rewrites.isEmpty && uploads == 0 && drained
        read <- f.bytes("k")
      yield
        waiting.size shouldBe 1
        live shouldBe 1
        taken shouldBe Some(dying.id)
        w.keeps shouldBe Set(dying.id)
        read.sameElements(content(sizes*)) shouldBe true

  atest("of two caretakers one takes a dead gateway; a look takes over one of two dead gateways"):
    ending: _ =>
      for
        f <- service()
        other <- newGateway(f)
        dead <- deadGateway(f)
        // Neither starts it before both have begun: both saw the same stamp
        begun = new AtomicInteger(0)
        both = Promise[Unit]()
        gaveUp = new AtomicInteger(0)
        start = (config: GatewayConfig) =>
          if begun.incrementAndGet() == 2 then
            both.success(())
          both.future.flatMap(_ => OtherProcess.of(dead, config)).map: g =>
            g.onStop(() => gaveUp.incrementAndGet())
            g
        watchers = List(f.gateway, other).map(Watcher(_, startGateway = Some(start)))
        alive = () => Future.traverse(List(f.gateway, other))(StampFixtures.foreignStamp(_, DeadInterval))
        _ <- alive()
        _ <- Future.traverse(watchers)(_.lookAfter(0))
        _ <- alive()
        looks <- Future.traverse(watchers)(_.lookAfter(TakeOverAfter))
        _ <- eventually("one of them holds the stamp, and the other gave up"):
          caretakerOf(dead).map(_.isDefined && gaveUp.get == 1)
        by <- caretakerOf(dead)
        keepers = watchers.filter(_.keeps == Set(dead.id)).map(_.gateway.id)
        idle = watchers.count(_.keeps.isEmpty)
        skips = watchers.map(_.caretaker.skipped)
        _ = watchers.foreach(_.gateway.stop())
        // Two dead gateways, beside the three above, which this caretaker is not to see dead
        g <- service2(f)
        two <- Future.traverse(List(1, 2))(_ => deadGateway(g))
        w = Watcher(g.gateway)
        _ <- w.lookAfter(0)
        first <- w.lookAfter(TakeOverAfter)
        second <- w.lookAfter(0)
        third <- w.lookAfter(0)
        _ <- Future.traverse(two)(w.holds)
      yield
        looks shouldBe List(Some(dead.id), Some(dead.id))
        keepers shouldBe by.toList
        idle shouldBe 1
        // Losing the race is no failure: neither is backed off
        skips shouldBe List(Map.empty, Map.empty)
        watchers.filter(_.keeps.nonEmpty) shouldBe empty
        first should not be None
        second should not be None
        Set(first, second).flatten shouldBe two.map(_.id).toSet
        third shouldBe None
        w.keeps shouldBe two.map(_.id).toSet

  /** A gateway of another service */
  private def service2(f: RepackFixture): Future[RepackFixture] =
    for
      s <- newService("s3-other")
      g <- f.another(c => configured(c).copy(serviceName = "s3-other"))
    yield
      started.add(g.gateway)
      new RepackFixture(g.gateway, new BucketRegistry(s), Segment):
        override def another(configure: GatewayConfig => GatewayConfig): Future[RepackFixture] =
          f.another(c => configure(c).copy(serviceName = "s3-other"))

  atest("a slow gateway's running upload fails Retired and its late queue entry is handled"):
    ending: _ =>
      val bytes = bytesOf(4 * Segment)
      val body = PausingStream(bytes)
      for
        f <- service()
        slow <- newGateway(f)
        put = store(slow, f).put(putRequest("k", bytes, body))
        _ <- body.reading.future
        w = Watcher(f.gateway, BackgroundWork.start, Some(OtherProcess.of(slow, _)))
        _ <- w.lookAfter(0)
        taken <- w.lookAfter(TakeOverAfter)
        _ <- eventually("the upload is retired")(liveEntries(slow).map(_ == 0))
        _ = body.gate.success(())
        err <- put.failed
        _ <- queuePurge(slow)
        _ <- eventually("the late entry is handled")(nothingDue(slow))
        entries <- inFlight(slow)
      yield
        taken shouldBe Some(slow.id)
        err shouldBe S3Error.ServiceUnavailable()
        entries.flatMap(_.value.tombstone).map(_.committed) shouldBe List(false)

  atest("a commit racing the caretaker's sweep either commits or is retired, never both"):
    ending: _ =>
      val bytes = bytesOf(4 * Segment)
      val atCommit = Promise[Unit]()
      val gate = Promise[Unit]()
      val swept = Promise[Int]()
      for
        f <- service()
        slow <- newGateway(f)
        writing = store(slow, f)
        _ = writing.beforeIndexWrite = () =>
          atCommit.trySuccess(())
          gate.future
        put = writing.put(putRequest("k", bytes, ByteStream(bytes)))
        _ <- atCommit.future
        sweep = (g: Gateway, _: BucketRegistry) =>
          swept.completeWith(InFlightSweep(g).sweepOnce())
          gate.success(())
          ()
        w = Watcher(f.gateway, sweep, Some(OtherProcess.of(slow, _)))
        _ <- w.lookAfter(0)
        _ <- w.lookAfter(TakeOverAfter)
        retired <- swept.future
        outcome <- put.transform(Success(_))
        entries <- inFlight(slow)
        read <- writing.get(GetObjectRequest(Authorize.Always, Bucket, "k"))
          .flatMap(d => ByteStream.readAll(d.body, 16 << 20)).transform(Success(_))
      yield
        retired shouldBe (if outcome.isSuccess then 0 else 1)
        entries.flatMap(_.value.tombstone).map(_.committed) shouldBe List(outcome.isSuccess)
        if outcome.isSuccess then
          read.get.sameElements(bytes) shouldBe true
        else
          outcome.failed.get shouldBe S3Error.ServiceUnavailable()
          read.failed.get shouldBe a[S3Error.NoSuchKey]

  atest("a caretaker that dies leaves both gateways to a third"):
    ending: _ =>
      for
        f <- service()
        dead <- deadGateway(f)
        dying <- newGateway(f)
        _ <- Liveness(dying, StampRole.Own(force = false), _ => ()).start(() => ())
        _ <- StampFixtures.foreignStamp(f.gateway, DeadInterval)
        w = Watcher(dying)
        _ <- w.lookAfter(0)
        _ <- StampFixtures.foreignStamp(f.gateway, DeadInterval)
        taken <- w.lookAfter(TakeOverAfter)
        _ <- w.holds(dead)
        _ = dying.stop()
        // The stamps under way when it died
        _ <- waitForTransactionsToComplete()
        third = Watcher(f.gateway)
        // Each look is past three of the caretaker's intervals. A stamp may still have moved once
        looks <- (1 to 5).foldLeft(Future.successful(List.empty[Option[UUID]])): (done, _) =>
          done.flatMap(acc => third.lookAfter(10 * TakeOverAfter).map(acc :+ _))
        _ <- third.holds(dead)
        _ <- third.holds(dying)
      yield
        taken shouldBe Some(dead.id)
        w.keeps shouldBe empty
        looks.head shouldBe None
        looks.flatten.toSet shouldBe Set(dead.id, dying.id)
        looks.flatten.size shouldBe 2
        third.keeps shouldBe Set(dead.id, dying.id)

  atest("a caretaker that loses the stamp stops that gateway only, and can take it over again later"):
    ending: _ =>
      val ownStopped = new AtomicInteger(0)
      val caretakenStopped = new AtomicInteger(0)
      // The gateway's own process writes its stamp, though the caretaker's stamps may collide with that
      def returns(g: Gateway): Future[Unit] =
        StampFixtures.foreignStamp(g, DeadInterval).map(_ => ()).recoverWith(_ => returns(g))
      for
        f <- service()
        _ = f.gateway.onStop(() => ownStopped.incrementAndGet())
        dead <- deadGateway(f)
        w = Watcher(f.gateway)
        _ <- w.lookAfter(0)
        _ <- w.lookAfter(TakeOverAfter)
        _ <- w.holds(dead)
        caretaken = w.caretaker.caretaken(dead.id)
        _ = caretaken.onStop(() => caretakenStopped.incrementAndGet())
        _ <- returns(dead)
        _ <- eventuallySo("the caretaker gave the gateway up")(w.keeps.isEmpty)
        stopped = (caretakenStopped.get, ownStopped.get, Gateway.lookup(dead.id))
        seen <- w.lookAfter(0)
        before <- w.lookAfter(TakeOverAfter - 1)
        again <- w.lookAfter(1)
        _ <- w.holds(dead)
      yield
        stopped shouldBe (1, 0, None)
        w.caretaker.skipped shouldBe empty
        List(seen, before, again) shouldBe List(None, None, Some(dead.id))

  atest("a gateway with a damaged state object does not keep another from being taken over"):
    ending: _ =>
      for
        f <- service()
        malformed <- deadGateway(f, idOfRank(1))
        _ <- setKey(client, malformed.stateObject, Gateway.ExecutorKey, None)
        unparsable <- deadGateway(f, idOfRank(2))
        _ <- StampFixtures.damageStamp(unparsable)
        lost <- deadGateway(f, idOfRank(3))
        _ <- StampFixtures.deleteStateObject(lost)
        _ <- waitForTransactionsToComplete()
        sound <- deadGateway(f, idOfRank(4))
        w = Watcher(f.gateway)
        _ <- w.lookAfter(0)
        first <- w.lookAfter(TakeOverAfter)
        _ <- eventuallySo("the take-over failed")(w.caretaker.skipped.nonEmpty)
        firstSkip = w.caretaker.skipped
        second <- w.lookAfter(0)
        _ <- w.holds(sound)
        // Backed off for 5 s, then for 10 s
        early <- w.lookAfter(4999)
        retried <- w.lookAfter(1)
        _ <- eventuallySo("the second take-over failed")(w.caretaker.skipped != firstSkip)
      yield
        first shouldBe Some(malformed.id)
        firstSkip shouldBe Map(malformed.id -> (TakeOverAfter + 5000))
        second shouldBe Some(sound.id)
        early shouldBe None
        retried shouldBe Some(malformed.id)
        w.caretaker.skipped shouldBe Map(malformed.id -> (TakeOverAfter + 15000))
        w.keeps shouldBe Set(sound.id)

  atest("reads that fail for longer than takeOverAfter do not make a live gateway dead"):
    ending: _ =>
      val failing = (_: UUID) => Future.failed(new Exception("test: the read fails"))
      for
        f <- service()
        other <- newGateway(f)
        _ <- StampFixtures.foreignStamp(other, DeadInterval)
        w = Watcher(f.gateway)
        first <- w.lookAfter(0)
        _ = w.caretaker.beforeRead = failing
        failed <- w.lookAfter(5 * TakeOverAfter)
        failedAgain <- w.lookAfter(5 * TakeOverAfter)
        // It stamped meanwhile, unseen
        _ <- StampFixtures.foreignStamp(other, DeadInterval)
        _ = w.caretaker.beforeRead = _ => Future.unit
        healed <- w.lookAfter(1)
        before <- w.lookAfter(TakeOverAfter - 1)
        // A failed read leaves what was seen: it does not begin the wait anew
        _ = w.caretaker.beforeRead = failing
        failedLast <- w.lookAfter(1)
        _ = w.caretaker.beforeRead = _ => Future.unit
        dead <- w.lookAfter(0)
      yield
        List(first, failed, failedAgain, healed, before, failedLast) should contain only None
        dead shouldBe Some(other.id)

  atest("a gateway removed between the look and the take-over is not registered again"):
    ending: _ =>
      for
        f <- service()
        dead <- deadGateway(f)
        s = f.gateway.service
        key = Key(uuid2byte(dead.id))
        attempts = new AtomicInteger(0)
        removing = (config: GatewayConfig) =>
          attempts.incrementAndGet()
          for
            held <- s.tree(ServiceTree.Gateways).get(key)
            _ <- client.transact: tx =>
              given Transaction = tx
              s.tree(ServiceTree.Gateways, settled = false)
                .prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> held.get.revision))
            started <- Caretaker.startExisting(client, config)
          yield started
        w = Watcher(f.gateway, startGateway = Some(removing))
        _ <- w.lookAfter(0)
        taken <- w.lookAfter(TakeOverAfter)
        _ <- eventually("the gateway is removed")(s.tree(ServiceTree.Gateways).get(key).map(_.isEmpty))
        later <- w.lookAfter(10 * TakeOverAfter)
        latest <- w.lookAfter(10 * TakeOverAfter)
        registered <- s.tree(ServiceTree.Gateways).get(key)
      yield
        taken shouldBe Some(dead.id)
        List(later, latest) should contain only None
        attempts.get shouldBe 1
        registered shouldBe None
        w.keeps shouldBe empty
        w.caretaker.skipped shouldBe empty

  atest("background work that fails to start stops that gateway only, which is then backed off"):
    ending: _ =>
      val calls = new AtomicInteger(0)
      val failing = (_: Gateway, _: BucketRegistry) =>
        calls.incrementAndGet()
        throw new IllegalStateException("test: no background work")
      for
        f <- service()
        dead <- deadGateway(f)
        w = Watcher(f.gateway, failing)
        _ <- w.lookAfter(0)
        _ <- w.lookAfter(TakeOverAfter)
        _ <- eventuallySo("the take-over failed")(w.caretaker.skipped.nonEmpty)
      yield
        calls.get shouldBe 1
        w.caretaker.skipped shouldBe Map(dead.id -> (TakeOverAfter + 5000))
        w.keeps shouldBe empty
        Gateway.lookup(dead.id) shouldBe None
        Gateway.lookup(f.gateway.id) shouldBe Some(f.gateway)

  atest("a gateway loaded after its caretaker stopped is stopped, and not stamped"):
    ending: _ =>
      val gate = Promise[Unit]()
      val stopped = Promise[Unit]()
      for
        f <- service()
        dead <- deadGateway(f)
        before <- Liveness.read(f.gateway.service, dead.stateObject)
        start = (config: GatewayConfig) =>
          for
            _ <- gate.future
            g <- Caretaker.startExisting(client, config)
          yield
            g.onStop(() => stopped.success(()))
            g
        w = Watcher(f.gateway, startGateway = Some(start))
        _ <- w.lookAfter(0)
        _ <- w.lookAfter(TakeOverAfter)
        _ = f.gateway.stop()
        _ = gate.success(())
        _ <- stopped.future
        after <- Liveness.read(f.gateway.service, dead.stateObject)
        none <- w.lookAfter(10 * TakeOverAfter)
      yield
        after.map(_._2) shouldBe before.map(_._2)
        w.keeps shouldBe empty
        none shouldBe None
