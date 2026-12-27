package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.repack.RepackFixtures
import io.github.aspen_ddp.aspen.PinAudit
import io.github.aspen_ddp.aspen.client.Transaction

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, DurationLong, FiniteDuration}

/** What the suites of gateways that are down share: dead gateways, and caretakers whose looks are made by hand */
trait CaretakingFixtures extends RepackFixtures:
  protected val DeadInterval = 200.millis
  protected val TakeOverAfter = 1000L

  protected val NoWork: (Gateway, BucketRegistry) => Unit = (_, _) => ()

  /** The gateways a test started, stopped as it ends */
  protected val started = new ConcurrentLinkedQueue[Gateway]()

  /** `body` under an audit, its gateways stopped once it completes: no stamp runs while the test waits for its
    * transactions
    */
  protected def ending[A](body: PinAudit => Future[A]): Future[A] =
    audited(body).transform: outcome =>
      Iterator.continually(started.poll()).takeWhile(_ != null).foreach(_.stop())
      outcome

  /** A caretaker of `gateway` by a clock of its own, its loop not started */
  protected class Watcher(val gateway: Gateway,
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
  protected def configured(c: GatewayConfig): GatewayConfig =
    c.copy(stampInterval = 2.seconds, takeOverAfter = TakeOverAfter.millis, dataGracePeriod = 500.millis,
      cleanupPollInterval = 100.millis, inFlightSweepInterval = 1.second)

  protected def newGateway(f: RepackFixture, id: UUID = UUID.randomUUID(),
                           name: Option[String] = None): Future[Gateway] =
    f.another(c => configured(c).copy(gatewayId = id, gatewayName = name)).map: g =>
      started.add(g.gateway)
      g.gateway

  /** The gateway of a process that died: stamped, unless `stamped` is false, and stopped */
  protected def deadGateway(f: RepackFixture, id: UUID = UUID.randomUUID(), stamped: Boolean = true,
                            name: Option[String] = None): Future[Gateway] =
    for
      g <- newGateway(f, id, name)
      _ <- if stamped then StampFixtures.foreignStamp(g, DeadInterval) else Future.unit
    yield
      g.stop()
      g

  /** The first gateway of a service, which a test ends with: `setup` started it */
  protected def service(): Future[RepackFixture] =
    setup(configure = configured).map: f =>
      started.add(f.gateway)
      f

  protected def caretakerOf(g: Gateway): Future[Option[UUID]] =
    Liveness.read(g.service, g.stateObject).map(_.flatMap(s => Liveness.caretakerOf(s._1)))

  /** Waits (real time, up to `limit`) until `cond` holds */
  protected def eventually(what: String, limit: FiniteDuration = 30.seconds)(cond: => Future[Boolean])
      : Future[Unit] =
    val until = System.nanoTime() + limit.toNanos
    def loop(): Future[Unit] =
      cond.flatMap: holds =>
        if holds then Future.unit
        else if System.nanoTime() > until then Future.failed(new AssertionError(s"Never happened: $what"))
        else client.after(20.millis).flatMap(_ => loop())
    loop()

  protected def eventuallySo(what: String)(cond: => Boolean): Future[Unit] = eventually(what)(Future.successful(cond))

  /** Queues in `g` a purge of no entry, due at once */
  protected def queuePurge(g: Gateway): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      tx.replaySafe("test: a purge of no entry under a new key")
      g.prepareQueue(InFlightEntries.purge(g.id, UUID.randomUUID()), System.currentTimeMillis())
