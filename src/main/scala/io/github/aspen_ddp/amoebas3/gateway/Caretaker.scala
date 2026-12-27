package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.cleanup.CleanupDrainer
import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.common.objects.{KeyValueObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.DaemonThreads

import java.util.UUID
import java.util.concurrent.{RejectedExecutionException, ScheduledThreadPoolExecutor, ThreadLocalRandom, TimeUnit}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success, Try}

object Caretaker:
  /** A caretaker for `gateway`, whose loop looks until the gateway stops. The gateway must have settled */
  def start(gateway: Gateway): Caretaker =
    val caretaker = new Caretaker(gateway)
    caretaker.startLoop()
    caretaker

  /** Starts the gateway of `config`, which must be registered, for its work to be looked after: it fails GatewayRemoved
    * if it is not, and never registers it. Its tasks are not resumed
    */
  private[amoebas3] def startExisting(client: AspenClient, config: GatewayConfig): Future[Gateway] =
    Gateway.start(client, config, resume = false, register = false)

  /** A gateway's stamp as the looks saw it: at `revision` (none: absent) ever since `since`, by the caretaker's clock
    */
  private final case class Seen(revision: Option[ObjectRevision], since: Long)

  /** A gateway whose stamp stood still long enough, at `over` */
  private final case class Dead(id: UUID, over: Option[ObjectRevision])

/** Has the process of `gateway` look after the other gateways of its service that are down: it watches their liveness
  * stamps, and runs the background work of one whose stamp stands still, until that gateway returns.
  *
  * A gateway is dead when its stamp stays at one revision, or absent, for the longer of `takeOverAfter` and three of
  * the intervals the stamp records. `clock`, which must be monotonic (milliseconds), measures that, and the backoffs
  * below; the times stamps record play no part. A stamp that cannot be read, or does not parse, is logged and changes
  * nothing of what was seen, so failing reads alone never make a gateway dead.
  *
  * A dead gateway is started here with the settings of `gateway`, but for its id and name, by `startGateway`, which
  * must neither register it nor resume its tasks. A `Liveness` then takes its stamp in the role of
  * `StampRole.Caretaker`, over the very stamp that stood still, so that of several caretakers one succeeds and a
  * gateway that returns first keeps its stamp. `background` starts its work once it has settled.
  *
  * It is kept, also with no work left, until this process loses its stamp: the gateway returned, another process took
  * it, or no stamp committed in time. That, and any failure, stops that gateway in this process and nothing else. A
  * take-over that fails is tried again after a backoff from `CleanupDrainer.FirstBackoff` doubling to `MaxBackoff`,
  * unless it failed because the stamp moved or the gateway was removed: the next looks see that.
  *
  * All of it stops with `gateway`
  */
final class Caretaker private[amoebas3] (gateway: Gateway,
                                         background: (Gateway, BucketRegistry) => Unit,
                                         clock: () => Long,
                                         startGateway: GatewayConfig => Future[Gateway]):
  import Caretaker.*

  /** A caretaker whose loop is not started, for tests that look themselves. Stops with the gateway */
  def this(gateway: Gateway,
           background: (Gateway, BucketRegistry) => Unit = BackgroundWork.start,
           clock: () => Long = () => System.nanoTime() / 1000000) =
    this(gateway, background, clock,
      Caretaker.startExisting(gateway.service.client, _))

  private val service = gateway.service

  private given ExecutionContext = service.client.clientContext

  /** A test seam: each read of a gateway's stamp waits for the future it returns; a failed one fails the read */
  @volatile private[amoebas3] var beforeRead: UUID => Future[Unit] = _ => Future.unit

  /** Runs the loop's looks. Daemon: a process exits without stopping it */
  private val scheduler =
    val s = new ScheduledThreadPoolExecutor(1, DaemonThreads.factory(s"gateway-${gateway.id}-caretaker"))
    s.setRemoveOnCancelPolicy(true)
    s

  // Guarded by `this`, which is also held while a caretaken gateway stops or its background work starts, so that the
  // work never starts for a gateway stopped here
  private var stopped = false
  private var seen = Map.empty[UUID, Seen]
  // The gateways being started, before there is a `Gateway` to hold
  private var starting = Set.empty[UUID]
  private var running = Map.empty[UUID, Gateway]
  // The gateways whose last take-over failed: when the next may begin (by `clock`), and the backoff that set it
  private var backoffs = Map.empty[UUID, (Long, FiniteDuration)]

  gateway.onStop(() => stop())

  /** The gateways this process looks after, those whose stamp it is still taking included. One whose take-over just
    * began joins them once it is loaded
    */
  def caretaken: Map[UUID, Gateway] = synchronized(running)

  /** The gateways passed over after a failed take-over, and when that ends (for tests) */
  private[gateway] def skipped: Map[UUID, Long] = synchronized(backoffs.view.mapValues(_._1).toMap)

  /** Reads the stamp of every other gateway of the service that this process does not look after, and begins the
    * take-over of at most one dead one: the first, by id, that is not backed off. Answers it, without waiting for the
    * take-over. Fails, having begun nothing, if the registry of gateways cannot be read. Looks must not overlap
    */
  def look(): Future[Option[UUID]] =
    if synchronized(stopped) then
      Future.successful(None)
    else
      for
        registered <- Gateway.registeredGateways(service)
        watched = watchedOf(registered)
        dead <- Future.traverse(watched)(observe)
      yield
        val chosen = choose(dead.flatten)
        chosen.foreach(takeOver)
        chosen.map(_.id)

  /** The gateways of `registered` to watch. Forgets what is known of those no longer registered */
  private def watchedOf(registered: List[(UUID, KeyValueObjectPointer)]): List[(UUID, KeyValueObjectPointer)] =
    val ids = registered.map(_._1).toSet
    synchronized:
      seen = seen.filter((id, _) => ids(id))
      backoffs = backoffs.filter((id, _) => ids(id))
      registered.filterNot((id, _) => id == gateway.id || busy(id))

  /** Whether this process looks after the gateway already, or begins to. Called under `this` */
  private def busy(id: UUID): Boolean = starting(id) || running.contains(id)

  /** Reads the gateway's stamp (settled) and remembers it. Answers the gateway if it is dead. Never fails */
  private def observe(id: UUID, stateObject: KeyValueObjectPointer): Future[Option[Dead]] =
    // The read shows the stamp as it was at this time or later, and a stamp is first seen when its read is back: so
    // `asked - since` is never longer than the stamp stood still
    val asked = clock()
    Future.delegate(beforeRead(id)).flatMap(_ => Liveness.read(service, stateObject)).map: stamp =>
      val revision = stamp.map(_._2)
      val still = synchronized:
        seen.get(id) match
          case Some(before) if before.revision == revision => asked - before.since
          case _ =>
            seen += id -> Seen(revision, clock())
            0L
      val limit = math.max(gateway.config.takeOverAfter.toMillis, stamp.fold(0L)(3 * _._1.intervalMillis))
      Option.when(still >= limit)(Dead(id, revision))
    .recover: err =>
      scribe.warn(s"The stamp of gateway $id could not be read, so for now it is not known whether it is down: $err")
      None

  /** The first of `dead` that may be taken over now, which then counts as being started */
  private def choose(dead: List[Dead]): Option[Dead] =
    val now = clock()
    synchronized:
      val chosen =
        if stopped then None
        else dead.find(d => !busy(d.id) && !backoffs.get(d.id).exists((until, _) => until > now))
      starting ++= chosen.map(_.id)
      chosen

  /** Starts the dead gateway here and takes its stamp, in the background. Never fails */
  private def takeOver(dead: Dead): Unit =
    val id = dead.id
    scribe.info(s"Gateway $id shows no sign of life: gateway ${gateway.id} takes over its background work")
    Future.delegate(startGateway(gateway.config.copy(gatewayId = id, gatewayName = None))).onComplete:
      case Failure(err) => ended(id, None, err)
      case Success(started) =>
        if hold(started) then
          Future.delegate:
            new Liveness(started, StampRole.Caretaker(gateway.id, dead.over), why => lost(started, why))
              .start(() => settled(started))
          .failed.foreach(ended(id, Some(started), _))

  /** Counts `started` as looked after from now on; or stops it and answers false, if this caretaker has stopped */
  private def hold(started: Gateway): Boolean = synchronized:
    starting -= started.id
    if stopped then
      started.stop()
    else
      running += started.id -> started
    !stopped

  /** Starts the background work of a gateway whose stamp this process has held for the settle period */
  private def settled(caretaken: Gateway): Unit =
    val outcome = synchronized:
      Try:
        // Stopped meanwhile, it must not start any work
        if running.get(caretaken.id).contains(caretaken) then
          background(caretaken, new BucketRegistry(service))
          backoffs -= caretaken.id
    outcome.failed.foreach(ended(caretaken.id, Some(caretaken), _))

  /** The `exit` of the Liveness of `caretaken`: its stamp cannot be held any longer */
  private def lost(caretaken: Gateway, why: String): Unit =
    if drop(caretaken) then
      scribe.info(s"Gateway ${gateway.id} no longer looks after gateway ${caretaken.id}: $why")

  /** The take-over of the gateway `id` failed with `err`: before it was loaded, or of the `started` one, which is then
    * dropped. Its next take-over is backed off, unless the stamp moved or the gateway was removed. Does nothing if
    * `started` is no longer looked after: a later take-over is not its concern
    */
  private def ended(id: UUID, started: Option[Gateway], err: Throwable): Unit = synchronized:
    val current = started match
      case Some(g) => drop(g)
      case None =>
        starting -= id
        true
    if current then
      err match
        case _: StampMoved | _: GatewayRemoved =>
          scribe.info(s"Gateway $id is not taken over: ${err.getMessage}")
        case _ =>
          val delay = backoffs.get(id).map((_, last) => (last * 2).min(CleanupDrainer.MaxBackoff))
            .getOrElse(CleanupDrainer.FirstBackoff)
          backoffs += id -> (clock() + delay.toMillis, delay)
          scribe.warn(s"The take-over of gateway $id failed; it is tried again in $delay at the soonest: $err", err)

  /** Stops `caretaken` and no longer looks after it. Answers false, having done nothing, if this process does not look
    * after that very instance: it was stopped before, and another stop would release the claim of a later one
    */
  private def drop(caretaken: Gateway): Boolean = synchronized:
    val current = running.get(caretaken.id).contains(caretaken)
    if current then
      // Stopped first: once it is gone from `running` the gateway can be started again
      caretaken.stop()
      running -= caretaken.id
    current

  /** Stops the loop and every gateway looked after. One being started stops once it has (`hold`) */
  private def stop(): Unit = synchronized:
    stopped = true
    scheduler.shutdownNow()
    running.values.foreach(drop)

  /** Looks at once, and again a quarter of `takeOverAfter` after each look ends, give or take a tenth, so that the
    * looks of several gateways do not keep in step. A look that fails is logged
    */
  private def startLoop(): Unit = schedule(0)

  private def schedule(delayMillis: Long): Unit =
    try scheduler.schedule((() => loopLook()): Runnable, delayMillis, TimeUnit.MILLISECONDS)
    catch case _: RejectedExecutionException => ()

  private def loopLook(): Unit =
    Future.delegate(look()).onComplete: outcome =>
      outcome.failed.foreach: err =>
        scribe.warn(s"Gateway ${gateway.id} could not look for gateways that are down: $err", err)
      val jitter = ThreadLocalRandom.current().nextDouble(0.9, 1.1)
      schedule((gateway.config.takeOverAfter.toMillis * jitter / 4).toLong)
