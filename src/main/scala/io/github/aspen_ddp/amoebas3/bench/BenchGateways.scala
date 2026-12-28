package io.github.aspen_ddp.amoebas3.bench

import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.cleanup.CleanupDrainer
import io.github.aspen_ddp.amoebas3.codec.CleanupEntry
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, Liveness, StampRole}
import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** A gateway's liveness exited during a point: its stamp was taken over, or none committed in time */
final case class BenchGatewayExited(reason: String) extends Exception(reason)

/** The gateways of one bench point: `count` unnamed gateways of `serviceName`, fresh random ids, in this process.
  * Each takes its liveness stamp at once (forced, as no other process runs it) and, settled, starts its tasks and,
  * with `drainer`, its cleanup drainer, as `serve` does. A Liveness's `exit` does not end the process: it records the
  * reason (`exited`), which fails the point's later operations. `tuning` adjusts `BenchGateways.config` (tests
  * shorten its durations)
  */
final class BenchGateways(client: AspenClient, serviceName: String, count: Int, drainer: Boolean,
                          tuning: GatewayConfig => GatewayConfig = identity):
  private given ExecutionContext = client.clientContext

  /** Every gateway started, for `stop` */
  private val started = new ConcurrentLinkedQueue[Gateway]()
  /** The settle periods not yet over, failed by an exit */
  private val settling = new ConcurrentLinkedQueue[Promise[Unit]]()
  private val exit = new AtomicReference[Option[String]](None)
  private val drainersStarted = new AtomicBoolean(false)
  @volatile private var running: Vector[(Gateway, AspenBackend, BucketRegistry)] = Vector.empty

  /** Starts the gateways; completes once every one has settled and started its background work */
  def start(): Future[Unit] =
    Future.traverse((0 until count).toList)(_ => startOne()).map: gateways =>
      running = gateways.toVector

  private def startOne(): Future[(Gateway, AspenBackend, BucketRegistry)] =
    val config = tuning(BenchGateways.config(serviceName, UUID.randomUUID()))
    Gateway.start(client, config, resume = false).flatMap: gateway =>
      started.add(gateway)
      val buckets = new BucketRegistry(gateway.service)
      val settled = Promise[Unit]()
      settling.add(settled)
      exit.get().foreach(reason => settled.tryFailure(BenchGatewayExited(reason)))
      val liveness = new Liveness(gateway, StampRole.Own(force = true), exited).start: () =>
        settled.tryComplete(Try:
          gateway.executor.resumeTasks()
          if drainer then
            CleanupDrainer.start(gateway, buckets)
          ())
      liveness.flatMap(_ => settled.future).map(_ => (gateway, new AspenBackend(gateway, buckets), buckets))

  private def exited(reason: String): Unit =
    if exit.compareAndSet(None, Some(reason)) then
      scribe.error(s"A bench gateway's liveness exited, failing the point: $reason")
    settling.asScala.foreach(_.tryFailure(BenchGatewayExited(reason)))

  /** Why a gateway's liveness exited, if one did */
  def exitReason: Option[String] = exit.get()

  /** The gateway writer `writer` uses: gateway `writer % count` */
  def gateway(writer: Int): Gateway = running(writer % count)._1

  /** The bucket registry of `gateway(writer)` */
  def registry(writer: Int): BucketRegistry = running(writer % count)._3

  /** Starts the cleanup drainers of gateways started without (`drainer` false), so they free what they queued: for
    * after the measurement. Once only. An entry is due once `clock` has reached its due time
    */
  def startDrainers(clock: () => Long = () => System.currentTimeMillis()): Unit =
    if !drainer && drainersStarted.compareAndSet(false, true) then
      running.foreach((g, _, buckets) => CleanupDrainer.start(g, buckets, clock))

  /** The backend writer `writer` uses, over `gateway(writer)` */
  def backend(writer: Int): AspenBackend = running(writer % count)._2

  /** Waits until no gateway's queues hold an entry that frees data (`BenchGateways.freesData`, read by `read`),
    * polling, at most `bound`. The entries left then, 0 once drained; None when the last read of the queues failed,
    * so what is left is unknown
    */
  def drained(bound: FiniteDuration, read: Gateway => Future[Long] = BenchGateways.dataEntries): Future[Option[Long]] =
    val deadline = bound.fromNow
    def poll(): Future[Option[Long]] =
      Future.traverse(running.toList)((g, _, _) => read(g))
        .map(counts => Some(counts.sum))
        .recover:
          case err =>
            scribe.warn(s"A bench gateway's queue could not be read: $err")
            None
        .flatMap: left =>
          if left.contains(0L) || deadline.isOverdue() then Future.successful(left)
          else client.after(BenchGateways.DrainPoll).flatMap(_ => poll())
    poll()

  /** Stops every gateway started (`Gateway.stop`): their liveness, tasks and drainers stop with them */
  def stop(): Unit =
    Iterator.continually(started.poll()).takeWhile(_ != null).foreach(_.stop())

object BenchGateways:
  /** How often `drained` reads the queues */
  val DrainPoll: FiniteDuration = 250.millis

  /** The entries that free data: a point's teardown waits for them, or its stopped gateway would never free it.
    * PurgeInFlight and PurgeTombstone free none (they are due after `IndexEntries.TombstonePurgeDelay`, a minute)
    */
  def freesData(entry: CleanupEntry): Boolean =
    import CleanupEntry.Entry
    entry.entry match
      case _: Entry.FreeData | _: Entry.FreeObject | _: Entry.FreeTree | _: Entry.FreeUploadRemainder |
          _: Entry.FreeReplacedTree => true
      case _ => false

  /** The tombstones that the entries of `gateway`'s queues purge, by settled walks */
  def queuedTombstones(gateway: Gateway): Future[Long] =
    given ExecutionContext = gateway.service.client.clientContext
    queueValues(gateway, deadlinePerRead = true).map(_.iterator.map(purged(_).toLong).sum)

  /** Whether an entry of `gateway`'s queues purges tombstones: settled walks that end at the first. While there are
    * some it reads little, and so hardly slows the drain it watches
    */
  def holdsTombstones(gateway: Gateway): Future[Boolean] =
    given ExecutionContext = gateway.service.client.clientContext
    @volatile var found = false
    Future.traverse(queues): queue =>
      gateway.cleanupQueue(queue, deadlinePerRead = true).foreach(
        (_, _, vs) =>
          if purged(vs) > 0 then found = true
          Future.unit,
        () => found)
    .map(_ => found)

  private def purged(vs: ValueState): Int = CleanupEntry.parseFrom(vs.value.bytes).getPurgeTombstone.keys.size

  /** The entries of `gateway`'s queues that free data, by settled walks */
  def dataEntries(gateway: Gateway): Future[Long] =
    given ExecutionContext = gateway.service.client.clientContext
    queueValues(gateway).map(_.count(vs => freesData(CleanupEntry.parseFrom(vs.value.bytes))).toLong)

  private val queues = (0 until Gateway.CleanupQueues).toList

  /** The values of `gateway`'s queues, by settled walks that go on past a node the drain removes under them. A walk
    * only logs a failure of its callback, so callers parse the values after it
    */
  private def queueValues(gateway: Gateway, deadlinePerRead: Boolean = false): Future[Vector[ValueState]] =
    given ExecutionContext = gateway.service.client.clientContext
    Future.traverse(queues): queue =>
      val values = Vector.newBuilder[ValueState]
      gateway.cleanupQueue(queue, deadlinePerRead = deadlinePerRead).foreach: (_, _, vs) =>
        values += vs
        Future.unit
      .map(_ => values.result())
    .map(_.flatten.toVector)

  /** The gateways' configuration. They rewrite no object: a benchmark measures its own requests only */
  def config(serviceName: String, id: UUID): GatewayConfig =
    GatewayConfig(serviceName, id, stampInterval = 2.seconds, dataGracePeriod = 5.seconds,
      cleanupPollInterval = 1.second, repackMinSavings = 100)
