package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.codec.GatewayStamp
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.{Insert, KeyValueObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}
import io.github.aspen_ddp.aspen.common.util.{DaemonThreads, byte2uuid, uuid2byte}

import com.google.protobuf.ByteString

import java.util.UUID
import java.util.concurrent.{RejectedExecutionException, ScheduledFuture, ScheduledThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success}

/** Another process stamped gateway `id` while this one watched its stamp: it runs the gateway */
case class GatewayRunning(id: UUID) extends Exception(s"Gateway $id is running in another process")

object Liveness:
  /** How soon a stamp that failed while this process still holds the stamp is tried again */
  private val RetryMillis = 25L

  /** The stamp in `stateObject` (a gateway's state object) and the stamp key's revision, by a settled read */
  def read(service: Service, stateObject: KeyValueObjectPointer): Future[Option[(GatewayStamp, ObjectRevision)]] =
    given ExecutionContext = service.client.clientContext
    service.client.settledReaderBy(service.readDeadline.fromNow).read(stateObject).map: kvos =>
      kvos.contents.get(Gateway.StampKey).map(vs => (GatewayStamp.parseFrom(vs.value.bytes), vs.revision))

/** The liveness stamp of `gateway` in this process, which a random id names. `start` takes the stamp (after a watch
  * of it, unless `force`), then rewrites it every `stampInterval` under the revision it last wrote, and sets the
  * gateway's `stampGuard` to that revision. It calls `exit`, once, when it can no longer hold the stamp: another
  * process took it over, or no stamp of this process committed for `2 × stampInterval`. The latter is a deadline
  * each commit moves, checked when it falls due rather than at a tick, so the holder is gone by then and not up to
  * an interval later. Then it stops all its work: `exit` ends the process (crash-only), but in tests the process
  * lives on. It stops likewise with the gateway (`Gateway.stop`).
  *
  * `clock` is the wall clock of the stamp's `written_millis` and of the time since the last committed stamp
  */
final class Liveness(gateway: Gateway,
                     force: Boolean,
                     exit: String => Unit,
                     clock: () => Long = () => System.currentTimeMillis()):
  import Gateway.StampKey

  /** This process's id, in the stamps it writes */
  val processId: UUID = UUID.randomUUID()

  private val client = gateway.service.client
  private val interval = gateway.config.stampInterval
  private val intervalMillis = interval.toMillis

  private given ExecutionContext = client.clientContext

  /** A test seam: each stamp transaction waits for the future it returns while it is prepared; a failed one fails
    * the stamp
    */
  @volatile private[amoebas3] var beforeStamp: () => Future[Unit] = () => Future.unit

  /** A test seam: each read of the stamp before the first stamp waits for the future it returns; a failed one fails
    * the read
    */
  @volatile private[amoebas3] var beforeWatchRead: () => Future[Unit] = () => Future.unit

  private val halted = new AtomicBoolean(false)

  /** The ticks, the watch's wait and the settle period. Daemon: a process exits without stopping it */
  private val scheduler =
    val s = new ScheduledThreadPoolExecutor(1, DaemonThreads.factory(s"gateway-${gateway.id}-liveness"))
    s.setRemoveOnCancelPolicy(true)
    s.setExecuteExistingDelayedTasksAfterShutdownPolicy(false)
    s

  // The stamp key's revision this process last wrote, and when (by `clock`) it learned of that stamp's commit.
  // Guarded by `this`
  private var last: Option[ObjectRevision] = None
  private var lastCommit = 0L
  // Whether a stamp transaction of the ticks is running. Guarded by `this`
  private var stamping = false
  // The check of the deadline `lastCommit + 2 × stampInterval`, re-armed by each commit. Guarded by `this`
  private var deadline: Option[ScheduledFuture[?]] = None

  gateway.onStop(() => halt())

  /** Watches the stamp (unless `force`, or there is none), then writes this process's first stamp and keeps stamping
    * every `stampInterval`. `onSettled` is called once this process has held the stamp for
    * `3 × max(stampInterval, the replaced stamp's interval)`, unless `exit` was called first. Completes once the first
    * stamp commits. Fails GatewayRunning, having called `exit`, if the stamp moved while it was watched; then nothing
    * runs. Reads of the stamp and the first stamp that fail are tried again an interval later
    */
  def start(onSettled: () => Unit): Future[Unit] =
    watchRead().flatMap:
      case None => firstStamp(None, intervalMillis)
      case Some((stamp, revision)) =>
        val replaced = math.max(intervalMillis, stamp.intervalMillis)
        if force then
          firstStamp(Some(revision), replaced)
        else
          delay(2 * replaced).flatMap(_ => watchRead()).flatMap:
            case Some((_, now)) if now == revision => firstStamp(Some(revision), replaced)
            case _ => refuse()
    .map: settleMillis =>
      schedule(settleMillis): () =>
        if !halted.get then
          onSettled()
      try scheduler.scheduleAtFixedRate((() => tick()): Runnable, intervalMillis, intervalMillis, TimeUnit.MILLISECONDS)
      catch case _: RejectedExecutionException => ()
      ()

  /** A read of the stamp before the first stamp. One that fails is logged and tried again an interval later, until
    * one succeeds or this Liveness stops: a read failing longer only makes the watch longer, never shorter
    */
  private def watchRead(): Future[Option[(GatewayStamp, ObjectRevision)]] =
    if halted.get then Future.never
    else
      beforeWatchRead().flatMap(_ => Liveness.read(gateway.service, gateway.stateObject)).recoverWith:
        case err =>
          scribe.warn(s"A read of the stamp of gateway ${gateway.id} failed; it is read again in $interval: $err")
          delay(intervalMillis).flatMap(_ => watchRead())

  /** Writes the first stamp over `expected` (none: over no stamp), answering the settle period's length in
    * milliseconds: three times the longer of this process's interval and `replaced` (the interval of the stamp it
    * replaces, or its own). A failed write reads the stamp: this process's (it committed after all) is held; one
    * still at `expected` is written again an interval later; another's refuses a watched start, and a forced one
    * writes over it
    */
  private def firstStamp(expected: Option[ObjectRevision], replaced: Long): Future[Long] =
    if halted.get then Future.never
    else
      write(expected).transformWith:
        case Success(revision) =>
          committed(revision, clock())
          Future.successful(3 * replaced)
        case Failure(err) =>
          scribe.warn(s"The first stamp of gateway ${gateway.id} failed: $err")
          def again() =
            scribe.error(s"Gateway ${gateway.id} cannot write its first stamp, so its background work (tasks, " +
              s"cleanup, the in-flight sweep) has not started; it tries again in $interval: $err")
            delay(intervalMillis).flatMap(_ => firstStamp(expected, replaced))
          Liveness.read(gateway.service, gateway.stateObject).transformWith:
            case Failure(_) => again()
            case Success(Some((stamp, revision))) if ours(stamp) =>
              committed(revision, stamp.writtenMillis)
              Future.successful(3 * replaced)
            case Success(found) if found.map(_._2) == expected => again()
            case Success(found) =>
              if force then
                val longer = found.fold(replaced)(f => math.max(replaced, f._1.intervalMillis))
                firstStamp(found.map(_._2), longer)
              else
                refuse()

  /** Calls `exit` with the refusal of a watched start, and fails GatewayRunning */
  private def refuse[T](): Future[T] =
    val name = gateway.config.gatewayName.fold(gateway.id.toString)(n => s"$n (${gateway.id})")
    exitOnce(counted = false, s"Gateway $name is running in another process: its stamp moved while this process " +
      "watched it. Start with --force to take it over")
    Future.failed(GatewayRunning(gateway.id))

  /** A tick: a stamp, unless one is running */
  private def tick(): Unit =
    val due = synchronized:
      if halted.get || stamping then false
      else
        stamping = true
        true
    if due then
      nextStamp().onComplete(_ => synchronized { stamping = false })

  /** The deadline's check: `exit` if no stamp committed for two intervals, else the check again when the deadline
    * (moved by a commit since) falls due
    */
  private def checkDeadline(): Unit =
    val remaining = synchronized:
      deadline = None
      val r = lastCommit + 2 * intervalMillis - clock()
      if r > 0 && !halted.get then
        deadline = armDeadline(r)
      r
    if remaining <= 0 then
      exitOnce(counted = true, s"Gateway ${gateway.id}: no stamp of this process committed for " +
        s"${2 * intervalMillis} ms; it can no longer show that it is alive, so it exits")

  /** Schedules the deadline's check in `millis`. Called under `this` */
  private def armDeadline(millis: Long): Option[ScheduledFuture[?]] =
    try Some(scheduler.schedule((() => checkDeadline()): Runnable, millis, TimeUnit.MILLISECONDS))
    catch case _: RejectedExecutionException => None

  /** A stamp after the first. A failed one reads the stamp: another process's means this one was taken over; this
    * process's at another revision committed after all; this process's still at the revision it last wrote is tried
    * again after `RetryMillis`, until the next tick is due or the deadline ends the process. A sweep's retirement
    * guards the stamp key, and a write of the key collides with it: the writer is preferred only for a short window,
    * which a retry soon after catches, where waiting for the next tick would lose the interval
    */
  private def nextStamp(until: Long = clock() + intervalMillis): Future[Unit] =
    val expected = synchronized(last)
    write(expected).transformWith:
      case Success(revision) =>
        committed(revision, clock())
        Future.unit
      case Failure(err) =>
        Liveness.read(gateway.service, gateway.stateObject).transformWith:
          case Success(Some((stamp, revision))) if ours(stamp) =>
            if !expected.contains(revision) then
              // An outcome reported unknown that committed. Its own clock reading, from before the commit, errs
              // towards exiting early, never late
              committed(revision, stamp.writtenMillis)
              Future.unit
            else if !halted.get && clock() + Liveness.RetryMillis < until then
              RetryCounters.count("stamp.retry", RetryCounters.Kind.KeyChanged)
              delay(Liveness.RetryMillis).flatMap(_ => nextStamp(until))
            else
              scribe.warn(s"A stamp of gateway ${gateway.id} failed; the next tick tries again: $err")
              Future.unit
          case Success(_) =>
            exitOnce(counted = true, s"Gateway ${gateway.id} was taken over by another process; this process exits")
            Future.unit
          case Failure(readErr) =>
            scribe.warn(s"A stamp of gateway ${gateway.id} failed, and its read too: $err; $readErr")
            Future.unit

  /** Writes this process's stamp, requiring the stamp key at `expected`, or absent. A stamp key is never deleted, so
    * a replay of a write over an absent key finds it present: replay-safe
    */
  private def write(expected: Option[ObjectRevision]): Future[ObjectRevision] =
    client.transact: tx =>
      given Transaction = tx
      beforeStamp().map: _ =>
        val stamp = GatewayStamp(ByteString.copyFrom(uuid2byte(processId)), intervalMillis, clock())
        val required = expected match
          case Some(revision) => KeyValueUpdate.KeyRevision(StampKey, revision)
          case None =>
            tx.replaySafe("a stamp key, once written, is never deleted")
            KeyValueUpdate.DoesNotExist(StampKey)
        tx.update(gateway.stateObject, None, None, List(required), List(Insert(StampKey, stamp.toByteArray)))
        tx.revision

  private def committed(revision: ObjectRevision, at: Long): Unit =
    synchronized:
      last = Some(revision)
      lastCommit = at
      deadline.foreach(_.cancel(false))
      deadline = armDeadline(math.max(at + 2 * intervalMillis - clock(), 0))
    gateway.stampGuard = Some(SharedKeyGuard.Item.Present(StampKey, revision))

  private def ours(stamp: GatewayStamp): Boolean = byte2uuid(stamp.processId.toByteArray) == processId

  /** `counted`: the exit is because the stamp could not be held (not a refused watched start) */
  private def exitOnce(counted: Boolean, message: String): Unit =
    if halt() then
      if counted then RetryCounters.count("stamp.exit", RetryCounters.Kind.Other)
      exit(message)

  /** Stops all the work of this Liveness; answers whether this call stopped it. Its scheduled work is dropped, without
    * interrupting the tick that may be calling this
    */
  private def halt(): Boolean =
    val first = halted.compareAndSet(false, true)
    if first then
      scheduler.shutdown()
    first

  private def delay(millis: Long): Future[Unit] =
    val p = Promise[Unit]()
    schedule(millis)(() => p.success(()))
    p.future

  private def schedule(millis: Long)(f: () => Unit): Unit =
    try scheduler.schedule((() => f()): Runnable, millis, TimeUnit.MILLISECONDS)
    catch case _: RejectedExecutionException => ()
