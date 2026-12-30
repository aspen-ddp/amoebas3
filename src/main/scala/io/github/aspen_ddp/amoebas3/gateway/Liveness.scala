package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.codec.GatewayStamp
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.aspen.client.{InvalidObject, KeyValueObjectState, Transaction}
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

/** Another process of gateway `id` stamped it while this one watched or took its stamp: it runs the gateway */
case class GatewayRunning(id: UUID) extends Exception(s"Gateway $id is running in another process")

/** Gateway `id` was removed: its state object no longer holds its id, or is deleted. No process may stamp it */
case class GatewayRemoved(id: UUID) extends Exception(s"Gateway $id was removed")

/** The stamp of gateway `id` is no longer the one its caretaker meant to replace: another process wrote it */
case class StampMoved(id: UUID) extends Exception(s"The stamp of gateway $id was written by another process")

/** For what a process holds a gateway's stamp */
enum StampRole:
  /** It runs the gateway. It takes a caretaker's stamp at once, and any other after a watch, or at once with `force` */
  case Own(force: Boolean)
  /** It looks after the gateway, whose own process is down, for the gateway `by`, which its stamps name. It takes the
    * stamp at once, but only over the one at `over` (none: over no stamp), which the caller saw unmoved
    */
  case Caretaker(by: UUID, over: Option[ObjectRevision])

object Liveness:
  /** How soon a stamp that failed while this process still holds the stamp is tried again */
  private val RetryMillis = 25L

  /** The stamp in `stateObject` (a gateway's state object) and the stamp key's revision, by a settled read */
  def read(service: Service, stateObject: KeyValueObjectPointer): Future[Option[(GatewayStamp, ObjectRevision)]] =
    given ExecutionContext = service.client.clientContext
    readState(service, stateObject).map(_.stamp)

  /** The gateway whose process wrote `stamp` as its caretaker; None for a stamp of the gateway's own process. A value
    * that is no id reads as None too, so that such a stamp is watched before it is taken
    */
  def caretakerOf(stamp: GatewayStamp): Option[UUID] =
    if stamp.caretaker.size == 16 then
      Some(byte2uuid(stamp.caretaker.toByteArray))
    else
      None

  /** The process that wrote `stamp` (`Liveness.processId`); None for a value that is no id */
  private[gateway] def processOf(stamp: GatewayStamp): Option[UUID] =
    if stamp.processId.size == 16 then
      Some(byte2uuid(stamp.processId.toByteArray))
    else
      None

  /** What a state object holds, by one read: its stamp with the stamp key's revision, and the revision of its id key,
    * which only a removed gateway's lacks
    */
  private final case class Found(stamp: Option[(GatewayStamp, ObjectRevision)], idRevision: Option[ObjectRevision]):
    def stampRevision: Option[ObjectRevision] = stamp.map(_._2)

    def underCaretaker: Boolean = stamp.exists(s => caretakerOf(s._1).isDefined)

    /** The longer of `millis` and the interval the stamp records */
    def longerInterval(millis: Long): Long = stamp.fold(millis)(s => math.max(millis, s._1.intervalMillis))

  /** The revision of the id key of `stateObject`, by a settled read; None for a removed gateway's: the key absent, or
    * the object proven deleted. The stamp is not looked at, so one that does not parse does not fail this
    */
  private[gateway] def readIdRevision(service: Service, stateObject: KeyValueObjectPointer)
      : Future[Option[ObjectRevision]] =
    given ExecutionContext = service.client.clientContext
    readContents(service, stateObject).map(idRevisionIn).recover:
      case err: InvalidObject if err.provesDeletion => None

  /** `readState`, but nothing, as a removed gateway's, if the object is proven deleted */
  private def readStateOrRemoved(service: Service, stateObject: KeyValueObjectPointer): Future[Found] =
    given ExecutionContext = service.client.clientContext
    readState(service, stateObject).recover:
      case err: InvalidObject if err.provesDeletion => Found(None, None)

  /** What `stateObject` holds, by a settled read */
  private def readState(service: Service, stateObject: KeyValueObjectPointer): Future[Found] =
    given ExecutionContext = service.client.clientContext
    readContents(service, stateObject).map: kvos =>
      val stamp = kvos.contents.get(Gateway.StampKey)
        .map(vs => (GatewayStamp.parseFrom(vs.value.bytes), vs.revision))
      Found(stamp, idRevisionIn(kvos))

  private def readContents(service: Service, stateObject: KeyValueObjectPointer): Future[KeyValueObjectState] =
    service.client.settledReaderBy(service.readDeadline.fromNow).read(stateObject)

  private def idRevisionIn(kvos: KeyValueObjectState): Option[ObjectRevision] =
    kvos.contents.get(Gateway.IdKey).map(_.revision)

/** The liveness stamp of `gateway` in this process, which a random id names: held for the gateway itself, or by the
  * process of another gateway that looks after it (`role`). `start` takes the stamp as the role says, then rewrites it
  * every `stampInterval` under the revision it last wrote, and sets the gateway's `stampGuard` to that revision. It
  * calls `exit`, once, when it can no longer hold the stamp: another process took it over, or no stamp of this process
  * committed for `2 × stampInterval`. The latter is a deadline each commit moves, checked when it falls due rather than
  * at a tick, so the holder is gone by then and not up to an interval later. Then it stops all its work: `exit` ends
  * the process (crash-only), but in tests the process lives on, and a caretaker's `exit` ends only the gateway it looks
  * after. It stops likewise with the gateway (`Gateway.stop`).
  *
  * `clock` is the wall clock of the stamp's `written_millis` and of the time since the last committed stamp
  */
final class Liveness(gateway: Gateway,
                     role: StampRole,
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

  /** Writes this process's first stamp, then keeps stamping every `stampInterval`. An `Own` start watches the stamp
    * first, unless it is forced, there is none, or it is a caretaker's. `onSettled` is called once this process has
    * held the stamp for `3 × max(stampInterval, the replaced stamp's interval)`, unless `exit` was called first.
    * Completes once the first stamp commits. Reads of the stamp and the first stamp that fail are tried again an
    * interval later; a first stamp of an `Own` start over a caretaker's sooner, for its first interval. It fails, and
    * then nothing runs, with:
    *  - GatewayRunning, having called `exit`, if a stamp of the gateway's own process moved under an `Own` start that
    *    is not forced. A caretaker's is taken instead
    *  - StampMoved, without calling `exit`, if a `Caretaker` does not find the stamp at `over`
    *  - GatewayRemoved if the gateway was removed; an `Own` start has called `exit`, a `Caretaker` not
    */
  def start(onSettled: () => Unit): Future[Unit] =
    watchRead().flatMap: found =>
      val replaced = found.longerInterval(intervalMillis)
      role match
        case StampRole.Own(force) =>
          if force || found.stamp.isEmpty || found.underCaretaker then
            firstStamp(found, replaced)
          else
            delay(2 * replaced).flatMap(_ => watchRead()).flatMap: now =>
              if now.stampRevision == found.stampRevision || now.underCaretaker then
                firstStamp(now, now.longerInterval(replaced))
              else
                stampLost(now)
        case StampRole.Caretaker(_, over) =>
          if found.stampRevision == over then
            firstStamp(found, replaced)
          else
            stampLost(found)
    .map: settleMillis =>
      schedule(settleMillis): () =>
        if !halted.get then
          onSettled()
      try scheduler.scheduleAtFixedRate((() => tick()): Runnable, intervalMillis, intervalMillis, TimeUnit.MILLISECONDS)
      catch case _: RejectedExecutionException => ()
      ()

  /** What the gateway's state object holds: nothing, as a removed gateway's, if it is proven deleted */
  private def readState(): Future[Liveness.Found] =
    Liveness.readStateOrRemoved(gateway.service, gateway.stateObject)

  /** A read of the stamp before the first stamp. One that fails is logged and tried again an interval later, until
    * one succeeds or this Liveness stops: a read failing longer only makes the watch longer, never shorter
    */
  private def watchRead(): Future[Liveness.Found] =
    if halted.get then Future.never
    else
      beforeWatchRead().flatMap(_ => readState()).recoverWith:
        case err =>
          scribe.warn(s"A read of the stamp of gateway ${gateway.id} failed; it is read again in $interval: $err")
          delay(intervalMillis).flatMap(_ => watchRead())

  /** Writes the first stamp over the one in `found` (none: over no stamp), answering the settle period's length in
    * milliseconds: three times `replaced`, the longest of this process's interval and those of the stamps it found.
    * Fails GatewayRemoved (`stampLost`) if `found` lacks the gateway's id, which the write requires as found. A failed
    * write reads the stamp: this process's (it committed after all) is held; one still as in `found` is written over
    * again an interval later; another process's is written over by a forced start, and by any `Own` start if it is a
    * caretaker's; else the stamp is lost (`stampLost`).
    *
    * An `Own` start over a caretaker's stamp still as in `found` writes again after `RetryMillis` instead, until
    * `until`, an interval after the first attempt: the caretaker's sweep guards the stamp key, so the write collides
    * with a retirement without the stamp moving, and that sweep may retire this process's uploads until it commits
    */
  private def firstStamp(found: Liveness.Found, replaced: Long,
                         until: Long = clock() + intervalMillis): Future[Long] =
    if halted.get then Future.never
    else if found.idRevision.isEmpty then stampLost(found)
    else
      write(found.stampRevision, found.idRevision).transformWith:
        case Success(revision) =>
          committed(revision, clock())
          Future.successful(3 * replaced)
        case Failure(err) =>
          scribe.warn(s"The first stamp of gateway ${gateway.id} failed: $err")
          def again() =
            scribe.error(s"Gateway ${gateway.id} cannot write its first stamp, so its background work (tasks, " +
              s"cleanup, the in-flight sweep) has not started; it tries again in $interval: $err")
            delay(intervalMillis).flatMap(_ => firstStamp(found, replaced, until))
          readState().transformWith:
            case Failure(_) => again()
            case Success(Liveness.Found(Some((stamp, revision)), _)) if ours(stamp) =>
              committed(revision, stamp.writtenMillis)
              Future.successful(3 * replaced)
            case Success(now) if now.idRevision.isEmpty => stampLost(now)
            case Success(now) if now.stampRevision == found.stampRevision =>
              role match
                case _: StampRole.Own if now.underCaretaker && clock() + Liveness.RetryMillis < until =>
                  RetryCounters.count("stamp.retry", RetryCounters.Kind.KeyChanged)
                  delay(Liveness.RetryMillis).flatMap(_ => firstStamp(found, replaced, until))
                case _ => again()
            case Success(now) =>
              role match
                case StampRole.Own(force) if force || now.underCaretaker =>
                  firstStamp(now, now.longerInterval(replaced), until)
                case _ => stampLost(now)

  /** Ends a start that may not write over what it `found`: the state object of a removed gateway (GatewayRemoved), or
    * another process's stamp (GatewayRunning, for a `Caretaker` StampMoved). An `Own` start calls `exit` first
    */
  private def stampLost[T](found: Liveness.Found): Future[T] =
    val name = gateway.config.gatewayName.fold(gateway.id.toString)(n => s"$n (${gateway.id})")
    val removed = found.idRevision.isEmpty
    role match
      case StampRole.Own(_) if removed =>
        exitOnce(counted = false, s"Gateway $name was removed from its service, so this process cannot run it")
      case StampRole.Own(_) =>
        exitOnce(counted = false, s"Gateway $name is running in another process, which wrote its stamp since this " +
          "process first read it. Start with --force to take it over")
      case _: StampRole.Caretaker =>
        halt()
    Future.failed:
      if removed then GatewayRemoved(gateway.id)
      else
        role match
          case _: StampRole.Own => GatewayRunning(gateway.id)
          case _: StampRole.Caretaker => StampMoved(gateway.id)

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
        s"${2 * intervalMillis} ms; it can no longer show that it is alive, so it $giveUp")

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
    write(expected, None).transformWith:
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
              // Checked again: `halt`'s shutdown drops a delayed task only if it is not due yet. After a pause one that
              // is overdue runs behind the deadline's check that called `exit`
              delay(Liveness.RetryMillis).flatMap: _ =>
                if halted.get then Future.unit else nextStamp(until)
            else
              scribe.warn(s"A stamp of gateway ${gateway.id} failed; the next tick tries again: $err")
              Future.unit
          case Success(_) =>
            exitOnce(counted = true, s"Gateway ${gateway.id} was taken over by another process, or removed; this " +
              s"process $giveUp")
            Future.unit
          case Failure(readErr) =>
            scribe.warn(s"A stamp of gateway ${gateway.id} failed, and its read too: $err; $readErr")
            Future.unit

  /** Writes this process's stamp, requiring the stamp key at `expected`, or absent, and with `id` the state object's
    * id key at that revision: for the first stamp, which must not commit once the gateway is removed. A later one
    * requires this process's own stamp, which a removal deletes.
    *
    * A write over an absent key must give `id`, which makes it replay-safe: a stamp key is deleted only by the
    * gateway's removal, in the transaction that also deletes the id key, which is never written again. So a replay
    * finds the stamp key present, or the id key gone
    */
  private def write(expected: Option[ObjectRevision], id: Option[ObjectRevision]): Future[ObjectRevision] =
    client.transact: tx =>
      given Transaction = tx
      beforeStamp().map: _ =>
        val caretaker = role match
          case StampRole.Caretaker(by, _) => ByteString.copyFrom(uuid2byte(by))
          case _: StampRole.Own => ByteString.EMPTY
        val stamp = GatewayStamp(ByteString.copyFrom(uuid2byte(processId)), intervalMillis, clock(), caretaker)
        val required = expected match
          case Some(revision) => KeyValueUpdate.KeyRevision(StampKey, revision)
          case None =>
            tx.replaySafe("a stamp key is deleted only with the id key, which this requires")
            KeyValueUpdate.DoesNotExist(StampKey)
        id.foreach(r => tx.guardKeys(gateway.stateObject, None, List(SharedKeyGuard.Item.Present(Gateway.IdKey, r))))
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

  /** What this process does once it cannot hold the stamp, for the messages of `exit` */
  private def giveUp: String = role match
    case _: StampRole.Own => "exits"
    case _: StampRole.Caretaker => "no longer looks after that gateway"

  /** `counted`: the exit is because the stamp could not be held (not a refused start) */
  private def exitOnce(counted: Boolean, message: String): Unit =
    if halt() then
      if counted then
        val site = role match
          case _: StampRole.Own => "stamp.exit"
          case _: StampRole.Caretaker => "caretaker.exit"
        RetryCounters.count(site, RetryCounters.Kind.Other)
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
