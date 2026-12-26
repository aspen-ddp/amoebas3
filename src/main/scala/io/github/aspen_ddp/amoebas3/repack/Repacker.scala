package io.github.aspen_ddp.amoebas3.repack

import io.github.aspen_ddp.amoebas3.cleanup.{CleanupDrainer, QueueEntry}
import io.github.aspen_ddp.amoebas3.codec.RepackEntry
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.ObjectStore
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer}
import io.github.aspen_ddp.aspen.common.util.DaemonThreads

import java.util.concurrent.{RejectedExecutionException, ScheduledFuture, ScheduledThreadPoolExecutor, TimeUnit}
import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success, Try}

private[amoebas3] object Repacker:
  /** A repacker of `gateway`'s waiting list, over `store`, whose loop runs until the gateway stops */
  def start(gateway: Gateway, store: ObjectStore,
            clock: () => Long = () => System.currentTimeMillis()): Repacker =
    val repacker = create(gateway, store, clock)
    repacker.startLoop()
    repacker

  /** A repacker whose loop is not started, for tests that run what is due (`runDue`) themselves. Stops with the
    * gateway
    */
  def create(gateway: Gateway, store: ObjectStore,
             clock: () => Long = () => System.currentTimeMillis(),
             repack: Option[Repack] = None): Repacker =
    val repacker = new Repacker(gateway, clock, repack.getOrElse(new Repack(gateway, store)))
    gateway.onStop(() => repacker.stop())
    repacker

  /** What a look at the waiting list came to: the rewrites it began, each answering whether it ended without failing,
    * and when the list has more to give, if the look found out: the earliest due time or end of a backoff ahead
    */
  private final case class Look(started: List[Future[Boolean]], next: Option[Long])

/** The rewriting, in this process, of the objects in one gateway's waiting list. At most `repackParallelism` rewrites
  * (`Repack.run`) run at once, each in a place of its own.
  *
  * A look reads the list from its lowest key (settled) and begins a rewrite of every entry due by `clock`, in key
  * order, until the free places are filled. It passes over the entries whose rewrite is running, and those whose
  * rewrite failed, an entry that does not parse included: they stay listed, and are skipped, in process only, for a
  * backoff from `CleanupDrainer.FirstBackoff` doubling to `MaxBackoff`, so they never block the entries after them.
  * Looks run one at a time.
  *
  * The loop (`start`) looks at once, whenever a rewrite ends, and at the earliest of the next due time, the next end of
  * a backoff and `cleanupPollInterval`, on a daemon thread of its own. A look that fails, even by throwing, is logged
  * and followed by another after `cleanupPollInterval`.
  *
  * A rewrite may take hours, so none is given up on: one that never ends keeps its place until the process restarts.
  * `stop` (and `Gateway.stop`) begins no further rewrite and lets those running be, which is safe as a rewrite can be
  * interrupted, or run twice at once, at any point
  */
private[amoebas3] final class Repacker private (gateway: Gateway, clock: () => Long, repack: Repack):
  import Repacker.*

  private given ExecutionContext = gateway.service.client.clientContext

  private val scheduler =
    val s = new ScheduledThreadPoolExecutor(1, DaemonThreads.factory(s"gateway-${gateway.id}-repack"))
    s.setRemoveOnCancelPolicy(true)
    s

  @volatile private var stopped = false

  /** Whether the loop was started: only then does the end of a rewrite cause a look */
  @volatile private var looping = false

  /** Keys skipped: their next attempt (by `clock`) and the backoff that set it */
  private val backoffs = TrieMap.empty[Key, (Long, FiniteDuration)]

  /** Keys whose rewrite is running. Only a look adds to it */
  private val running = TrieMap.empty[Key, Unit]

  /** The last look asked for, which the next waits for; guarded by `this` */
  private var lastLook: Future[Look] = Future.successful(Look(Nil, None))

  // The loop's state, guarded by `this`: whether one of its looks is running, whether another was asked for
  // meanwhile, and the timer of its next one
  private var looking = false
  private var again = false
  private var timer: Option[ScheduledFuture[?]] = None

  /** The keys skipped and their next attempt (for tests) */
  private[repack] def skipped: Map[Key, Long] = backoffs.view.mapValues(_._1).toMap

  /** Stops the loop: no further rewrite begins. Those running keep running */
  def stop(): Unit =
    stopped = true
    scheduler.shutdownNow()

  /** Rewrites every entry due now and not backed off, at most `repackParallelism` at once, and answers how many of
    * these rewrites ended without failing. Fails if a read of the list does, the rewrites begun running on. For tests,
    * without the loop
    */
  def runDue(): Future[Int] =
    def fill(active: List[Future[Boolean]], succeeded: Int): Future[Int] =
      look().flatMap: found =>
        val all = active ++ found.started
        if all.isEmpty then
          Future.successful(succeeded)
        else
          Future.firstCompletedOf(all).flatMap: _ =>
            val (ended, left) = all.partition(_.isCompleted)
            fill(left, succeeded + ended.count(_.value.contains(Success(true))))
    fill(Nil, 0)

  /** A look once every look asked for before it has ended */
  private def look(): Future[Look] = synchronized:
    val next = lastLook.transformWith(_ => fillPlaces())
    lastLook = next
    next

  /** Begins a rewrite of the first entries due, as many as places are free */
  private def fillPlaces(): Future[Look] =
    val free = gateway.config.repackParallelism.max(1) - running.size
    if stopped || free <= 0 then
      Future.successful(Look(Nil, None))
    else
      readDue(free).map: (due, next) =>
        Look(due.flatMap(entry => Option.when(!stopped)(begin(entry))), next)

  /** The first `limit` entries due now that are neither running nor backed off, and, if there are fewer, the earliest
    * time ahead at which another is due or no longer backed off. A read that walked every due entry forgets the
    * backoffs of those no longer listed
    */
  private def readDue(limit: Int): Future[(List[QueueEntry], Option[Long])] =
    val now = clock()
    // Of an entry whose rewrite ends during the read, the read may still show what was there before
    val busy = running.keySet.toSet
    val found = List.newBuilder[QueueEntry]
    val seen = collection.mutable.Set.empty[Key]
    @volatile var count = 0
    @volatile var later: Option[Long] = None
    gateway.waiting(deadlinePerRead = true).foreach(
      (_, key, vs) =>
        if count < limit && later.isEmpty then
          seen += key
          // A key whose due time does not read counts as due
          val due = Try(Gateway.dueOf(key)).getOrElse(Long.MinValue)
          if due > now then
            later = Some(due)
          else if !busy.contains(key) && !backoffs.get(key).exists((next, _) => next > now) then
            found += QueueEntry(key, vs.revision, due, vs.value.bytes)
            count += 1
        Future.unit,
      () => count >= limit || later.isDefined
    ).map: _ =>
      if count >= limit then
        (found.result(), None)
      else
        backoffs.keys.filterNot(seen.contains).foreach(backoffs.remove)
        (found.result(), (later.toList ++ backoffs.values.map(_._1).filter(_ > now)).minOption)

  /** Rewrites `entry`'s object. Answers whether that ended without failing, once its place is free again */
  private def begin(entry: QueueEntry): Future[Boolean] =
    running.put(entry.key, ())
    val ended = Future.delegate(repack.run(entry)).transform: outcome =>
      // Backed off before it stops counting as running, or a look between the two would begin it again
      try record(entry, outcome)
      finally running.remove(entry.key)
      Success(outcome.isSuccess)
    ended.onComplete: _ =>
      if looping then
        loopLook()
    ended

  /** Logs how the rewrite of `entry` ended, and backs a failed one off */
  private def record(entry: QueueEntry, outcome: Try[Repack.Outcome]): Unit = outcome match
    case Success(Repack.Outcome.Rewritten(before, after)) =>
      backoffs.remove(entry.key)
      val root = KeyValueObjectPointer(RepackEntry.parseFrom(entry.bytes).rootObject.toByteArray)
      scribe.info(s"Rewrote root object ${root.id}: $before segments into $after")
    case Success(Repack.Outcome.Gone) =>
      backoffs.remove(entry.key)
    case Failure(err) =>
      val delay = backoffs.get(entry.key).map((_, d) => (d * 2).min(CleanupDrainer.MaxBackoff))
        .getOrElse(CleanupDrainer.FirstBackoff)
      backoffs.put(entry.key, (clock() + delay.toMillis, delay))
      scribe.warn(s"Waiting rewrite ${entry.keyText} of gateway ${gateway.id} skipped for $delay: $err", err)

  /** Starts the loop */
  private[repack] def startLoop(): Unit =
    looping = true
    loopLook()

  /** A look of the loop: now, or if one is running, once it ends. Sets the timer of the next */
  private def loopLook(): Unit =
    val begins = synchronized:
      if stopped then
        false
      else if looking then
        again = true
        false
      else
        looking = true
        timer.foreach(_.cancel(false))
        timer = None
        true
    if begins then
      Future.delegate(look()).onComplete: outcome =>
        outcome.failed.foreach: err =>
          scribe.warn(s"A look at the waiting list of gateway ${gateway.id} failed: $err", err)
        val delay = untilNext(outcome.toOption.flatMap(_.next))
        val repeat = synchronized:
          looking = false
          val asked = again
          again = false
          if !asked then
            timer = schedule(delay)
          asked
        if repeat then
          loopLook()

  /** How long the loop waits, in milliseconds, for a look at `next`: at most `cleanupPollInterval` */
  private def untilNext(next: Option[Long]): Long =
    val poll = gateway.config.cleanupPollInterval.toMillis
    try next.map(t => (t - clock()).max(0).min(poll)).getOrElse(poll)
    catch case err: Exception =>
      scribe.warn(s"The repack loop of gateway ${gateway.id} waits $poll ms: $err", err)
      poll

  private def schedule(delayMillis: Long): Option[ScheduledFuture[?]] =
    try Some(scheduler.schedule((() => loopLook()): Runnable, delayMillis, TimeUnit.MILLISECONDS))
    catch case _: RejectedExecutionException => None
