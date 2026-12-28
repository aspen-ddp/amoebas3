package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.util.DaemonThreads

import java.util.concurrent.{ConcurrentLinkedQueue, RejectedExecutionException, ScheduledThreadPoolExecutor,
  TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, DurationInt, DurationLong, FiniteDuration}
import scala.util.{Failure, Success, Try}

object CleanupDrainer:
  /** The first wait before a skipped or failed entry is handled again; each failure doubles it, to `MaxBackoff` */
  val FirstBackoff: FiniteDuration = 5.seconds
  val MaxBackoff: FiniteDuration = 5.minutes

  /** How long a pass waits for one entry's handler. Past it the entry counts as failed and the pass goes on; the
    * handler keeps running, and its entry is not handled again until it ends
    */
  val HandlerLimit: FiniteDuration = 10.minutes

  /** A handler not done within the drainer's `handlerLimit` */
  private final case class HandlerOverdue() extends Exception("A cleanup handler is overdue")

  /** A drainer of `gateway`'s cleanup queue whose loop runs until the gateway stops */
  def start(gateway: Gateway, buckets: BucketRegistry,
            clock: () => Long = () => System.currentTimeMillis()): CleanupDrainer =
    val drainer = create(gateway, buckets, clock)
    drainer.startLoop()
    drainer

  /** A drainer whose loop is not started, for tests that run its passes (`drainOnce`) themselves. Stops with the
    * gateway
    */
  def create(gateway: Gateway, buckets: BucketRegistry,
             clock: () => Long = () => System.currentTimeMillis(),
             handlers: Option[CleanupHandlers] = None,
             handlerLimit: FiniteDuration = HandlerLimit): CleanupDrainer =
    val drainer = new CleanupDrainer(gateway, buckets, clock, handlers.getOrElse(new CleanupHandlers(gateway, buckets)),
      handlerLimit)
    gateway.onStop(() => drainer.stop())
    gateway.cleanupLag = () => drainer.lag()
    drainer

/** The in-process drainer of one gateway's cleanup queue. Each pass (`drainOnce`) reads the queue from its lowest key
  * (settled) and handles every entry due by `clock`, in key order, at most `cleanupParallelism` at a time. An entry
  * whose handler fails, or that does not parse, or names another gateway, is left in the queue and skipped, in process
  * only, for a backoff from `FirstBackoff` doubling to `MaxBackoff`: it never blocks the entries after it. A handler
  * running past `handlerLimit` is given up on but keeps running, its entry excluded until it ends: one that never
  * ends keeps its entry excluded until the process restarts.
  *
  * Passes run one at a time: a pass asked for while another runs starts once it ends.
  *
  * The loop (`start`) runs a pass, then waits until the earliest due time it saw or `cleanupPollInterval`, whichever
  * comes first, on a daemon thread of its own. It also runs the gateway's in-flight sweep (`InFlightSweep`) at once
  * and then every `inFlightSweepInterval`. A pass or a sweep that fails, even by throwing, is logged and the next one
  * scheduled
  *
  * Its gateway shows how far it is behind (`Gateway.cleanupLag`), as its reads of the queue tell.
  *
  * `stop` (and `Gateway.stop`) only stops the scheduler: handlers and a sweep already running keep going, which is
  * safe because every handler is idempotent and pinned.
  */
final class CleanupDrainer private (gateway: Gateway,
                                    buckets: BucketRegistry,
                                    clock: () => Long,
                                    handlers: CleanupHandlers,
                                    handlerLimit: FiniteDuration):
  import CleanupDrainer.*

  private given ExecutionContext = gateway.service.client.clientContext

  /** Runs the loop's passes and times the handlers */
  private val scheduler =
    val s = new ScheduledThreadPoolExecutor(1, DaemonThreads.factory(s"gateway-${gateway.id}-cleanup"))
    s.setRemoveOnCancelPolicy(true)
    s

  @volatile private var stopped = false

  /** Keys skipped: their next attempt (by `clock`) and the backoff that set it */
  private val backoffs = TrieMap.empty[Key, (Long, FiniteDuration)]

  /** Keys whose handler is running, which no pass takes again until it ends */
  private val running = TrieMap.empty[Key, Unit]

  /** The last pass asked for, which the next waits for; guarded by `this` */
  private var lastPass: Future[Int] = Future.successful(0)

  private val sweep = InFlightSweep(gateway)

  /** The earliest due time the last read of the queue saw past its end, if any */
  @volatile private var nextDue: Option[Long] = None

  /** The entries read whose handling has not begun, with their due times. Those that failed before are left out: one
    * that keeps failing would otherwise count each time its backoff ends
    */
  private val waiting = TrieMap.empty[Key, Long]

  /** The due time of the last entry of the last read, if that ended for its size: the entries after it may be due too
    */
  @volatile private var unread: Option[Long] = None

  /** How long the oldest due entry has been due that is neither running nor failed and backed off, as far as the reads
    * of the queue tell: zero if there is none. An entry queued since the last read is not known
    */
  private[cleanup] def lag(): FiniteDuration =
    (waiting.values ++ unread ++ nextDue).minOption match
      case Some(due) => (clock() - due).max(0).millis
      case None => Duration.Zero

  /** The keys skipped and their next attempt (for tests) */
  private[cleanup] def skipped: Map[Key, Long] = backoffs.view.mapValues(_._1).toMap

  /** Stops the loop (a pass running ends, but no other starts). Handlers running keep running */
  def stop(): Unit =
    stopped = true
    scheduler.shutdownNow()

  /** A pass (`pass`) once every pass asked for before it has ended */
  def drainOnce(): Future[Int] = synchronized:
    val next = lastPass.transformWith(_ => pass())
    lastPass = next
    next

  /** Handles every entry due now, with `cleanupParallelism` workers. A worker with nothing to handle reads the queue
    * again (one read at a time, shared by the workers waiting for it), so a slow handler holds up only its own
    * worker: the others go on with the entries after it. A worker ends once a read finds no entry due that is not
    * skipped, running, or taken by this pass; the pass ends once every worker has, its handlers finished (or given
    * up on, `handlerLimit`). Answers how many entries it removed. Fails, once its workers end, if a read of the
    * queue failed
    */
  private def pass(): Future[Int] =
    val taken = TrieMap.empty[Key, Unit]
    val pending = new ConcurrentLinkedQueue[QueueEntry]()
    // The read in progress, if any; guarded by `pending`
    var reading: Option[Future[Boolean]] = None

    // Whether a read found entries, which it adds to `pending`
    def refill(): Future[Boolean] = pending.synchronized:
      reading match
        case Some(read) => read
        case None =>
          val read = readDue(taken).map: entries =>
            entries.foreach(pending.add)
            entries.nonEmpty
          reading = Some(read)
          read.onComplete(_ => pending.synchronized { reading = None })
          read

    def worker(removed: Int): Future[Int] =
      if stopped then
        Future.successful(removed)
      else
        Option(pending.poll()) match
          case Some(q) => handleBounded(q).flatMap(ok => worker(if ok then removed + 1 else removed))
          case None => refill().flatMap(found => if found then worker(removed) else Future.successful(removed))

    val workers = List.fill(gateway.config.cleanupParallelism.max(1))(worker(0).transform(Success(_)))
    Future.sequence(workers).map(outcomes => outcomes.map(_.get).sum)

  /** Up to `cleanupBatch` entries due now, from the queue's lowest key, past those `taken` by this pass already,
    * running, or skipped. Ends at the first key not due, recording its due time. A read that walked every due key
    * forgets the backoffs of keys no longer in the queue
    */
  private def readDue(taken: TrieMap[Key, Unit]): Future[List[QueueEntry]] =
    val now = clock()
    val batch = gateway.config.cleanupBatch
    val found = List.newBuilder[QueueEntry]
    val seen = collection.mutable.Set.empty[Key]
    @volatile var count = 0
    @volatile var later: Option[Long] = None
    def done = count >= batch || later.isDefined
    gateway.cleanupQueue(0, deadlinePerRead = true).foreach(
      (_, key, vs) =>
        if !done then
          seen += key
          // A key whose due time does not read is handed on as due: its handling fails, skipping it
          val due = Try(Gateway.dueOf(key)).getOrElse(Long.MinValue)
          if due > now then
            later = Some(due)
          else if !taken.contains(key) && !running.contains(key) && !backedOff(key, now) then
            taken.put(key, ())
            found += QueueEntry(key, vs.revision, due, vs.value.bytes)
            count += 1
        Future.unit,
      () => done
    ).map: _ =>
      val entries = found.result()
      val fresh = entries.filter(q => q.due != Long.MinValue && !backoffs.contains(q.key))
      fresh.foreach(q => waiting.put(q.key, q.due))
      unread = if count >= batch then fresh.lastOption.map(_.due) else None
      nextDue = later
      if count < batch then
        backoffs.keys.filterNot(seen.contains).foreach(backoffs.remove)
      entries

  private def backedOff(key: Key, now: Long): Boolean = backoffs.get(key).exists((next, _) => next > now)

  /** Handles `q`, waiting at most `handlerLimit`: answers whether its handler removed it; a failure is logged and
    * skips the entry. A handler still running past the limit is given up on, not stopped: its key stays `running`,
    * excluded from every pass, until it ends (a handler that never ends keeps it excluded until the process restarts),
    * and its outcome is recorded then
    */
  private def handleBounded(q: QueueEntry): Future[Boolean] =
    running.put(q.key, ())
    waiting.remove(q.key)
    val givenUp = new AtomicBoolean(false)
    val handled = Future.delegate(handlers.handle(CleanupHandlers.parse(q.bytes), Finish.Remove(0, q)))
    handled.onComplete: outcome =>
      running.remove(q.key)
      if givenUp.get then
        outcome match
          case Success(_) => backoffs.remove(q.key)
          case Failure(err) => skip(q, err)
    within(handled).transform:
      case Success(_) =>
        backoffs.remove(q.key)
        Success(true)
      case Failure(_: HandlerOverdue) =>
        RetryCounters.count("drain.step", RetryCounters.Kind.Other)
        givenUp.set(true)
        scribe.warn(s"Cleanup entry ${q.keyText} of gateway ${gateway.id} is still being handled after " +
          s"$handlerLimit: the pass goes on, and the entry is not taken again until its handler ends")
        Success(false)
      case Failure(err) =>
        RetryCounters.count("drain.step", err)
        skip(q, err)
        Success(false)

  /** `f`, or HandlerOverdue if it has not completed within `handlerLimit`. On a stopped drainer, `f` alone */
  private def within(f: Future[Unit]): Future[Unit] =
    val bounded = Promise[Unit]()
    f.onComplete(bounded.tryComplete)
    try
      val timeout = scheduler.schedule((() => bounded.tryFailure(HandlerOverdue())): Runnable,
        handlerLimit.toNanos, TimeUnit.NANOSECONDS)
      f.onComplete(_ => timeout.cancel(false))
    catch case _: RejectedExecutionException => ()
    bounded.future

  /** Logs `err` and backs `q` off: an entry that does not parse or names another gateway at error, as only a fixed
    * build handles it
    */
  private def skip(q: QueueEntry, err: Throwable): Unit =
    val now = clock()
    val delay = backoffs.get(q.key).map((_, d) => (d * 2).min(MaxBackoff)).getOrElse(FirstBackoff)
    backoffs.put(q.key, (now + delay.toMillis, delay))
    val message = s"Cleanup entry ${q.keyText} of gateway ${gateway.id} skipped for $delay: $err"
    err match
      case _: IllegalStateException | _: CleanupHandlers.OtherGateway => scribe.error(message, err)
      case _ => scribe.warn(message, err)

  /** Runs passes until stopped, each followed by a wait until the earliest due time seen, the earliest next attempt
    * of a skipped entry, or `cleanupPollInterval`, whichever comes first; and in-flight sweeps, the first at once,
    * each followed by a wait of `inFlightSweepInterval`. A failure of either, a synchronous one included, is logged
    * and the next scheduled
    */
  private[cleanup] def startLoop(): Unit =
    schedule(0)(loopPass())
    schedule(0)(loopSweep())

  private def schedule(delayMillis: Long)(run: => Unit): Unit =
    if !stopped then
      try scheduler.schedule((() => run): Runnable, delayMillis, TimeUnit.MILLISECONDS)
      catch case _: RejectedExecutionException => ()

  private def loopPass(): Unit =
    Future.delegate(drainOnce()).onComplete: outcome =>
      outcome.failed.foreach(err => scribe.warn(s"A cleanup pass of gateway ${gateway.id} failed: $err", err))
      val poll = gateway.config.cleanupPollInterval.toMillis
      val delay =
        try
          val now = clock()
          val earliest = (nextDue.toList ++ backoffs.values.map(_._1).filter(_ > now)).minOption
          earliest.map(t => (t - now).max(0).min(poll)).getOrElse(poll)
        catch case err: Exception =>
          scribe.warn(s"The cleanup loop of gateway ${gateway.id} waits $poll ms: $err", err)
          poll
      schedule(delay)(loopPass())

  private def loopSweep(): Unit =
    Future.delegate(sweep.sweepOnce()).onComplete: outcome =>
      outcome.failed.foreach(err => scribe.warn(s"An in-flight sweep of gateway ${gateway.id} failed: $err", err))
      schedule(gateway.config.inFlightSweepInterval.toMillis)(loopSweep())
