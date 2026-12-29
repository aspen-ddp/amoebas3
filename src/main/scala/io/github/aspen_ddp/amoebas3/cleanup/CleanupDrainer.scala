package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.CleanupEntry
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.aspen.client.TransactionAborted
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.util.DaemonThreads

import java.util.concurrent.{ConcurrentLinkedQueue, RejectedExecutionException, ScheduledThreadPoolExecutor,
  ThreadLocalRandom, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, DurationInt, DurationLong, FiniteDuration}
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

object CleanupDrainer:
  /** The first wait before a skipped or failed entry is handled again; each failure doubles it, to `MaxBackoff` */
  val FirstBackoff: FiniteDuration = 5.seconds
  val MaxBackoff: FiniteDuration = 5.minutes

  /** How often an entry is handled in a row while its handler fails with `TransactionAborted`, before it is skipped */
  val AbortTries: Int = 8

  /** The longest pause between two of those tries */
  private val MaxRetryPause: FiniteDuration = 1.second

  /** How long a pass waits for one entry's handler. Past it the entry counts as failed and the pass goes on; the
    * handler keeps running, and its entry is not handled again until it ends
    */
  val HandlerLimit: FiniteDuration = 10.minutes

  /** A handler not done within the drainer's `handlerLimit` */
  private final case class HandlerOverdue() extends Exception("A cleanup handler is overdue")

  /** A handling that is not to be tried again before `next` (by the drainer's clock), as `delay`, the last backoff,
    * said. The entry is in the cleanup queue `queue`
    */
  private final case class Backoff(queue: Int, next: Long, delay: FiniteDuration)

  /** An entry, and the cleanup queue it is in */
  private final case class Queued(queue: Int, entry: QueueEntry)

  /** What the last read of a cleanup queue saw past its end: `nextDue`, the due time of the first entry not due yet, if
    * it came to one; `unread`, the due time of the last entry it took, if it ended for its size: the entries after that
    * one may be due too
    */
  private final case class Beyond(nextDue: Option[Long], unread: Option[Long])

  /** A drainer of `gateway`'s cleanup queues whose loop runs until the gateway stops */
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

/** The in-process drainer of one gateway's cleanup queues, all of them. Each pass (`drainOnce`) reads every queue from
  * its lowest key (settled) and handles every entry due by `clock`, at most `cleanupParallelism` at a time, the oldest
  * first over all queues as far as they were read. No handler may rely on that order. An entry whose handler fails with
  * `TransactionAborted`, commonly a brief collision, is handled again by its worker after a short pause, up to
  * `AbortTries` times in all (`handleRetrying`). One that still aborts, or whose handler fails in any other way, or that
  * does not parse, or names another gateway, is left in the queue and skipped, in process only, for a backoff from
  * `FirstBackoff` doubling to `MaxBackoff`: it never blocks the entries after it. A handler running past `handlerLimit`
  * is given up on but keeps running, its entry excluded until it ends: one that never ends keeps its entry excluded
  * until the process restarts. A queue that cannot be read is left out for the rest of the pass, which drains the
  * others and then fails.
  *
  * Passes run one at a time: a pass asked for while another runs starts once it ends.
  *
  * The loop (`start`) runs a pass, then waits until the earliest due time it saw or `cleanupPollInterval`, whichever
  * comes first, on a daemon thread of its own. It also runs the gateway's in-flight sweep (`InFlightSweep`) at once and
  * then every `inFlightSweepInterval`. A pass or a sweep that fails, even by throwing, is logged and the next one
  * scheduled
  *
  * Its gateway shows how far it is behind (`Gateway.cleanupLag`), as its reads of the queues tell.
  *
  * `stop` (and `Gateway.stop`) only stops the scheduler: handlers and a sweep already running keep going, which is safe
  * because every handler is idempotent and pinned.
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

  /** Keys skipped */
  private val backoffs = TrieMap.empty[Key, Backoff]

  /** Keys whose handler is running, which no pass takes again until it ends */
  private val running = TrieMap.empty[Key, Unit]

  /** The last pass asked for, which the next waits for; guarded by `this` */
  private var lastPass: Future[Int] = Future.successful(0)

  private val sweep = InFlightSweep(gateway)

  /** A test seam: called with a queue before each read of it, which waits for the future it returns, and fails if that
    * does
    */
  @volatile private[cleanup] var beforeQueueRead: Int => Future[Unit] = _ => Future.unit

  /** The pause after the aborted try number n, from 1: random, below a bound that doubles from 32 ms to
    * `MaxRetryPause`, so that entries that collided do not meet again. A test seam
    */
  @volatile private[cleanup] var retryPause: Int => FiniteDuration = n =>
    ThreadLocalRandom.current().nextLong((16L << n).min(MaxRetryPause.toMillis)).millis

  /** What the last read of each queue that succeeded saw past its end */
  private val beyond = TrieMap.empty[Int, Beyond]

  /** The entries read whose handling has not begun, with their due times. Those that failed before are left out: one
    * that keeps failing would otherwise count each time its backoff ends
    */
  private val waiting = TrieMap.empty[Key, Long]

  /** How long the oldest due entry has been due that is neither running nor failed and backed off, as far as the reads
    * of the queues tell: zero if there is none. An entry queued since the last read is not known
    */
  private[cleanup] def lag(): FiniteDuration = lagAt(clock())

  /** `lag` as it would be at `now` */
  private[cleanup] def lagAt(now: Long): FiniteDuration =
    (waiting.values ++ beyond.values.flatMap(b => b.unread ++ b.nextDue)).minOption match
      case Some(due) => (now - due).max(0).millis
      case None => Duration.Zero

  /** The keys skipped and their next attempt (for tests) */
  private[cleanup] def skipped: Map[Key, Long] = backoffs.view.mapValues(_.next).toMap

  /** Stops the loop (a pass running ends, but no other starts). Handlers running keep running */
  def stop(): Unit =
    stopped = true
    scheduler.shutdownNow()

  /** A pass (`pass`) once every pass asked for before it has ended */
  def drainOnce(): Future[Int] = synchronized:
    val next = lastPass.transformWith(_ => pass())
    lastPass = next
    next

  /** Handles every entry due now, with `cleanupParallelism` workers. A worker with nothing to handle reads the queues
    * again (one read at a time, shared by the workers waiting for it), so a slow handler holds up only its own
    * worker: the others go on with the entries after it. A worker ends once a read finds no entry due that is not
    * skipped, running, or taken by this pass; the pass ends once every worker has, its handlers finished (or given
    * up on, `handlerLimit`). Answers how many entries it removed. Fails, once its workers end, if a read of a
    * queue failed: that queue is not read again in this pass, so that one whose reads run into their deadline holds up
    * the others once only
    */
  private def pass(): Future[Int] =
    val taken = TrieMap.empty[Key, Unit]
    val pending = new ConcurrentLinkedQueue[Queued]()
    val unreadable = TrieMap.empty[Int, Throwable]
    // The read in progress, if any; guarded by `pending`
    var reading: Option[Future[Boolean]] = None

    // Whether a read found entries, which it adds to `pending`
    def refill(): Future[Boolean] = pending.synchronized:
      reading match
        case Some(read) => read
        case None =>
          val read = readAllDue(taken, unreadable).map: entries =>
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
    Future.sequence(workers).map: outcomes =>
      unreadable.values.headOption.foreach(err => throw err)
      outcomes.map(_.get).sum

  /** `readDue` of every queue at once but those in `unreadable`, to which it adds each whose read fails, logged. The
    * oldest entry first, so that a queue's backlog does not hold up older entries of another, and neighbours are mostly
    * of different queues: the workers then seldom collide at one
    */
  private def readAllDue(taken: TrieMap[Key, Unit], unreadable: TrieMap[Int, Throwable]): Future[List[Queued]] =
    val now = clock()
    val queues = (0 until Gateway.CleanupQueues).filterNot(unreadable.contains).toList
    Future.traverse(queues): queue =>
      Future.delegate(readDue(queue, now, taken)).recover:
        case NonFatal(err) =>
          scribe.warn(s"The cleanup queue $queue of gateway ${gateway.id} could not be read: $err", err)
          unreadable.put(queue, err)
          Nil
    .map(_.flatten.sortBy(_.entry.due))

  /** Up to `cleanupBatch` entries of `queue` due at `now`, from its lowest key, past those `taken` by this pass
    * already, running, or skipped. Ends at the first key not due. Records what it saw past its end (`beyond`). A read
    * that walked every due key forgets the backoffs of the queue's keys that are no longer in it
    */
  private def readDue(queue: Int, now: Long, taken: TrieMap[Key, Unit]): Future[List[Queued]] =
    val batch = gateway.config.cleanupBatch
    val found = List.newBuilder[QueueEntry]
    val seen = collection.mutable.Set.empty[Key]
    @volatile var count = 0
    @volatile var later: Option[Long] = None
    def done = count >= batch || later.isDefined
    beforeQueueRead(queue).flatMap(_ => gateway.cleanupQueue(queue, deadlinePerRead = true).foreach(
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
    )).map: _ =>
      val entries = found.result()
      val fresh = entries.filter(q => q.due != Long.MinValue && !backoffs.contains(q.key))
      fresh.foreach(q => waiting.put(q.key, q.due))
      beyond.put(queue, Beyond(later, if count >= batch then fresh.lastOption.map(_.due) else None))
      if count < batch then
        for case (key, Backoff(`queue`, _, _)) <- backoffs if !seen.contains(key) do
          backoffs.remove(key)
      entries.map(Queued(queue, _))

  private def backedOff(key: Key, now: Long): Boolean = backoffs.get(key).exists(_.next > now)

  /** Handles the entry of `queued`, `q`, waiting at most `handlerLimit`: answers whether its handler removed it; a
    * failure is logged and skips the entry. A handler still running past the limit is given up on, not stopped: its key
    * stays `running`, excluded from every pass, until it ends (a handler that never ends keeps it excluded until the
    * process restarts), and its outcome is recorded then
    */
  private def handleBounded(queued: Queued): Future[Boolean] =
    val Queued(queue, q) = queued
    running.put(q.key, ())
    waiting.remove(q.key)
    val givenUp = new AtomicBoolean(false)
    val handled = Future.delegate(handleRetrying(CleanupHandlers.parse(q.bytes), Finish.Remove(queue, q), givenUp))
    handled.onComplete: outcome =>
      running.remove(q.key)
      if givenUp.get then
        outcome match
          case Success(_) => backoffs.remove(q.key)
          case Failure(err) => skip(queue, q, err)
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
        skip(queue, q, err)
        Success(false)

  /** Handles `entry`, again from the start each time the handler fails with `TransactionAborted`, after a `retryPause`,
    * up to `AbortTries` times in all. An aborted transaction never commits, and a handler decides from fresh reads, so
    * this does what a later pass would. Any other failure is the entry's at once: most stay as they are for longer, and
    * an unknown outcome has already taken long. So is the abort of a `PurgeTombstone`, whose handler has tried its keys
    * in groups by itself, and any abort once the pass gave the handler up (`givenUp`) or the drainer stopped
    */
  private def handleRetrying(entry: CleanupEntry, finish: Finish, givenUp: AtomicBoolean): Future[Unit] =
    def attempt(n: Int): Future[Unit] =
      Future.delegate(handlers.handle(entry, finish)).recoverWith:
        case err: TransactionAborted
            if n < AbortTries && !entry.entry.isPurgeTombstone && !givenUp.get && !stopped =>
          RetryCounters.count("drain.step", err)
          gateway.service.client.after(retryPause(n)).flatMap(_ => attempt(n + 1))
    attempt(1)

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
  private def skip(queue: Int, q: QueueEntry, err: Throwable): Unit =
    val now = clock()
    val delay = backoffs.get(q.key).map(b => (b.delay * 2).min(MaxBackoff)).getOrElse(FirstBackoff)
    backoffs.put(q.key, Backoff(queue, now + delay.toMillis, delay))
    val message = s"Cleanup entry ${q.keyText} of gateway ${gateway.id} skipped for $delay: $err"
    err match
      case _: IllegalStateException | _: CleanupHandlers.OtherGateway => scribe.error(message, err)
      case _ => scribe.warn(message, err)

  /** Runs passes until stopped, each followed by a wait until the earliest due time seen, the earliest next attempt
    * of a skipped entry, or `cleanupPollInterval`, whichever comes first (after a pass that failed, always the last);
    * and in-flight sweeps, the first at once, each followed by a wait of `inFlightSweepInterval`. A failure of either,
    * a synchronous one included, is logged and the next scheduled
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
          val earliest = (beyond.values.flatMap(_.nextDue) ++ backoffs.values.map(_.next).filter(_ > now)).minOption
          // After a failure the earliest may be past due, in a queue that could not be read: no wait at all
          if outcome.isFailure then poll
          else earliest.map(t => (t - now).max(0).min(poll)).getOrElse(poll)
        catch case err: Exception =>
          scribe.warn(s"The cleanup loop of gateway ${gateway.id} waits $poll ms: $err", err)
          poll
      schedule(delay)(loopPass())

  private def loopSweep(): Unit =
    Future.delegate(sweep.sweepOnce()).onComplete: outcome =>
      outcome.failed.foreach(err => scribe.warn(s"An in-flight sweep of gateway ${gateway.id} failed: $err", err))
      schedule(gateway.config.inFlightSweepInterval.toMillis)(loopSweep())
