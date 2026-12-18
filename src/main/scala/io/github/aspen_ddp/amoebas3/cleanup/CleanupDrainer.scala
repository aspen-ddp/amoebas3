package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.util.DaemonThreads

import java.util.concurrent.{ConcurrentLinkedQueue, RejectedExecutionException, ScheduledThreadPoolExecutor,
  TimeUnit, TimeoutException}
import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.{Failure, Success, Try}

object CleanupDrainer:
  /** The first wait before a skipped or failed entry is handled again; each failure doubles it, to `MaxBackoff` */
  val FirstBackoff: FiniteDuration = 5.seconds
  val MaxBackoff: FiniteDuration = 5.minutes

  /** How long a pass waits for one entry's handler. Past it the entry counts as failed and the pass goes on; the
    * handler keeps running, and its entry is not handled again until it ends
    */
  val HandlerLimit: FiniteDuration = 10.minutes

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
    val drainer = new CleanupDrainer(gateway, buckets, clock, handlers.getOrElse(new CleanupHandlers(gateway)),
      handlerLimit)
    gateway.onStop(() => drainer.stop())
    drainer

/** The in-process drainer of one gateway's cleanup queue. Each pass (`drainOnce`) reads the queue from its lowest key
  * (settled) and handles every entry due by `clock`, in key order, at most `cleanupParallelism` at a time. An entry
  * whose handler fails, or that does not parse, or names another gateway, is left in the queue and skipped, in process
  * only, for a backoff from `FirstBackoff` doubling to `MaxBackoff`: it never blocks the entries after it.
  *
  * The loop (`start`) runs a pass, then waits until the earliest due time it saw or `cleanupPollInterval`, whichever
  * comes first, on a daemon thread of its own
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

  /** The earliest due time the last read of the queue saw past its end, if any */
  @volatile private var nextDue: Option[Long] = None

  /** The keys skipped and their next attempt (for tests) */
  private[cleanup] def skipped: Map[Key, Long] = backoffs.view.mapValues(_._1).toMap

  /** Stops the loop (a pass running ends, but no other starts). Handlers running keep running */
  def stop(): Unit =
    stopped = true
    scheduler.shutdownNow()

  /** Handles every entry due now: reads the queue again until a read finds none due that is not skipped. Answers how
    * many entries it removed. Fails only if a read of the queue fails
    */
  def drainOnce(): Future[Int] =
    val taken = TrieMap.empty[Key, Unit]
    def round(removed: Int): Future[Int] =
      readDue(taken).flatMap: entries =>
        if entries.isEmpty || stopped then
          Future.successful(removed)
        else
          handleAll(entries).flatMap(n => round(removed + n))
    round(0)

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
    gateway.cleanupQueue().foreach(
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
      nextDue = later
      if count < batch then
        backoffs.keys.filterNot(seen.contains).foreach(backoffs.remove)
      found.result()

  private def backedOff(key: Key, now: Long): Boolean = backoffs.get(key).exists((next, _) => next > now)

  /** Handles `entries`, at most `cleanupParallelism` at a time; answers how many it removed */
  private def handleAll(entries: List[QueueEntry]): Future[Int] =
    val pending = new ConcurrentLinkedQueue[QueueEntry]()
    entries.foreach(pending.add)
    def worker(removed: Int): Future[Int] =
      Option(pending.poll()) match
        case None => Future.successful(removed)
        case Some(q) => handleBounded(q).flatMap(ok => worker(if ok then removed + 1 else removed))
    Future.sequence(List.fill(gateway.config.cleanupParallelism.max(1))(worker(0))).map(_.sum)

  /** Handles `q`, waiting at most `handlerLimit`: answers whether its handler removed it; a failure is logged and
    * skips the entry
    */
  private def handleBounded(q: QueueEntry): Future[Boolean] =
    running.put(q.key, ())
    val handled = Future.delegate(handlers.handle(CleanupHandlers.parse(q.bytes), Finish.Remove(q)))
    handled.onComplete(_ => running.remove(q.key))
    within(handled).transform:
      case Success(_) =>
        backoffs.remove(q.key)
        Success(true)
      case Failure(err) =>
        skip(q, err)
        Success(false)

  /** `f`, or TimeoutException if it has not completed within `handlerLimit`. On a stopped drainer, `f` alone */
  private def within(f: Future[Unit]): Future[Unit] =
    val bounded = Promise[Unit]()
    f.onComplete(bounded.tryComplete)
    try
      val timeout = scheduler.schedule((() =>
        bounded.tryFailure(new TimeoutException(s"Not handled within $handlerLimit"))): Runnable,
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
    val message = s"Cleanup entry ${keyText(q.key)} of gateway ${gateway.id} skipped for $delay: $err"
    err match
      case _: IllegalStateException | _: CleanupHandlers.OtherGateway => scribe.error(message, err)
      case _ => scribe.warn(message, err)

  private def keyText(key: Key): String = key.bytes.map(b => f"${b & 0xFF}%02x").mkString

  /** Runs passes until stopped, each followed by a wait until the earliest due time seen, the earliest next attempt
    * of a skipped entry, or `cleanupPollInterval`, whichever comes first
    */
  private[cleanup] def startLoop(): Unit = schedule(0)

  private def schedule(delayMillis: Long): Unit =
    if !stopped then
      try scheduler.schedule((() => pass()): Runnable, delayMillis, TimeUnit.MILLISECONDS)
      catch case _: RejectedExecutionException => ()

  private def pass(): Unit =
    drainOnce().onComplete: outcome =>
      outcome.failed.foreach(err => scribe.warn(s"A cleanup pass of gateway ${gateway.id} failed: $err", err))
      val now = clock()
      val poll = gateway.config.cleanupPollInterval.toMillis
      val earliest = (nextDue.toList ++ backoffs.values.map(_._1).filter(_ > now)).minOption
      schedule(earliest.map(t => (t - now).max(0).min(poll)).getOrElse(poll))
