package io.github.aspen_ddp.amoebas3.bench

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.RetryCounters.Kind
import io.github.aspen_ddp.aspen.client.tkvl.{SplitCounters, SplitCounts}

import java.util.concurrent.{Executors, ScheduledExecutorService, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}

final case class BenchSettings(concurrency: List[Int] = List(1, 2, 4, 8, 16, 32, 64),
                               warmup: FiniteDuration = 5.seconds, duration: FiniteDuration = 30.seconds,
                               repeat: Int = 3, gateways: Int = 1, out: os.Path = os.pwd / "target" / "bench",
                               inFlightGrace: FiniteDuration = 60.seconds,
                               phaseBound: FiniteDuration = 15.minutes,
                               shortestWindows: Map[String, FiniteDuration] = BenchSettings.ShortestWindows)

object BenchSettings:
  /** The shortest window a pattern's points measure, where it has one: one DeleteObjects of 1000 keys took tens of
    * seconds when each key was a commit of one cleanup queue, and a window shorter than one request measures nothing.
    * delete-beside measures what such requests do to others, so its window too is to hold at least one
    */
  val ShortestWindows: Map[String, FiniteDuration] =
    Map("delete-objects" -> 120.seconds, "delete-beside" -> 60.seconds)

/** One side of a point: `op(writer)` is one operation of writer `writer` (0 until concurrency) */
trait Variant:
  /** "hot" or "control" */
  def name: String
  /** Before warm-up; not timed */
  def setup(concurrency: Int): Future[Unit]
  /** The number of keys the operation handled (1 usually). 0 means no more work: the writer stops (delete-objects
    * running out of keys, say)
    */
  def op(writer: Int): Future[Long]
  /** After the point; not timed */
  def teardown(): Future[Unit]

/** The result of one run of one variant at one concurrency. `failures` and `retries` are of the measured window;
  * `retries` is the counters' delta over it, and `splits` the TKVL split counters' (process-wide, so every tree
  * the process splits in the window, not only the point's). `firstFailure` is what the first operation to fail failed
  * with, warm-up included
  */
final case class Point(pattern: String, variant: String, gateways: Int, concurrency: Int, run: Int,
                       ops: Long, keys: Long, failures: Long, seconds: Double,
                       p50Millis: Double, p99Millis: Double,
                       retries: Map[(String, Kind), Long], invalid: Option[String],
                       splits: SplitCounts = SplitCounts(0, 0, 0), firstFailure: Option[String] = None):
  def opsPerSecond: Double = if seconds > 0 then ops / seconds else 0.0
  def keysPerSecond: Double = if seconds > 0 then keys / seconds else 0.0

  /** Failures a handler retried: Aborted, Unknown and KeyChanged. Kind.Other (terminal failures a handler saw) is not
    * among them
    */
  def retriesPerOp: Double =
    if ops > 0 then retries.iterator.collect { case ((_, k), n) if k != Kind.Other => n }.sum.toDouble / ops else 0.0

  def otherPerOp: Double =
    if ops > 0 then retries.iterator.collect { case ((_, Kind.Other), n) => n }.sum.toDouble / ops else 0.0

/** The closed-loop runner: `concurrency` writers, each issuing its next `op` when the last completes.
  *
  * Operations completing before `warmup` ends are not counted; the counters are snapshotted at the start and end of
  * the measured window. Writers stop issuing at `warmup + duration` and the point waits for the operations in flight,
  * which are not counted if they end after the window; those still in flight `inFlightGrace` after it make the
  * point invalid ("operations still in flight") and it completes without them. A point is invalid when failures
  * exceed 1% of the operations (checked at its end, and from `MinSample` operations on it stops at that moment) or no
  * operation completed. Setup and teardown each fail the point when they take longer than `phaseBound` (a cluster
  * that stopped answering), so that the run goes on.
  *
  * The caller (the bench command) alternates the variants per repeat: hot 1, control 1, hot 2, control 2, ... so that
  * drift of the cluster over a run falls on both alike. That loop is not here: `point` is one run of one variant.
  */
object Runner:
  /** Operations (and failures) seen before the failure rate may stop a point early */
  val MinSample = 100

  def point(pattern: String, variant: Variant, gateways: Int, concurrency: Int, run: Int,
            settings: BenchSettings)(using ExecutionContext): Future[Point] =
    val scheduler = Executors.newSingleThreadScheduledExecutor(r =>
      val t = new Thread(r, "bench-clock")
      t.setDaemon(true)
      t)
    def bounded(what: String, f: => Future[Unit]): Future[Unit] =
      val timeout = Promise[Unit]()
      val timer = scheduler.schedule((() =>
        timeout.tryFailure(new RuntimeException(s"$what did not finish within ${settings.phaseBound}"))): Runnable,
        settings.phaseBound.toNanos, TimeUnit.NANOSECONDS)
      val work = Future.delegate(f)
      work.onComplete(_ => timer.cancel(false))
      Future.firstCompletedOf(List(work, timeout.future))

    bounded("setup", variant.setup(concurrency))
      .flatMap(_ => measure(pattern, variant, gateways, concurrency, run, settings, scheduler))
      .transformWith: result =>
        bounded("teardown", variant.teardown()).transform: td =>
          scheduler.shutdownNow()
          td.flatMap(_ => result)

  private def measure(pattern: String, variant: Variant, gateways: Int, concurrency: Int, run: Int,
                      settings: BenchSettings, scheduler: ScheduledExecutorService)
                     (using ExecutionContext): Future[Point] =
    val t0 = System.nanoTime()
    val measureStart = t0 + settings.warmup.toNanos
    val windowEnd = measureStart + settings.duration.toNanos

    val totalOps = new AtomicLong()      // including warm-up, for the failure rate
    val totalFailures = new AtomicLong()
    val ops = new AtomicLong()
    val keys = new AtomicLong()
    val failures = new AtomicLong()
    val stopped = new AtomicBoolean(false)
    val invalid = new AtomicReference[Option[String]](None)
    val firstFailure = new AtomicReference[Option[String]](None)
    val startSnapshot = new AtomicReference[Option[Map[(String, Kind), Long]]](None)
    val endSnapshot = new AtomicReference[Option[Map[(String, Kind), Long]]](None)
    val startSplits = new AtomicReference[Option[SplitCounts]](None)
    val endSplits = new AtomicReference[Option[SplitCounts]](None)
    val endNanos = new AtomicLong(0L)
    val active = new AtomicInteger(concurrency)
    val latencies = Array.fill(concurrency)(new ArrayBuffer[Long]())
    val closed = new AtomicBoolean(false)
    val done = Promise[Unit]()

    def takeStart(): Unit =
      if startSnapshot.compareAndSet(None, Some(RetryCounters.snapshot())) then
        startSplits.set(Some(SplitCounters.snapshot()))

    def takeEnd(): Unit =
      if endSnapshot.compareAndSet(None, Some(RetryCounters.snapshot())) then
        endSplits.set(Some(SplitCounters.snapshot()))
        endNanos.set(math.min(System.nanoTime(), windowEnd))

    scheduler.schedule((() => takeStart()): Runnable, settings.warmup.toNanos, TimeUnit.NANOSECONDS)
    scheduler.schedule((() => takeEnd()): Runnable, (windowEnd - t0), TimeUnit.NANOSECONDS)

    // Operations still in flight a grace period after the window (or after an early stop) end the point
    def armGrace(delayNanos: Long): Unit =
      scheduler.schedule((() => abandon()): Runnable, delayNanos, TimeUnit.NANOSECONDS)

    def abandon(): Unit =
      if active.get() > 0 then
        invalid.compareAndSet(None, Some(s"operations still in flight ${settings.inFlightGrace} after the window"))
        stopped.set(true)
        takeStart()
        takeEnd()
        closed.set(true)
        done.trySuccess(())

    armGrace(windowEnd - t0 + settings.inFlightGrace.toNanos)

    def writerStopped(): Unit =
      if active.decrementAndGet() == 0 then
        takeStart() // a point that ended before the warm-up did
        takeEnd()
        done.trySuccess(())

    def stopAll(reason: Option[String]): Unit =
      reason.foreach(r => invalid.compareAndSet(None, Some(r)))
      if !stopped.getAndSet(true) then armGrace(settings.inFlightGrace.toNanos)
      takeStart()
      takeEnd()

    def issue(writer: Int): Unit =
      if stopped.get() || System.nanoTime() >= windowEnd then
        writerStopped()
      else
        val started = System.nanoTime()
        val f = Try(variant.op(writer)).fold(Future.failed, identity)
        f.onComplete: result =>
          val ended = System.nanoTime()
          val counted = ended >= measureStart && ended < windowEnd && !closed.get()
          result match
            case Success(0L) =>
              writerStopped()
            case Success(n) =>
              totalOps.incrementAndGet()
              if counted then
                ops.incrementAndGet()
                keys.addAndGet(n)
                latencies(writer) += ended - started
              issue(writer)
            case Failure(err) =>
              firstFailure.compareAndSet(None, Some(err.toString))
              totalFailures.incrementAndGet()
              if counted then failures.incrementAndGet()
              val fails = totalFailures.get()
              val all = fails + totalOps.get()
              if all >= MinSample && fails * 100 > all then
                stopAll(Some(s"$fails of $all operations failed (more than 1%)"))
              issue(writer)

    (0 until concurrency).foreach(issue)

    done.future.map: _ =>
      val start = startSnapshot.get().getOrElse(Map.empty)
      val end = endSnapshot.get().getOrElse(start)
      val splitsAtStart = startSplits.get().getOrElse(SplitCounts(0, 0, 0))
      val splits = endSplits.get().getOrElse(splitsAtStart) - splitsAtStart
      val seconds = math.max(0L, endNanos.get() - measureStart).toDouble / 1e9
      val sorted = latencies.iterator.flatMap(_.iterator).toArray
      java.util.Arrays.sort(sorted)
      val fails = totalFailures.get()
      val all = fails + totalOps.get()
      val rate = if fails * 100 > all then Some(s"$fails of $all operations failed (more than 1%)") else None
      val reason = invalid.get().orElse(rate).orElse(if ops.get() == 0 then Some("no operation completed") else None)
      Point(pattern, variant.name, gateways, concurrency, run, ops.get(), keys.get(), failures.get(), seconds,
        percentile(sorted, 0.50), percentile(sorted, 0.99), RetryCounters.delta(start, end), reason, splits,
        firstFailure.get())

  /** Of a sorted array of nanoseconds, in milliseconds (nearest rank) */
  private def percentile(sorted: Array[Long], p: Double): Double =
    if sorted.isEmpty then 0.0
    else sorted(math.max(0, math.ceil(p * sorted.length).toInt - 1)).toDouble / 1e6
