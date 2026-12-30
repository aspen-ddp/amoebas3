package io.github.aspen_ddp.amoebas3.bench

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.RetryCounters.Kind
import org.scalatest.funsuite.AnyFunSuite

import java.util.concurrent.{ConcurrentLinkedQueue, Executors, ScheduledExecutorService, TimeUnit}
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters.*

class RunnerSuite extends AnyFunSuite:

  private val scheduler: ScheduledExecutorService = Executors.newScheduledThreadPool(2, r =>
    val t = new Thread(r)
    t.setDaemon(true)
    t)
  private given ExecutionContext = ExecutionContext.fromExecutor(scheduler)

  private def after[T](d: FiniteDuration)(f: => Future[T]): Future[T] =
    val p = Promise[T]()
    scheduler.schedule((() => p.completeWith(f)): Runnable, d.toMillis, TimeUnit.MILLISECONDS)
    p.future

  private class Fake(val name: String, f: Int => Future[Long]) extends Variant:
    def setup(concurrency: Int): Future[Unit] = Future.unit
    def op(writer: Int): Future[Long] = f(writer)
    def teardown(): Future[Unit] = Future.unit

  private def settings(warmup: FiniteDuration, duration: FiniteDuration) =
    BenchSettings(concurrency = List(1), warmup = warmup, duration = duration, repeat = 1)

  private def mkPoint(variant: String, concurrency: Int, run: Int, keysPerSecond: Double,
                      retries: Map[(String, Kind), Long] = Map.empty, ops: Long = 100,
                      invalid: Option[String] = None): Point =
    Point("p1", variant, 1, concurrency, run, ops, ops, 0, ops / keysPerSecond, 1.0, 2.0, retries, invalid)

  // By the operations' own times, not their number, as a pause of the JVM leaves fewer of them. The runner sees the end
  // of one between its completion and the start of the next, and starts its clock between `before` and the first
  test("warm-up operations are not counted"):
    val warmup = 1.second
    val duration = 500.millis
    // When each operation started, and when it completed
    val started = new ConcurrentLinkedQueue[Long]()
    val completed = new ConcurrentLinkedQueue[Long]()
    val v = Fake("hot", _ =>
      started.add(System.nanoTime())
      after(10.millis):
        completed.add(System.nanoTime())
        Future.successful(1L))
    val before = System.nanoTime()
    val p = Await.result(Runner.point("p1", v, 1, 1, 1, settings(warmup, duration)), 10.seconds)
    val starts = started.asScala.toVector
    // The latest and the earliest that the window may begin
    val latest = starts.head + warmup.toNanos
    val earliest = before + warmup.toNanos
    val ends = completed.asScala.toVector.zip(starts.tail :+ Long.MaxValue)
    val warmups = ends.count((_, next) => next < earliest)
    val surely = ends.count((end, next) => end >= latest && next < earliest + duration.toNanos)
    val possibly = ends.count((end, next) => next >= earliest && end < latest + duration.toNanos)
    assert(p.invalid.isEmpty)
    assert(warmups > 0)
    assert(p.ops >= surely && p.ops <= possibly, s"ops = ${p.ops}, not in $surely to $possibly")
    assert(p.keys == p.ops)
    assert(p.p50Millis >= 9.0)

  test("a point whose failures exceed 1% is invalid"):
    val v = Fake("hot", _ => after(5.millis)(Future.failed(new RuntimeException("boom"))))
    val started = System.nanoTime()
    val p = Await.result(Runner.point("p1", v, 1, 8, 1, settings(2.seconds, 10.seconds)), 20.seconds)
    val elapsed = (System.nanoTime() - started) / 1e9
    assert(p.invalid.isDefined)
    assert(elapsed < 1.0, s"took $elapsed s")

  test("a point keeps what its first failed operation failed with, and the report shows it"):
    val n = new java.util.concurrent.atomic.AtomicInteger()
    val v = Fake("hot", _ => Future.failed(new IllegalStateException(s"boom ${n.incrementAndGet()}")))
    val p = Await.result(Runner.point("p1", v, 1, 1, 1, settings(0.millis, 10.seconds)), 20.seconds)
    assert(p.firstFailure == Some("java.lang.IllegalStateException: boom 1"))
    assert(Report.table(Seq(p)).contains("first failure of hot at concurrency 1, run 1: " + p.firstFailure.get))
    assert(Report.jsonLine(p).contains(""""firstFailure":"java.lang.IllegalStateException: boom 1""""))
    // The first may fail in the warm-up, and is then kept though it does not count
    val m = new java.util.concurrent.atomic.AtomicInteger()
    val cold = Fake("hot", _ =>
      if m.incrementAndGet() == 1 then Future.failed(new IllegalStateException("cold start"))
      else after(1.millis)(Future.successful(1L)))
    val warmed = Await.result(Runner.point("p1", cold, 1, 4, 1, settings(1.second, 100.millis)), 20.seconds)
    assert(warmed.failures == 0)
    assert(warmed.firstFailure == Some("java.lang.IllegalStateException: cold start"))
    val fine = Await.result(Runner.point("p1", Fake("hot", _ => Future.successful(1L)), 1, 1, 1,
      settings(0.millis, 50.millis)), 10.seconds)
    assert(fine.firstFailure.isEmpty)
    assert(Report.jsonLine(fine).contains(""""firstFailure":null"""))

  test("one failure among 1000 successes is valid, and 1 in 20 is not"):
    def run(failEvery: Int): Point =
      val n = new java.util.concurrent.atomic.AtomicInteger()
      val v = Fake("hot", _ =>
        if n.incrementAndGet() % failEvery == 0 then Future.failed(new RuntimeException("boom"))
        else Future.successful(1L))
      val s = settings(0.millis, 300.millis)
      Await.result(Runner.point("p1", v, 1, 4, 1, s), 10.seconds)
    val one = new java.util.concurrent.atomic.AtomicInteger()
    val v = Fake("hot", _ =>
      if one.incrementAndGet() == 1 then Future.failed(new RuntimeException("cold start"))
      else Future.successful(1L))
    val ok = Await.result(Runner.point("p1", v, 1, 4, 1, settings(0.millis, 200.millis)), 10.seconds)
    assert(ok.ops > 1000, s"ops = ${ok.ops}")
    assert(ok.invalid.isEmpty, ok.invalid)
    assert(run(20).invalid.isDefined)

  test("an operation that never completes ends the point, invalid, after the grace period"):
    val v = Fake("hot", _ => Promise[Long]().future)
    val s = settings(0.millis, 100.millis).copy(inFlightGrace = 200.millis)
    val started = System.nanoTime()
    val p = Await.result(Runner.point("p1", v, 1, 2, 1, s), 10.seconds)
    assert((System.nanoTime() - started) / 1e9 < 2.0)
    assert(p.invalid.exists(_.contains("in flight")), p.invalid)

  test("a setup or teardown that does not finish fails the point after the phase bound"):
    def hanging(inSetup: Boolean) = new Variant:
      val name = "hot"
      def setup(concurrency: Int): Future[Unit] = if inSetup then Promise[Unit]().future else Future.unit
      def op(writer: Int): Future[Long] = Future.successful(1L)
      def teardown(): Future[Unit] = if inSetup then Future.unit else Promise[Unit]().future
    val s = settings(0.millis, 100.millis).copy(phaseBound = 300.millis)
    for (inSetup, what) <- List(true -> "setup", false -> "teardown") do
      val started = System.nanoTime()
      val r = Await.ready(Runner.point("p1", hanging(inSetup), 1, 1, 1, s), 10.seconds).value.get
      assert((System.nanoTime() - started) / 1e9 < 3.0)
      assert(r.failed.toOption.exists(_.getMessage == s"$what did not finish within 300 milliseconds"), r)

  test("a point in which no operation completed is invalid"):
    val v = Fake("hot", _ => Future.successful(0L))
    val p = Await.result(Runner.point("p1", v, 1, 1, 1, settings(50.millis, 100.millis)), 10.seconds)
    assert(p.invalid.isDefined)
    assert(p.ops == 0)

  test("a writer whose op answers 0 keys stops, and the point ends when all have"):
    val left = new java.util.concurrent.atomic.AtomicInteger(30)
    val v = Fake("hot", _ => Future.successful(if left.decrementAndGet() >= 0 then 1L else 0L))
    val started = System.nanoTime()
    val p = Await.result(Runner.point("p1", v, 1, 2, 1, settings(0.millis, 10.seconds)), 20.seconds)
    assert((System.nanoTime() - started) / 1e9 < 5.0)
    assert(p.ops == 30, s"ops = ${p.ops}")

  // Counted well within the warm-up and well within the window, so that a pause of the JVM moves none across an edge
  test("retries are the counters' delta over the window"):
    val first = new java.util.concurrent.atomic.AtomicLong(0L)
    val inWindow = new java.util.concurrent.atomic.AtomicBoolean()
    val v = Fake("hot", _ =>
      if first.compareAndSet(0L, System.nanoTime()) then
        (1 to 5).foreach(_ => RetryCounters.count("fake.site", Kind.Aborted))
      else if System.nanoTime() - first.get() > 1500.millis.toNanos && !inWindow.getAndSet(true) then
        (1 to 7).foreach(_ => RetryCounters.count("fake.site", Kind.Aborted))
      after(5.millis)(Future.successful(1L)))
    val p = Await.result(Runner.point("p1", v, 1, 2, 1, settings(1.second, 1500.millis)), 10.seconds)
    assert(p.invalid.isEmpty)
    assert(p.retries(("fake.site", Kind.Aborted)) == 7)

  test("verdict: 70% of control is fine, 69% calls for a change; retries per op 1 above the control's call for one"):
    def runs(hot: Double, retries: Long = 0, controlRetries: Long = 0): Seq[Point] =
      def r(n: Long, site: String) = if n > 0 then Map((site, Kind.Aborted) -> n) else Map.empty
      Seq(mkPoint("hot", 4, 1, hot, r(retries, "object.put")),
        mkPoint("control", 4, 1, 100.0, r(controlRetries, "stamp.retry")))
    assert(Report.verdict(runs(70.0)) == Verdict.Fine)
    Report.verdict(runs(69.0)) match
      case Verdict.ChangeCalledFor(reasons) => assert(reasons.exists(_.contains("69")), reasons)
      case other => fail(s"expected a change, got $other")
    Report.verdict(runs(100.0, retries = 100)) match
      case Verdict.ChangeCalledFor(reasons) => assert(reasons.exists(_.contains("object.put")), reasons)
      case other => fail(s"expected a change, got $other")
    // Retries both sides see alike do not count against the hot run: 1.5 against 0.6 is fine, 1.6 against 0.6 not
    assert(Report.verdict(runs(100.0, retries = 150, controlRetries = 60)) == Verdict.Fine)
    Report.verdict(runs(100.0, retries = 160, controlRetries = 60)) match
      case Verdict.ChangeCalledFor(reasons) =>
        assert(reasons.exists(r => r.contains("1.60") && r.contains("0.60") && r.contains("object.put")), reasons)
      case other => fail(s"expected a change, got $other")
    // Other failures are shown but do not affect the verdict
    val other = Seq(mkPoint("hot", 4, 1, 100.0, Map(("x", Kind.Other) -> 500L)), mkPoint("control", 4, 1, 100.0))
    assert(Report.verdict(other) == Verdict.Fine)

  test("verdict uses medians over repeats and every concurrency"):
    val pts = Seq(
      mkPoint("hot", 1, 1, 100.0), mkPoint("control", 1, 1, 100.0),
      mkPoint("hot", 8, 1, 10.0), mkPoint("hot", 8, 2, 100.0), mkPoint("hot", 8, 3, 100.0),
      mkPoint("control", 8, 1, 100.0), mkPoint("control", 8, 2, 100.0), mkPoint("control", 8, 3, 100.0))
    assert(Report.verdict(pts) == Verdict.Fine)
    val bad = pts ++ Seq(mkPoint("hot", 16, 1, 10.0), mkPoint("control", 16, 1, 100.0))
    assert(Report.verdict(bad).isInstanceOf[Verdict.ChangeCalledFor])

  test("verdict: an invalid point makes it Invalid"):
    val pts = Seq(mkPoint("hot", 1, 1, 100.0, invalid = Some("failures")), mkPoint("control", 1, 1, 100.0))
    assert(Report.verdict(pts).isInstanceOf[Verdict.Invalid])

  test("overwrite is not judged by its ratio or its retries, which are what versions cost; an invalid point still is"):
    def points(hot: Double, retries: Long): Seq[Point] = Seq(
      mkPoint("hot", 8, 1, hot, Map(("object.put", Kind.Aborted) -> retries)), mkPoint("control", 8, 1, 100.0))
      .map(_.copy(pattern = "overwrite"))
    for pts <- List(points(50.0, 0), points(100.0, 200)) do
      assert(Report.verdict(pts) == Verdict.NotJudged)
      val table = Report.table(pts)
      assert(table.contains("verdict: none") && !table.contains("called for"), table)
    assert(Report.table(points(50.0, 0)).contains("50.0%"))
    assert(Report.verdict(points(50.0, 0).map(_.copy(invalid = Some("failures")))).isInstanceOf[Verdict.Invalid])
    // Any other pattern is
    assert(Report.verdict(points(50.0, 0).map(_.copy(pattern = "queue"))).isInstanceOf[Verdict.ChangeCalledFor])

  test("table has a row per concurrency"):
    val t = Report.table(Seq(mkPoint("hot", 1, 1, 80.0), mkPoint("control", 1, 1, 100.0),
                             mkPoint("hot", 4, 1, 60.0), mkPoint("control", 4, 1, 100.0)))
    assert(t.contains("80.0%") && t.contains("60.0%"), t)

  test("jsonLine has the fields as JSON numbers and strings"):
    val p = Point("p\"1", "hot", 2, 16, 3, 100, 120, 1, 2.5, 1.25, 9.5,
                  Map(("object.put", Kind.Aborted) -> 7L), None)
    val j = Report.jsonLine(p)
    assert(!j.contains("\n"))
    for re <- List(""""pattern":"p\\"1"""", """"variant":"hot"""", """"gateways":2""", """"concurrency":16""",
                   """"run":3""", """"ops":100""", """"keys":120""", """"failures":1""", """"seconds":2\.5""",
                   """"p50Millis":1\.25""", """"p99Millis":9\.5""", """"invalid":null""",
                   """"site":"object\.put","kind":"Aborted","count":7""") do
      assert(re.r.findFirstIn(j).isDefined, s"$re in $j")
    val q = Report.jsonLine(p.copy(invalid = Some("too many")))
    assert(""""invalid":"too many"""".r.findFirstIn(q).isDefined)
