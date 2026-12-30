package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.bench.{BenchSettings, Variant}
import org.scalatest.funsuite.AnyFunSuite

import java.io.{ByteArrayOutputStream, PrintStream}
import java.util.concurrent.Executors
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

/** The bench command's loop over patterns and points, with fake variants */
class BenchSuite extends AnyFunSuite:
  private given ExecutionContext = ExecutionContext.fromExecutor(Executors.newCachedThreadPool(r =>
    val t = new Thread(r)
    t.setDaemon(true)
    t))

  /** A variant whose operations succeed at once, whose setup at `failAt` fails */
  private class Fake(val name: String, failAt: Option[Int] = None) extends Variant:
    def setup(concurrency: Int): Future[Unit] =
      if failAt.contains(concurrency) then Future.failed(new RuntimeException(s"no setup at $concurrency"))
      else Future.unit
    def op(writer: Int): Future[Long] = Future.successful(1L)
    def teardown(): Future[Unit] = Future.unit

  private def run(patterns: List[String], concurrency: List[Int],
                  shortest: Map[String, FiniteDuration] = Map.empty)
                 (variants: (String, Int) => (Variant, Variant)): (Int, String, os.Path) =
    val out = os.temp.dir()
    val bytes = new ByteArrayOutputStream()
    val settings = BenchSettings(concurrency = concurrency, warmup = Duration.Zero, duration = 100.millis,
      repeat = 1, out = out, shortestWindows = shortest)
    val code = Await.result(Bench.runWith(patterns, settings, new PrintStream(bytes, true), None)(variants),
      30.seconds)
    (code, bytes.toString, out)

  private def lines(file: os.Path): Vector[String] = os.read.lines(file).toVector

  test("a point whose setup fails is recorded invalid, and the run goes on"):
    val (code, printed, out) = run(List("rising-keys", "queue"), List(1, 2)): (_, _) =>
      (Fake("hot", failAt = Some(1)), Fake("control"))
    assert(code == 0, printed)
    val rising = lines(out / "rising-keys-g1.jsonl")
    assert(rising.size == 4, rising)
    assert(rising.count(_.contains(""""invalid":"no setup at 1"""")) == 1, rising)
    // The next concurrency and the next pattern still ran
    assert(rising.exists(l => l.contains(""""variant":"hot"""") && l.contains(""""concurrency":2""") &&
      l.contains(""""invalid":null""")), rising)
    assert(lines(out / "queue-g1.jsonl").size == 4)
    assert(printed.contains("rising-keys (gateways: 1): invalid: hot at concurrency 1, run 1: no setup at 1"), printed)

  test("delete-objects runs at concurrencies up to 8 only, and says so once"):
    val (code, printed, out) = run(List("delete-objects"), List(1, 8, 16, 32)): (_, _) =>
      (Fake("hot"), Fake("control"))
    assert(code == 0, printed)
    val points = lines(out / "delete-objects-g1.jsonl")
    assert(points.map(l => """"concurrency":(\d+)""".r.findFirstMatchIn(l).get.group(1).toInt).distinct == Vector(1, 8),
      points)
    val notes = printed.linesIterator.filter(_.contains("skips concurrencies 16, 32")).toList
    assert(notes.size == 1, printed)

  test("a pattern with a shortest window measures that, and says so"):
    val (code, printed, out) = run(List("delete-objects", "queue"), List(1),
      shortest = Map("delete-objects" -> 400.millis)): (_, _) =>
      (Fake("hot"), Fake("control"))
    assert(code == 0, printed)
    def seconds(file: String) =
      lines(out / file).map(l => """"seconds":([0-9.]+)""".r.findFirstMatchIn(l).get.group(1).toDouble)
    assert(seconds("delete-objects-g1.jsonl").forall(_ >= 0.35), seconds("delete-objects-g1.jsonl"))
    assert(seconds("queue-g1.jsonl").forall(_ < 0.35), seconds("queue-g1.jsonl"))
    assert(printed.contains("delete-objects measures windows of 400 milliseconds, not 100 milliseconds"), printed)
    assert(!printed.contains("queue measures windows"), printed)

  test("overwrite's summary shows no verdict on the ratio"):
    // Its hot side is far slower than its control
    val slow = new Fake("hot"):
      override def op(writer: Int): Future[Long] = Future { Thread.sleep(5); 1L }
    val (code, printed, _) = run(List("overwrite"), List(1))((_, _) => (slow, Fake("control")))
    assert(code == 0, printed)
    assert(printed.contains("overwrite: not judged"), printed)
    assert(!printed.contains("called for"), printed)

  test("ShortestWindows: delete-objects measures at least 120 s, delete-beside 60 s"):
    assert(BenchSettings.ShortestWindows == Map("delete-objects" -> 120.seconds, "delete-beside" -> 60.seconds))
