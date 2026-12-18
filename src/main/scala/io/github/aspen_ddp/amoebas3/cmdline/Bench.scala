package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.RetryCounters.Kind
import io.github.aspen_ddp.amoebas3.bench.{BenchSettings, Patterns, Point, Report, Runner, Sizes, Variant, Verdict}
import io.github.aspen_ddp.aspen.client.AspenClient

import java.io.PrintStream
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** The `bench` command: the collision benchmarks, run against a service */
object Bench:
  /** Patterns whose gateway count the `--gateways` option sets */
  private val Scaled = Set("rising-keys", "one-upload")

  /** Runs `patterns` (see `Patterns.names`) at each of the settings' concurrencies and repeats, hot then control,
    * alternating per repeat. A point is appended to `<out>/<pattern>-g<n>.jsonl` as it completes; the table and one
    * summary line per pattern and gateway count are printed to `out`, then the `stamp.retry` and `stamp.exit` totals.
    * `gatewayCounts` are the counts rising-keys and one-upload run at (default: the settings' count); the other
    * patterns run once, with their own gateways, recorded as 1. The verdict is data: the result is 0 whenever the
    * runs were made, and 1 on a failure to set up or run
    */
  def run(client: AspenClient, service: String, patterns: List[String], settings: BenchSettings, out: PrintStream,
          sizes: Sizes = Sizes(), gatewayCounts: Option[List[Int]] = None): Future[Int] =
    given ExecutionContext = client.clientContext
    val jobs = patterns.flatMap: name =>
      if Scaled(name) then gatewayCounts.getOrElse(List(settings.gateways)).map(name -> _) else List(name -> 1)
    val before = RetryCounters.snapshot()
    def next(rest: List[(String, Int)]): Future[Unit] = rest match
      case Nil => Future.unit
      case (name, gateways) :: tail =>
        pattern(client, service, name, gateways, settings, sizes, out).flatMap(_ => next(tail))
    next(jobs).map: _ =>
      val delta = RetryCounters.delta(before, RetryCounters.snapshot())
      for site <- List("stamp.retry", "stamp.exit") do
        out.println(s"$site: ${delta.iterator.collect { case ((s, _), n) if s == site => n }.sum}")
      0
    .recover:
      case NonFatal(err) =>
        Console.err.println(s"Error: ${err.getMessage}")
        1

  private def pattern(client: AspenClient, service: String, name: String, gateways: Int, settings: BenchSettings,
                      sizes: Sizes, out: PrintStream)(using ExecutionContext): Future[Unit] =
    val file = settings.out / s"$name-g$gateways.jsonl"
    os.makeDir.all(settings.out)
    val (hot, control) = Patterns(name, client, service, gateways, sizes)
    val measured = settings.copy(warmup = Patterns.warmup(name, settings.warmup))
    val steps = for
      c <- settings.concurrency
      run <- 1 to settings.repeat
      side <- List((hot, c), (control, Patterns.controlConcurrency(name, c)))
    yield (side._1, c, side._2, run)

    def one(variant: Variant, c: Int, runAt: Int, run: Int): Future[Point] =
      // Recorded under the requested concurrency, so that the verdict pairs hot with control
      Runner.point(name, variant, gateways, runAt, run, measured).map(_.copy(concurrency = c))

    def loop(rest: List[(Variant, Int, Int, Int)], done: Vector[Point])
        : Future[Vector[Point]] = rest match
      case Nil => Future.successful(done)
      case (variant, c, runAt, run) :: tail =>
        one(variant, c, runAt, run).flatMap: p =>
          os.write.append(file, Report.jsonLine(p) + "\n", createFolders = true)
          loop(tail, done :+ p)

    loop(steps, Vector.empty).map: points =>
      val label = if Scaled(name) then s"$name (gateways: $gateways)" else name
      out.println(s"== $label")
      out.println(Report.table(points))
      val summary = Report.verdict(points) match
        case Verdict.Fine => "fine"
        case Verdict.ChangeCalledFor(rs) => s"change called for: ${rs.mkString("; ")}"
        case Verdict.Invalid(rs) => s"invalid: ${rs.mkString("; ")}"
      out.println(s"$label: $summary")
