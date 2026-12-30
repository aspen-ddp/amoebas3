package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.RetryCounters.Kind
import io.github.aspen_ddp.amoebas3.bench.{BenchSettings, Patterns, Point, Report, Runner, Sizes, Variant, Verdict}
import io.github.aspen_ddp.amoebas3.gateway.GatewayConfig
import io.github.aspen_ddp.amoebas3.service.Service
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
    * patterns run once, with their own gateways, recorded as 1. A pattern with a largest concurrency
    * (`Patterns.maxConcurrency`) skips the larger ones, saying so; one with a longer shortest window
    * (`BenchSettings.shortestWindows`) measures that, saying so. A point that fails (its setup, say) is recorded as
    * invalid, its reason the failure, and the run goes on. The verdict is data: the result is 0 whenever the runs
    * were made, and 1 on a failure to record them. The requests are those of the account `Patterns.AccountName`,
    * created first if the service has none. `tuning` adjusts the configuration of the bench's
    * gateways. Without a service or an account to run as, the call fails
    */
  def run(client: AspenClient, service: String, patterns: List[String], settings: BenchSettings, out: PrintStream,
          sizes: Sizes = Sizes(), gatewayCounts: Option[List[Int]] = None,
          tuning: GatewayConfig => GatewayConfig = identity): Future[Int] =
    given ExecutionContext = client.clientContext
    for
      loaded <- Service.load(client, service)
      owner <- Patterns.account(loaded)
      code <- runWith(patterns, settings, out, gatewayCounts): (name, gateways) =>
        Patterns(name, client, service, owner, gateways, sizes, tuning = tuning)
    yield
      code

  /** `run`, the variants of a pattern and gateway count from `variants` */
  private[amoebas3] def runWith(patterns: List[String], settings: BenchSettings, out: PrintStream,
                                gatewayCounts: Option[List[Int]])
                               (variants: (String, Int) => (Variant, Variant))(using ExecutionContext): Future[Int] =
    val jobs = patterns.flatMap: name =>
      if Scaled(name) then gatewayCounts.getOrElse(List(settings.gateways)).map(name -> _) else List(name -> 1)
    val before = RetryCounters.snapshot()
    def next(rest: List[(String, Int)]): Future[Unit] = rest match
      case Nil => Future.unit
      case (name, gateways) :: tail =>
        Future.delegate(pattern(name, gateways, settings, out, variants)).flatMap(_ => next(tail))
    next(jobs).map: _ =>
      val delta = RetryCounters.delta(before, RetryCounters.snapshot())
      for site <- List("stamp.retry", "stamp.exit") do
        out.println(s"$site: ${delta.iterator.collect { case ((s, _), n) if s == site => n }.sum}")
      0
    .recover:
      case NonFatal(err) =>
        Console.err.println(s"Error: ${err.getMessage}")
        1

  private def pattern(name: String, gateways: Int, settings: BenchSettings, out: PrintStream,
                      variants: (String, Int) => (Variant, Variant))(using ExecutionContext): Future[Unit] =
    val file = settings.out / s"$name-g$gateways.jsonl"
    os.makeDir.all(settings.out)
    val (hot, control) = variants(name, gateways)
    val measured = settings.copy(warmup = Patterns.warmup(name, settings.warmup),
      duration = settings.shortestWindows.get(name).filter(_ > settings.duration).getOrElse(settings.duration))
    if measured.duration != settings.duration then
      out.println(s"$name measures windows of ${measured.duration}, not ${settings.duration}")
    val max = Patterns.maxConcurrency(name)
    val (concurrency, skipped) = settings.concurrency.partition(c => max.forall(c <= _))
    max.foreach: m =>
      if skipped.nonEmpty then
        out.println(s"$name runs at concurrencies up to $m: it skips concurrencies ${skipped.mkString(", ")}")
    val steps = for
      c <- concurrency
      run <- 1 to settings.repeat
      side <- List((hot, c), (control, Patterns.controlConcurrency(name, c)))
    yield (side._1, c, side._2, run)

    def one(variant: Variant, c: Int, runAt: Int, run: Int): Future[Point] =
      // Recorded under the requested concurrency, so that the verdict pairs hot with control. A failed point is an
      // invalid one: the run goes on
      Future.delegate(Runner.point(name, variant, gateways, runAt, run, measured))
        .map(_.copy(concurrency = c))
        .recover:
          case NonFatal(err) =>
            val reason = Option(err.getMessage).getOrElse(err.toString)
            Point(name, variant.name, gateways, c, run, 0, 0, 0, 0.0, 0.0, 0.0, Map.empty, Some(reason))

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
        case Verdict.NotJudged => "not judged, as its ratio is what the hot side's extra work costs"
      out.println(s"$label: $summary")
