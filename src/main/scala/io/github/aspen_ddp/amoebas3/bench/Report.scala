package io.github.aspen_ddp.amoebas3.bench

import io.github.aspen_ddp.amoebas3.RetryCounters.Kind

enum Verdict:
  case Fine
  /** Why: the concurrency at which the ratio fell, and the site that collided */
  case ChangeCalledFor(reasons: List[String])
  case Invalid(reasons: List[String])
  /** The pattern's two sides differ in what they do, so their ratio shows a cost, not a hot spot */
  case NotJudged

object Report:
  /** The least share of its control's keys per second the hot run keeps, and the retries per op it stays under more
    * than its control's: retries both sides see alike (the liveness stamp, the drainer, the frees, the allocators) do
    * not count against the hot run
    */
  val MinRatio = 0.70
  val MaxRetriesPerOp = 1.0

  def jsonLine(p: Point): String =
    val retries = p.retries.toList.sortBy((k, _) => (k._1, k._2.ordinal)).map:
      case ((site, kind), n) =>
        s"""{"site":${str(site)},"kind":${str(kind.toString)},"count":$n}"""
    Seq(
      s""""pattern":${str(p.pattern)}""", s""""variant":${str(p.variant)}""", s""""gateways":${p.gateways}""",
      s""""concurrency":${p.concurrency}""", s""""run":${p.run}""", s""""ops":${p.ops}""", s""""keys":${p.keys}""",
      s""""failures":${p.failures}""", s""""seconds":${num(p.seconds)}""", s""""p50Millis":${num(p.p50Millis)}""",
      s""""p99Millis":${num(p.p99Millis)}""", s""""retries":[${retries.mkString(",")}]""",
      s""""splits":{"end":${p.splits.end},"balanced":${p.splits.balanced},"many":${p.splits.many}}""",
      s""""invalid":${p.invalid.fold("null")(str)}""", s""""firstFailure":${p.firstFailure.fold("null")(str)}"""
    ).mkString("{", ",", "}")

  /** Per concurrency: medians over the repeats of hot and control, the ratio, retries per op and the verdict. Before
    * the verdict, the first failure of each point that had one
    */
  def table(points: Seq[Point]): String =
    val header = f"${"conc"}%5s ${"hot keys/s"}%12s ${"ctl keys/s"}%12s ${"ratio"}%8s ${"hot p50"}%9s " +
      f"${"hot p99"}%9s ${"ctl p50"}%9s ${"ctl p99"}%9s ${"hot retry/op"}%13s ${"ctl retry/op"}%13s " +
      f"${"hot other/op"}%13s ${"hot end/bal"}%12s ${"ctl end/bal"}%12s ${"fail"}%6s"
    val rows = byConcurrency(points).map: (c, hot, ctl) =>
      val ratio =
        if hot.nonEmpty && ctl.nonEmpty then pct(median(hot.map(_.keysPerSecond)), median(ctl.map(_.keysPerSecond)))
        else "-"
      def m(ps: Seq[Point], f: Point => Double): Double = if ps.isEmpty then Double.NaN else median(ps.map(f))
      def d(x: Double, digits: Int): String = if x.isNaN then "-" else s"%.${digits}f".format(x)
      def splits(ps: Seq[Point]): String =
        if ps.isEmpty then "-" else s"${median(ps.map(_.splits.end.toDouble)).toLong}/" +
          s"${median(ps.map(_.splits.balanced.toDouble)).toLong}"
      val fail = (hot ++ ctl).map(_.failures).sum
      f"$c%5d ${d(m(hot, _.keysPerSecond), 1)}%12s ${d(m(ctl, _.keysPerSecond), 1)}%12s $ratio%8s " +
        f"${d(m(hot, _.p50Millis), 1)}%9s ${d(m(hot, _.p99Millis), 1)}%9s ${d(m(ctl, _.p50Millis), 1)}%9s " +
        f"${d(m(ctl, _.p99Millis), 1)}%9s ${d(m(hot, _.retriesPerOp), 3)}%13s ${d(m(ctl, _.retriesPerOp), 3)}%13s " +
        f"${d(m(hot, _.otherPerOp), 3)}%13s ${splits(hot)}%12s ${splits(ctl)}%12s $fail%6d"
    val v = verdict(points) match
      case Verdict.Fine => "verdict: fine"
      case Verdict.ChangeCalledFor(rs) => "verdict: a change is called for" + rs.map("\n  - " + _).mkString
      case Verdict.Invalid(rs) => "verdict: invalid" + rs.map("\n  - " + _).mkString
      case Verdict.NotJudged => "verdict: none, the ratio is what the hot side's extra work costs"
    val failures = points.flatMap: p =>
      p.firstFailure.map(f => s"first failure of ${p.variant} at concurrency ${p.concurrency}, run ${p.run}: $f")
    ((header +: rows) ++ failures :+ v).mkString("\n")

  /** The points of one pattern and gateway count: hot and control paired by concurrency, medians over the repeats */
  def verdict(points: Seq[Point]): Verdict =
    val invalid = points.filter(_.invalid.isDefined).map: p =>
      s"${p.variant} at concurrency ${p.concurrency}, run ${p.run}: ${p.invalid.get}"
    if points.isEmpty then Verdict.Invalid(List("no points"))
    else if invalid.nonEmpty then Verdict.Invalid(invalid.toList)
    else
      val rows = byConcurrency(points)
      val unpaired = rows.collect:
        case (c, hot, ctl) if hot.isEmpty || ctl.isEmpty =>
          s"concurrency $c has no ${if hot.isEmpty then "hot" else "control"} run"
      if unpaired.nonEmpty then Verdict.Invalid(unpaired.toList)
      else if points.exists(p => Patterns.ComparesCosts(p.pattern)) then Verdict.NotJudged
      else
        val reasons = rows.flatMap: (c, hot, ctl) =>
          val h = median(hot.map(_.keysPerSecond))
          val k = median(ctl.map(_.keysPerSecond))
          val ratioReason =
            if k > 0 && h / k < MinRatio then
              Some(f"at concurrency $c the hot run keeps ${h / k * 100}%.1f%% of its control's keys per second " +
                f"(least ${MinRatio * 100}%.0f%%)${collided(hot)}")
            else None
          val r = median(hot.map(_.retriesPerOp))
          val rc = median(ctl.map(_.retriesPerOp))
          val retryReason =
            if r - rc >= MaxRetriesPerOp then
              Some(f"at concurrency $c the hot run retries $r%.2f times per operation, its control $rc%.2f " +
                f"(a difference under ${MaxRetriesPerOp}%.0f)${collided(hot)}")
            else None
          ratioReason.toList ++ retryReason.toList
        if reasons.isEmpty then Verdict.Fine else Verdict.ChangeCalledFor(reasons.toList)

  /** ", collided at <site>" for the site with the most retries over the runs, when there is one */
  private def collided(hot: Seq[Point]): String =
    val bySite = hot.flatMap(_.retries.toSeq).filter(_._1._2 != Kind.Other).groupMapReduce(_._1._1)(_._2)(_ + _)
    if bySite.isEmpty then "" else s", collided at ${bySite.maxBy(_._2)._1}"

  private def byConcurrency(points: Seq[Point]): List[(Int, Seq[Point], Seq[Point])] =
    points.map(_.concurrency).distinct.sorted.toList.map: c =>
      val at = points.filter(_.concurrency == c)
      (c, at.filter(_.variant == "hot"), at.filter(_.variant == "control"))

  private def median(xs: Seq[Double]): Double =
    val s = xs.sorted
    if s.size % 2 == 1 then s(s.size / 2) else (s(s.size / 2 - 1) + s(s.size / 2)) / 2

  private def pct(h: Double, k: Double): String = if k > 0 then f"${h / k * 100}%.1f%%" else "-"

  private def num(d: Double): String = if d.isNaN || d.isInfinite then "0" else java.lang.Double.toString(d)

  private def str(s: String): String =
    val b = new StringBuilder("\"")
    s.foreach:
      case '"' => b ++= "\\\""
      case '\\' => b ++= "\\\\"
      case '\n' => b ++= "\\n"
      case '\r' => b ++= "\\r"
      case '\t' => b ++= "\\t"
      case c if c < ' ' => b ++= f"\\u${c.toInt}%04x"
      case c => b += c
    (b += '"').toString
