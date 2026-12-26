package io.github.aspen_ddp.amoebas3.repack

import org.scalatest.funsuite.AnyFunSuite

class RepacksSuite extends AnyFunSuite:
  private val MiB = 1 << 20

  // The parts' sizes in MiB, over segments of 8 MiB; the least savings in percent; whether the object qualifies
  private val cases = Seq(
    // 4 slots, 3 needed
    (Seq(5, 5, 5, 5), 10, true),
    (Seq(5, 5, 5, 5), 25, true),
    (Seq(5, 5, 5, 5), 26, false),
    // 8 slots, 5 needed
    (Seq.fill(8)(5), 37, true),
    (Seq.fill(8)(5), 38, false),
    // Uniform
    (Seq(8, 8, 3), 0, false),
    // Not uniform, but saves no slot
    (Seq(5, 8), 0, false),
    (Seq(5, 5, 0), 0, false),
    // 39 slots, 38 needed
    (Seq(100, 100, 100), 10, false),
    (Seq(100, 100, 100), 0, true),
    // 100 is off
    (Seq(5, 3), 100, false),
    // No data
    (Seq(0), 0, false))

  for (parts, minSavings, expected) <- cases do
    test(s"parts of ${parts.mkString(", ")} MiB at $minSavings percent: $expected"):
      assert(Repacks.qualifies(parts.map(_.toLong * MiB), 8 * MiB, minSavings) == expected)
