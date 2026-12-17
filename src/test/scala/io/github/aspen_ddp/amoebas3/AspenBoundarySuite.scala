package io.github.aspen_ddp.amoebas3

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.util.matching.Regex

/** Keeps amoeba-s3 an ordinary user of Aspen: it may use neither Aspen's server nor the `aspen` program, and may not put
  * code in Aspen's packages to reach what is private to them. Comments are skipped.
  */
class AspenBoundarySuite extends AnyFunSuite with Matchers:
  private val src = os.pwd / "src"

  /** Any use of the server, by full name or in a braced import, which may span lines */
  private val serverUse = raw"\baspen\.(\{[^}]*\b)?server\b".r
  // A wildcard import of the command line toolkit's package brings in aspen's own Main
  private val aspenProgramUse = raw"\baspen\.cmdline\.(\*|\{[^}]*(\*|\b(Main|AspenArgs)\b)|Main\b|AspenArgs\b)".r
  private val aspenPackage = raw"(?m)^\s*package\s+io\.github\.aspen_ddp(\.aspen\b|\s*[:{]?\s*$$)".r

  private def sources(dir: os.Path): Seq[os.Path] =
    val files = os.walk(dir).filter(f => f.ext == "scala" || f.ext == "java")
    files should not be empty
    files

  /** The number of each line on which a forbidden use ends, ignoring comment lines */
  private def usesIn(text: String, forbidden: Regex*): Seq[Int] =
    val code = text.linesIterator.map: line =>
      val t = line.trim
      if t.startsWith("//") || t.startsWith("*") || t.startsWith("/*") then "" else line
    .mkString("\n")
    forbidden.flatMap(_.findAllMatchIn(code)).map(m => code.take(m.end).count(_ == '\n') + 1).distinct.sorted

  private def uses(dir: os.Path, forbidden: Regex*): Seq[String] =
    for
      file <- sources(dir)
      n <- usesIn(os.read(file), forbidden*)
    yield s"${file.relativeTo(src)}:$n"

  test("the scan finds every form of use and ignores comments"):
    usesIn("import io.github.aspen_ddp.aspen.server.Host", serverUse) shouldBe Seq(1)
    usesIn("import io.github.aspen_ddp.aspen.{\n  client,\n  server\n}", serverUse) shouldBe Seq(3)
    usesIn("// io.github.aspen_ddp.aspen.server\n/** aspen.server */\n * aspen.server", serverUse) shouldBe empty
    usesIn("import io.github.aspen_ddp.aspen.{client}\nval server = 1", serverUse) shouldBe empty

    usesIn("import io.github.aspen_ddp.aspen.cmdline.*", aspenProgramUse) shouldBe Seq(1)
    usesIn("import io.github.aspen_ddp.aspen.cmdline.{\n  Command,\n  Main as M\n}", aspenProgramUse) shouldBe Seq(3)
    usesIn("import io.github.aspen_ddp.aspen.cmdline.{Command}\nobject Main", aspenProgramUse) shouldBe empty

    usesIn("package io.github.aspen_ddp.aspen.client", aspenPackage) shouldBe Seq(1)
    usesIn("package io.github.aspen_ddp.aspen", aspenPackage) shouldBe Seq(1)
    usesIn("package io.github.aspen_ddp", aspenPackage) shouldBe Seq(1)
    usesIn("package io.github.aspen_ddp.amoebas3.cmdline", aspenPackage) shouldBe empty

  test("no use of Aspen's server or of the aspen program"):
    uses(src / "main", serverUse, aspenProgramUse) shouldBe empty

  test("no code, tests included, in Aspen's packages"):
    uses(src, aspenPackage) shouldBe empty
