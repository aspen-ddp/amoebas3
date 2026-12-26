package io.github.aspen_ddp.amoebas3.bucket

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Keeps requests from taking a bucket's record without being checked: only the registry itself and the cleanup, which
  * acts for no account, call `getUnchecked`. A request's way is `BucketRegistry.get`, with an `AccessCheck`
  */
class UncheckedReadsSuite extends AnyFunSuite with Matchers:
  private val main = os.pwd / "src" / "main" / "scala"

  test("only the bucket registry and the cleanup handlers read a bucket's record unchecked"):
    val files = os.walk(main).filter(_.ext == "scala")
    files.filter(f => os.read(f).contains("getUnchecked(")).map(_.last).toSet shouldBe
      Set("BucketRegistry.scala", "CleanupHandlers.scala")
