package io.github.aspen_ddp.amoebas3.bucket

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Keeps requests from taking a bucket's record without being checked. A request's way is `BucketRegistry.get`, or
  * `getRevised` if it changes the record, with an `AccessCheck` of its own. Only the registry itself, the cleanup and
  * the lifecycle runs, which act for no account, and the administrator's grants read a record unchecked
  */
class UncheckedReadsSuite extends AnyFunSuite with Matchers:
  private val main = os.pwd / "src" / "main" / "scala"

  /** The main source files that contain `text` */
  private def using(text: String): Set[String] =
    os.walk(main).filter(f => f.ext == "scala" && os.read(f).contains(text)).map(_.last).toSet

  test("only the bucket registry, the cleanup handlers, the lifecycle runs and the grants read records unchecked"):
    using("getUnchecked(") shouldBe Set("BucketRegistry.scala", "CleanupHandlers.scala",
      "BucketGrants.scala", "LifecycleRuns.scala", "LifecycleScheduler.scala", "LifecycleTask.scala")

  test("only the lifecycle scheduler lists the buckets with rules, whose records are unchecked too"):
    using("withLifecycle(") shouldBe Set("BucketRegistry.scala", "LifecycleScheduler.scala")

  test("only the object store, for DeleteObjects (each key is checked), makes a check that refuses nothing"):
    using("Authorize.Always") shouldBe Set("ObjectStore.scala")
    using("Authorize.*") shouldBe empty
    using("Authorize.{") shouldBe empty

  test("only the bucket registry, a bucket's deletion task and the grants use the registry's tree"):
    using("ServiceTree.Buckets") shouldBe
      Set("BucketRegistry.scala", "BucketDeletionTask.scala", "BucketGrants.scala")
    using("ServiceTree.*") shouldBe empty
    using("ServiceTree.{") shouldBe empty
