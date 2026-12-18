package io.github.aspen_ddp.amoebas3.backend

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.asyncs3.storage.StorageBackend
import io.github.aspen_ddp.asyncs3.testkit.{BucketConformance, ListingConformance, MultipartConformance,
  ObjectConformance}
import org.scalatest.Assertion

import java.util.UUID
import scala.concurrent.Future

/** The library's bucket, object, listing and multipart conformance tests against AspenBackend, on a fresh Aspen
  * system, service and gateway per test, every transaction audited for its pin
  */
class AspenConformanceSuite extends AmoebaS3Suite with BucketConformance with ObjectConformance
  with ListingConformance with MultipartConformance:
  private var gateway: Option[Gateway] = None
  private var current: Option[StorageBackend] = None

  protected def backend: StorageBackend =
    current.getOrElse(throw IllegalStateException("backend read outside a test"))

  /** The test's backend is built in the test's body: building it takes transactions, which the lockstep test network
    * runs on the test's thread, so it cannot be built in `subFixtureSetup`
    */
  override protected def conformance(name: String)(body: => Future[Assertion]): Unit =
    super.conformance(name):
      audited: _ =>
        for
          _ <- newService()
          started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
          _ = gateway = Some(started)
          _ = current = Some(new AspenBackend(started))
          result <- body
        yield
          result

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None
    current = None

  override protected def settle(): Future[Unit] = waitForTransactionsToComplete()
