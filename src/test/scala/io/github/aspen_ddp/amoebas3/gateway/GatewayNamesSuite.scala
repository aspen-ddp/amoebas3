package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite

import java.util.UUID
import scala.concurrent.Future
import scala.util.Success

class GatewayNamesSuite extends AmoebaS3Suite:

  private def config(id: UUID, name: String): GatewayConfig =
    GatewayConfig("s3-test", id, gatewayName = Some(name))

  test("validate accepts letters, digits, '.', '_' and '-' up to 64 characters"):
    val accepted = List("a", "gw-1", "Gate_Way.2", "0", "a" * 64, "...", "-_.")
    val refused = List("", "a" * 65, "a/b", "a b", "é")
    accepted.foreach(n => GatewayNames.validate(n) shouldBe Right(n))
    refused.foreach(n => GatewayNames.validate(n) shouldBe a[Left[?, ?]])
    succeed

  atest("a first start registers the name, and a later start of the name finds the same id"):
    for
      service <- newService()
      (id, registered) <- GatewayNames.resolveName(client, "s3-test", "gw-1")
      gateway <- Gateway.start(client, config(id, "gw-1"))
      _ = gateway.stop()
      (again, registeredNow) <- GatewayNames.resolveName(client, "s3-test", "gw-1")
      restarted <- Gateway.start(client, config(again, "gw-1"))
      listed <- GatewayNames.list(service)
      found <- GatewayNames.lookup(service, "gw-1")
      absent <- GatewayNames.lookup(service, "gw-2")
    yield
      registered shouldBe false
      (again, registeredNow) shouldBe (id, true)
      restarted.stateObject shouldBe gateway.stateObject
      listed shouldBe List("gw-1" -> id)
      found shouldBe Some(id)
      absent shouldBe None

  atest("two first starts of one name: one registers, the other fails GatewayNameTaken and then resolves the winner"):
    for
      _ <- newService()
      (a, aRegistered) <- GatewayNames.resolveName(client, "s3-test", "gw")
      (b, bRegistered) <- GatewayNames.resolveName(client, "s3-test", "gw")
      outcomes <- Future.sequence(List(a, b).map(id => Gateway.start(client, config(id, "gw")).transform(Success(_))))
      winner = outcomes.flatMap(_.toOption).head
      (resolved, registered) <- GatewayNames.resolveName(client, "s3-test", "gw")
    yield
      (aRegistered, bRegistered) shouldBe (false, false)
      a should not be b
      outcomes.count(_.isSuccess) shouldBe 1
      outcomes.flatMap(_.failed.toOption) shouldBe List(GatewayNameTaken("gw"))
      (resolved, registered) shouldBe (winner.id, true)

  atest("a named first start reported TransactionOutcomeUnknown finds its own registration on retry"):
    for
      service <- newService()
      (id, _) <- GatewayNames.resolveName(client, "s3-test", "gw-1")
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(_ => true)
      gateway <- Gateway.start(client, config(id, "gw-1"))
      found <- GatewayNames.lookup(service, "gw-1")
      listed <- GatewayNames.list(service)
    yield
      net.pendingUnknownCommits shouldBe 0
      gateway.id shouldBe id
      found shouldBe Some(id)
      listed shouldBe List("gw-1" -> id)

  atest("an invalid name fails InvalidGatewayName before any transaction"):
    val id = UUID.randomUUID()
    for
      _ <- newService()
      (started, resolved) <- audited: audit =>
        for
          started <- Gateway.start(client, config(id, "a/b")).failed
          resolved <- GatewayNames.resolveName(client, "s3-test", "a b").failed
        yield
          audit.builtExceptMarks shouldBe empty
          (started, resolved)
      // The failed start does not hold the id
      gateway <- Gateway.start(client, GatewayConfig("s3-test", id))
    yield
      started shouldBe a[InvalidGatewayName]
      started.asInstanceOf[InvalidGatewayName].name shouldBe "a/b"
      resolved shouldBe a[InvalidGatewayName]
      gateway.id shouldBe id

  atest("registration passes PinAudit"):
    for
      _ <- newService()
      (id, _) <- GatewayNames.resolveName(client, "s3-test", "gw-1")
      _ <- audited: audit =>
        Gateway.start(client, config(id, "gw-1")).map(_ => audit.built should not be empty)
    yield
      succeed

  atest("a gateway started without a name is not listed"):
    for
      service <- newService()
      _ <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      listed <- GatewayNames.list(service)
    yield
      listed shouldBe Nil
