package io.github.aspen_ddp.amoebas3

import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.aspen.{IntegrationTestSuite, PinAudit}
import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator

import scala.concurrent.Future
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success}

/** The base of amoebas3's suites that run a whole Aspen system in memory, with amoebas3's types on its hosts */
abstract class AmoebaS3Suite extends IntegrationTestSuite:

  override def userTypeFactories: List[RegisteredTypeFactory] = StaticTypeRegistry.factories

  /** A new service named `name`, whose index and data objects both come from the radicle's pool */
  def newService(name: String = "s3-test"): Future[Service] =
    for
      pool <- client.getStoragePool(radicle.poolId)
      allocator = new PoolObjectAllocator(client, pool)
      service <- Service.create(client, name, allocator, allocator)
    yield
      service

  /** `s` with the read deadline `deadline`. Named arguments: several of Service's parameters share a type */
  def withReadDeadline(s: Service, deadline: FiniteDuration): Service =
    new Service(client = s.client, id = s.id, name = s.name, root = s.root, indexAllocatorId = s.indexAllocatorId,
      dataAllocatorId = s.dataAllocatorId, readDeadline = deadline)

  /** Runs `f` with a PinAudit of every transaction the client builds meanwhile, failing if any was unpinned and not
    * replay safe
    */
  def audited[A](f: PinAudit => Future[A]): Future[A] =
    val audit = new PinAudit(client)
    val result = try f(audit) catch
      case err: Throwable => Future.failed(err)
    result.transform: outcome =>
      audit.stop()
      outcome match
        case Success(a) =>
          withClue("unpinned transactions: ")(audit.unpinned shouldBe empty)
          Success(a)
        case failed: Failure[A] => failed
