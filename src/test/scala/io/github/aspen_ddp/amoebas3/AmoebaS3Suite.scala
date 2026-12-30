package io.github.aspen_ddp.amoebas3

import io.github.aspen_ddp.amoebas3.accounts.Accounts
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.aspen.{IntegrationTestSuite, PinAudit}
import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator

import org.scalatest.{Failed, FutureOutcome, Outcome}

import java.util.concurrent.{Executors, TimeUnit, TimeoutException}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.{Failure, Success, Try}

/** The base of amoebas3's suites that run a whole Aspen system in memory, with amoebas3's types on its hosts */
abstract class AmoebaS3Suite extends IntegrationTestSuite:

  override def userTypeFactories: List[RegisteredTypeFactory] = StaticTypeRegistry.factories

  /** How long a test may run (real time) before it fails, so that a hang fails its test rather than the run */
  def testTimeout: FiniteDuration = 120.seconds

  /** `testTimeout`, for a suite one of whose tests takes longer than the others */
  def testTimeoutFor(testName: String): FiniteDuration = testTimeout

  /** Runs each test for `testTimeoutFor` it at most: past it the test fails, and the fixture's teardown runs, while the
    * test's future is left behind
    */
  override def withFixture(test: NoArgAsyncTest): FutureOutcome =
    val limit = testTimeoutFor(test.name)
    super.withFixture(new NoArgAsyncTest:
      val configMap = test.configMap
      val name = test.name
      val scopes = test.scopes
      val text = test.text
      val tags = test.tags
      val pos = test.pos
      def apply(): FutureOutcome =
        val outcome = Promise[Outcome]()
        val timedOut: Runnable = () =>
          outcome.trySuccess(Failed(new TimeoutException(s"The test did not complete within $limit")))
        val timer = AmoebaS3Suite.timers.schedule(timedOut, limit.toMillis, TimeUnit.MILLISECONDS)
        val run =
          try test().toFuture
          catch case err: Throwable => Future.successful(Failed(err))
        val finished = (result: Try[Outcome]) =>
          timer.cancel(false)
          outcome.tryComplete(result)
        run.onComplete(finished)(using ExecutionContext.parasitic)
        new FutureOutcome(outcome.future))

  /** A new service named `name`, whose index and data objects both come from the radicle's pool, with the accounts
    * `owner` (`Owner`) and `stranger` (`Stranger`)
    */
  def newService(name: String = "s3-test"): Future[Service] =
    for
      pool <- client.getStoragePool(radicle.poolId)
      allocator = new PoolObjectAllocator(client, pool)
      service <- Service.create(client, name, allocator, allocator)
      accounts = new Accounts(service)
      _ <- accounts.create("owner", AmoebaS3Suite.Owner)
      _ <- accounts.create("stranger", AmoebaS3Suite.Stranger)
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

object AmoebaS3Suite:
  /** The account that owns what a suite makes, and another one: `newService` creates both */
  val Owner: AccountId = AccountId.hashOf("owner")
  val Stranger: AccountId = AccountId.hashOf("stranger")

  /** The timers of `testTimeoutFor`, on a daemon thread of their own: a hang of a test's threads does not stop them */
  private val timers = Executors.newSingleThreadScheduledExecutor: r =>
    val t = new Thread(r, "amoebas3-test-timeout")
    t.setDaemon(true)
    t
