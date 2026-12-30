package io.github.aspen_ddp.amoebas3.backend

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.accounts.Accounts
import io.github.aspen_ddp.amoebas3.bucket.{BucketGrants, BucketRegistry, BucketSettings, Buckets}
import io.github.aspen_ddp.amoebas3.cleanup.{CleanupDrainer, CleanupFixtures}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, LifecycleRun}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.lifecycle.LifecycleRuns
import io.github.aspen_ddp.amoebas3.objects.VersionFixtures
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.storage.{BucketInfo, CreateBucketRequest, Permission,
  PutBucketVersioningRequest, StorageBackend}
import io.github.aspen_ddp.asyncs3.testkit.{ConformanceSupport, LifecycleConformance, ObjectLockConformance,
  StorageBackendConformance, VersioningConformance}
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision
import org.scalatest.Assertion

import java.time.Instant
import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** All the library's conformance tests against AspenBackend */
class AspenConformanceSuite extends AspenConformance with StorageBackendConformance

/** Those of versions, of locks and of lifecycle rules, on trees whose nodes split at `VersionFixtures.SmallNode` bytes
  * once a bucket's versioning is set: a few versions span several
  */
class SmallNodesConformanceSuite extends AspenConformance with LifecycleConformance
    with VersioningConformance with ObjectLockConformance:
  override protected def newBackend(gateway: Gateway): StorageBackend =
    val buckets = new BucketRegistry(gateway.service)
    new AspenBackend(gateway, buckets):
      override def putBucketVersioning(request: PutBucketVersioningRequest): Future[Unit] =
        small(request.bucket)(super.putBucketVersioning(request))

      /** One with Object Lock keeps versions from the start */
      override def createBucket(request: CreateBucketRequest): Future[BucketInfo] =
        super.createBucket(request).flatMap: info =>
          if request.objectLock then small(request.name)(Future.unit).map(_ => info) else Future.successful(info)

      private def small(bucket: String)(set: => Future[Unit]): Future[Unit] =
        VersionFixtures.onSmallNodes(gateway.service, buckets, bucket)(set)

/** What a suite of the library's conformance tests needs to run them against AspenBackend, on a fresh Aspen system,
  * service and gateway per test, every transaction audited for its pin
  */
abstract class AspenConformance extends AmoebaS3Suite with ConformanceSupport with CleanupFixtures:
  private var gateway: Option[Gateway] = None
  private var drainer: Option[CleanupDrainer] = None
  /** The drainer's clock: past every due time, and moved on past the backoff of an entry skipped */
  @volatile private var drainerTime = 0L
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
          _ = drainerTime = System.currentTimeMillis() + 1.day.toMillis
          _ = drainer = Some(CleanupDrainer.create(started, new BucketRegistry(started.service), () => drainerTime))
          _ = current = Some(newBackend(started))
          result <- body
        yield
          result

  protected def newBackend(gateway: Gateway): StorageBackend = new AspenBackend(gateway)

  /** An account of the service, under a name of its own */
  override protected def newAccount(): Future[AccountId] =
    val started = gateway.getOrElse(throw IllegalStateException("an account asked for outside a test"))
    new Accounts(started.service).create(s"account-${UUID.randomUUID()}").map(_.id)

  protected def setGrants(bucket: String, grants: Map[AccountId, Set[Permission]]): Future[Unit] =
    val started = gateway.getOrElse(throw IllegalStateException("grants set outside a test"))
    val granted = new BucketGrants(started.service)
    granted.list(bucket).flatMap: access =>
      val revoked = access.grants.keySet.diff(grants.keySet).map(_ -> Set.empty[Permission])
      (revoked ++ grants).foldLeft(Future.unit):
        case (done, (account, rights)) => done.flatMap(_ => granted.set(bucket, account, rights))

  /** A run as of `now`, though one of today may be done: waits until it is over. A bucket without rules has none */
  override protected def runLifecycle(bucket: String, now: Instant): Option[Future[Unit]] = gateway.map: g =>
    val buckets = new BucketRegistry(g.service)
    val settings = new BucketSettings(g.service, buckets)

    def record(): Future[BucketRecord] = buckets.getUnchecked(bucket).map(_.get)

    /** The last run, and the revision of its key, which tells it from an equal one before it */
    def last(): Future[(Option[LifecycleRun], ObjectRevision)] =
      for
        r <- record()
        held <- client.settledReader.read(Buckets.settingsObject(r))
      yield
        (LifecycleRuns.read(held), held.contents(BucketSettings.RunKey).revision)

    def over(before: ObjectRevision): Future[Unit] =
      last().flatMap: (run, revision) =>
        if revision != before && run.exists(_.state.isDone) then Future.unit
        else client.after(20.millis).flatMap(_ => over(before))

    g.lifecycleClock = () => now.toEpochMilli
    for
      (_, before) <- last()
      claimed <- LifecycleRuns.claim(g, buckets, settings, bucket)
      hasRules <- record().map(!_.lifecycleId.isEmpty)
      _ = assert(claimed == hasRules, s"the run of $bucket was claimed: $claimed")
      _ <- if claimed then over(before) else Future.unit
    yield ()

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None
    drainer = None
    current = None

  /** The copy tests write up to 16 MiB several times over, and settle in mid-test */
  override protected def conformanceTimeout: FiniteDuration = 2.minutes

  /** A machine busy with other suites is slow to do what must come before the date */
  override protected def retentionMargin: FiniteDuration = 10.seconds

  /** The body and the `settle()` after it, each of `conformanceTimeout` */
  override def testTimeout: FiniteDuration = 5.minutes

  /** Waits for the transactions running, and empties the gateway's cleanup queue, its entries due or not: whatever a
    * test then reads is what no cleanup will ever free
    */
  override protected def settle(): Future[Unit] =
    def drained(rounds: Int): Future[Unit] =
      for
        _ <- waitForTransactionsToComplete()
        _ <- drainer.fold(Future.unit)(_.drainOnce().map(_ => ()))
        queue <- gateway.fold(Future.successful(Nil))(queued(_))
        _ <-
          if queue.isEmpty then
            waitForTransactionsToComplete()
          else if rounds <= 1 then
            Future.failed(new AssertionError(s"The cleanup queue does not drain: $queue"))
          else
            drainerTime += CleanupDrainer.MaxBackoff.toMillis
            drained(rounds - 1)
      yield ()
    drained(rounds = 10)
