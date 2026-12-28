package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, BucketSetting, BucketSettings}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, LifecycleRun}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.aspen.common.util.{DaemonThreads, byte2uuid}

import com.google.protobuf.ByteString

import java.util.UUID
import java.util.concurrent.{RejectedExecutionException, ScheduledThreadPoolExecutor, ThreadLocalRandom, TimeUnit}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Random, Try}

object LifecycleScheduler:
  /** Starts the looks, which stop with the gateway. The gateway must have settled, as each run is a task of its
    * executor
    */
  def start(gateway: Gateway, buckets: BucketRegistry): LifecycleScheduler =
    val scheduler = new LifecycleScheduler(gateway, buckets)
    scheduler.startLoop()
    scheduler

  /** Whether a bucket whose run key says `run`, and whose rules in force are `rulesId`, is due a run on `today`: its
    * last one began on an earlier day, or went by other rules, or there was none. One under way in a gateway that is
    * not `registered` counts as none. One done tomorrow is taken for today's, as the clocks of gateways differ a little
    * around midnight; one done later than that was dated by a wrong clock, and must not hold up the next
    */
  def isDue(run: Option[LifecycleRun], today: Long, rulesId: ByteString, registered: UUID => Boolean): Boolean =
    run.map(_.state) match
      case Some(LifecycleRun.State.Running(r)) => !registered(byte2uuid(r.gatewayId.toByteArray))
      case Some(LifecycleRun.State.Done(d)) => d.rulesId != rulesId || d.day < today || d.day > today + 1
      case _ => true

/** Has the gateway begin the runs of the lifecycle rules of its service's buckets: one a day for each bucket, after
  * midnight UTC, when objects fall due, and one soon after its rules changed. Each gateway of the service looks for
  * itself, and the claim (`LifecycleRuns.claim`) lets only one of them have a bucket.
  *
  * A look walks the bucket registry, and goes through the buckets with rules in random order, so that gateways share
  * them: it reads each one's settings object, and claims it if it is due (`LifecycleScheduler.isDue`), until the
  * gateway has `lifecycleParallelism` runs under way. What is left waits for the next look, here or elsewhere.
  *
  * Only for the gateway that this process serves. Those it looks after (`Caretaker`) finish the runs they have, and
  * begin none
  */
final class LifecycleScheduler private[amoebas3] (gateway: Gateway, buckets: BucketRegistry, settings: BucketSettings):

  /** A scheduler whose loop is not started, for tests that look themselves. Stops with the gateway */
  private[amoebas3] def this(gateway: Gateway, buckets: BucketRegistry) =
    this(gateway, buckets, new BucketSettings(gateway.service, buckets))

  private given ExecutionContext = gateway.service.client.clientContext

  /** Runs the loop's looks. Daemon: a process exits without stopping it */
  private val scheduler =
    val s = new ScheduledThreadPoolExecutor(1, DaemonThreads.factory(s"gateway-${gateway.id}-lifecycle"))
    s.setRemoveOnCancelPolicy(true)
    s

  @volatile private var stopped = false

  gateway.onStop: () =>
    stopped = true
    scheduler.shutdownNow()

  /** One look: claims due buckets while the gateway has room. Answers those claimed. Never fails: a bucket that cannot
    * be read or claimed is logged and passed over, and so is a look that cannot read the registries. Looks must not
    * overlap
    */
  def lookOnce(): Future[Vector[String]] =
    val before = gateway.lifecycleRunning
    if !hasRoom(before, 0) then
      Future.successful(Vector.empty)
    else
      Future.delegate:
        for
          withRules <- buckets.withLifecycle()
          registered <- if withRules.isEmpty then Future.successful(Set.empty[UUID])
            else Gateway.registeredGateways(gateway.service).map(_.map(_._1).toSet)
          claimed <- claimDue(Random.shuffle(withRules).toList, registered, before, Vector.empty)
        yield claimed
      .recover: err =>
        scribe.warn(s"Gateway ${gateway.id} could not look for buckets whose lifecycle rules are due: $err", err)
        Vector.empty

  /** Whether another run may begin, after a look that found `before` runs under way claimed `claimed`. The gateway may
    * count more than there are, as it counts the run of a claim that failed for a little longer
    */
  private def hasRoom(before: Int, claimed: Int): Boolean =
    !stopped && gateway.lifecycleRunning.min(before + claimed) < gateway.config.lifecycleParallelism

  /** Claims those of `left` that are due, one after another while there is room. Answers them after `claimed` */
  private def claimDue(left: List[(String, BucketRecord)], registered: Set[UUID], before: Int,
                       claimed: Vector[String]): Future[Vector[String]] = left match
    case (bucket, record) :: others if hasRoom(before, claimed.size) =>
      claimIfDue(bucket, record, registered).flatMap: won =>
        claimDue(others, registered, before, if won then claimed :+ bucket else claimed)
    case _ => Future.successful(claimed)

  /** Claims `bucket` if it is due. False if it is not, or another gateway was first, or this fails, logged */
  private def claimIfDue(bucket: String, record: BucketRecord, registered: Set[UUID]): Future[Boolean] =
    Future.delegate(settings.readObject(bucket, record, BucketSetting.Lifecycle)).flatMap: held =>
      // Damaged ones are logged, and nothing runs by them
      Try(LifecycleRecords.read(bucket, held)).toOption.flatten match
        case None => Future.successful(false)
        case Some(stored) =>
          def due(run: Option[LifecycleRun]): Boolean =
            LifecycleScheduler.isDue(run, LifecycleRuns.today(gateway), stored.rulesId, registered)
          // Asked again of the run key that the claim requires: another gateway's run may have ended since
          if due(LifecycleRuns.read(held)) then LifecycleRuns.claim(gateway, buckets, settings, bucket, due)
          else Future.successful(false)
    .recover: err =>
      scribe.warn(s"Gateway ${gateway.id} could not begin a lifecycle run of bucket $bucket: $err", err)
      false

  /** Looks at once, and again a 96th of `lifecycleDay` (15 minutes), at least a second, after each look ends, give or
    * take a tenth, so that the looks of several gateways do not keep in step
    */
  private def startLoop(): Unit = schedule(0)

  private def schedule(delayMillis: Long): Unit =
    try scheduler.schedule((() => loopLook()): Runnable, delayMillis, TimeUnit.MILLISECONDS)
    catch case _: RejectedExecutionException => ()

  private def loopLook(): Unit =
    lookOnce().onComplete: _ =>
      val interval = (gateway.config.lifecycleDay.toMillis / 96).max(1000)
      schedule((interval * ThreadLocalRandom.current().nextDouble(0.9, 1.1)).toLong)
