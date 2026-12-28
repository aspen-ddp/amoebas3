package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, BucketSetting, BucketSettings}
import io.github.aspen_ddp.amoebas3.codec.LifecycleRun
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.aspen.client.KeyValueObjectState
import io.github.aspen_ddp.aspen.common.util.{DaemonThreads, byte2uuid}

import com.google.protobuf.ByteString

import java.util.UUID
import java.util.concurrent.{RejectedExecutionException, ScheduledThreadPoolExecutor, ThreadLocalRandom, TimeUnit}
import scala.concurrent.{ExecutionContext, Future, Promise}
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
  * them: it reads each one's record and settings object, and claims it if it is due (`LifecycleScheduler.isDue`), until
  * the gateway has `lifecycleParallelism` runs under way. Those it did not get to wait: each time a run ends the
  * scheduler goes on with them in the same way, without another walk, until the next look puts its own in their place.
  * A look and the ends of runs take turns, so that no two claims are made at once.
  *
  * A claim that takes longer than `LifecycleLimits.claimWithin` is abandoned: the scheduler goes on without it, and
  * leaves its bucket alone until it ends. It may still commit, and its run is then one as any other. So there may be
  * one run more than `lifecycleParallelism` for each abandoned claim, as its place may be taken by then; no further one
  * begins until enough have ended. While an attempt of it is staged or commits it counts as a run, committed or not.
  * Known limit: a claim that hangs for good there, as the write paths read their trees without a deadline, keeps its
  * place among the runs, and its bucket from this gateway, until the gateway restarts. Each look that skips such a
  * bucket logs it
  *
  * Only for the gateway that this process serves. Those it looks after (`Caretaker`) finish the runs they have, and
  * begin none
  */
final class LifecycleScheduler private[amoebas3] (gateway: Gateway, buckets: BucketRegistry, settings: BucketSettings):

  /** A scheduler whose loop is not started, for tests that look themselves. Stops with the gateway */
  private[amoebas3] def this(gateway: Gateway, buckets: BucketRegistry) =
    this(gateway, buckets, new BucketSettings(gateway.service, buckets))

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Runs the loop's looks. Daemon: a process exits without stopping it */
  private val scheduler =
    val s = new ScheduledThreadPoolExecutor(1, DaemonThreads.factory(s"gateway-${gateway.id}-lifecycle"))
    s.setRemoveOnCancelPolicy(true)
    s

  /** The buckets with rules that the last look, or the turns since, did not get to, and the gateways registered at that
    * look. Only turns change them
    */
  @volatile private var waiting = List.empty[String]
  @volatile private var registered = Set.empty[UUID]

  /** The buckets whose claims are being made, abandoned ones included. Guarded by `this` */
  private var claiming = Set.empty[String]

  /** The end of the last turn, failed or not. Guarded by `this` */
  private var lastTurn: Future[Any] = Future.unit

  gateway.onStop(() => scheduler.shutdownNow())
  gateway.lifecycleRunEnded = () =>
    // A look that is about to set `waiting` finds the room itself
    if waiting.nonEmpty && hasRoom then
      turn(claimWaiting(Vector.empty))

  /** One look: claims due buckets while the gateway has room. Answers those it claimed; what it leaves is claimed as
    * runs end. Never fails: a bucket that cannot be read or claimed is logged and passed over, and so is a look that
    * cannot read the registries
    */
  def lookOnce(): Future[Vector[String]] =
    if gateway.isStopped || gateway.config.lifecycleParallelism == 0 then
      Future.successful(Vector.empty)
    else
      Future.delegate:
        for
          withRules <- buckets.withLifecycle()
          ids <- if withRules.isEmpty then Future.successful(Set.empty[UUID])
            else Gateway.registeredGateways(gateway.service).map(_.map(_._1).toSet)
          claimed <- turn:
            waiting = Random.shuffle(withRules.map(_._1)).toList
            registered = ids
            claimWaiting(Vector.empty)
        yield claimed
      .recover: err =>
        scribe.warn(s"Gateway ${gateway.id} could not look for buckets whose lifecycle rules are due: $err", err)
        Vector.empty

  /** Runs `f` once every turn before it has ended, however. Its failure is the caller's alone */
  private[lifecycle] def turn[A](f: => Future[A]): Future[A] = synchronized:
    val next = lastTurn.transformWith(_ => Future.delegate(f))
    lastTurn = next
    next

  /** Whether another run may begin. The gateway counts the run of a claim that failed for a little longer; that it no
    * longer does is the end of a run too
    */
  private def hasRoom: Boolean =
    !gateway.isStopped && gateway.lifecycleRunning < gateway.config.lifecycleParallelism

  /** Claims those of `waiting` that are due, one after another while there is room. Answers them after `claimed` */
  private def claimWaiting(claimed: Vector[String]): Future[Vector[String]] = waiting match
    case bucket :: others if hasRoom =>
      waiting = others
      claimWithin(bucket).flatMap: won =>
        claimWaiting(if won then claimed :+ bucket else claimed)
    case _ => Future.successful(claimed)

  /** `claimIfDue`, waited for up to `LifecycleLimits.claimWithin`: false after that, and at once while an earlier claim
    * of `bucket` goes on, both logged
    */
  private def claimWithin(bucket: String): Future[Boolean] =
    val free = synchronized:
      val free = !claiming(bucket)
      claiming += bucket
      free
    if free then
      val limit = gateway.lifecycleLimits.claimWithin
      val answer = Promise[Boolean]()
      claimIfDue(bucket).foreach: won =>
        synchronized:
          claiming -= bucket
        answer.trySuccess(won)
      client.after(limit).foreach: _ =>
        if answer.trySuccess(false) then
          scribe.warn(s"Gateway ${gateway.id} no longer waits for its claim of a lifecycle run of bucket $bucket, " +
            s"which has taken $limit. It may still begin the run")
      answer.future
    else
      scribe.warn(s"Gateway ${gateway.id} passes over bucket $bucket, whose lifecycle rules may be due: its earlier " +
        "claim of a run is still under way")
      Future.successful(false)

  /** Claims `bucket` if it is due. False if it is not, or another gateway was first, or this fails, logged */
  private def claimIfDue(bucket: String): Future[Boolean] =
    // The record is read anew, as the look may be long ago
    Future.delegate(buckets.getUnchecked(bucket)).flatMap:
      case Some(record) if !record.lifecycleId.isEmpty =>
        settings.readObject(bucket, record, BucketSetting.Lifecycle).flatMap(claimAsHeld(bucket, _))
      case _ => Future.successful(false)
    .recover: err =>
      scribe.warn(s"Gateway ${gateway.id} could not begin a lifecycle run of bucket $bucket: $err", err)
      false

  /** Claims `bucket`, whose settings object is `held`, if it is due */
  private def claimAsHeld(bucket: String, held: KeyValueObjectState): Future[Boolean] =
    // Damaged ones are logged, and nothing runs by them
    Try(LifecycleRecords.read(bucket, held)).toOption.flatten match
      case None => Future.successful(false)
      case Some(stored) =>
        def due(run: Option[LifecycleRun]): Boolean =
          !gateway.isStopped &&
            LifecycleScheduler.isDue(run, LifecycleRuns.today(gateway), stored.rulesId, registered)
        val last = LifecycleRuns.read(held)
        last.flatMap(_.state.done).filter(_.day > LifecycleRuns.today(gateway) + 1).foreach: done =>
          scribe.warn(s"The last lifecycle run of bucket $bucket is dated day ${done.day} since the epoch, but it is " +
            s"day ${LifecycleRuns.today(gateway)} by the clock of gateway ${gateway.id}: that clock is wrong, or " +
            "that of the gateway which ran it. The bucket counts as due")
        // Asked again of the run key that the claim requires: another gateway's run may have ended since
        if due(last) then LifecycleRuns.claim(gateway, buckets, settings, bucket, due)
        else Future.successful(false)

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
