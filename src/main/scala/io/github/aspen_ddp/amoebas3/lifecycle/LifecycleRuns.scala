package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, BucketSetting, BucketSettings}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, LifecycleRun}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.tree.RevisionRetry
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, Transaction}
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import com.google.protobuf.ByteString

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** The run key of a bucket's settings object (`BucketSettings.RunKey`), a LifecycleRun: which run of the bucket's rules
  * is under way, or when the last one began. It keeps a bucket to one run at a time, whichever gateways serve it
  */
private[amoebas3] object LifecycleRuns:
  /** The run key's state. One that does not parse is logged and counts as none */
  def read(settings: KeyValueObjectState): Option[LifecycleRun] =
    val bytes = settings.contents.get(BucketSettings.RunKey).fold(Array.emptyByteArray)(_.value.bytes)
    Try(Option.when(bytes.nonEmpty)(parse(bytes))) match
      case Success(run) => run
      case Failure(err) =>
        scribe.error(s"The last lifecycle run in the settings object ${settings.pointer.id} is damaged, and counts " +
          s"as none: $err")
        None

  private def parse(bytes: Array[Byte]): LifecycleRun =
    val run = LifecycleRun.parseFrom(bytes)
    val ids = run.state match
      case LifecycleRun.State.Running(r) => List(r.runId, r.gatewayId)
      case LifecycleRun.State.Done(d) => List(d.rulesId)
      case LifecycleRun.State.Empty => throw new IllegalStateException("A lifecycle run is of no known kind")
    if ids.exists(_.size != 16) then
      throw new IllegalStateException("A lifecycle run holds an id that is not 16 bytes")
    run

  /** The day it is by `gateway`'s clock, in days of `lifecycleDay` since the epoch */
  def today(gateway: Gateway): Long =
    Math.floorDiv(gateway.lifecycleClock(), gateway.config.lifecycleDay.toMillis)

  /** Begins a run of the rules of `bucket` in `gateway`, if `due` says so of the run key's state (`read`): true once
    * its task is enrolled. By default even one that is done for today is followed by another. False if another got
    * there first, or the bucket is gone or not live, or `gateway` has stopped, which each attempt asks. False too if
    * the bucket has no rules, or damaged ones, logged: then nothing may be deleted. A run under way is another's claim
    * while its gateway is registered; one of a gateway that is not has no task left, and is logged and replaced. Fails
    * GatewayRemoved if `gateway` was removed, and if a read fails, or the bucket's settings or state are lost.
    *
    * One transaction guards the bucket live and the gateway registered, writes the run key at the revision a settled
    * read found it at, its pin, and enrolls the task (`LifecycleTask.prepare`). The run counts as running in the
    * gateway (`Gateway.lifecycleRunning`) from before the commit.
    *
    * It is tried again when it aborts, but only while the run key is at the revision that the first attempt found, of
    * which `due` was asked: so one call never follows a run that it did not know of, though that may be over by now. A
    * key that names this call's run, by its id, shows that an attempt of unknown outcome committed: true. A key changed
    * in any other way was written by another claim, or by the end of a run: false. But after an unknown outcome the run
    * that ended may be this call's own, so then it is true if the key says that a run of this day is done
    */
  def claim(gateway: Gateway, buckets: BucketRegistry, settings: BucketSettings, bucket: String,
            due: Option[LifecycleRun] => Boolean = _ => true): Future[Boolean] =
    val client = gateway.service.client
    given ExecutionContext = client.clientContext
    val runId = UUID.randomUUID()
    val day = today(gateway)
    val retry = new RevisionRetry
    // The revision of the run key that the first attempt found
    @volatile var first: Option[ObjectRevision] = None
    val ours = LifecycleRun().withRunning(LifecycleRun.Running(
      runId = ByteString.copyFrom(uuid2byte(runId)),
      gatewayId = ByteString.copyFrom(uuid2byte(gateway.id))))

    /** Whether the run `held` keeps others from the bucket */
    def underWay(held: Option[LifecycleRun]): Future[Boolean] = held.flatMap(_.state.running) match
      case None => Future.successful(false)
      case Some(running) =>
        val owner = byte2uuid(running.gatewayId.toByteArray)
        Gateway.registration(gateway.service, owner).map: registered =>
          if registered.isEmpty then
            scribe.warn(s"The lifecycle run of bucket $bucket under way belongs to gateway $owner, which is no " +
              "longer registered: it counts as none")
          registered.isDefined

    /** Claims, requiring the run key as `held` holds it: `run`, at `revision` */
    def begin(record: BucketRecord, held: KeyValueObjectState, run: Option[LifecycleRun],
              revision: ObjectRevision): Future[Boolean] =
      retry.requiring(revision)
      // Damaged ones are logged
      Try(LifecycleRecords.read(bucket, held)).toOption.flatten match
        case None => Future.successful(false)
        case Some(stored) =>
          underWay(run).flatMap: busy =>
            if busy then Future.successful(false)
            else enroll(record, held, stored.rulesId).map(_ => claimed())

    def claimed(): Boolean =
      scribe.info(s"Lifecycle run of bucket $bucket claimed by gateway ${gateway.id}")
      true

    /** The answer when the run key is `run`, which it was not when the first attempt found it */
    def overtaken(run: Option[LifecycleRun]): Boolean =
      val maybeOurs = retry.mayHaveCommitted && run.flatMap(_.state.done).exists(_.day == day)
      if maybeOurs then
        scribe.info(s"A lifecycle run of bucket $bucket is done for today. Whether it was the one gateway " +
          s"${gateway.id} tried to claim is not known")
      maybeOurs

    def enroll(record: BucketRecord, held: KeyValueObjectState, rulesId: ByteString): Future[Unit] =
      client.transact: tx =>
        given Transaction = tx
        val prepared =
          for
            _ <- buckets.prepareGuardSame(bucket, record)
            _ <- gateway.prepareGuardRegistered()
            _ = BucketSettings.prepareSet(held, BucketSettings.RunKey, ours.toByteArray)
            completion <- LifecycleTask.prepare(gateway, bucket, record, runId, rulesId, day)
          yield completion
        gateway.trackLifecycleRun(runId, prepared.flatten)
        prepared.map(_ => ())

    def attempt(): Future[Boolean] =
      buckets.getUnchecked(bucket).flatMap:
        case Some(record) if !record.lifecycleId.isEmpty =>
          settings.readObject(bucket, record, BucketSetting.Lifecycle).flatMap: held =>
            val run = read(held)
            val revision = held.contents.get(BucketSettings.RunKey).fold(held.revision)(_.revision)
            if run.contains(ours) then
              // An attempt of unknown outcome committed
              Future.successful(claimed())
            else if gateway.isStopped then
              Future.successful(false)
            else if first.exists(_ != revision) then
              Future.successful(overtaken(run))
            else if first.isEmpty && !due(run) then
              Future.successful(false)
            else
              first = Some(revision)
              begin(record, held, run, revision)
        case _ => Future.successful(false)

    client.retryStrategy.retryUntilSuccessful(
        RetryCounters.counting("lifecycle.claim")(retry.onFailure))(attempt())
      .recover:
        case _: S3Error.NoSuchBucket | _: S3Error.OperationAborted => false
