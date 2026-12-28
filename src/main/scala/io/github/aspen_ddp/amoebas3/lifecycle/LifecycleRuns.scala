package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, BucketSetting, BucketSettings}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, LifecycleRun}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.tree.RevisionRetry
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, Transaction}
import io.github.aspen_ddp.aspen.common.objects.Insert
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{DoesNotExist, KeyRevision}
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

  /** Begins a run of the rules of `bucket` in `gateway`, whether or not one is due: true once its task is enrolled.
    * False if another got there first, or the bucket is gone or not live. False too if it has no rules, or damaged
    * ones, logged: then nothing may be deleted. A run under way is another's claim while its gateway is registered; one
    * of a gateway that is not has no task left, and is logged and replaced. Fails GatewayRemoved if `gateway` was
    * removed, and if a read fails, or the bucket's settings or state are lost.
    *
    * One transaction guards the bucket live and the gateway registered, writes the run key at the revision a settled
    * read found it at, its pin, and enrolls the task (`LifecycleTask.prepare`). It is tried again when it aborts. After
    * an unknown outcome the run key tells whether it committed, by the run's id, one for the whole call. If the key has
    * changed since but does not name the run, that may be over already, so none is begun again (`RevisionRetry`): true
    * then if the key says that a run of this day is done. The run counts as running in the gateway
    * (`Gateway.lifecycleRunning`) from before the commit
    */
  def claim(gateway: Gateway, buckets: BucketRegistry, settings: BucketSettings, bucket: String): Future[Boolean] =
    val client = gateway.service.client
    given ExecutionContext = client.clientContext
    val runId = UUID.randomUUID()
    val day = today(gateway)
    val retry = new RevisionRetry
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

    def rulesIn(held: KeyValueObjectState): Option[ByteString] =
      val bytes = held.contents.get(BucketSetting.Lifecycle.key).fold(Array.emptyByteArray)(_.value.bytes)
      Try(LifecycleRecords.decode(bytes)) match
        case Success(stored) => stored.map(_.rulesId)
        case Failure(err) =>
          scribe.error(s"The lifecycle rules of bucket $bucket are damaged: nothing expires until they are put again",
            err)
          None

    def enroll(record: BucketRecord, held: KeyValueObjectState, rulesId: ByteString): Future[Unit] =
      client.transact: tx =>
        given Transaction = tx
        val prepared =
          for
            _ <- buckets.prepareGuardSame(bucket, record)
            _ <- gateway.prepareGuardRegistered()
            _ = prepareSet(held, ours)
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
              Future.successful(true)
            else if retry.isOvertaken(revision) then
              // It may have, and its run be over
              Future.successful(run.flatMap(_.state.done).exists(_.day == day))
            else
              retry.requiring(revision)
              rulesIn(held) match
                case None => Future.successful(false)
                case Some(rulesId) =>
                  underWay(run).flatMap: busy =>
                    if busy then Future.successful(false)
                    else enroll(record, held, rulesId).map(_ => true)
        case _ => Future.successful(false)

    client.retryStrategy.retryUntilSuccessful(
        RetryCounters.counting("lifecycle.claim")(retry.onFailure))(attempt())
      .recover:
        case _: S3Error.NoSuchBucket | _: S3Error.OperationAborted => false
      .map: claimed =>
        if claimed then
          scribe.info(s"Lifecycle run of bucket $bucket claimed by gateway ${gateway.id}")
        claimed

  /** Writes `run` under the run key of the settings object, as `settings` was read: at the key's revision, or a missing
    * key at the object's. A pin
    */
  private[lifecycle] def prepareSet(settings: KeyValueObjectState, run: LifecycleRun)(using tx: Transaction): Unit =
    val key = BucketSettings.RunKey
    val insert = List(Insert(key, run.toByteArray))
    settings.contents.get(key) match
      case Some(held) => tx.update(settings.pointer, None, None, List(KeyRevision(key, held.revision)), insert)
      case None => tx.update(settings.pointer, Some(settings.revision), None, List(DoesNotExist(key)), insert)
