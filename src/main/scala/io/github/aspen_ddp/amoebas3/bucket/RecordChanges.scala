package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.accounts.Accounts
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.amoebas3.tree.RevisionRetry
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.{InvalidObject, KeyValueObjectState, Transaction}
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import com.google.protobuf.ByteString

import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

private[amoebas3] object RecordChanges:
  /** `setting` set to `value` in the settings object, as `held` was read */
  final case class SettingChange(held: KeyValueObjectState, setting: BucketSetting, value: Array[Byte])

/** Changes of a bucket's record that its owner makes over S3, alone or with a setting that must never differ from it:
  * what `BucketPublicAccess`, `BucketVersioning`, `BucketObjectLock` and `LifecycleRules` share
  */
private[amoebas3] class RecordChanges(service: Service, buckets: BucketRegistry, settings: BucketSettings):
  import RecordChanges.*

  private val client = service.client

  private given ExecutionContext = client.clientContext

  /** Makes `attempt` on the record of `bucket`, which `check` passed, and its revision, until it succeeds. It collides
    * with other changes of the record (grants, splits of the roots of the bucket's trees), and is then made again on
    * what they wrote, but never with content writes. It is made again too when a stale read of the registry, on the way
    * to the write, does not find the record at the revision read. A bucket recreated under the name is another one, and
    * is not changed: NoSuchBucket.
    *
    * Once an attempt ended TransactionOutcomeUnknown, a later one goes by the rule of `RevisionRetry`: what is wanted
    * is success, and a record changed since is ServiceUnavailable, as is a refusal
    */
  def retrying(site: String, bucket: String, check: AccessCheck)
              (attempt: (BucketRecord, ObjectRevision, RevisionRetry) => Future[Unit]): Future[Unit] =
    val retry = new RevisionRetry
    // The creation id of the bucket the first attempt found
    @volatile var incarnation: Option[ByteString] = None

    AccessCheck.unlessUncertain(retry.mayHaveCommitted):
      client.retryStrategy.retryUntilSuccessful(
          RetryCounters.counting(site)(Accounts.retried(retry.onFailure))):
        buckets.getRevised(bucket, check).flatMap: (record, revision) =>
          if incarnation.exists(_ != record.creationId) then
            Future.failed(S3Error.NoSuchBucket(bucket))
          else
            incarnation = Some(record.creationId)
            attempt(record, revision, retry)

  /** The key of the lifecycle rules written anew, to the value held, or to none if it is missing: for `commit`, with a
    * change of the versioning or of Object Lock. What goes by these, and commits later, guards that key
    * (`BucketSettings.prepareGuardLifecycle`), and so aborts, while content writes over HTTP do not collide with it.
    * `None` if the settings object is proven deleted, or its pointer damaged. One that merely cannot be read fails
    */
  def rulesAsHeld(bucket: String, record: BucketRecord): Future[Option[SettingChange]] =
    val setting = BucketSetting.Lifecycle
    settings.readObject(bucket, record, setting).map(Some(_)).recover:
      case err: InvalidObject if err.provesDeletion => None
      case _ if Try(Buckets.settingsObject(record)).isFailure => None
    .flatMap:
      case None => Future.successful(None)
      case Some(held) =>
        val value = held.contents.get(setting.key).fold(Array.emptyByteArray)(_.value.bytes)
        settings.checkRoom(held, setting, value).map(_ => Some(SettingChange(held, setting, value)))

  /** The transaction of an attempt: `changed` in place of `record`, the record of `bucket` at `revision`, and with it
    * `setting`, if any, at the revision of its key: its pins. It guards the bucket live, or one that `closes` it not
    * being deleted (`prepareGuardUndeleted`). `prepared` is called before the commit
    */
  def commit(bucket: String, record: BucketRecord, revision: ObjectRevision, retry: RevisionRetry,
             changed: BucketRecord, closes: Boolean, setting: Option[SettingChange] = None)
            (prepared: => Future[Unit]): Future[Unit] =
    retry.requiring(revision)
    client.transact: tx =>
      given Transaction = tx
      for
        _ <-
          if closes then
            prepareGuardUndeleted(record)
          else
            buckets.prepareGuardSame(bucket, record)
        _ <- buckets.prepareRewrite(bucket, changed, revision)
        _ = setting.foreach(s => BucketSettings.prepareSet(s.held, s.setting.key, s.value))
        _ <- prepared
      yield ()

  /** Holds the state of the bucket `record` describes as it is found until the transaction commits, so that a deletion
    * marking the bucket meanwhile aborts one of the two. Fails OperationAborted while the bucket is being deleted. A
    * damaged or lost state is no obstacle: reads, and expiry's deletions, go on without looking at it, so an owner must
    * be able to end the public access, and the expiry. Not a pin, nor does it tell the bucket from one recreated under
    * the name: the transaction must rewrite the record at its revision
    */
  private def prepareGuardUndeleted(record: BucketRecord)(using Transaction): Future[Unit] =
    buckets.readStateAt(record).map: (state, at) =>
      if state.state.isDeleting && !Buckets.isDamaged(state) then
        throw S3Error.OperationAborted()
      else
        Buckets.prepareGuardStateAt(record, at)
