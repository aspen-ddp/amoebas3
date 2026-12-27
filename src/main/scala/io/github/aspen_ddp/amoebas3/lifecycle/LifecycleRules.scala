package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSetting, BucketSettings, RecordChanges}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{LifecycleConfiguration, ObjectInfo}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.github.blemale.scaffeine.{Cache, Scaffeine}
import com.google.protobuf.ByteString

import java.util.{Arrays, UUID}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** The lifecycle rules of `bucket` are missing or empty, though its record names some */
private[amoebas3] case class LifecycleRulesLost(bucket: String)
  extends Exception(s"The lifecycle rules of bucket $bucket are lost. Nothing expires until they are put again")

/** Reads and changes the lifecycle rules of buckets, a setting (`BucketSetting.Lifecycle`), and tells when an object
  * expires by them. Each put gives its rules an id, which the bucket's record holds too, written by the same
  * transaction: so every request knows from the record it reads anyway whether there are rules, and which.
  *
  * Rules that are damaged or lost fail `get`, logged, and leave the expiration out of answers. `set` writes over them,
  * but a lost settings object fails it too
  */
class LifecycleRules(service: Service, buckets: BucketRegistry, settings: BucketSettings):

  private val client = service.client

  private given ExecutionContext = client.clientContext

  private val changes = new RecordChanges(service, buckets, settings)

  /** Rules by their id, which never names others, so none is ever stale */
  private val known: Cache[ByteString, LifecycleConfiguration] =
    Scaffeine().maximumSize(LifecycleRules.KnownRules).build[ByteString, LifecycleConfiguration]()

  /** The rules of `bucket`, `None` if its record names none, whatever the setting holds. Two settled reads, as
    * `BucketSettings.read`, which it fails as. Fails, logged, if the rules do not parse, or are empty or missing while
    * the record names some. They may have been removed between the two reads, so the record is then read again, and
    * only one that did not change shows damage
    */
  def get(bucket: String, check: AccessCheck): Future[Option[LifecycleConfiguration]] =
    buckets.getRevised(bucket, check).flatMap: (record, revision) =>
      if record.lifecycleId.isEmpty then
        Future.successful(None)
      else
        settings.readObject(bucket, record, BucketSetting.Lifecycle).map(decode(bucket, _)).flatMap:
          case Some(stored) => Future.successful(Some(stored.configuration))
          case None =>
            buckets.getRevised(bucket, check).flatMap: (_, now) =>
              if now == revision then
                val lost = LifecycleRulesLost(bucket)
                scribe.error(lost.getMessage)
                Future.failed(lost)
              else
                get(bucket, check)

  /** Gives `bucket` the rules `configuration` in place of those it has, or none. Equal rules are written again, under a
    * new id; a removal that finds none writes nothing. Fails as `BucketRegistry.get`, OperationAborted while the bucket
    * is being deleted, and InvalidRequest if the settings object has no room for the rules.
    *
    * One transaction guards the bucket live, or for a removal not being deleted, so that an owner can end the expiry
    * whatever became of the bucket's state, and rewrites the record and the setting's key, each at the revision a
    * settled read found it at: its pins. An attempt of a put knows its own commit by the id, one for the whole call.
    * The record always has room for the few bytes of the id, as for a public access block. The rest is as
    * `RecordChanges.retrying` says
    */
  def set(bucket: String, check: AccessCheck, configuration: Option[LifecycleConfiguration]): Future[Unit] =
    val rules = configuration.map: c =>
      LifecycleRecords.Stored(ByteString.copyFrom(uuid2byte(UUID.randomUUID())), c)
    val id = rules.fold(ByteString.EMPTY)(_.rulesId)
    val value = rules.fold(Array.emptyByteArray)(LifecycleRecords.encode)

    changes.retrying("bucket.lifecycle", bucket, check): (record, revision, retry) =>
      settings.readObject(bucket, record, BucketSetting.Lifecycle).flatMap: held =>
        val heldValue = held.contents.get(BucketSetting.Lifecycle.key).map(_.value.bytes)
        if record.lifecycleId == id && heldValue.exists(Arrays.equals(_, value)) then
          Future.unit
        else if retry.isOvertaken(revision) then
          Future.failed(S3Error.ServiceUnavailable())
        else
          settings.checkRoom(held, BucketSetting.Lifecycle, value).flatMap: _ =>
            changes.commit(bucket, record, revision, retry, record.copy(lifecycleId = id), closes = rules.isEmpty,
              Some(RecordChanges.SettingChange(held, BucketSetting.Lifecycle, value)))(prepared())

  /** `info`, of an object in `bucket`, with its expiration by the rules that `record`, the bucket's, names, in days of
    * 24 hours whatever the gateway's are. Never fails; without rules it reads nothing, and else the settings object
    * (settled), unless the rules are known here. Rules put since `record` was read are used if that read finds them.
    * Rules that cannot be read leave the expiration out, logged
    */
  def withExpiration(bucket: String, record: BucketRecord, info: ObjectInfo): Future[ObjectInfo] =
    if record.lifecycleId.isEmpty then
      Future.successful(info)
    else
      Future.delegate(rulesOf(bucket, record)).map: rules =>
        info.copy(expiration = rules.flatMap(_.expirationOf(info.key, info.size, info.tags, info.lastModified)))
      .recover:
        case err =>
          scribe.warn(s"An answer for an object of bucket $bucket leaves out when it expires: $err")
          info

  /** Called when a change is prepared, before its transaction commits: a seam for tests */
  private[lifecycle] def prepared(): Future[Unit] = Future.unit

  /** The rules `record` names, or those a read of the setting finds in their place: `None` if they were removed */
  private def rulesOf(bucket: String, record: BucketRecord): Future[Option[LifecycleConfiguration]] =
    known.getIfPresent(record.lifecycleId) match
      case Some(rules) => Future.successful(Some(rules))
      case None =>
        settings.readObject(bucket, record, BucketSetting.Lifecycle).map: held =>
          val stored = decode(bucket, held)
          stored.foreach(s => known.put(s.rulesId, s.configuration))
          stored.map(_.configuration)

  /** The rules in the settings object `held` of `bucket`, whose damage is logged */
  private def decode(bucket: String, held: KeyValueObjectState): Option[LifecycleRecords.Stored] =
    val bytes = held.contents.get(BucketSetting.Lifecycle.key).fold(Array.emptyByteArray)(_.value.bytes)
    Try(LifecycleRecords.decode(bytes)) match
      case Success(stored) => stored
      case Failure(err) =>
        scribe.error(s"The setting ${BucketSetting.Lifecycle} of bucket $bucket is damaged: $err")
        throw err

object LifecycleRules:
  /** The buckets whose rules are kept, the least recently used evicted */
  private val KnownRules = 256
