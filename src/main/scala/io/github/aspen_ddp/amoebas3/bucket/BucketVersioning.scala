package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, Versioning}
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.amoebas3.tree.EntryRoom
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage
import io.github.aspen_ddp.asyncs3.storage.ObjectLockRules
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject}
import io.github.aspen_ddp.aspen.client.tkvl.Root

import com.google.protobuf.ByteString

import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

/** Reads and changes whether buckets keep the versions of their objects, which their records say */
class BucketVersioning(service: Service, buckets: BucketRegistry, settings: BucketSettings):
  import BucketVersioning.*

  private val client = service.client

  private given ExecutionContext = client.clientContext

  private val changes = new RecordChanges(service, buckets, settings)

  /** The versioning of `bucket`, `None` if it was never set. Fails as `BucketRegistry.get` */
  def get(bucket: String, check: AccessCheck): Future[Option[storage.BucketVersioning]] =
    buckets.get(bucket, check).map(shown)

  /** Sets the versioning of `bucket` to `to`. One that is so already is left alone. Fails as `BucketRegistry.get`,
    * OperationAborted while the bucket is being deleted, InvalidBucketState if it has Object Lock on and `to` is
    * not `Enabled`, judged on the very record that the transaction requires, and InvalidRequest if it was created
    * before buckets had a versions tree, or if the nodes of that are too small for what its index may hold, so that no
    * write ever finds that it cannot archive what it replaces.
    *
    * One transaction guards the bucket live, rewrites the record at the revision read, its pin, and writes the key of
    * the lifecycle rules anew, its value as it was. The deletions of a lifecycle run guard that key at the revision
    * they judged by, so none that took the bucket for one without versions commits after this. A bucket whose settings
    * object is lost has its record changed alone, as no run can then read rules. The rest is as
    * `RecordChanges.retrying` says
    */
  def set(bucket: String, check: AccessCheck, to: storage.BucketVersioning): Future[Unit] =
    val wanted = to match
      case storage.BucketVersioning.Enabled => Versioning.VERSIONING_ENABLED
      case storage.BucketVersioning.Suspended => Versioning.VERSIONING_SUSPENDED

    changes.retrying("bucket.versioning", bucket, check): (record, revision, retry) =>
      if record.versioning == wanted then
        Future.unit
      else if retry.isOvertaken(revision) then
        Future.failed(S3Error.ServiceUnavailable())
      else
        for
          _ <- Future.fromTry(ObjectLockRules.takesVersioning(BucketLocks.isOn(record), to).toTry)
          _ <- checkRoom(client, bucket, record)
          rules <- rulesAsHeld(bucket, record)
          _ <- changes.commit(bucket, record, revision, retry, record.withVersioning(wanted), closes = false, rules):
            prepared()
        yield ()

  /** Called when a change is prepared, before its transaction commits: a seam for tests */
  private[bucket] def prepared(): Future[Unit] = Future.unit

  /** The key of the lifecycle rules written anew, to the value held, or to none if it is missing. `None` if the
    * settings object is proven deleted, or its pointer damaged. One that merely cannot be read fails
    */
  private def rulesAsHeld(bucket: String, record: BucketRecord): Future[Option[RecordChanges.SettingChange]] =
    val setting = BucketSetting.Lifecycle
    settings.readObject(bucket, record, setting).map(Some(_)).recover:
      case err: InvalidObject if err.provesDeletion => None
      case _ if Try(Buckets.settingsObject(record)).isFailure => None
    .flatMap:
      case None => Future.successful(None)
      case Some(held) =>
        val value = held.contents.get(setting.key).fold(Array.emptyByteArray)(_.value.bytes)
        settings.checkRoom(held, setting, value).map(_ => Some(RecordChanges.SettingChange(held, setting, value)))

object BucketVersioning:
  /** What an entry of the index can grow by in the versions tree: its key by up to 1,042 bytes, its version by a few */
  private val ArchivedGrowth = 2048

  /** Fails InvalidRequest unless there is a versions tree that takes whatever the index does. A root that does not
    * decode fails: a write could not archive anything in it
    */
  private[bucket] def checkRoom(client: AspenClient, bucket: String, record: BucketRecord)
                               (using ExecutionContext): Future[Unit] = Future.delegate:
    def most(root: ByteString, longestKey: Int): Int =
      EntryRoom.most(Root(client, root.toByteArray).nodeAllocator.getMaxNodeSize(0), longestKey)
    if record.versionsRoot.isEmpty then
      throw S3Error.InvalidRequest("This bucket was created before the service could keep versions, and cannot keep " +
        "any. Create a new bucket and copy the objects to it")
    val indexed = most(record.indexRoot, EntryRoom.IndexKeyBytes)
    val archived =
      try most(record.versionsRoot, EntryRoom.VersionKeyBytes)
      catch case err: Exception =>
        scribe.error(s"Bucket $bucket cannot keep versions: the root of its versions tree is damaged: $err")
        throw err
    if archived < indexed + ArchivedGrowth then
      Future.failed(S3Error.InvalidRequest("The objects of the service's metadata pool are too small to keep versions"))
    else
      Future.unit

  /** The versioning `record` holds. A value that is not known is logged, and counts as enabled, which destroys
    * nothing
    */
  def of(record: BucketRecord): Versioning = record.versioning match
    case Versioning.Unrecognized(value) =>
      scribe.error(s"The versioning of the bucket created as ${Buckets.creationId(record)} is damaged, and taken as " +
        s"enabled: $value is none")
      Versioning.VERSIONING_ENABLED
    case known => known

  /** The versioning `record` holds as S3 has it, `None` if it was never set */
  def shown(record: BucketRecord): Option[storage.BucketVersioning] = of(record) match
    case Versioning.VERSIONING_NEVER => None
    case Versioning.VERSIONING_SUSPENDED => Some(storage.BucketVersioning.Suspended)
    case _ => Some(storage.BucketVersioning.Enabled)
