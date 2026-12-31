package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.amoebas3.tree.RevisionRetry
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, ReadTimeout, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{DoesNotExist, KeyRevision}
import io.github.aspen_ddp.aspen.common.transaction.SharedKeyGuard

import com.google.protobuf.ByteString

import java.util.Arrays
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

object BucketSettings:
  /** The key of the settings object that holds the last run of the bucket's lifecycle rules, a LifecycleRun. It is no
    * setting, but kept there as no content write reads that object
    */
  val RunKey: Key = Key(4)

  /** The most bytes the value of the run key takes. Room is always left for them (`checkRoom`) */
  val RunRoom = 64

  /** What a new bucket's settings object holds: every setting, not set, and the run key, no run yet */
  private[amoebas3] val initialContent: Map[Key, Value] =
    (BucketSetting.values.map(_.key) :+ RunKey).map(_ -> Value(Array.emptyByteArray)).toMap

  /** Writes `value` under `key`, a setting's or the run key, in the settings object, as `settings` was read: at the
    * key's revision, or a missing key at the object's. A pin
    */
  private[amoebas3] def prepareSet(settings: KeyValueObjectState, key: Key, value: Array[Byte])
                                  (using tx: Transaction): Unit =
    val insert = List(new Insert(key, value))
    settings.contents.get(key) match
      case Some(held) => tx.update(settings.pointer, None, None, List(KeyRevision(key, held.revision)), insert)
      case None => tx.update(settings.pointer, Some(settings.revision), None, List(DoesNotExist(key)), insert)

  /** Holds the lifecycle rules' key of `settings` as it was read until the transaction commits: neither the rules nor
    * the bucket's versioning or Object Lock settings, whose changes write that key anew (`RecordChanges.rulesAsHeld`),
    * can have changed by then. No pin. Fails IllegalStateException, having staged nothing, if the key is missing
    */
  private[amoebas3] def prepareGuardLifecycle(settings: KeyValueObjectState)(using tx: Transaction): Unit =
    val key = BucketSetting.Lifecycle.key
    val held = settings.contents.getOrElse(key,
      throw new IllegalStateException("The lifecycle rules' key is missing from a bucket's settings"))
    tx.guardKeys(settings.pointer, None, List(SharedKeyGuard.Item.Present(key, held.revision)))

/** Reads and changes the settings of buckets, each a value under its key of the bucket's settings object
  * (`BucketSetting`). The values are not looked into: what one means, and whether it parses, is the caller's.
  *
  * Nothing is cached, so a change that completed is seen by every read that begins later. A settings object that is
  * lost, or whose pointer in the bucket's record is damaged, fails both, logged; it concerns no other request of the
  * bucket
  */
class BucketSettings(service: Service, buckets: BucketRegistry):

  private val client = service.client

  private given ExecutionContext = client.clientContext

  /** The value of `setting` in `bucket`, empty if it is not set, or its key is missing (logged). Two settled reads,
    * each with its own deadline: the bucket's record, which `check` must pass, then its settings object. Fails as
    * `BucketRegistry.get`
    */
  def read(bucket: String, check: AccessCheck, setting: BucketSetting): Future[Array[Byte]] =
    for
      record <- buckets.get(bucket, check)
      settings <- readObject(bucket, record, setting)
    yield
      settings.contents.get(setting.key).fold(Array.emptyByteArray)(_.value.bytes)

  /** Sets `setting` of `bucket` to `value`, in place of what it is, whether or not that parses; an empty value unsets
    * it. A setting that is already so is left alone. Fails as `BucketRegistry.get`, OperationAborted while the bucket
    * is being deleted, and InvalidRequest if the service's metadata pool has too small objects.
    *
    * One transaction guards the bucket live, which content writes do too and so do not collide with, and rewrites the
    * setting's key at the revision a settled read found it at: its pin. A missing key is written at the object's
    * revision. Of two changes at once the later one tries again on what the other wrote, and stays. Each attempt reads
    * the record anew, but a bucket recreated under the name is another one, and is not changed: NoSuchBucket.
    *
    * Once an attempt ended TransactionOutcomeUnknown, a later one goes by the rule of `RevisionRetry`: the setting as
    * wanted is success, and one changed since is ServiceUnavailable, as is a refusal by `check`
    */
  def write(bucket: String, check: AccessCheck, setting: BucketSetting, value: Array[Byte]): Future[Unit] =
    val retry = new RevisionRetry
    // The creation id of the bucket the first attempt found
    @volatile var incarnation: Option[ByteString] = None

    def attempt(): Future[Unit] =
      buckets.get(bucket, check).flatMap: record =>
        if incarnation.exists(_ != record.creationId) then
          Future.failed(S3Error.NoSuchBucket(bucket))
        else
          incarnation = Some(record.creationId)
          readObject(bucket, record, setting).flatMap(change(record, _))

    def change(record: BucketRecord, settings: KeyValueObjectState): Future[Unit] =
      val held = settings.contents.get(setting.key)
      val revision = held.fold(settings.revision)(_.revision)
      if held.exists(vs => Arrays.equals(vs.value.bytes, value)) then
        Future.unit
      else if retry.isOvertaken(revision) then
        Future.failed(S3Error.ServiceUnavailable())
      else
        checkRoom(settings, setting, value).flatMap: _ =>
          retry.requiring(revision)
          client.transact: tx =>
            given Transaction = tx
            for
              _ <- buckets.prepareGuardSame(bucket, record)
              _ = BucketSettings.prepareSet(settings, setting.key, value)
              _ <- prepared()
            yield ()

    AccessCheck.unlessUncertain(retry.mayHaveCommitted):
      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("bucket.setting")(retry.onFailure))(attempt())

  /** Called with a bucket's name at each settled read of its settings object. A seam: tests count them */
  private[amoebas3] def settingsRead(bucket: String): Unit = ()

  /** Called when a change is prepared, before its transaction commits: a seam for tests */
  private[bucket] def prepared(): Future[Unit] = Future.unit

  /** The settings object of `bucket`, which `record` describes, from a settled read for `setting`. Fails, logged, if it
    * is lost, or the record's pointer of it does not decode; a missing key of `setting` is logged
    */
  private[amoebas3] def readObject(bucket: String, record: BucketRecord,
                                   setting: BucketSetting): Future[KeyValueObjectState] =
    Try(Buckets.settingsObject(record)) match
      case Success(pointer) => readSettings(bucket, pointer, setting)
      case Failure(err) =>
        scribe.error(s"The setting $setting of bucket $bucket is lost: the pointer of its settings is damaged: $err")
        Future.failed(err)

  /** The settings object of `bucket`, from a settled read for `setting`, whose loss is logged */
  private def readSettings(bucket: String, pointer: KeyValueObjectPointer,
                           setting: BucketSetting): Future[KeyValueObjectState] =
    settingsRead(bucket)
    client.settledReaderBy(service.readDeadline.fromNow).read(pointer).transform:
      case Success(settings) =>
        if !settings.contents.contains(setting.key) then
          scribe.error(s"The setting $setting of bucket $bucket is missing from its settings")
        Success(settings)
      case Failure(err) =>
        // A timeout says nothing of the object
        if !err.isInstanceOf[ReadTimeout] then
          scribe.error(s"The setting $setting of bucket $bucket is lost: its settings cannot be read: $err")
        Failure(err)

  /** Fails InvalidRequest if `settings`, with `setting` as `value`, would be larger than its pool's stores let an
    * object grow. They refuse such an update as they do one that collides, so the change would be tried for ever.
    * One that does not grow the object they always take. The run key counts as if it held its longest value, `RunRoom`
    * bytes, whatever it holds: a run could else not be claimed for want of room
    */
  private[amoebas3] def checkRoom(settings: KeyValueObjectState, setting: BucketSetting,
                                   value: Array[Byte]): Future[Unit] =
    // An entry in a store's slice: a revision, a timestamp, the key and its part of the value, each with its length (of
    // at most 5 bytes)
    def entrySize(key: Int, value: Int): Long =
      16L + 8 + 5 + key + 5 + settings.ida.calculateEncodedSegmentLength(value)

    client.getStoragePool(settings.pointer.poolId).map: pool =>
      val sizes = settings.contents.map((key, vs) => key -> entrySize(key.bytes.length, vs.value.bytes.length))
        .updated(BucketSettings.RunKey, entrySize(BucketSettings.RunKey.bytes.length, BucketSettings.RunRoom))
      val changed = sizes.updated(setting.key, entrySize(setting.key.bytes.length, value.length))
      // A byte of flags and the number of entries precede them
      val size = 1 + 5 + changed.values.sum
      if changed.values.sum > sizes.values.sum && pool.maxSliceSize.exists(size > pool.ida.maxKVSliceSize(_)) then
        throw S3Error.InvalidRequest(s"The objects of the service's metadata pool are too small for this setting of " +
          s"the bucket, which takes ${value.length} bytes")
