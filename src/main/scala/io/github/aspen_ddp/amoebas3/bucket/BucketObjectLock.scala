package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{ObjectLockConfiguration, ObjectLockRules}

import scala.concurrent.{ExecutionContext, Future}

/** Reads and changes the Object Lock settings of buckets, which their records hold */
class BucketObjectLock(service: Service, buckets: BucketRegistry, settings: BucketSettings):

  private given ExecutionContext = service.client.clientContext

  private val changes = new RecordChanges(service, buckets, settings)

  /** The Object Lock settings of `bucket`, `None` if Object Lock is off. One settled read. Fails as
    * `BucketRegistry.get`, and as `BucketLocks.of` if they are damaged
    */
  def get(bucket: String, check: AccessCheck): Future[Option[ObjectLockConfiguration]] =
    buckets.get(bucket, check).map(BucketLocks.of)

  /** Turns Object Lock on in `bucket`, with the settings `to` in place of any it has, damaged or not. Settings that are
    * so already are not written again. Fails as `BucketRegistry.get`, OperationAborted while the bucket is being
    * deleted, and InvalidBucketState unless its versioning is `Enabled`.
    *
    * One transaction guards the bucket live, rewrites the record at the revision read, its pin, and writes the key of
    * the lifecycle rules anew, its value as it was (`RecordChanges.rulesAsHeld`), as `BucketVersioning.set` does. The
    * changes of an application's transaction (`transact`) guard that key, so none that was judged by the settings of
    * before commits after this. A bucket whose settings object is lost has its record changed alone.
    *
    * The versioning is judged at every attempt, on the very record that the transaction requires, as
    * `BucketVersioning.set` judges Object Lock: neither change can pass the other. Settings found as wanted after an
    * attempt of unknown outcome are success. The rest is as `RecordChanges.retrying` says
    */
  def set(bucket: String, check: AccessCheck, to: ObjectLockConfiguration): Future[Unit] =
    changes.retrying("bucket.objectLock", bucket, check): (record, revision, retry) =>
      // Compared as stored, so that what is damaged is written over
      val changed = record.withObjectLock(BucketLocks.encode(to))
      if changed == record && retry.mayHaveCommitted then
        Future.unit
      // Before it is judged: a refusal would say that nothing was done
      else if retry.isOvertaken(revision) then
        Future.failed(S3Error.ServiceUnavailable())
      else
        ObjectLockRules.takesConfiguration(BucketVersioning.shown(record)) match
          case Left(refusal) => Future.failed(refusal)
          case Right(()) if changed == record => Future.unit
          case Right(()) =>
            changes.rulesAsHeld(bucket, record).flatMap: rules =>
              changes.commit(bucket, record, revision, retry, changed, closes = false, rules)(prepared())

  /** Called when a change is prepared, before its transaction commits: a seam for tests */
  private[bucket] def prepared(): Future[Unit] = Future.unit
