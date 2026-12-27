package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, AclRecords, BucketRegistry, StaleWritePath}
import io.github.aspen_ddp.amoebas3.codec.IndexValue
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.tree.RevisionRetry
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.PutObjectAclRequest
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.Value

import com.google.protobuf.ByteString

import scala.concurrent.{ExecutionContext, Future}

/** PutObjectAcl over `store`'s objects: a change of an object's index entry alone */
private[objects] final class ObjectAcls(store: ObjectStore, gateway: Gateway, buckets: BucketRegistry):
  import ObjectStore.HeldEntry

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Gives the object `request` names its ACL. All else of the entry stays: with the write id, a PUT or copy whose
    * outcome was unknown still recognises its entry. No root object, count or cleanup entry is touched. Fails
    * NoSuchBucket, with `authorize`'s refusal before the key is read, NoSuchKey for an absent or deleted key,
    * IllegalStateException for an entry that HEAD cannot read, and OperationAborted while the bucket is being deleted.
    *
    * An entry that has the ACL is not written. Else one transaction holds the bucket the request was checked on live
    * (`BucketRegistry.prepareGuardSame`) and rewrites the entry at the revision a settled read found it at (the pin).
    * So it collides with overwrites, deletes and other changes of the ACL, and with copies that share the object's
    * data, and is then made again on the entry as it is by then, be it another object's. A bucket recreated under the
    * name is another one, and is not changed: NoSuchBucket, once `authorize` allows it.
    *
    * Once an attempt ended TransactionOutcomeUnknown, a later one goes by the rule of `RevisionRetry`: the ACL found
    * as wanted is success, and an entry changed or gone since is ServiceUnavailable, as is a refusal. But a bucket
    * gone since, or recreated, is NoSuchBucket even then, as for the changes of a bucket (`BucketPublicAccess`): the
    * object is gone with it, whether or not its ACL was changed
    */
  def run(request: PutObjectAclRequest): Future[Unit] =
    val name = request.bucket
    val check = new AccessCheck(request.authorize)
    val retry = new RevisionRetry
    // The creation id of the bucket the first attempt found
    @volatile var incarnation: Option[ByteString] = None

    def onFailure(err: Throwable): Future[Unit] = err match
      case _: KeyNotAtRevision | _: StaleWritePath => Future.unit
      case _ => retry.onFailure(err)

    def held(): Future[HeldEntry] =
      buckets.get(name, check).flatMap: record =>
        if incarnation.exists(_ != record.creationId) then
          Future.failed(S3Error.NoSuchBucket(name))
        else
          incarnation = Some(record.creationId)
          store.readHeld(name, record, request.key).recoverWith:
            // The change may have been made, and the object deleted after it
            case _: S3Error.NoSuchKey if retry.mayHaveCommitted => Future.failed(S3Error.ServiceUnavailable())

    AccessCheck.unlessUncertain(retry.mayHaveCommitted):
      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("object.acl")(onFailure)):
        held().flatMap: found =>
          // Fails as HEAD does on what it cannot read, or an ACL would be answered as set on a damaged object
          IndexEntries.info(request.key, found.entry)
          // As stored, so that a private ACL is written over one that is not known, which reads as private
          val changed = found.entry.copy(acl = AclRecords.encode(request.acl))
          if changed == found.entry then
            Future.unit
          else if retry.isOvertaken(found.revision) then
            Future.failed(S3Error.ServiceUnavailable())
          else
            retry.requiring(found.revision)
            write(name, request.key, found, changed)

  /** The transaction of `run`: `changed` in place of `found` */
  private def write(name: String, key: String, found: HeldEntry, changed: IndexValue.ObjectEntry): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      val insert = TKVLInsert(IndexEntries.indexKey(key), Value(IndexValue().withEntry(changed).toByteArray),
        requiredRevision = Some(found.revision))
      for
        record <- buckets.prepareGuardSame(name, found.record)
        _ <- buckets.answeringGone(name, record)(store.indexWrite(name, record, insert))
        _ <- store.aclPrepared()
      yield ()
