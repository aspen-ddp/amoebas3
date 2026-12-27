package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, AclRecords, BucketRegistry, StaleWritePath}
import io.github.aspen_ddp.amoebas3.codec.IndexValue
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.tree.{EntryRoom, RevisionRetry}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, PutObjectAclRequest, PutObjectTagsRequest}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.Value

import com.google.protobuf.ByteString

import scala.concurrent.{ExecutionContext, Future}

/** PutObjectAcl, PutObjectTagging and DeleteObjectTagging over `store`'s objects: changes of an index entry's own
  * properties, all else of it staying
  */
private[objects] final class EntryChanges(store: ObjectStore, gateway: Gateway, buckets: BucketRegistry):
  import ObjectStore.HeldEntry

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Gives the object `request` names its ACL, as `run` says */
  def putAcl(request: PutObjectAclRequest): Future[Unit] =
    // As stored, so that a private ACL is written over one that is not known, which reads as private
    run("object.acl", request.bucket, request.key, request.authorize)(_.copy(acl = AclRecords.encode(request.acl)))

  /** Gives the object `request` names its tags in place of those it has, as `run` says */
  def putTags(request: PutObjectTagsRequest): Future[Unit] =
    run("object.tags", request.bucket, request.key, request.authorize)(
      _.copy(tags = IndexEntries.tagsToProto(request.tags)))

  /** Makes `change` of the entry at `key` of the bucket `name`, its retries counted at `site`. All else of the entry
    * stays: with the write id, a PUT or copy whose outcome was unknown still recognises its entry. No root object,
    * count or cleanup entry is touched. Fails NoSuchBucket, with `authorize`'s refusal before the key is read,
    * NoSuchKey for an absent or deleted key, IllegalStateException for an entry that HEAD cannot read, InvalidRequest
    * for a change that grows the entry to more than the index takes (`EntryRoom`), and OperationAborted while the
    * bucket is being deleted.
    *
    * An entry that is so already is not written. Else one transaction holds the bucket the request was checked on live
    * (`BucketRegistry.prepareGuardSame`) and rewrites the entry at the revision a settled read found it at (the pin).
    * So it collides with overwrites, deletes and other changes of the entry, and with copies that share the object's
    * data, and is then made again on the entry as it is by then, be it another object's. A bucket recreated under the
    * name is another one, and is not changed: NoSuchBucket, once `authorize` allows it.
    *
    * Once an attempt ended TransactionOutcomeUnknown, a later one goes by the rule of `RevisionRetry`: the entry found
    * as wanted is success, and an entry changed or gone since is ServiceUnavailable, as is a refusal. But a bucket
    * gone since, or recreated, is NoSuchBucket even then, as for the changes of a bucket (`BucketPublicAccess`): the
    * object is gone with it, whether or not it was changed
    */
  private def run(site: String, name: String, key: String, authorize: Authorize)
                 (change: IndexValue.ObjectEntry => IndexValue.ObjectEntry): Future[Unit] =
    val check = new AccessCheck(authorize)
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
          store.readHeld(name, record, key).recoverWith:
            // The change may have been made, and the object deleted after it
            case _: S3Error.NoSuchKey if retry.mayHaveCommitted => Future.failed(S3Error.ServiceUnavailable())

    AccessCheck.unlessUncertain(retry.mayHaveCommitted):
      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting(site)(onFailure)):
        held().flatMap: found =>
          // Fails as HEAD does on what it cannot read, or a change would be answered as made on a damaged object
          IndexEntries.info(key, found.entry)
          val changed = change(found.entry)
          if changed == found.entry then
            Future.unit
          else if retry.isOvertaken(found.revision) then
            Future.failed(S3Error.ServiceUnavailable())
          else
            val value = encoded(changed)
            EntryRoom.checkIn(client, found.record.indexRoot, EntryRoom.IndexKeyBytes, IndexEntries.indexKey(key),
                value, Some(encoded(found.entry))) match
              case Left(tooLarge) => Future.failed(tooLarge)
              case Right(()) =>
                retry.requiring(found.revision)
                write(name, key, found, value)

  private def encoded(entry: IndexValue.ObjectEntry): Array[Byte] = IndexValue().withEntry(entry).toByteArray

  /** The transaction of `run`: `value` in place of `found` */
  private def write(name: String, key: String, found: HeldEntry, value: Array[Byte]): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      val insert = TKVLInsert(IndexEntries.indexKey(key), Value(value), requiredRevision = Some(found.revision))
      for
        record <- buckets.prepareGuardSame(name, found.record)
        _ <- buckets.answeringGone(name, record)(store.indexWrite(name, record, insert))
        _ <- store.changePrepared()
      yield ()
