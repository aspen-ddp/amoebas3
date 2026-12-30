package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, AclRecords, BucketLocks, BucketRegistry, Buckets,
  StaleWritePath}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.tree.RevisionRetry
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, ObjectLockRules, PutObjectAclRequest,
  PutObjectLegalHoldRequest, PutObjectRetentionRequest, PutObjectTagsRequest}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.KeyNotAtRevision

import com.google.protobuf.ByteString

import java.time.Instant
import scala.concurrent.{ExecutionContext, Future}

/** PutObjectAcl, PutObjectTagging, DeleteObjectTagging, PutObjectRetention and PutObjectLegalHold over `store`'s
  * objects: changes of the own properties of one version's entry, in the tree that holds it, all else of it staying
  */
private[objects] final class EntryChanges(store: ObjectStore, gateway: Gateway, buckets: BucketRegistry):
  import ObjectStore.HeldEntry

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Gives the version `request` names its ACL, as `run` says */
  def putAcl(request: PutObjectAclRequest): Future[Option[String]] =
    // As stored, so that a private ACL is written over one that is not known, which reads as private
    run("object.acl", request.bucket, request.key, request.versionId, request.authorize): (_, entry) =>
      Right(entry.copy(acl = AclRecords.encode(request.acl)))

  /** Gives the version `request` names its tags in place of those it has, as `run` says */
  def putTags(request: PutObjectTagsRequest): Future[Option[String]] =
    run("object.tags", request.bucket, request.key, request.versionId, request.authorize): (_, entry) =>
      Right(entry.copy(tags = IndexEntries.tagsToProto(request.tags)))

  /** Gives the version `request` names its retention, as `run` says, if `ObjectLockRules.takesRetention` lets the one
    * it has be replaced: judged by each attempt on the entry whose revision it requires, at the gateway's `lockClock`,
    * with the bypass of governance that the bucket's record of that attempt gives. A retention that cannot be read is
    * not changed, whatever is asked: AccessDenied. The hold stays as it is stored
    */
  def putRetention(request: PutObjectRetentionRequest): Future[Option[String]] =
    val name = request.bucket
    run("object.retention", name, request.key, request.versionId, request.authorize): (record, entry) =>
      logDamage(name, request.key, entry)
      val held = EntryLocks.of(entry).retention
      val bypass = request.bypassGovernance(Buckets.access(name, record))
      val now = Instant.ofEpochMilli(gateway.lockClock())
      ObjectLockRules.takesRetention(held, request.retention, now, bypass).flatMap: _ =>
        // One that cannot be read counts as ending at `EntryLocks.NoEnd`, which a date asked for can reach or pass
        if !EntryLocks.isRetentionReadable(entry) then Left(S3Error.AccessDenied())
        else if held.contains(request.retention) then Right(entry)
        else Right(EntryLocks.setRetention(entry, request.retention))

  /** Gives the version `request` names its legal hold, as `run` says. The retention stays as it is stored */
  def putLegalHold(request: PutObjectLegalHoldRequest): Future[Option[String]] =
    run("object.legalHold", request.bucket, request.key, request.versionId, request.authorize): (_, entry) =>
      logDamage(request.bucket, request.key, entry)
      // As stored, so that a hold that is not known, which reads as on, is written over
      Right(EntryLocks.setHold(entry, request.hold))

  private def logDamage(name: String, key: String, entry: IndexValue.ObjectEntry): Unit =
    EntryLocks.logDamage(entry, s"version ${Versions.shownId(IndexValue().withEntry(entry))} of $key in bucket $name")

  /** Makes `change` of the version `versionId` names (None: the current one) of `key` in the bucket `name`, its retries
    * counted at `site`, and answers its id, None in a bucket whose versioning was never set. All else of the entry
    * stays: with the write id, a PUT or copy whose outcome was unknown still recognises its entry; with what it says of
    * its version, its place among those of its key. No root object, count or cleanup entry is touched, nor the index
    * for an archived version. Fails NoSuchBucket, with `authorize`'s refusal before the key is read, as
    * `VersionReads.read` if there is no such object, IllegalStateException for an entry that HEAD cannot read,
    * InvalidRequest for a change that grows the entry to more than the index takes (`VersionStore.roomForChange`),
    * with `change`'s refusal, and OperationAborted while the bucket is being deleted. In a bucket with Object Lock it
    * also fails IllegalStateException, logged, for one that would remove the last of the fields that are not known.
    *
    * `change` is given the record and the entry that an attempt read, and answers the entry as wanted, or the refusal,
    * which ends the request with nothing written. An entry that is so already is not written. Else one transaction
    * holds the bucket the request was checked on live (`BucketRegistry.prepareGuardSame`) and rewrites the entry where
    * a settled read found it, at that revision (the pin). So it collides with overwrites, deletes and other changes of
    * the entry, with what archives it or makes it current again, and with copies that share the object's data. It is
    * then made again: on the version named, wherever it is by then, or, if none was, on the current one, be it another
    * object's. A bucket recreated under the name is another one, and is not changed: NoSuchBucket, once `authorize`
    * allows it.
    *
    * Once an attempt ended TransactionOutcomeUnknown, all later ones are of the version that it was to change, found by
    * its id though none was named and another be current since, and go by the rule of `RevisionRetry`: the entry found
    * as wanted, in either tree, is success. One at another revision, or gone, is ServiceUnavailable, as is a refusal,
    * `change`'s too: a retention whose date has passed since the first attempt, though it be there, is one.
    * That is so too for one that only moved between the trees, which gives it another revision: that it is not as
    * wanted may mean that the change was not made, or that another request undid it. The id of the null version is
    * `null`, which may be another object by then: found as wanted it is success, and else ServiceUnavailable, as its
    * revision is another. So that other object is never written. But a bucket gone since, or
    * recreated, is NoSuchBucket even then, as for the changes of a bucket (`BucketPublicAccess`): the object is gone
    * with it, whether or not it was changed
    */
  private def run(site: String, name: String, key: String, versionId: Option[String], authorize: Authorize)
                 (change: (BucketRecord, IndexValue.ObjectEntry) => Either[S3Error, IndexValue.ObjectEntry])
      : Future[Option[String]] =
    val check = new AccessCheck(authorize)
    val retry = new RevisionRetry
    // The creation id of the bucket the first attempt found
    @volatile var incarnation: Option[ByteString] = None
    // The version that the latest attempt was to change
    @volatile var attempted: Option[String] = None

    def onFailure(err: Throwable): Future[Unit] = err match
      case _: KeyNotAtRevision | _: StaleWritePath => Future.unit
      case _ => retry.onFailure(err)

    def held(): Future[HeldEntry] =
      buckets.get(name, check).flatMap: record =>
        if incarnation.exists(_ != record.creationId) then
          Future.failed(S3Error.NoSuchBucket(name))
        else
          incarnation = Some(record.creationId)
          val asked = if retry.mayHaveCommitted then attempted else versionId
          store.versions.reads.read(name, record, key, asked).recoverWith:
            // The change may have been made, and the object deleted or, being the null version, replaced after it
            case _: (S3Error.NoSuchKey | S3Error.NoSuchVersion | S3Error.DeleteMarkerRead) if retry.mayHaveCommitted =>
              Future.failed(S3Error.ServiceUnavailable())

    AccessCheck.unlessUncertain(retry.mayHaveCommitted):
      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting(site)(onFailure)):
        held().flatMap: found =>
          // Fails as HEAD does on what it cannot read, or a change would be answered as made on a damaged object
          val id = found.info(key).versionId
          change(found.record, found.entry) match
            case Left(refusal) =>
              // An uncertain attempt may have committed, or may still: the refusal would say that nothing was done
              Future.failed(if retry.mayHaveCommitted then S3Error.ServiceUnavailable() else refusal)
            case Right(changed) if changed == found.entry =>
              Future.successful(id)
            case Right(_) if retry.isOvertaken(found.revision) =>
              Future.failed(S3Error.ServiceUnavailable())
            case Right(changed) =>
              val before = found.value
              val after = before.withEntry(changed)
              if BucketLocks.isOn(found.record) && EntryLocks.mayHideOne(before) && !EntryLocks.mayHideOne(after) then
                throw hidden(name, key, before)
              store.versions.roomForChange(found.record, key, after, before) match
                case Left(tooLarge) => Future.failed(tooLarge)
                case Right(()) =>
                  attempted = Some(Versions.shownId(before))
                  retry.requiring(found.revision)
                  write(name, key, found, after).map(_ => id)

  /** The failure of a change that would leave none of the fields of `value` that are not known: with them went what
    * tells that it may be locked (`EntryLocks.mayHideOne`)
    */
  private def hidden(name: String, key: String, value: IndexValue): IllegalStateException =
    val err = new IllegalStateException(s"The change of version ${Versions.shownId(value)} of $key in bucket $name, " +
      "which has Object Lock, would remove fields that are not known, one of which may be its lock")
    scribe.error(err.getMessage)
    err

  /** The transaction of `run`: `value` in place of `found` */
  private def write(name: String, key: String, found: HeldEntry, value: IndexValue): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      for
        record <- buckets.prepareGuardSame(name, found.record)
        _ <- buckets.answeringGone(name, record):
          store.versions.stageChange(name, record, key, found.place, value, found.revision)
        _ <- store.changePrepared()
      yield ()
