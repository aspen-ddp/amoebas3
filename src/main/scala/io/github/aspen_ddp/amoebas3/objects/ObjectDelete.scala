package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketVersioning, StaleWritePath}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{DeleteObjectRequest, DeleteResult}
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, KeyNotAtRevision, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{KeyAlreadyExists, ObjectRevision, Value}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** DeleteObject over `store`'s objects: of an object, or of one version of it */
private[objects] final class ObjectDelete(store: ObjectStore, gateway: Gateway, buckets: BucketRegistry):
  import ObjectStore.{DeleteRecognition, UncertainDelete}

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  private val versions = store.versions

  /** Deletes the object, or the version `request` names, with a tombstone or a delete marker marked `deleteId` if one
    * is written. Fails NoSuchBucket, with `authorize`'s refusal (ServiceUnavailable once an attempt ended
    * TransactionOutcomeUnknown), and as `DeleteCondition.check` for a condition false on the object, which writes
    * nothing. By what the request names and the bucket's versioning, as each attempt reads it:
    *  - a version: it is removed for good (`VersionRemovals.remove`), in any bucket, unless it is locked
    *  - none, in a bucket that keeps versions: a delete marker becomes the current version
    *    (`VersionRemovals.addMarker`)
    *  - none, in a bucket whose versioning was never set: the rest of this
    *
    * An absent key or a tombstone is success whatever the condition, with no write. A damaged entry is deleted as an
    * empty object would be, leaking what it named (`IndexEntries.parseOrDamaged`): otherwise nothing could empty its
    * bucket.
    *
    * An object entry is replaced by a tombstone in one transaction, requiring the key's revision as read (settled; a
    * pin), which queues the tombstone's purge (due after `IndexEntries.TombstonePurgeDelay`) and the free data of a
    * segment (due after the gateway's `dataGracePeriod`). The condition is judged on that same read, so on the entry
    * the transaction requires; an entry changed since is read and judged again. No bucket guard: a delete adds nothing,
    * and a tombstone does not make a bucket being deleted non-empty. A tree found gone (HostEntryGone) is answered by
    * `BucketRegistry.whyGone`, and tried again if the bucket is live. A key found to have versions says that versioning
    * was set since the record was read: the attempt starts again with the record read anew.
    *
    * An attempt that ended TransactionOutcomeUnknown may still commit after a read found it had not. So from the first
    * one on, every retry goes by the object that attempt was to delete, told by its write id, and never deletes another
    * (`recognisedDelete`). While that object is there, the retry deletes it at the very revision the recognition read,
    * or puts a marker over it if versioning was set since: a key read again could hold an object written since. A
    * tombstone or an absent key is success, as the object is gone. Another object is success without a condition, the
    * client's view being that of this delete followed by another request's PUT; with one it fails InternalError, never
    * the condition's error, as whether the object the condition held on was deleted is unknown. A delete marker, put
    * there by another DELETE since versioning was set, is answered as another object. It is InternalError
    * without one too if that object was written since versioning was set, as the first may then be archived. A bucket
    * deleted since, or deleted and created again, is success too, where a fresh DELETE would answer NoSuchBucket or go
    * by the new bucket: the object went with its bucket.
    *
    * It goes on from the attempts at it that a DeleteObjects made: `check` is the request's, and `earlier` those whose
    * outcome is unknown, if any. A bucket created again since is then success, but for one that refuses the caller:
    * that is ServiceUnavailable
    */
  def run(request: DeleteObjectRequest, deleteId: UUID, check: AccessCheck,
          earlier: Option[UncertainDelete]): Future[DeleteResult] =
    val name = request.bucket
    val key = request.key
    // The attempts whose outcome is unknown, the latest first: never cleared, as each may commit at any later time
    @volatile var uncertain = earlier.toList.flatMap(_.all).filter(_.removed.isEmpty)
    // The same of the permanent delete of a version, the first alone: those after it are of the same version
    @volatile var uncertainRemoval: Option[(BucketRecord, VersionStore.Removal)] =
      for
        versionId <- request.versionId
        named <- VersionStore.Named.read(versionId).toOption
        attempt <- earlier
        removal <- attempt.removalOf(named)
      yield removal
    // What the latest attempt staged
    @volatile var attempted: Option[UncertainDelete] = None
    @volatile var removing: Option[(BucketRecord, VersionStore.Removal)] = None

    /** `f` in the bucket as it is now. Once an attempt in the bucket `before` may have committed, success if that one
      * is gone
      */
    def inBucket(before: Option[BucketRecord])(f: BucketRecord => Future[DeleteResult]): Future[DeleteResult] =
      buckets.get(name, check).flatMap: record =>
        if before.exists(_.creationId != record.creationId) then
          Future.successful(DeleteResult())
        else
          buckets.answeringGone(name, record)(f(record))
      .recover:
        case _: S3Error.NoSuchBucket if before.isDefined => DeleteResult()

    /** Deletes `held` for good, in a bucket whose versioning was never set, if the request's condition holds on it.
      * Whether the key has versions or a lock, which it cannot have in such a bucket, is judged first, on what the
      * tombstone replaces
      */
    def deleteHeld(record: BucketRecord, held: Held): Future[DeleteResult] =
      versions.removals.judgeUnversioned(name, record, key, held, deleteId).flatMap: _ =>
        held.value.value.entry match
          case None => Future.successful(DeleteResult())
          case Some(entry) =>
            request.condition.map(_.check(IndexEntries.info(key, entry))) match
              case Some(Left(err)) => Future.failed(err)
              case _ =>
                attempted = Some(UncertainDelete(record, IndexEntries.writeId(entry)))
                tombstone(name, record, key, entry, held.revision, deleteId).map(_ => DeleteResult())

    /** `expected` as `VersionRemovals.addMarker` has it */
    def mark(record: BucketRecord, expected: Option[Option[ObjectRevision]]): Future[DeleteResult] =
      versions.removals.addMarker(name, record, key, request.condition, deleteId, uncertain, expected): staged =>
        attempted = Some(staged)

    def keepsVersions(record: BucketRecord): Boolean = !BucketVersioning.of(record).isVersioningNever

    def attempt(): Future[DeleteResult] =
      inBucket(None): record =>
        if keepsVersions(record) then
          mark(record, None)
        else
          for
            found <- versions.reads.readIndex(name, record, key)
            result <- versions.reads.currentOf(key, found)
              .fold(Future.successful(DeleteResult()))(deleteHeld(record, _))
          yield
            result

    def attemptAfter(latest: UncertainDelete): Future[DeleteResult] = latest.marker match
      case Some(marker) => inBucket(Some(latest.record))(mark(_, Some(marker.over)))
      case None =>
        store.recognisedDelete(name, latest.record, key, latest.writeId).flatMap:
          case DeleteRecognition.Gone => Future.successful(DeleteResult())
          case DeleteRecognition.Replaced if request.condition.isEmpty => Future.successful(DeleteResult())
          case DeleteRecognition.Replaced | DeleteRecognition.Overwritten => Future.failed(S3Error.InternalError())
          case DeleteRecognition.NotCommitted(held) =>
            inBucket(Some(latest.record)): record =>
              if keepsVersions(record) then mark(record, Some(Some(held.revision)))
              else deleteHeld(record, held)

    def removeVersion(versionId: String): Future[DeleteResult] =
      inBucket(uncertainRemoval.map(_._1)): record =>
        versions.removals.remove(name, record, key, versionId, request.condition, request.bypassGovernance, deleteId,
            uncertainRemoval.map(_._2)): staged =>
          removing = Some(record -> staged)

    def onFailure(err: Throwable): Future[Unit] = err match
      case _: TransactionOutcomeUnknown =>
        uncertain = attempted.toList ::: uncertain
        uncertainRemoval = uncertainRemoval.orElse(removing)
        Future.unit
      case _: TransactionAborted | _: StaleWritePath | _: VersionPlan.StaleRecord => Future.unit
      // The queue's first node created by another write since this one read that queue empty, among others
      case _: KeyAlreadyExists | _: KeyNotAtRevision | _: InitialNodeAlreadyExists => Future.unit
      case _ => Future.failed(StopRetrying(err))

    AccessCheck.unlessUncertain(uncertain.nonEmpty || uncertainRemoval.isDefined):
      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("object.delete")(onFailure)):
        attempted = None
        removing = None
        request.versionId match
          case Some(versionId) => removeVersion(versionId)
          case None => uncertain.headOption.fold(attempt())(attemptAfter)

  /** The transaction of `run`: replaces `entry`, at `revision` of `key`, by a tombstone and queues its cleanup */
  private def tombstone(name: String, record: BucketRecord, key: String, entry: IndexValue.ObjectEntry,
                        revision: ObjectRevision, deleteId: UUID): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      val now = System.currentTimeMillis()
      val value = IndexEntries.tombstone(deleteId, now)
      val insert = TKVLInsert(IndexEntries.indexKey(key), Value(value.toByteArray), requiredRevision = Some(revision))
      val cleanup = BulkDelete.cleanup(name, record, Seq(BulkDelete.Item(key, entry, revision)), deleteId, now,
        gateway.config.dataGracePeriod)
      for
        _ <- store.indexWrite(name, record, insert)
        _ <- gateway.prepareQueueAll(cleanup)
        _ <- store.deletePrepared()
      yield ()

  /** What a retry of a delete of the object that `writeId` marks finds at `key` of the bucket `record` describes (a
    * settled read)
    */
  def recognised(name: String, record: BucketRecord, key: String, writeId: UUID): Future[DeleteRecognition] =
    buckets.indexTree(name, record).get(IndexEntries.indexKey(key)).map: found =>
      versions.reads.currentOf(key, found) match
        case None => DeleteRecognition.Gone
        case Some(held) =>
          held.value.value.entry match
            case None => DeleteRecognition.Replaced
            case Some(entry) =>
              if IndexEntries.writeId(entry) == writeId then DeleteRecognition.NotCommitted(held)
              else if entry.version.isDefined then DeleteRecognition.Overwritten
              else DeleteRecognition.Replaced
