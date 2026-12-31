package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, BucketVersioning, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{BypassGovernance, DeleteCondition, DeleteResult, ObjectLockRules}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

private[amoebas3] object VersionRemovals:
  /** What a DELETE does to its key's versions, not staged yet: its `plan`, made from `seen`, and its answer once that
    * committed
    */
  final case class PlannedDelete(plan: VersionPlan, seen: KeyView, result: DeleteResult)

/** The DELETEs of one key that go by `VersionPlan`: a delete marker put, and a version removed for good. They read
  * through `versions.reads` and stage through `versions`
  */
private[amoebas3] class VersionRemovals(gateway: Gateway, buckets: BucketRegistry, store: ObjectStore,
                                        versions: VersionStore):
  import ObjectStore.UncertainDelete
  import VersionRemovals.PlannedDelete
  import VersionStore.{removalOf, Named, Removal, StagedMarker, Target}
  import versions.reads

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Judges the DELETE of `held`, which a settled read of the index found at `key`, where `record` says that versioning
    * was never set. Fails as `VersionStore.planned` if the key has versions, or a lock: they must not be deleted by
    * such a record
    */
  def judgeUnversioned(name: String, record: BucketRecord, key: String, held: Held, deleteId: UUID): Future[Unit] =
    val change = VersionChange.Delete(Buckets.owner(name, record), deleteId)
    for
      seen <- reads.viewOf(name, record, key, change, Some(held), Some(held.revision))
      _ <- versions.planned(name, record, key, seen, change, System.currentTimeMillis())
    yield ()

  /** What the DELETE of `key` that names no version does, where settled reads found `seen` (`VersionReads.view`, for
    * this delete). A bucket that keeps versions gets a delete marker of the write id `deleteId`, any other a tombstone.
    * None if there is nothing to delete, which is success: no object, or, in a bucket that keeps versions, no version
    * and a condition. It stages nothing.
    *
    * Fails with the S3Error of a condition false on the object, with `DeleteCondition.overDeleteMarker` over a delete
    * marker, and as `VersionStore.planned`: before the condition if versioning was never set, as `ObjectDelete` does,
    * else after it
    */
  def planDelete(name: String, record: BucketRecord, key: String, seen: KeyView, condition: Option[DeleteCondition],
                 deleteId: UUID, now: Long): Future[Option[PlannedDelete]] =
    def plan(): Future[VersionPlan] =
      versions.planned(name, record, key, seen, VersionChange.Delete(Buckets.owner(name, record), deleteId), now)

    val unmet =
      for
        asked <- condition
        held <- seen.current
        failed <- held.value.value.entry match
          case Some(entry) => asked.check(IndexEntries.info(key, entry)).left.toOption
          case None => Some(asked.overDeleteMarker)
      yield
        failed

    if BucketVersioning.of(record).isVersioningNever then
      plan().map: decided =>
        Option.when(seen.current.exists(_.value.value.isEntry)):
          unmet.foreach(failed => throw failed)
          PlannedDelete(decided, seen, DeleteResult())
    else if condition.isDefined && seen.current.isEmpty then
      Future.successful(None)
    else if unmet.isDefined then
      Future.failed(unmet.get)
    else
      plan().map: decided =>
        decided.index match
          case Some(VersionPlan.NewIndex.Put(marker)) => Some(PlannedDelete(decided, seen, answerOf(marker)))
          case other => throw new IllegalStateException(s"A delete marker is planned as $other")

  /** What the DELETE that put `marker` is answered */
  private def answerOf(marker: IndexValue): DeleteResult =
    DeleteResult(Some(Versions.shownId(marker)), deleteMarker = true)

  /** One attempt at a DELETE that names no version, in a bucket that keeps them: a delete marker of the write id
    * `writeId` becomes the current version, in one transaction that holds the bucket `record` describes live, as the
    * marker makes it non-empty, and requires the index key as a settled read found it. With a condition, a key that
    * has no version gets no marker, and one whose current version is a marker fails `DeleteCondition.overDeleteMarker`.
    * `staged` is told what the attempt staged, before its transaction is sent.
    *
    * `earlier` are the request's attempts of unknown outcome, the latest first. The marker of one that committed is the
    * answer, wherever it is by now. `expected` is the revision of the index key (None: absent) at which the latest of
    * them had not committed: an attempt at that revision and those before it exclude each other. If the key is at
    * another one, and no marker of theirs is found, then one of them may have committed all the same, its marker
    * deleted or replaced since. Then the condition cannot be judged any more, and nothing may be destroyed that was
    * written after such a commit: InternalError, unless the key has no version, or there is no condition and the marker
    * destroys nothing
    */
  def addMarker(name: String, record: BucketRecord, key: String, condition: Option[DeleteCondition], writeId: UUID,
                earlier: List[UncertainDelete], expected: Option[Option[ObjectRevision]])
               (staged: UncertainDelete => Unit): Future[DeleteResult] =
    val change = VersionChange.Delete(Buckets.owner(name, record), writeId)

    def over(seen: KeyView): Future[DeleteResult] =
      val overtaken = expected.exists(_ != seen.indexRevision)
      if overtaken && condition.isDefined && seen.current.isDefined then
        Future.failed(S3Error.InternalError())
      else
        val now = System.currentTimeMillis()
        planDelete(name, record, key, seen, condition, writeId, now).flatMap:
          case None => Future.successful(DeleteResult())
          case Some(delete) =>
            // What is damaged counts too, though the plan frees nothing for it
            val destroys = delete.plan.remove.nonEmpty || (seen.current.isDefined && delete.plan.archive.isEmpty)
            if overtaken && destroys then
              Future.failed(S3Error.InternalError())
            else
              commit(delete, now)

    def commit(delete: PlannedDelete, now: Long): Future[DeleteResult] =
      val PlannedDelete(plan, seen, result) = delete
      client.transact: tx =>
        given Transaction = tx
        for
          live <- buckets.prepareGuardSame(name, record)
          cleanups <- versions.stage(name, live, Vector((key, seen, plan)), writeId, now)
          _ =
            if seen.indexRevision.isEmpty then
              tx.replaySafe("tombstones: a key is absent only after its replay window closed")
            staged(UncertainDelete(record, writeId, plan.written.map(StagedMarker(_, seen.indexRevision))))
          _ <- store.prepareCleanups(cleanups)
          _ <- store.deletePrepared()
        yield
          result

    for
      held <- store.confirmHeld(name, record, IndexEntries.indexKey(key))
      made <- markerOf(name, record, key, reads.currentOf(key, held), earlier)
      result <- made match
        case Some(marker) => Future.successful(answerOf(marker))
        case None => reads.viewOver(name, record, key, change, held).flatMap(over)
    yield
      result

  /** The marker that one of the attempts `earlier` made at `key`: `current`, or archived since */
  private def markerOf(name: String, record: BucketRecord, key: String, current: Option[Held],
                       earlier: List[UncertainDelete]): Future[Option[IndexValue]] =
    val markers = earlier.flatMap(attempt => attempt.marker.map(_.id -> attempt.writeId)).toMap
    def isOne(value: IndexValue) = value.value.isMarker && markers.values.exists(_ == Versions.writeId(value))
    new WriteRecognition(reads, name, record, key).find(markers.keySet, isOne, current).map(_.map(_.value))

  /** The version of `key` that `named` names, with what its permanent delete needs, or None if it is not there.
    * `check` is given what each read of the index found that the answer may go by, and stops the search by throwing.
    * Fails as `VersionReads.find`, and as `VersionStore.planned`, at `now`, for an outdated record
    */
  def locate(name: String, record: BucketRecord, key: String, named: Named, now: Long)
            (check: Option[ValueState] => Unit): Future[Option[Removal]] =
    reads.find(name, record, key, named): (held, target) =>
      check(held)
      val id = target match
        case Target.Current(current) => Versions.idOf(current.value)
        case Target.Archived(id) => id
      val change = VersionChange.Remove(Set(id))
      for
        view <- reads.viewOver(name, record, key, change, held)
        removal = removalOf(view, named)
        // By a record that says Never no archived version is looked up, unless the current value is damaged and all
        // are walked. That the one asked for was not found tells nothing if the key has versions: the record is stale
        _ <-
          if removal.isEmpty && BucketVersioning.of(record).isVersioningNever then
            versions.planned(name, record, key, view, change, now)
          else
            Future.unit
      yield
        removal

  /** What the permanent delete of `removal`, the version of `key` that `versionId` names, does. It stages nothing.
    * Fails with the S3Error of a condition false on the version, which a marker is not judged by, as
    * `VersionStore.planned`, and then with `ObjectLockRules.refusal` for a version that is locked, unless the lock is
    * governance and `bypass`, asked of the bucket's access, passes it
    */
  def planRemoval(name: String, record: BucketRecord, key: String, removal: Removal, versionId: String,
                  condition: Option[DeleteCondition], bypass: BypassGovernance, now: Long): Future[PlannedDelete] =
    val unmet = removal.held.value.value.entry.flatMap: entry =>
      condition.flatMap(_.check(IndexEntries.info(key, entry)).left.toOption)
    if unmet.isDefined then
      Future.failed(unmet.get)
    else
      versions.planned(name, record, key, removal.view, VersionChange.Remove(Set(removal.id)), now,
          bypass(Buckets.access(name, record))).map: plan =>
        if plan.kept.nonEmpty then
          throw ObjectLockRules.refusal
        PlannedDelete(plan, removal.view, removal.answer(versionId, record))

  /** One attempt at the permanent delete of the version of `key` that `versionId` names, in one transaction: if it is
    * current, the newest one left takes its place. Neither a guard of the bucket, as for any delete that leaves no more
    * than was there, nor a write if the version is not there, which is success. The condition is judged on the version,
    * at the revision that the transaction requires; a marker, which has no object to judge it on, is deleted. A version
    * that is locked then stays, unless the lock is governance and `bypass`, asked of the bucket's access, passes it:
    * `ObjectLockRules.refusal`, and nothing is written.
    *
    * `earlier` is the first attempt of the request whose outcome is unknown. Only its version is then deleted: another
    * null version was written since, and a value of an unknown version that changed may be another. That its version is
    * gone is success, by whomever. With a condition, another null version in its place is InternalError, as it is not
    * known whether the request deleted the one that the condition held on; so is, with or without one, a value found
    * damaged since that may be the same version: under the same id, or in the index and of an unknown version.
    *
    * `staged` is told what the attempt removes, before its transaction is sent. Fails InvalidArgument for what is no
    * id, and as `VersionReads.find`
    */
  def remove(name: String, record: BucketRecord, key: String, versionId: String, condition: Option[DeleteCondition],
             bypass: BypassGovernance, deleteId: UUID, earlier: Option[Removal])
            (staged: Removal => Unit): Future[DeleteResult] =
    def answer(removal: Removal): DeleteResult = removal.answer(versionId, record)

    def commit(removal: Removal): Future[DeleteResult] =
      val now = System.currentTimeMillis()
      for
        delete <- planRemoval(name, record, key, removal, versionId, condition, bypass, now)
        _ <- client.transact: tx =>
          given Transaction = tx
          for
            cleanups <- versions.stage(name, record, Vector((key, delete.seen, delete.plan)), deleteId, now)
            _ = staged(removal)
            _ <- store.prepareCleanups(cleanups)
            _ <- store.deletePrepared()
          yield ()
      yield
        delete.result

    for
      named <- Named.parse(versionId)
      found <- locate(name, record, key, named, System.currentTimeMillis())(_ => ())
      result <- (found, earlier) match
        case (None, _) => Future.successful(earlier.fold(DeleteResult())(answer))
        case (Some(other), Some(gone)) if !other.isOf(gone) =>
          if condition.isDefined || other.mayBe(gone) then
            Future.failed(S3Error.InternalError())
          else
            Future.successful(answer(gone))
        case (Some(removal), _) => commit(removal)
    yield
      result
