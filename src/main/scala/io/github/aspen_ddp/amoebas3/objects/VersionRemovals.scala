package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, BucketVersioning, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{BypassGovernance, DeleteCondition, DeleteResult, ObjectLockRules}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** The DELETEs of one key that go by `VersionPlan`: a delete marker put, and a version removed for good. They read
  * through `versions.reads` and stage through `versions`
  */
private[amoebas3] class VersionRemovals(gateway: Gateway, buckets: BucketRegistry, store: ObjectStore,
                                        versions: VersionStore):
  import ObjectStore.UncertainDelete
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

    def answer(marker: IndexValue): DeleteResult = DeleteResult(Some(Versions.shownId(marker)), deleteMarker = true)

    def over(seen: KeyView): Future[DeleteResult] =
      val overtaken = expected.exists(_ != seen.indexRevision)
      val unmet =
        for
          asked <- condition
          held <- seen.current
          failed <- held.value.value.entry match
            case _ if overtaken => Some(S3Error.InternalError())
            case Some(entry) => asked.check(IndexEntries.info(key, entry)).left.toOption
            case None => Some(asked.overDeleteMarker)
        yield
          failed
      if condition.isDefined && seen.current.isEmpty then
        Future.successful(DeleteResult())
      else if unmet.isDefined then
        Future.failed(unmet.get)
      else
        val now = System.currentTimeMillis()
        versions.planned(name, record, key, seen, change, now).flatMap: plan =>
          // What is damaged counts too, though the plan frees nothing for it
          val destroys = plan.remove.nonEmpty || (seen.current.isDefined && plan.archive.isEmpty)
          if overtaken && destroys then
            Future.failed(S3Error.InternalError())
          else
            commit(seen, plan, now)

    def commit(seen: KeyView, plan: VersionPlan, now: Long): Future[DeleteResult] =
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
          plan.index match
            case Some(VersionPlan.NewIndex.Put(marker)) => answer(marker)
            case other => throw new IllegalStateException(s"A delete marker is planned as $other")

    for
      held <- store.confirmHeld(name, record, IndexEntries.indexKey(key))
      made <- markerOf(name, record, key, reads.currentOf(key, held), earlier)
      result <- made match
        case Some(marker) => Future.successful(answer(marker))
        case None => reads.viewOver(name, record, key, change, held).flatMap(over)
    yield
      result

  /** The marker that one of the attempts `earlier` made at `key`: `current`, or archived since */
  private def markerOf(name: String, record: BucketRecord, key: String, current: Option[Held],
                       earlier: List[UncertainDelete]): Future[Option[IndexValue]] =
    val markers = earlier.flatMap(attempt => attempt.marker.map(_.id -> attempt.writeId)).toMap
    def isOne(value: IndexValue) = value.value.isMarker && markers.values.exists(_ == Versions.writeId(value))
    new WriteRecognition(reads, name, record, key).find(markers.keySet, isOne, current).map(_.map(_.value))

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
        plan <- versions.planned(name, record, key, removal.view, VersionChange.Remove(Set(removal.id)), now,
          bypass(Buckets.access(name, record)))
        _ <- if plan.kept.isEmpty then Future.unit else Future.failed(ObjectLockRules.refusal)
        _ <- client.transact: tx =>
          given Transaction = tx
          for
            cleanups <- versions.stage(name, record, Vector((key, removal.view, plan)), deleteId, now)
            _ = staged(removal)
            _ <- store.prepareCleanups(cleanups)
            _ <- store.deletePrepared()
          yield ()
      yield
        answer(removal)

    for
      named <- Named.parse(versionId)
      found <- reads.find(name, record, key, named): (held, target) =>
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
              versions.planned(name, record, key, view, change, System.currentTimeMillis())
            else
              Future.unit
        yield
          removal
      result <- (found, earlier) match
        case (None, _) => Future.successful(earlier.fold(DeleteResult())(answer))
        case (Some(other), Some(gone)) if !other.isOf(gone) =>
          if condition.isDefined || other.mayBe(gone) then
            Future.failed(S3Error.InternalError())
          else
            Future.successful(answer(gone))
        case (Some(removal), _) =>
          val unmet = removal.held.value.value.entry.flatMap: entry =>
            condition.flatMap(_.check(IndexEntries.info(key, entry)).left.toOption)
          unmet.fold(commit(removal))(Future.failed)
    yield
      result
