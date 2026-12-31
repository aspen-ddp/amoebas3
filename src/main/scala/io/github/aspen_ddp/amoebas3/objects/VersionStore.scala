package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{BucketLocks, BucketRegistry, BucketVersioning}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.tree.EntryRoom
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{DeleteResult, ObjectInfo, VersionIds, WritePrecondition}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists, ObjectRevision, Value}

import com.google.protobuf.ByteString

import java.security.SecureRandom
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

/** Which tree an entry was read from */
enum Place:
  case Index
  case Archive(id: VersionId)

private[amoebas3] object VersionStore:
  /** What a write staged at its key: its `entry`, as the index will hold it, and that entry's `info`, the revision of
    * the key that its transaction requires (`replaced`, None: absent) and the version `over` that was current there,
    * which it replaces or archives (None: none, or one that does not say which it is), the archived versions that it
    * removes, each required at its revision (`removed`), and the cleanups of what nothing names any more, with their
    * due times. They are not queued yet: a transaction queues once
    */
  final case class StagedWrite(entry: IndexValue.ObjectEntry, info: ObjectInfo, replaced: Option[ObjectRevision],
                               over: Option[VersionId],
                               removed: Vector[(VersionId, ObjectRevision)], cleanups: List[(CleanupEntry, Long)])

  /** What a write does to its key's versions, not staged yet: its `plan`, whose freed values leave out the data that
    * the write takes over, its `entry`, as the index will hold it, and that entry's `info`
    */
  final case class PlannedWrite(plan: VersionPlan, entry: IndexValue.ObjectEntry, info: ObjectInfo)

  /** The delete marker `id` that an attempt staged, whose transaction requires the index key at `over`, or absent */
  final case class StagedMarker(id: VersionId, over: Option[ObjectRevision])

  /** The version `id`, found as `held`, that an attempt at a permanent delete removes. `view` is what its plan goes by
    */
  final case class Removal(id: VersionId, held: Held, view: KeyView):
    /** Whether `earlier`, found by an earlier attempt, is this very version. Ids of null versions written without
      * versioning may be the same, and of a version that turned out damaged since it is not said. A current value of an
      * unknown version must be unchanged
      */
    def isOf(earlier: Removal): Boolean =
      id == earlier.id && held.damaged.isDefined == earlier.held.damaged.isDefined && (
        if held.damaged.isEmpty then Versions.writeId(held.value) == Versions.writeId(earlier.held.value)
        else id != Unknown || held.revision == earlier.held.revision)

    /** Whether this version, damaged, may be `earlier` for all that is known, though not `isOf` it */
    def mayBe(earlier: Removal): Boolean =
      held.damaged.isDefined && (id == Unknown || id == earlier.id)

    /** What a client that named this version `versionId` is answered once it is gone from the bucket `record` describes
      */
    def answer(versionId: String, record: BucketRecord): DeleteResult =
      if BucketVersioning.of(record).isVersioningNever then DeleteResult()
      else DeleteResult(Some(versionId), held.value.value.isMarker)

  /** Whether `latest`, read as `record` was found out of date (`VersionPlan.StaleRecord`), is of the same bucket and
    * says of its versioning what `record` said. It is then damaged, and what goes by it once more fails again
    */
  private[objects] def isLasting(record: BucketRecord, latest: BucketRecord): Boolean =
    latest.creationId == record.creationId && BucketVersioning.of(latest) == BucketVersioning.of(record)

  /** What is wrong with the bucket `name`, whose `record` stays out of date for `key` (`isLasting`) */
  private[objects] def damagedRecord(name: String, record: BucketRecord, key: String): String =
    if BucketVersioning.of(record).isVersioningNever then
      s"The record of bucket $name says that it never had versioning, and $key has versions or a lock"
    else
      s"The record of bucket $name says that its versioning is not Enabled, and $key has a locked version that would " +
        "be replaced"

  /** The id that stands for a current value of an unknown version. No version has it: their ordinals are times */
  private val Unknown = VersionId(0, 0)

  /** What the `versionId` of a request names */
  private[amoebas3] enum Named:
    /** The key's null version, wherever it is. A current value of an unknown version counts as that while it is there
      */
    case Null
    /** The version of that id, which is not a null version: those have none that a client is shown */
    case Id(id: VersionId)

  private[amoebas3] object Named:
    /** InvalidArgument for what is no id */
    def read(versionId: String): Either[S3Error, Named] =
      if versionId == VersionIds.Null then
        Right(Null)
      else
        VersionId.parse(versionId).map(Id(_))
          .toRight(S3Error.InvalidArgument("Invalid version id specified", Some("versionId" -> versionId)))

    def parse(versionId: String): Future[Named] = read(versionId).fold(Future.failed, Future.successful)

  /** Where the index says that a version is: it is the current one, or archived under `id` if it is there at all */
  private[amoebas3] enum Target:
    case Current(held: Held)
    case Archived(id: VersionId)

  /** Where the version is that `named` names, by the current one. None: the key has no null version */
  private[objects] def targetOf(current: Option[Held], named: Named): Option[Target] = named match
    case Named.Null =>
      current.flatMap: held =>
        if held.isUnknown || Versions.isNull(held.value) then Some(Target.Current(held))
        else Versions.nullVersion(held.value).map(Target.Archived(_))
    case Named.Id(id) =>
      current.filter(shownIdOf(_).contains(id)).map(Target.Current(_)).orElse(Some(Target.Archived(id)))

  /** The id by which clients know the version `held`; None for the null version. For an unknown version it is the one
    * that can still be read in it, if any
    */
  private def shownIdOf(held: Held): Option[VersionId] =
    Try(if held.isUnknown then held.readable else held.value)
      .filter(!Versions.isNull(_)).map(Versions.idOf).toOption

  /** Whether `held`, found archived where `named` says, is what it names: no null version is named by an id, but one
    * that does not say whether it is the null version is
    */
  private[objects] def answers(named: Named, held: Held): Boolean = named match
    case Named.Null => true
    case Named.Id(_) => held.isUnknown || !Versions.isNull(held.value)

  /** The id under which `VersionChange.Remove` has the version that `named` names, by the current one. None: the key
    * has no null version
    */
  private[objects] def removedAs(current: Option[Held], named: Named): Option[VersionId] =
    targetOf(current, named).map:
      case Target.Current(held) => Versions.idOf(held.value)
      case Target.Archived(id) => id

  /** The version that `named` names, if `view`, read for the removal of what `removedAs` says, has it */
  private[amoebas3] def removalOf(view: KeyView, named: Named): Option[Removal] =
    targetOf(view.current, named).flatMap:
      case Target.Current(held) => Some(Removal(Versions.idOf(held.value), held, view))
      case Target.Archived(id) => view.archived.get(id).filter(answers(named, _)).map(Removal(id, _, view))

/** The versions of a bucket's keys, as its index and its versions tree hold them: stages what `VersionPlan` decides.
  * `reads` reads what it needs to know of a key, and `removals` has the DELETEs of one key. Goes through the seams of
  * `store` where they are
  */
private[amoebas3] class VersionStore(gateway: Gateway, buckets: BucketRegistry, store: ObjectStore):
  import ObjectStore.ConditionFailed
  import VersionStore.{damagedRecord, isLasting, PlannedWrite, StagedWrite}
  import reads.{view, viewOver}

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  private val random = new SecureRandom()

  /** Tests may override it: nothing here reads it while the store is constructed */
  private[amoebas3] val reads: VersionReads = new VersionReads(gateway, buckets, store)

  private[amoebas3] val removals: VersionRemovals = new VersionRemovals(gateway, buckets, store, this)

  /** Stages `plans`, each of another key of the bucket `record` describes and made from its view, in one update of each
    * tree. Answers the cleanups to queue, with due times: the purges of the tombstones, marked `deleteId`, and the
    * frees of what nothing names any more, due the gateway's `dataGracePeriod` after `now`. With `dueFrom`, both are
    * due as if that were `now`: for a caller whose commit may be long after. The time in a tombstone stays `now`.
    *
    * A plan that writes the index requires its key as the view has it, and every version removed is required at its
    * revision: pins, both, but for a key that is absent. What is archived must not be there. A key found otherwise
    * already as it is staged fails KeyNotAtRevision, and the caller reads anew. Fails IllegalStateException, logged,
    * for a damaged version that becomes current, whose bytes the index has no room for, if the bucket has Object Lock
    */
  def stage(name: String, record: BucketRecord, plans: Vector[(String, KeyView, VersionPlan)], deleteId: UUID,
            now: Long, dueFrom: Option[Long] = None)(using Transaction): Future[List[(CleanupEntry, Long)]] =
    val inserts =
      for
        (key, view, plan) <- plans
        index <- plan.index
      yield
        val bytes = index match
          case VersionPlan.NewIndex.Put(value) => fitting(name, record, key, value).toByteArray
          case VersionPlan.NewIndex.AsStored(stored) => stored.toByteArray
          case VersionPlan.NewIndex.Tombstone => IndexEntries.tombstone(deleteId, now).toByteArray
        TKVLInsert(IndexEntries.indexKey(key), Value(bytes), requiredRevision = view.indexRevision)
    val archived =
      for
        (key, _, plan) <- plans
        (id, value) <- plan.archive
      yield
        TKVLInsert(VersionId.treeKey(key, id), Value(value.toByteArray), requireDoesNotExist = true)
    val removed =
      for
        (key, _, plan) <- plans
        (id, revision) <- plan.remove
      yield
        VersionId.treeKey(key, id) -> revision
    val emptied = plans.collect { case (key, _, plan) if plan.index.contains(VersionPlan.NewIndex.Tombstone) => key }
    for
      _ <- if inserts.isEmpty then Future.unit else stageIndex(name, record, inserts.toList)
      _ <-
        if archived.isEmpty && removed.isEmpty then Future.unit
        else stageArchive(name, record, archived.toList, removed.toList)
    yield
      val from = dueFrom.getOrElse(now)
      BulkDelete.purges(name, record, emptied, deleteId, from) ++
        BulkDelete.frees(plans.flatMap(_._3.freed).flatMap(_.value.entry), from, gateway.config.dataGracePeriod)

  /** An insert without a revision is of a key that the view found absent: one that the leaf holds was written since */
  private def stageIndex(name: String, record: BucketRecord, inserts: List[TKVLInsert])
                        (using tx: Transaction): Future[Unit] =
    store.indexWriteAll(name, record, inserts).map: reported =>
      for
        insert <- inserts
        if insert.requiredRevision.isEmpty
        found <- reported.getOrElse(insert.key, None)
      do
        tx.abortAndThrow(KeyNotAtRevision(insert.key, found.revision))

  /** Whether the index has room for `changed` in place of `held`, a version of `key` in either tree: an archived one
    * may become current again, and must fit then. As in `judgedWrite`, it counts with the fields that it may get
    * later, in a bucket that keeps versions. One that takes no more than `held`, each with its own lock, always has
    * room
    */
  private[objects] def roomForChange(record: BucketRecord, key: String, changed: IndexValue,
                                     held: IndexValue): Either[S3Error, Unit] =
    def current(value: IndexValue): IndexValue =
      if BucketVersioning.of(record).isVersioningNever then value else Versions.atFullLength(value)
    if current(changed).serializedSize <= current(held).serializedSize then
      Right(())
    else
      room(record, key, withRoomForLock(record, current(changed)), None)

  /** `value` with a lock at its full length if the bucket has Object Lock: it may be given one at any time */
  private def withRoomForLock(record: BucketRecord, value: IndexValue): IndexValue =
    value.value.entry.filter(_ => BucketLocks.isOn(record))
      .fold(value)(entry => value.withEntry(EntryLocks.atFullLength(entry)))

  /** Stages `value` in place of the version of `key` that a settled read found at `revision` in the tree that `place`
    * names, which is required (the pin): one found otherwise already fails KeyNotAtRevision. The other tree is not
    * touched, so `value` must be that version still, with all it says of its place among those of its key
    */
  private[objects] def stageChange(name: String, record: BucketRecord, key: String, place: Place, value: IndexValue,
                                   revision: ObjectRevision)(using Transaction): Future[Unit] =
    def insert(at: Key) = TKVLInsert(at, Value(value.toByteArray), requiredRevision = Some(revision))
    place match
      case Place.Index => store.indexWrite(name, record, insert(IndexEntries.indexKey(key))).map(_ => ())
      case Place.Archive(id) => stageArchive(name, record, List(insert(VersionId.treeKey(key, id))), Nil)

  /** One found archived already means that the view's index value was replaced since: a collision as any other, where
    * KeyAlreadyExists would have the write look for an attempt of its own (`WriteRetries`)
    */
  private def stageArchive(name: String, record: BucketRecord, written: List[TKVLInsert],
                           removed: List[(Key, ObjectRevision)])(using Transaction): Future[Unit] =
    archiveWrite().flatMap: _ =>
      buckets.versionsTree(name, record, settled = false).prepareUpdates(written, Nil, deletesAtRevision = removed)
    .recoverWith:
      case err: KeyAlreadyExists => Future.failed(KeyNotAtRevision(err.key, ObjectRevision.Null))

  /** Called before the update of the versions tree is staged. A seam: tests change the key here */
  private[objects] def archiveWrite(): Future[Unit] = Future.unit

  /** Stages `entry`, which has no version yet, as the new current version of `key` in the bucket `record` describes, as
    * `VersionPlan` decides: what becomes of the version replaced depends on the bucket's versioning.
    *
    * `precondition` is judged on the current version, a tombstone and a delete marker being no object; false, it aborts
    * the transaction with ConditionFailed. An entry too large for the index (`EntryRoom`) aborts it with
    * InvalidRequest, unless the bucket has no Object Lock and it is no larger than the one it replaces. Both are judged
    * on settled values only, the precondition first. Either refusal may follow an attempt of unknown outcome that
    * recognition did not find committed, but that committed since: it says that this attempt writes nothing, not that
    * no earlier one did
    * (`ObjectStore.retriedPut` looks for one).
    *
    * With `takesOver`, `entry` has the data of the version it replaces, whose data is then not freed. The caller must
    * make sure that it does replace that version, and not archive it (`VersionPlan.replaces`).
    *
    * A key found changed since it was read fails KeyNotAtRevision, and a bucket whose versioning was set since `record`
    * was read StaleRecord, if by it a version with an id or a locked one would be lost: the caller starts again, with
    * the record read anew
    */
  def stageWrite(name: String, record: BucketRecord, key: String, entry: IndexValue.ObjectEntry,
                 precondition: Option[WritePrecondition], takesOver: Boolean)
                (using Transaction): Future[StagedWrite] =
    if BucketVersioning.of(record).isVersioningNever then
      stageUnversioned(name, record, key, entry, precondition, takesOver)
    else
      stageVersion(name, record, key, entry, precondition, takesOver)

  /** What writing `entry` at `key` does, where settled reads found `seen` (`VersionReads.view`, for this write). It
    * judges `precondition` and the index's room, and plans, as `stageWrite` does, but stages nothing: `stage` takes
    * the plan. `takesOver` is `stageWrite`'s.
    *
    * Fails with the S3Error of a false precondition, InvalidRequest for an entry too large for the index, and as
    * `planned`. As over HTTP, an outdated record is noticed before the other two in a bucket that keeps versions, and
    * after them in one whose versioning was never set
    */
  def planWrite(name: String, record: BucketRecord, key: String, seen: KeyView, entry: IndexValue.ObjectEntry,
                precondition: Option[WritePrecondition], takesOver: Boolean): Future[PlannedWrite] =
    judgedWrite(name, record, key, seen, entry, precondition, takesOver).map:
      case Right(write) => write
      case Left(ConditionFailed(err)) => throw err
      case Left(tooLarge: S3Error) => throw tooLarge

  /** `planWrite`, with what refuses the write, if anything, as `refusal` tells it */
  private def judgedWrite(name: String, record: BucketRecord, key: String, seen: KeyView,
                          entry: IndexValue.ObjectEntry, precondition: Option[WritePrecondition], takesOver: Boolean)
      : Future[Either[ConditionFailed | S3Error, PlannedWrite]] =
    def plan(): Future[VersionPlan] =
      planned(name, record, key, seen, VersionChange.Write(entry), entry.lastModifiedMillis)

    def writtenBy(plan: VersionPlan): IndexValue = plan.index match
      case Some(VersionPlan.NewIndex.Put(value)) => value
      case other => throw new IllegalStateException(s"A write of an object is planned as $other")

    def write(plan: VersionPlan): PlannedWrite =
      val written = writtenBy(plan).getEntry
      PlannedWrite(plan.copy(freed = freedBy(plan, seen, takesOver)), written, IndexEntries.info(key, written, record))

    def stored: Option[Array[Byte]] = seen.current.map(_.stored.toByteArray)

    if BucketVersioning.of(record).isVersioningNever then
      refusal(record, key, seen, IndexValue().withEntry(entry), stored, precondition) match
        case Some(refused) => Future.successful(Left(refused))
        case None => plan().map(decided => Right(write(decided)))
    else
      plan().map: decided =>
        // What it may get later, by becoming current again and by a lock, which must not fail then
        val largest = withRoomForLock(record, Versions.atFullLength(writtenBy(decided)))
        // With Object Lock the value before is archived, and an entry too large for a lock could never be given one
        val replaced = if BucketLocks.isOn(record) then None else stored
        refusal(record, key, seen, largest, replaced, precondition).toLeft(write(decided))

  /** What refuses a write at `key` over `seen`: a false `precondition`, or else that the index has no room for `value`
    * in place of a value of the bytes `replaced`
    */
  private def refusal(record: BucketRecord, key: String, seen: KeyView, value: IndexValue,
                      replaced: Option[Array[Byte]],
                      precondition: Option[WritePrecondition]): Option[ConditionFailed | S3Error] =
    judge(key, seen.current.map(_.value), precondition).orElse(room(record, key, value, replaced).left.toOption)

  /** What `plan` frees, but for the current version of `seen` if the write takes its data over */
  private def freedBy(plan: VersionPlan, seen: KeyView, takesOver: Boolean): Vector[IndexValue] =
    if takesOver then plan.freed.filterNot(value => seen.current.exists(_.value == value)) else plan.freed

  /** The id of the current version of `seen`, if it says which it is */
  private def currentId(seen: KeyView): Option[VersionId] =
    seen.current.filterNot(_.isUnknown).map(held => Versions.idOf(held.value))

  /** `stageWrite` in a bucket that keeps versions. The key is read settled first, though it be new, as the version's
    * ordinal depends on what is there
    */
  private def stageVersion(name: String, record: BucketRecord, key: String, entry: IndexValue.ObjectEntry,
                           precondition: Option[WritePrecondition], takesOver: Boolean)
                          (using tx: Transaction): Future[StagedWrite] =
    for
      seen <- view(name, record, key, VersionChange.Write(entry))
      judged <- judgedWrite(name, record, key, seen, entry, precondition, takesOver)
      write = judged.fold(refused => tx.abortAndThrow(refused), identity)
      cleanups <- stage(name, record, Vector((key, seen, write.plan)), IndexEntries.writeId(entry),
        System.currentTimeMillis())
    yield
      StagedWrite(write.entry, write.info, seen.indexRevision, currentId(seen), write.plan.remove, cleanups)

  /** `stageWrite` in a bucket whose versioning was never set. One read of the index leaf (`ObjectStore.indexWrite`, a
    * `Checked` insert) reports what the key holds and stages the matching requirement: its revision, or DoesNotExist. A
    * held entry is then read settled (`ObjectStore.confirmHeld`) and must be at the revision the leaf read reported; if
    * not, that read was stale and the transaction is aborted with KeyNotAtRevision, an ordinary retry. So the revision
    * a held entry is replaced at is one a settled read confirmed, which is what recognition after an unknown outcome
    * compares against. An absent key is the exception: its DoesNotExist comes from the unsettled leaf read, so a first
    * PUT of the same key that committed before that read, but that no store had applied yet, is found by recognition
    * after an Unknown outcome as another write's entry, and the PUT answers InternalError (a retryable 500). Settling
    * absence would remove that at the price of a second read for every new key.
    *
    * The precondition is never judged false on the unsettled leaf read: over a held key it is judged on the confirmed
    * value, and one that an absent key fails (`IfMatch`) has the absence confirmed first (settled), a key found then
    * being an ordinary retry, KeyNotAtRevision. `IfNoneMatch` at an absent key passes with no further read:
    * DoesNotExist rejects the commit if the leaf read was stale. Only a value too large for the index has the key read
    * before the leaf as well: Aspen refuses one larger than a node as it is staged, and that failure (NodeSizeExceeded)
    * says nothing of what the key holds.
    *
    * What becomes of the value replaced is the plan's to decide, and whether `record` is stale. It reads nothing more,
    * unless that value is damaged
    */
  private def stageUnversioned(name: String, record: BucketRecord, key: String, entry: IndexValue.ObjectEntry,
                               precondition: Option[WritePrecondition], takesOver: Boolean)
                              (using tx: Transaction): Future[StagedWrite] =
    val change = VersionChange.Write(entry)
    val indexKey = IndexEntries.indexKey(key)
    val value = IndexValue().withEntry(entry)

    // Called with what a settled read found
    def refusedOver(held: Option[ValueState]): Future[KeyView] =
      viewOver(name, record, key, change, held).map: seen =>
        refusal(record, key, seen, value, held.map(_.value.bytes), precondition)
          .foreach(refused => tx.abortAndThrow(refused))
        seen

    val fits = room(record, key, value, None).isRight
    for
      _ <- if fits then Future.unit else store.confirmHeld(name, record, indexKey).flatMap(refusedOver)
      reported <- store.indexWrite(name, record, TKVLInsert(indexKey, Value(value.toByteArray)))
      seen <-
        if fits && reported.isEmpty && precondition.forall(_.check(key, None).isRight) then
          viewOver(name, record, key, change, None)
        else
          store.confirmHeld(name, record, indexKey).flatMap: confirmed =>
            (reported, confirmed) match
              case (Some(read), held) if !held.exists(_.revision == read.revision) =>
                tx.abortAndThrow(KeyNotAtRevision(indexKey, read.revision))
              case (None, Some(held)) =>
                // The leaf read reported no revision to name: the one it missed
                tx.abortAndThrow(KeyNotAtRevision(indexKey, held.revision))
              case (Some(_), _) | (None, None) => refusedOver(confirmed)
      plan <- planned(name, record, key, seen, change, entry.lastModifiedMillis)
    yield
      val frees = BulkDelete.frees(freedBy(plan, seen, takesOver).flatMap(_.value.entry), System.currentTimeMillis(),
        gateway.config.dataGracePeriod)
      StagedWrite(entry, IndexEntries.info(key, entry, record), seen.indexRevision, currentId(seen), plan.remove,
        frees)

  /** `VersionPlan` of `change`, made at `now` in the bucket `record` describes by a request that bypasses governance or
    * not. Locks are judged by the gateway's `lockClock`
    */
  private[objects] def planOf(record: BucketRecord, seen: KeyView, change: VersionChange, now: Long,
                              bypass: Boolean = false): VersionPlan =
    VersionPlan(BucketVersioning.of(record), seen, change, now, () => random.nextLong(),
      LockTerms(BucketLocks.isOn(record), bypass), gateway.lockClock())

  /** Those of the versions `ids` of `seen` that `planOf` keeps from a removal now, as they are locked */
  private[amoebas3] def keptOf(record: BucketRecord, seen: KeyView, ids: Set[VersionId],
                               bypass: Boolean): Set[VersionId] =
    VersionPlan.kept(seen, ids, LockTerms(BucketLocks.isOn(record), bypass), gateway.lockClock())

  /** Whether `planOf` would fail StaleRecord */
  private[objects] def isStale(record: BucketRecord, seen: KeyView, change: VersionChange): Boolean =
    VersionPlan.isStale(BucketVersioning.of(record), seen, change, LockTerms(BucketLocks.isOn(record), bypass = false),
      gateway.lockClock())

  /** The plan of `change` of `key` by `record`. If the key says that versioning was set since the record was read
    * (`VersionPlan.StaleRecord`), that was before `seen` was read: a record read now must say so too, and the caller
    * starts again (StaleRecord). One that does not is damaged, and starting again would never end:
    * IllegalStateException. What the plan keeps as it cannot be read is logged
    */
  private[amoebas3] def planned(name: String, record: BucketRecord, key: String, seen: KeyView, change: VersionChange,
                                now: Long, bypass: Boolean = false): Future[VersionPlan] =
    Future.delegate:
      val plan = planOf(record, seen, change, now, bypass)
      logUnreadable(name, key, seen, plan.kept)
      Future.successful(plan)
    .recoverWith:
      case stale: VersionPlan.StaleRecord =>
        store.recordNow(name).flatMap: latest =>
          if isLasting(record, latest) then
            Future.failed(new IllegalStateException(damagedRecord(name, record, key)))
          else
            Future.failed(stale)

  /** Logs, as an error, which of the versions `kept` of `seen` count as locked as they, or their locks, cannot be read
    */
  private[amoebas3] def logUnreadable(name: String, key: String, seen: KeyView, kept: Set[VersionId]): Unit =
    val versions = seen.current.map(held => Versions.idOf(held.value) -> held) ++ seen.archived
    for (id, held) <- versions if kept(id) do
      val what = s"version ${id.render} of $key in bucket $name"
      if held.damaged.isDefined then
        scribe.error(s"The $what is damaged, and kept as if it were locked")
      else
        held.value.value.entry.foreach(EntryLocks.logDamage(_, what))
        if EntryLocks.mayHideOne(held.value) then
          scribe.error(s"The $what has fields that are not known, and is kept as if it were locked")

  /** The failure of `precondition` on `current`, what a settled read found at `key`: no object if absent, a tombstone
    * or a delete marker, an empty one if damaged (`IndexEntries.parseOrDamaged`)
    */
  def judge(key: String, current: Option[IndexValue],
            precondition: Option[WritePrecondition]): Option[ConditionFailed] =
    precondition.flatMap: condition =>
      val existing = current.flatMap(_.value.entry).map(IndexEntries.info(key, _))
      condition.check(key, existing).left.toOption.map(ConditionFailed(_))

  /** Whether the index has room for `value` at `key` (`EntryRoom`), in place of a value of the bytes `replaced` */
  private def room(record: BucketRecord, key: String, value: IndexValue,
                   replaced: Option[Array[Byte]]): Either[S3Error, Unit] =
    EntryRoom.checkIn(client, record.indexRoot, EntryRoom.IndexKeyBytes, IndexEntries.indexKey(key),
      value.toByteArray, replaced)

  /** `value` for the index at `key` of the bucket `name`. That of an unreadable version leaves its bytes out if the
    * index has no room for them: it can never be read, and must not keep the version before it from being deleted. But
    * where the bucket has Object Lock it counts as locked, so its bytes must stay: IllegalStateException
    */
  private def fitting(name: String, record: BucketRecord, key: String, value: IndexValue): IndexValue =
    IndexEntries.unreadableOf(value) match
      case Some((_, bytes)) if BucketLocks.isOn(record) && room(record, key, value, None).isLeft =>
        val err = new IllegalStateException(s"A damaged version of $key in bucket $name, which has Object Lock, " +
          s"cannot become current again: its ${bytes.size} bytes are too large for the index")
        scribe.error(err.getMessage)
        throw err
      case Some((version, bytes)) if room(record, key, value, None).isLeft =>
        scribe.error(s"A damaged version of $key becomes current again, without its ${bytes.size} bytes: they are " +
          "too large for the index")
        IndexEntries.unreadable(version, ByteString.EMPTY)
      case _ => value
