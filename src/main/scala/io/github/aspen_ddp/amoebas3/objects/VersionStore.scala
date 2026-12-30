package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, BucketVersioning}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue, Versioning}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.tree.EntryRoom
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{ObjectInfo, WritePrecondition}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, KeyValueListNode, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists, ObjectRevision, Value}

import java.security.SecureRandom
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

private[amoebas3] object VersionStore:
  /** What a write staged at its key: its `entry`, as the index will hold it, and that entry's `info`, the revision of
    * the key that its transaction requires (`replaced`, None: absent), and the cleanups of what nothing names any more,
    * with their due times. They are not queued yet: a transaction queues once
    */
  final case class StagedWrite(entry: IndexValue.ObjectEntry, info: ObjectInfo, replaced: Option[ObjectRevision],
                               cleanups: List[(CleanupEntry, Long)])

/** The versions of a bucket's keys, as its index and its versions tree hold them: reads what `VersionPlan` needs to
  * know of a key, and stages what it decides. Goes through the seams of `store` where they are
  */
private[amoebas3] final class VersionStore(gateway: Gateway, buckets: BucketRegistry, store: ObjectStore):
  import ObjectStore.ConditionFailed
  import VersionStore.StagedWrite

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  private val random = new SecureRandom()

  /** What `VersionPlan` needs to know of `key`, in the bucket `record` describes, for `change`. Settled reads: the
    * index first, then the archived versions `VersionPlan.needs` asks for. The index key may change between them: a
    * plan that goes by its value requires it unchanged
    */
  def view(name: String, record: BucketRecord, key: String, change: VersionChange): Future[KeyView] =
    store.confirmHeld(name, record, IndexEntries.indexKey(key)).flatMap(viewOver(name, record, key, change, _))

  /** `view`, where a settled read of the index found `held` */
  private def viewOver(name: String, record: BucketRecord, key: String, change: VersionChange,
                       held: Option[ValueState]): Future[KeyView] =
    val current = held.map(vs => Held.read(key, vs.value.bytes, vs.revision)).filterNot(_.value.value.isTombstone)
    val needs = VersionPlan.needs(BucketVersioning.of(record), current, change)
    val leaving = change match
      case VersionChange.Remove(ids) => ids
      case _ => Set.empty[VersionId]
    for
      (archived, next) <-
        if needs.all then
          walk(name, record, key, needs, leaving)
        else
          for
            asked <- lookUp(name, record, key, needs.ids)
            next <-
              if needs.next then walk(name, record, key, VersionPlan.Needs(Set.empty, next = true), leaving).map(_._2)
              else Future.successful(None)
          yield
            (asked, next)
    yield
      KeyView(current, held.map(_.revision), archived, next)

  /** Those of the archived versions `ids` of `key` that are there */
  private def lookUp(name: String, record: BucketRecord, key: String, ids: Set[VersionId])
      : Future[Map[VersionId, Held]] =
    if ids.isEmpty then
      Future.successful(Map.empty)
    else
      val keys = ids.toSeq.sorted.map(id => VersionId.treeKey(key, id) -> id)
      BulkDelete.held(buckets.versionsTree(name, record, deadlinePerRead = true), keys.map(_._1)).map: found =>
        keys.flatMap((k, id) => found.get(k).map(vs => id -> Held.read(key, vs.value.bytes, vs.revision))).toMap

  /** Walks the archived versions of `key`, the newest first, and answers the newest that is not `leaving`, if
    * `needs.next`, and, if `needs.all`, those that a plan goes by: that one, the null version and `needs.ids`. A key
    * may have any number of versions, so no others are kept. Without `needs.all` it ends at the newest that stays
    */
  private def walk(name: String, record: BucketRecord, key: String, needs: VersionPlan.Needs,
                   leaving: Set[VersionId]): Future[(Map[VersionId, Held], Option[(VersionId, Held)])] =
    val start = VersionId.keyStart(key)
    var kept = Map.empty[VersionId, Held]
    var newest: Option[(VersionId, Held)] = None
    var stop = false
    // The walk only logs a callback that fails
    var failure: Option[Throwable] = None

    def visit(node: KeyValueListNode, treeKey: Key, vs: ValueState): Future[Unit] =
      if !treeKey.bytes.startsWith(start) then
        stop = true
      else
        Try(VersionId.keyParts(treeKey)._2 -> Held.read(key, vs.value.bytes, vs.revision)) match
          case Failure(err) =>
            failure = Some(err)
            stop = true
          case Success((id, held)) =>
            val isNewest = newest.isEmpty && !leaving(id)
            if isNewest then
              newest = Some(id -> held)
              stop = !needs.all
            if needs.all && (isNewest || needs.ids(id) || (held.damaged.isEmpty && Versions.isNull(held.value))) then
              kept += id -> held
      Future.unit

    buckets.versionsTree(name, record, deadlinePerRead = true).foreachFrom(Key(start), visit, () => stop).map: _ =>
      failure.foreach(err => throw err)
      (kept, newest.filter(_ => needs.next))

  /** Stages `plans`, each of another key of the bucket `record` describes and made from its view, in one update of each
    * tree. Answers the cleanups to queue, with due times: the purges of the tombstones, marked `deleteId`, and the
    * frees of what nothing names any more, due the gateway's `dataGracePeriod` after `now`.
    *
    * A plan that writes the index requires its key as the view has it, and every version removed is required at its
    * revision: pins, both, but for a key that is absent. What is archived must not be there. A key found otherwise
    * already as it is staged fails KeyNotAtRevision, and the caller reads anew
    */
  def stage(name: String, record: BucketRecord, plans: Vector[(String, KeyView, VersionPlan)], deleteId: UUID,
            now: Long)(using tx: Transaction): Future[List[(CleanupEntry, Long)]] =
    val inserts =
      for
        (key, view, plan) <- plans
        index <- plan.index
      yield
        val bytes = index match
          case VersionPlan.NewIndex.Put(value) => value.toByteArray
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
      BulkDelete.purges(name, record, emptied, deleteId, now) ++
        BulkDelete.frees(plans.flatMap(_._3.freed).flatMap(_.value.entry), now, gateway.config.dataGracePeriod)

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

  /** One found archived already means that the view's index value was replaced since: a collision as any other, where
    * KeyAlreadyExists would have the write look for an attempt of its own (`WriteRetries`)
    */
  private def stageArchive(name: String, record: BucketRecord, archived: List[TKVLInsert],
                           removed: List[(Key, ObjectRevision)])(using Transaction): Future[Unit] =
    buckets.versionsTree(name, record, settled = false).prepareUpdates(archived, Nil, deletesAtRevision = removed)
      .recoverWith:
        case err: KeyAlreadyExists => Future.failed(KeyNotAtRevision(err.key, ObjectRevision.Null))

  /** Stages `entry`, which has no version yet, as the new current version of `key` in the bucket `record` describes, as
    * `VersionPlan` decides: what becomes of the version replaced depends on the bucket's versioning.
    *
    * `precondition` is judged on the current version, a tombstone and a delete marker being no object; false, it aborts
    * the transaction with ConditionFailed. An entry too large for the index (`EntryRoom`) aborts it with
    * InvalidRequest, unless it is no larger than the one it replaces. Both are judged on settled values only, the
    * precondition first. Either refusal may follow an attempt of unknown outcome that recognition did not find
    * committed, but that committed since: it says that this attempt writes nothing, not that no earlier one did
    * (`ObjectStore.retriedPut` looks for one).
    *
    * With `takesOver`, `entry` has the data of the version it replaces, whose data is then not freed. The caller must
    * make sure that it does replace that version, and not archive it (`VersionPlan.replaces`).
    *
    * A key found changed since it was read fails KeyNotAtRevision, and a bucket whose versioning was set since `record`
    * was read StaleRecord: the caller starts again, with the record read anew
    */
  def stageWrite(name: String, record: BucketRecord, key: String, entry: IndexValue.ObjectEntry,
                 precondition: Option[WritePrecondition], takesOver: Boolean)
                (using Transaction): Future[StagedWrite] =
    val state = BucketVersioning.of(record)
    if state.isVersioningNever then
      stageUnversioned(name, record, key, entry, precondition, takesOver)
    else
      stageVersion(name, record, state, key, entry, precondition, takesOver)

  /** What `plan` frees, but for the current version of `seen` if the write takes its data over */
  private def freedBy(plan: VersionPlan, seen: KeyView, takesOver: Boolean): Vector[IndexValue] =
    if takesOver then plan.freed.filterNot(value => seen.current.exists(_.value == value)) else plan.freed

  /** `stageWrite` in a bucket that keeps versions. The key is read settled first, though it be new, as the version's
    * ordinal depends on what is there
    */
  private def stageVersion(name: String, record: BucketRecord, state: Versioning, key: String,
                           entry: IndexValue.ObjectEntry, precondition: Option[WritePrecondition], takesOver: Boolean)
                          (using tx: Transaction): Future[StagedWrite] =
    val change = VersionChange.Write(entry)
    for
      seen <- view(name, record, key, change)
      decided = VersionPlan(state, seen, change, entry.lastModifiedMillis, () => random.nextLong())
      plan = decided.copy(freed = freedBy(decided, seen, takesOver))
      written = plan.index match
        case Some(VersionPlan.NewIndex.Put(value)) => value
        case other => throw new IllegalStateException(s"A write of an object is planned as $other")
      _ =
        judge(key, seen.current.map(_.value), precondition).foreach(failed => tx.abortAndThrow(failed))
        // It may get both fields later, by becoming current again, which must not fail then
        val replaced = seen.current.map(held => held.damaged.getOrElse(held.value.toByteString).toByteArray)
        room(record, key, Versions.atFullLength(written), replaced).left.foreach(tooLarge => tx.abortAndThrow(tooLarge))
      cleanups <- stage(name, record, Vector((key, seen, plan)), IndexEntries.writeId(entry),
        System.currentTimeMillis())
    yield
      StagedWrite(written.getEntry, IndexEntries.info(key, written.getEntry, record), seen.indexRevision, cleanups)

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
        judge(key, seen.current.map(_.value), precondition).foreach(failed => tx.abortAndThrow(failed))
        room(record, key, value, held.map(_.value.bytes)).left.foreach(tooLarge => tx.abortAndThrow(tooLarge))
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
      plan <- planned(name, record, seen, change, entry.lastModifiedMillis)
    yield
      val frees = BulkDelete.frees(freedBy(plan, seen, takesOver).flatMap(_.value.entry), System.currentTimeMillis(),
        gateway.config.dataGracePeriod)
      StagedWrite(entry, IndexEntries.info(key, entry, record), seen.indexRevision, frees)

  /** The plan of `change` by `record`, which says that versioning was never set. A key with a version says that it was,
    * before that version was written, so before `seen` was read: a record read now must say so too, and the caller
    * starts again (StaleRecord). One that does not is damaged, and starting again would never end
    */
  private def planned(name: String, record: BucketRecord, seen: KeyView, change: VersionChange,
                      now: Long): Future[VersionPlan] =
    Future.delegate:
      Future.successful(VersionPlan(BucketVersioning.of(record), seen, change, now, () => random.nextLong()))
    .recoverWith:
      case stale: VersionPlan.StaleRecord =>
        store.recordNow(name).flatMap: latest =>
          if latest.creationId == record.creationId && BucketVersioning.of(latest).isVersioningNever then
            Future.failed(new IllegalStateException(
              s"The record of bucket $name says that it never had versioning, and a key of it has versions"))
          else
            Future.failed(stale)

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

  /** The object that the write `writeId` made at `key`, if it is archived by now under one of `ids`: settled reads.
    * Read after the index, it finds what was archived before that read
    */
  def archivedWrite(name: String, record: BucketRecord, key: String, writeId: UUID,
                    ids: Set[VersionId]): Future[Option[IndexValue.ObjectEntry]] =
    lookUp(name, record, key, ids).map: found =>
      found.values.flatMap(_.value.value.entry).find(IndexEntries.writeId(_) == writeId)
