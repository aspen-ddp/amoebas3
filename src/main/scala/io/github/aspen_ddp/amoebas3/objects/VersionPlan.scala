package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec.{IndexValue, Versioning}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.storage.ObjectLockRules
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import com.google.protobuf.ByteString

import java.time.Instant
import java.util.UUID

/** A value as a settled read found it, at `revision`. `damaged` is set if it cannot be read: `value` is then what
  * `IndexEntries.parseOrDamaged` puts in its place. There are two kinds:
  *  - with a version in `value`: an archived version that was found damaged as it became current, and any time later
  *    (`IndexEntries.unreadable`). It is that version as any other is, and `damaged` has the bytes it once had
  *  - without one (`isUnknown`): the value stored does not parse, and `damaged` has its bytes. In the index nothing
  *    tells which version it was. In the versions tree its key does
  *
  * Made by `Held.read`
  */
final case class Held(value: IndexValue, revision: ObjectRevision, damaged: Option[ByteString] = None):
  require(damaged.isDefined == IndexEntries.isDamaged(value), "a damaged value comes with its bytes, no other does")

  /** Whether it is damaged and does not say which version it is */
  def isUnknown: Boolean = damaged.isDefined && !Versions.hasVersion(value)

  /** `changed`, this value with another version message, as the trees hold it */
  def encode(changed: IndexValue): IndexValue =
    damaged.fold(changed)(IndexEntries.unreadable(Versions.messageOf(changed).get, _))

  /** The bytes that the tree has */
  def stored: ByteString = damaged match
    case Some(bytes) if isUnknown => bytes
    case _ => encode(value).toByteString

  /** What can be read of it. Fails IllegalStateException if it does not parse at all, and for a damaged version that
    * was current again
    */
  def readable: IndexValue = damaged.fold(value)(_ => IndexEntries.parse(stored.toByteArray))

object Held:
  /** The value of a version of `key` whose stored bytes are `bytes` */
  def read(key: String, bytes: Array[Byte], revision: ObjectRevision): Held =
    val value = IndexEntries.parseOrDamaged(key, bytes)
    Held(value, revision, Option.when(IndexEntries.isDamaged(value)):
      IndexEntries.unreadableIn(bytes).fold(ByteString.copyFrom(bytes))((_, unreadable) => unreadable))

/** What is known of a key: `current` None if absent or a tombstone (`indexRevision` is then the tombstone's), the
  * archived versions read, by the id in their tree key, and `next`, the newest archived one that the change leaves.
  * `VersionPlan.needs` says what must be there. A version it asks for that is not here counts as not there, and a
  * `next` of None that none is left: it never means that nobody looked
  */
final case class KeyView(current: Option[Held], indexRevision: Option[ObjectRevision],
                         archived: Map[VersionId, Held], next: Option[(VersionId, Held)]):

  /** This view, read for the removal of some versions, as one for the removal of `ids` alone, which are among them: a
    * version that stays after all may be the newest left
    */
  def leaving(ids: Set[VersionId]): KeyView =
    copy(next = (next ++ archived.filterNot((id, _) => ids(id))).minByOption(_._1))

/** A change of one key's versions */
enum VersionChange:
  /** A PUT, a copy or a Complete. The entry's version, if it has one, does not count */
  case Write(entry: IndexValue.ObjectEntry)
  /** A DELETE that names no version, or an expiry. `owner` is the bucket's, the delete marker's if one is made */
  case Delete(owner: AccountId, writeId: UUID)
  /** The permanent deletion of versions. A current value of an unknown version has the id that `Versions.idOf` gives
    * for it
    */
  case Remove(ids: Set[VersionId])

/** What a change goes by besides the locks in the entries, which count whatever is here.
  *
  * @param bucketLocks
  *   whether the bucket's record says that Object Lock is on: a version that cannot be read, or whose value has fields
  *   that are not known, then counts as locked
  * @param bypass
  *   whether the request bypasses governance. Only a `Remove` can
  */
final case class LockTerms(bucketLocks: Boolean, bypass: Boolean)

/** What one transaction does to a key's versions.
  *
  * @param index
  *   the new index value, None to leave it. The transaction then requires the index key as the view has it: at
  *   `indexRevision`, or absent
  * @param archive
  *   the bytes of a value into the versions tree, where nothing may be under that id
  * @param remove
  *   from the versions tree, each at its revision: what is deleted, and what moves to the index
  * @param freed
  *   whose data nothing names any more, delete markers, which have none, included. Not a damaged value: what it named
  *   is not known, and its data is leaked
  * @param written
  *   the new version of a `Write` or a `Delete`. None in a bucket that never had versioning, whose values have no
  *   version
  * @param kept
  *   those of the versions that a `Remove` names that are locked: they stay, and the rest of the plan is that of the
  *   removal of the others. If those are none, the plan does nothing
  */
final case class VersionPlan(index: Option[VersionPlan.NewIndex], archive: Option[(VersionId, ByteString)],
                             remove: Vector[(VersionId, ObjectRevision)], freed: Vector[IndexValue],
                             written: Option[VersionId], kept: Set[VersionId] = Set.empty)

/** Decides what a change does to one key's versions, for every write, delete and expiry. Pure: it reads neither a store
  * nor a clock.
  *
  * No plan destroys a version that is locked. A removal leaves it out, and a write or delete that would replace it goes
  * by an outdated record (`StaleRecord`), as only a bucket whose versioning is `Enabled` has Object Lock
  */
object VersionPlan:

  enum NewIndex:
    case Put(value: IndexValue)
    /** The bytes of a current value of an unknown version, unchanged: written again so that its revision changes */
    case AsStored(bytes: ByteString)
    case Tombstone

  /** What `apply` must be given: ids to look up in the versions tree, whether `next`, and whether the key's archived
    * versions must be walked, as the current value is of an unknown version and does not name the null version. Such
    * a walk, `all`, need keep in `archived` only the newest version that stays, the null version and those of the ids
    * asked for that it meets: a key may have any number of versions, and a gateway's memory is bounded
    */
  final case class Needs(ids: Set[VersionId], next: Boolean, all: Boolean = false)

  /** The bucket's record was read before its versioning was set to what it is, as the key tells. Either the record says
    * that it never had versioning, and the key that it had, by its current value or, if that is damaged, by an archived
    * version. Or by the record a write or delete would destroy a version that is locked, as none can be before
    * versioning is Enabled. The change is to be made again with a fresh one
    */
  final class StaleRecord extends Exception("The bucket's record was read before its versioning was last set")

  /** Whether `state` is out of date for `change` of the key that `view` shows: `apply` would fail StaleRecord. No
    * bypass counts, as neither a write nor a delete asks for the end of a version
    */
  def isStale(state: Versioning, view: KeyView, change: VersionChange, terms: LockTerms, judgedAt: Long): Boolean =
    val isOfVersions = state.isVersioningNever &&
      (view.current.exists(held => Versions.hasVersion(held.value)) || view.archived.nonEmpty)
    isOfVersions || (change match
      case VersionChange.Remove(_) => false
      case _: (VersionChange.Write | VersionChange.Delete) =>
        replacedBy(state, view).exists(isLocked(_, terms.copy(bypass = false), judgedAt)))

  /** The versions whose place a new one takes: the null version, or any where there is but one. Not a current value of
    * an unknown version in a bucket that keeps versions: `add` archives that if it counts as locked
    */
  private def replacedBy(state: Versioning, view: KeyView): Iterable[Held] =
    if state.isVersioningNever then
      view.current
    else
      val archived = if state.isVersioningSuspended then archivedNull(view).flatMap(view.archived.get) else None
      view.current.filter(held => !held.isUnknown && replaces(state, held.value)) ++ archived

  /** Those of the versions `ids` of `view` that must not be destroyed at `now` */
  def kept(view: KeyView, ids: Set[VersionId], terms: LockTerms, now: Long): Set[VersionId] =
    (view.current.map(held => Versions.idOf(held.value) -> held) ++ view.archived)
      .collect { case (id, held) if ids(id) && isLocked(held, terms, now) => id }.toSet

  /** Whether `held` must not be destroyed at `now`: by the lock in its entry, or as that, or all of it, cannot be read.
    * A sound delete marker has no lock
    */
  private def isLocked(held: Held, terms: LockTerms, now: Long): Boolean =
    if held.damaged.isDefined then
      terms.bucketLocks
    else
      (terms.bucketLocks && EntryLocks.mayHideOne(held.value)) || held.value.value.entry.exists: entry =>
        ObjectLockRules.protects(EntryLocks.of(entry), Instant.ofEpochMilli(now), terms.bypass)

  private val Unchanged = VersionPlan(None, None, Vector.empty, Vector.empty, None)

  def needs(state: Versioning, current: Option[Held], change: VersionChange): Needs =
    val unknown = current.exists(_.isUnknown)
    if state.isVersioningNever then
      Needs(Set.empty, next = false, all = unknown)
    else
      change match
        case VersionChange.Remove(ids) =>
          val currentId = current.map(held => Versions.idOf(held.value))
          val goes = currentId.exists(ids)
          Needs(ids -- currentId, next = goes, all = unknown && goes)
        case _: (VersionChange.Write | VersionChange.Delete) =>
          val replaced =
            if state.isVersioningSuspended then
              current.flatMap(held => Versions.nullVersion(held.value))
            else
              None
          Needs(replaced.toSet, next = false, all = unknown)

  /** Whether a new version takes the place of `current`, an object or a delete marker of a known version, and frees its
    * data. Else it is archived, unless `state` is out of date (`StaleRecord`)
    */
  def replaces(state: Versioning, current: IndexValue): Boolean =
    state.isVersioningNever || (state.isVersioningSuspended && Versions.isNull(current))

  /** Whether a new version over `current` puts that into the versions tree. One of an unknown version only if the
    * bucket has Object Lock (`bucketLocks`), as it may be locked
    */
  def archives(state: Versioning, current: Option[Held], bucketLocks: Boolean): Boolean =
    current.exists: held =>
      if held.isUnknown then bucketLocks && !state.isVersioningNever else !replaces(state, held.value)

  /** `random` makes the ids and a promotion's mark, `now` is the time of the change, and `judgedAt` the one at which
    * locks are judged. In a bucket that never had versioning a current value with a version is `StaleRecord`, and so is
    * any archived version, and in any bucket a locked version that a write or delete would replace. A state that is not
    * known counts as enabled, which destroys nothing.
    *
    * `state` may be out of date otherwise too, and nothing notices. A write that read Suspended, and commits after
    * Enabled was acknowledged, still replaces the null version, as if it had come first. No version with an id is
    * affected
    */
  def apply(state: Versioning, view: KeyView, change: VersionChange, now: Long, random: () => Long, terms: LockTerms,
            judgedAt: Long): VersionPlan =
    if isStale(state, view, change, terms, judgedAt) then
      throw new StaleRecord
    change match
      case VersionChange.Remove(ids) =>
        val locked = kept(view, ids, terms, judgedAt)
        val going = ids -- locked
        // One that stays may be the newest left
        val seen = if locked.isEmpty then view else view.leaving(going)
        val plan =
          if state.isVersioningNever then unversioned(seen, VersionChange.Remove(going))
          else remove(seen, going, random)
        plan.copy(kept = locked)
      case _ if state.isVersioningNever => unversioned(view, change)
      case VersionChange.Write(entry) => add(state, view, IndexValue().withEntry(entry), terms, now, random)
      case VersionChange.Delete(owner, writeId) =>
        add(state, view, Versions.marker(owner, writeId, now), terms, now, random)

  /** A change in a bucket that never had versioning: a key has one value or none */
  private def unversioned(view: KeyView, change: VersionChange): VersionPlan =
    val current = view.current
    val deleted =
      if current.isDefined then
        Unchanged.copy(index = Some(NewIndex.Tombstone), freed = known(current))
      else
        Unchanged
    change match
      case VersionChange.Write(entry) =>
        Unchanged.copy(index = Some(NewIndex.Put(IndexValue().withEntry(entry.clearVersion))), freed = known(current))
      case VersionChange.Delete(_, _) => deleted
      case VersionChange.Remove(ids) =>
        if current.exists(held => ids(Versions.idOf(held.value))) then
          deleted
        else
          Unchanged

  /** `value` becomes the current version. The one before is archived, but for a null version that another replaces. One
    * of an unknown version, which has no id to be archived under, is dropped, or, if the bucket has Object Lock,
    * archived as it is, under an id between those of the archived versions and the new one's: it is then a damaged
    * archived version as any other
    */
  private def add(state: Versioning, view: KeyView, value: IndexValue, terms: LockTerms, now: Long,
                  random: () => Long): VersionPlan =
    val asNull = state.isVersioningSuspended
    val unknown = view.current.filter(_.isUnknown)
    val before = view.current.filterNot(_.isUnknown)
    val unknownKept = unknown.filter(_ => archives(state, unknown, terms.bucketLocks))
    val (replaced, archived) = before.partition(held => replaces(state, held.value))
    val nullBefore = archivedNull(view)
    val newest =
      if unknown.isDefined then
        view.archived.keys.map(_.ordinal).maxOption
      else
        before.map(held => Versions.idOf(held.value).ordinal)
    val above = newest.fold(now)(ordinal => math.max(now, ordinal + 1))
    val id = VersionId(if unknownKept.isDefined then above + 1 else above, random())
    val nullVersion =
      if asNull then
        None
      else
        before.filter(held => Versions.isNull(held.value)).map(held => Versions.idOf(held.value)).orElse(nullBefore)
    // The mark of an unknown version is not known. With a new one, who read the key before looks again
    val promotion =
      if unknown.isDefined then
        random()
      else
        before.fold(0L)(held => Versions.lastPromotion(held.value))
    val removed =
      for
        nullId <- nullBefore.toVector
        held <- view.archived.get(nullId)
        if asNull
      yield
        nullId -> held
    VersionPlan(
      index = Some(NewIndex.Put(Versions.current(value, id, asNull, nullVersion, promotion))),
      archive = archived.headOption.map: held =>
        Versions.idOf(held.value) -> held.encode(Versions.archived(held.value, now)).toByteString
      .orElse(unknownKept.map(held => VersionId(above, random()) -> held.stored)),
      remove = removed.map((nullId, held) => nullId -> held.revision),
      freed = known(replaced ++ removed.map(_._2)),
      written = Some(id))

  /** The versions `ids` name go. With the current one among them, the newest archived one left takes its place */
  private def remove(view: KeyView, ids: Set[VersionId], random: () => Long): VersionPlan =
    require(!view.next.exists((id, _) => ids(id)), "the next version is one of those removed")
    val current = view.current.filter(held => ids(Versions.idOf(held.value)))
    val removed = view.archived.filter((id, _) => ids(id)).toVector.sortBy(_._1)
    val nullLeft = archivedNull(view).filterNot(removed.map(_._1).contains)
    val (index, promoted) =
      if current.isDefined then
        requireNewestLeft(view, ids)
        view.next match
          case Some((id, held)) => (Some(promote(id, held, nullLeft, random)), Some(id -> held))
          case None => (Some(NewIndex.Tombstone), None)
      else if nullLeft != archivedNull(view) then
        (view.current.map(withoutNullVersion), None)
      else
        (None, None)
    VersionPlan(
      index = index,
      archive = None,
      remove = (removed ++ promoted).sortBy(_._1).map((id, held) => id -> held.revision),
      freed = known(current ++ removed.map(_._2)),
      written = None)

  /** Fails if the view has an archived version that is left and newer than `next`, which is then not the newest */
  private def requireNewestLeft(view: KeyView, ids: Set[VersionId]): Unit =
    val newestLeft = view.archived.keys.filterNot(ids).minOption
    require(newestLeft.forall(left => view.next.exists((id, _) => Ordering[VersionId].lteq(id, left))),
      "the next version is not the newest that is left")

  /** `held`, archived as `id`, becomes current. A damaged one that does not say which version it is gets that from its
    * id, and is the null version if it was known as that
    */
  private def promote(id: VersionId, held: Held, nullVersion: Option[VersionId], random: () => Long): NewIndex =
    val archived =
      if held.isUnknown then
        Versions.current(held.value, id, isNull = nullVersion.contains(id), nullVersion = None, lastPromotion = 0)
      else
        held.value
    NewIndex.Put(held.encode(Versions.promoted(archived, nullVersion.filterNot(_ == id), random())))

  /** The current value once the archived null version is removed. One of an unknown version is written again too: a
    * write over it may just have found that null version by its walk and be about to name it, and one of the two must
    * fail
    */
  private def withoutNullVersion(current: Held): NewIndex =
    if current.isUnknown then
      NewIndex.AsStored(current.stored)
    else
      NewIndex.Put(current.encode(Versions.withoutNullVersion(current.value)))

  /** Where the key's archived null version is: named by the current value or, if that is of an unknown version, found
    * among those read. If the change removes archived versions alone, those are the ones it names: then it is known
    * only if it goes
    */
  private def archivedNull(view: KeyView): Option[VersionId] =
    view.current.flatMap: current =>
      if current.isUnknown then
        view.archived.collectFirst:
          case (id, held) if !held.isUnknown && Versions.isNull(held.value) => id
      else
        Versions.nullVersion(current.value)

  /** The values of those whose data is known */
  private def known(gone: Iterable[Held]): Vector[IndexValue] =
    gone.filter(_.damaged.isEmpty).map(_.value).toVector
