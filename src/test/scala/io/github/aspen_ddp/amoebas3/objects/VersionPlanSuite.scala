package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.{IndexValue, ObjectVersion, Versioning}
import io.github.aspen_ddp.amoebas3.codec.Versioning.{VERSIONING_ENABLED as Enabled, VERSIONING_NEVER as Never,
  VERSIONING_SUSPENDED as Suspended}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.storage.{LegalHold, ObjectAcl, ObjectLock, ObjectMetadata, ObjectRetention,
  ObjectTags, RetentionMode}
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision
import io.github.aspen_ddp.aspen.common.transaction.TransactionId

import com.google.protobuf.ByteString
import org.scalatest.Outcome
import org.scalatest.funsuite.AnyFunSuite
import scalapb.UnknownFieldSet

import java.time.Instant
import java.util.UUID
import scala.collection.immutable.TreeMap
import scala.collection.mutable
import scala.util.Random

/** The model tests print the seed they ran with. `sbt 'testOnly *VersionPlanSuite -- -Dseed=<n>'` repeats a run */
class VersionPlanSuite extends AnyFunSuite:
  import VersionPlan.{NewIndex, Needs, StaleRecord}

  private var givenSeed: Option[Long] = None

  override protected def withFixture(test: NoArgTest): Outcome =
    givenSeed = test.configMap.get("seed").map(_.toString.toLong)
    super.withFixture(test)

  private val Now = 1_400_000L

  /** What `random` gives in a test of one plan: 71, then 72, ... */
  private def counting(): () => Long =
    var last = 70L
    () =>
      last += 1
      last

  private def revision(n: Long): ObjectRevision = ObjectRevision(TransactionId(new UUID(0, n)))

  private def writeId(n: Long): UUID = new UUID(1, n)

  /** An object that write `n` made, with content of its own */
  private def entry(n: Long, millis: Long = Now): IndexValue.ObjectEntry =
    IndexEntries.objectEntry("key", n, BodyDigests(n, new Array[Byte](16), None), Owner, ObjectMetadata(), ObjectAcl(),
      ObjectTags.stored(Nil), writeId(n), millis,
      IndexValue.ObjectEntry.Data.Inline(ByteString.copyFromUtf8(s"data $n")))

  private def obj(n: Long, millis: Long = Now): IndexValue = IndexValue().withEntry(entry(n, millis))

  private def marker(n: Long, millis: Long = Now): IndexValue = Versions.marker(Owner, writeId(n), millis)

  private def bytes(id: VersionId): ByteString = ByteString.copyFrom(id.bytes)

  private val DamagedBytes = ByteString.copyFrom(Array[Byte](-1, -1, -1))

  private def damaged(rev: Long): Held =
    Held.read("key", DamagedBytes.toByteArray, revision(rev))

  private def view(current: Option[Held], archived: Map[VersionId, Held] = Map.empty,
                   next: Option[(VersionId, Held)] = None): KeyView =
    KeyView(current, current.map(_.revision), archived, next)

  private val NoLocks = LockTerms(bucketLocks = false, bypass = false)
  private val Locks = LockTerms(bucketLocks = true, bypass = false)
  private val Bypass = LockTerms(bucketLocks = true, bypass = true)

  private def plan(state: Versioning, view: KeyView, change: VersionChange, now: Long = Now,
                   terms: LockTerms = NoLocks, judgedAt: Long = Now): VersionPlan =
    VersionPlan(state, view, change, now, counting(), terms, judgedAt)

  private val Unchanged = VersionPlan(None, None, Vector.empty, Vector.empty, None)

  // The new version of each change: write 9, or delete 9
  private val changes = List(
    ("Write", VersionChange.Write(entry(9)), obj(9)),
    ("Delete", VersionChange.Delete(Owner, writeId(9)), marker(9)))

  private val NewId = VersionId(Now, 71)

  // A version with an id, current, over an archived null version
  private val NullId = VersionId(500, 5)
  private val archivedNull = Held(Versions.withVersion(obj(1), ObjectVersion(500, 5, isNull = true,
    noncurrentMillis = 1000)), revision(1))
  private val VersionedId = VersionId(1000, 6)
  private val versioned = Held(Versions.withVersion(obj(2), ObjectVersion(1000, 6, nullVersion = bytes(NullId),
    lastPromotion = 44)), revision(2))
  private val versionedArchived = Versions.withVersion(obj(2), ObjectVersion(1000, 6, noncurrentMillis = Now))

  // The null version, current
  private val CurrentNullId = VersionId(1000, 7)
  private val currentNull = Held(Versions.withVersion(obj(3), ObjectVersion(1000, 7, isNull = true,
    lastPromotion = 44)), revision(3))

  // An object written before versioning was set
  private val unversioned = Held(obj(4, 800), revision(4))

  // Archived versions without anything special, a marker the newer one
  private val OldId = VersionId(300, 8)
  private val old = Held(Versions.withVersion(obj(5), ObjectVersion(300, 8, noncurrentMillis = 400)), revision(5))
  private val OldMarkerId = VersionId(400, 9)
  private val oldMarker = Held(Versions.withVersion(marker(6), ObjectVersion(400, 9, noncurrentMillis = 500)),
    revision(6))

  for (what, change, value) <- changes do

    // -- The design's table: None, or a tombstone --

    for (state, isNull) <- List(Enabled -> false, Suspended -> true); held <- List(None, Some(revision(8))) do
      test(s"$what, $state, over ${held.fold("nothing")(_ => "a tombstone")}: the new version becomes current"):
        assert(VersionPlan.needs(state, None, change) == Needs(Set.empty, next = false))
        assert(plan(state, KeyView(None, held, Map.empty, None), change) == VersionPlan(
          Some(NewIndex.Put(Versions.withVersion(value, ObjectVersion(Now, 71, isNull = isNull)))),
          None, Vector.empty, Vector.empty, Some(NewId)))

    // -- A version with an id --

    test(s"$what, Enabled, over a version with an id: archived, the null version still named"):
      assert(VersionPlan.needs(Enabled, Some(versioned), change) == Needs(Set.empty, next = false))
      assert(plan(Enabled, view(Some(versioned)), change) == VersionPlan(
        Some(NewIndex.Put(Versions.withVersion(value, ObjectVersion(Now, 71, nullVersion = bytes(NullId),
          lastPromotion = 44)))),
        Some(VersionedId -> versionedArchived.toByteString), Vector.empty, Vector.empty, Some(NewId)))

    test(s"$what, Suspended, over a version with an id: archived, the archived null version freed"):
      assert(VersionPlan.needs(Suspended, Some(versioned), change) == Needs(Set(NullId), next = false))
      assert(plan(Suspended, view(Some(versioned), Map(NullId -> archivedNull)), change) == VersionPlan(
        Some(NewIndex.Put(Versions.withVersion(value, ObjectVersion(Now, 71, isNull = true, lastPromotion = 44)))),
        Some(VersionedId -> versionedArchived.toByteString), Vector(NullId -> revision(1)), Vector(archivedNull.value),
        Some(NewId)))

    test(s"$what, Suspended, over a version with an id and no null version: archived"):
      val alone = Held(Versions.withoutNullVersion(versioned.value), revision(2))
      assert(VersionPlan.needs(Suspended, Some(alone), change) == Needs(Set.empty, next = false))
      assert(plan(Suspended, view(Some(alone)), change) == VersionPlan(
        Some(NewIndex.Put(Versions.withVersion(value, ObjectVersion(Now, 71, isNull = true, lastPromotion = 44)))),
        Some(VersionedId -> versionedArchived.toByteString), Vector.empty, Vector.empty, Some(NewId)))

    // -- The null version --

    test(s"$what, Enabled, over the null version: archived, and named"):
      assert(VersionPlan.needs(Enabled, Some(currentNull), change) == Needs(Set.empty, next = false))
      assert(plan(Enabled, view(Some(currentNull)), change) == VersionPlan(
        Some(NewIndex.Put(Versions.withVersion(value, ObjectVersion(Now, 71, nullVersion = bytes(CurrentNullId),
          lastPromotion = 44)))),
        Some(CurrentNullId -> Versions.withVersion(obj(3), ObjectVersion(1000, 7, isNull = true,
          noncurrentMillis = Now)).toByteString),
        Vector.empty, Vector.empty, Some(NewId)))

    test(s"$what, Suspended, over the null version: replaced and freed"):
      assert(VersionPlan.needs(Suspended, Some(currentNull), change) == Needs(Set.empty, next = false))
      assert(plan(Suspended, view(Some(currentNull)), change) == VersionPlan(
        Some(NewIndex.Put(Versions.withVersion(value, ObjectVersion(Now, 71, isNull = true, lastPromotion = 44)))),
        None, Vector.empty, Vector(currentNull.value), Some(NewId)))

    test(s"$what, Enabled, over an object without a version: archived as the null version, its message written out"):
      assert(plan(Enabled, view(Some(unversioned)), change) == VersionPlan(
        Some(NewIndex.Put(Versions.withVersion(value, ObjectVersion(Now, 71,
          nullVersion = bytes(VersionId(800, 0)))))),
        Some(VersionId(800, 0) -> Versions.withVersion(obj(4, 800), ObjectVersion(800, 0, isNull = true,
          noncurrentMillis = Now)).toByteString),
        Vector.empty, Vector.empty, Some(NewId)))

    test(s"$what, Suspended, over an object without a version: replaced and freed"):
      assert(plan(Suspended, view(Some(unversioned)), change) == VersionPlan(
        Some(NewIndex.Put(Versions.withVersion(value, ObjectVersion(Now, 71, isNull = true)))),
        None, Vector.empty, Vector(unversioned.value), Some(NewId)))

    // -- Clocks and states --

    test(s"$what by a gateway whose clock is behind is still the newest"):
      val ahead = Held(Versions.withVersion(obj(2), ObjectVersion(5_000_000, 6)), revision(2))
      val made = plan(Enabled, view(Some(ahead)), change)
      assert(made.written.contains(VersionId(5_000_001, 71)))
      assert(made.index.contains(NewIndex.Put(Versions.withVersion(value, ObjectVersion(5_000_001, 71)))))
      assert(made.archive.map(_._1).contains(VersionId(5_000_000, 6)))

    test(s"$what, a state that is not known: as Enabled"):
      val state = Versioning.Unrecognized(7)
      assert(VersionPlan.needs(state, Some(currentNull), change) ==
        VersionPlan.needs(Enabled, Some(currentNull), change))
      assert(plan(state, view(Some(currentNull)), change) == plan(Enabled, view(Some(currentNull)), change))

    // -- A damaged current value --

    test(s"$what, Enabled, over a damaged value: replaced, the archived null version named, above all others"):
      assert(VersionPlan.needs(Enabled, Some(damaged(7)), change) == Needs(Set.empty, next = false, all = true))
      val AheadId = VersionId(Now + 10, 3)
      val ahead = Held(Versions.withVersion(obj(7), ObjectVersion(Now + 10, 3)), revision(9))
      val archived = Map(NullId -> archivedNull, AheadId -> ahead)
      assert(plan(Enabled, view(Some(damaged(7)), archived), change) == VersionPlan(
        Some(NewIndex.Put(Versions.withVersion(value, ObjectVersion(Now + 11, 71, nullVersion = bytes(NullId),
          lastPromotion = 72)))),
        None, Vector.empty, Vector.empty, Some(VersionId(Now + 11, 71))))

    test(s"$what, Suspended, over a damaged value: replaced, the archived null version freed"):
      assert(VersionPlan.needs(Suspended, Some(damaged(7)), change) == Needs(Set.empty, next = false, all = true))
      val archived = Map(NullId -> archivedNull, OldId -> old)
      assert(plan(Suspended, view(Some(damaged(7)), archived), change) == VersionPlan(
        Some(NewIndex.Put(Versions.withVersion(value, ObjectVersion(Now, 71, isNull = true, lastPromotion = 72)))),
        None, Vector(NullId -> revision(1)), Vector(archivedNull.value), Some(NewId)))

    test(s"$what over a damaged value: a damaged archived version is not taken for the null version"):
      val AheadId = VersionId(Now + 10, 3)
      for state <- List(Enabled, Suspended) do
        val made = plan(state, view(Some(damaged(7)), Map(AheadId -> damaged(8))), change)
        assert(made.remove.isEmpty && made.freed.isEmpty && made.archive.isEmpty)
        assert(made.index.contains(NewIndex.Put(Versions.withVersion(value, ObjectVersion(Now + 11, 71,
          isNull = state == Suspended, lastPromotion = 72)))))

    test(s"$what, Suspended: a damaged archived null version is removed, its data not known"):
      val made = plan(Suspended, view(Some(versioned), Map(NullId -> damaged(1))), change)
      assert(made.remove == Vector(NullId -> revision(1)))
      assert(made.freed.isEmpty)

  // -- Remove --

  private def remove(ids: VersionId*): VersionChange = VersionChange.Remove(ids.toSet)

  private val OtherId = VersionId(77, 77)

  for state <- List(Enabled, Suspended) do

    test(s"Remove, $state, of ids that are nowhere: nothing"):
      for current <- List(None, Some(versioned), Some(damaged(7))) do
        val needs = VersionPlan.needs(state, current, remove(OtherId))
        assert(needs == Needs(Set(OtherId), next = false, all = false))
        assert(plan(state, view(current), remove(OtherId)) == Unchanged)
        assert(plan(state, view(current), remove()) == Unchanged)

    test(s"Remove, $state, of archived versions alone: the index is left"):
      assert(VersionPlan.needs(state, Some(versioned), remove(OldId, OldMarkerId)) ==
        Needs(Set(OldId, OldMarkerId), next = false))
      assert(plan(state, view(Some(versioned), Map(OldId -> old, OldMarkerId -> oldMarker)),
        remove(OldId, OldMarkerId, OtherId)) == VersionPlan(None, None,
          Vector(OldMarkerId -> revision(6), OldId -> revision(5)), Vector(oldMarker.value, old.value), None))

    test(s"Remove, $state, of the archived null version: the index no longer names it"):
      assert(plan(state, view(Some(versioned), Map(OldId -> old, NullId -> archivedNull)), remove(OldId, NullId)) ==
        VersionPlan(
          Some(NewIndex.Put(Versions.withVersion(obj(2), ObjectVersion(1000, 6, lastPromotion = 44)))),
          None, Vector(NullId -> revision(1), OldId -> revision(5)), Vector(archivedNull.value, old.value), None))

    test(s"Remove, $state, of the current version: the next one comes back and names the null version"):
      assert(VersionPlan.needs(state, Some(versioned), remove(VersionedId)) == Needs(Set.empty, next = true))
      for (id, next, value) <- List((OldId, old, obj(5)), (OldMarkerId, oldMarker, marker(6))) do
        assert(plan(state, view(Some(versioned), next = Some(id -> next)), remove(VersionedId)) == VersionPlan(
          Some(NewIndex.Put(Versions.withVersion(value, ObjectVersion(id.ordinal, id.random,
            nullVersion = bytes(NullId), lastPromotion = 71)))),
          None, Vector(id -> next.revision), Vector(versioned.value), None))

    test(s"Remove, $state, of the current version: the null version comes back"):
      assert(plan(state, view(Some(versioned), next = Some(NullId -> archivedNull)), remove(VersionedId)) ==
        VersionPlan(
          Some(NewIndex.Put(Versions.withVersion(obj(1), ObjectVersion(500, 5, isNull = true, lastPromotion = 71)))),
          None, Vector(NullId -> revision(1)), Vector(versioned.value), None))

    test(s"Remove, $state, of the current and the archived null version: the next one names none"):
      assert(VersionPlan.needs(state, Some(versioned), remove(VersionedId, NullId)) == Needs(Set(NullId), next = true))
      assert(plan(state, view(Some(versioned), Map(NullId -> archivedNull), Some(OldId -> old)),
        remove(VersionedId, NullId)) == VersionPlan(
          Some(NewIndex.Put(Versions.withVersion(obj(5), ObjectVersion(300, 8, lastPromotion = 71)))),
          None, Vector(NullId -> revision(1), OldId -> revision(5)), Vector(versioned.value, archivedNull.value),
          None))

    test(s"Remove, $state, of the current version and all archived ones: a tombstone, all freed"):
      assert(plan(state, view(Some(versioned), Map(NullId -> archivedNull, OldId -> old)),
        remove(VersionedId, NullId, OldId)) == VersionPlan(Some(NewIndex.Tombstone), None,
          Vector(NullId -> revision(1), OldId -> revision(5)), Vector(versioned.value, archivedNull.value, old.value),
          None))

    test(s"Remove, $state, of the only version, with a message or without: a tombstone"):
      for (id, held) <- List(CurrentNullId -> currentNull, VersionId(800, 0) -> unversioned) do
        assert(plan(state, view(Some(held)), remove(id)) ==
          VersionPlan(Some(NewIndex.Tombstone), None, Vector.empty, Vector(held.value), None))

    test(s"Remove, $state, of a damaged current value: the next one comes back and names the null version"):
      val id = Versions.idOf(damaged(7).value)
      assert(VersionPlan.needs(state, Some(damaged(7)), remove(id)) == Needs(Set.empty, next = true, all = true))
      val archived = Map(NullId -> archivedNull, OldMarkerId -> oldMarker)
      val VersionThatIsNewer = VersionId(600, 1)
      val newer = Held(Versions.withVersion(obj(8), ObjectVersion(600, 1, noncurrentMillis = 700)), revision(8))
      assert(plan(state, view(Some(damaged(7)), archived + (VersionThatIsNewer -> newer),
        Some(VersionThatIsNewer -> newer)), remove(id)) == VersionPlan(
          Some(NewIndex.Put(Versions.withVersion(obj(8), ObjectVersion(600, 1, nullVersion = bytes(NullId),
            lastPromotion = 71)))),
          None, Vector(VersionThatIsNewer -> revision(8)), Vector.empty, None))
      assert(plan(state, view(Some(damaged(7))), remove(id)) ==
        VersionPlan(Some(NewIndex.Tombstone), None, Vector.empty, Vector.empty, None))

    test(s"Remove, $state, of the archived null version under a damaged value: that is written again as it is"):
      assert(plan(state, view(Some(damaged(7)), Map(NullId -> archivedNull, OldId -> old)), remove(NullId)) ==
        VersionPlan(Some(NewIndex.AsStored(DamagedBytes)), None, Vector(NullId -> revision(1)),
          Vector(archivedNull.value), None))
      assert(plan(state, view(Some(damaged(7)), Map(NullId -> archivedNull, OldId -> old)), remove(OldId)) ==
        VersionPlan(None, None, Vector(OldId -> revision(5)), Vector(old.value), None))

    test(s"Remove, $state: a damaged archived version comes back under its id, or is removed by it"):
      assert(plan(state, view(Some(versioned), next = Some(OldId -> damaged(5))), remove(VersionedId)) ==
        VersionPlan(Some(NewIndex.Put(IndexEntries.unreadable(ObjectVersion(OldId.ordinal, OldId.random,
          nullVersion = bytes(NullId), lastPromotion = 71), DamagedBytes))), None, Vector(OldId -> revision(5)),
          Vector(versioned.value), None))
      // It is the null version that the current one names
      assert(plan(state, view(Some(versioned), next = Some(NullId -> damaged(5))), remove(VersionedId)) ==
        VersionPlan(Some(NewIndex.Put(IndexEntries.unreadable(ObjectVersion(NullId.ordinal, NullId.random,
          isNull = true, lastPromotion = 71), DamagedBytes))), None, Vector(NullId -> revision(5)),
          Vector(versioned.value), None))
      assert(plan(state, view(Some(versioned), Map(OldId -> damaged(5))), remove(OldId)) ==
        VersionPlan(None, None, Vector(OldId -> revision(5)), Vector.empty, None))

    test(s"Remove, $state, of what is archived under a tombstone, by damage: removed"):
      assert(plan(state, view(None, Map(OldId -> old)), remove(OldId)) ==
        VersionPlan(None, None, Vector(OldId -> revision(5)), Vector(old.value), None))

    test(s"Remove, $state: a next version that is removed, or is not the newest left, is the caller's error"):
      assertThrows[IllegalArgumentException]:
        plan(state, view(Some(versioned), Map(OldId -> old), Some(OldId -> old)), remove(VersionedId, OldId))
      for next <- List(None, Some(OldId -> old)) do
        assertThrows[IllegalArgumentException]:
          plan(state, view(Some(versioned), Map(OldId -> old, OldMarkerId -> oldMarker), next), remove(VersionedId))

  // -- Never --

  test("Never: a write replaces the value and frees its data, and its entry has no version"):
    val withVersion = Versions.withVersion(obj(9), ObjectVersion(1, 2)).getEntry
    for given_ <- List(entry(9), withVersion) do
      val write = VersionChange.Write(given_)
      assert(VersionPlan.needs(Never, Some(unversioned), write) == Needs(Set.empty, next = false))
      assert(plan(Never, view(None), write) ==
        VersionPlan(Some(NewIndex.Put(obj(9))), None, Vector.empty, Vector.empty, None))
      assert(plan(Never, view(Some(unversioned)), write) ==
        VersionPlan(Some(NewIndex.Put(obj(9))), None, Vector.empty, Vector(unversioned.value), None))
      assert(plan(Never, view(Some(damaged(7))), write) ==
        VersionPlan(Some(NewIndex.Put(obj(9))), None, Vector.empty, Vector.empty, None))

  test("Never: a delete, or a removal of the null version, puts a tombstone over an object alone"):
    val gone = VersionPlan(Some(NewIndex.Tombstone), None, Vector.empty, Vector(unversioned.value), None)
    val delete = VersionChange.Delete(Owner, writeId(9))
    for change <- List(delete, remove(VersionId(800, 0)), remove(VersionId(800, 0), OtherId)) do
      assert(VersionPlan.needs(Never, Some(unversioned), change) == Needs(Set.empty, next = false))
      assert(plan(Never, view(Some(unversioned)), change) == gone)
      assert(plan(Never, view(None), change) == Unchanged)
    assert(plan(Never, view(Some(unversioned)), remove(OtherId)) == Unchanged)
    for change <- List(delete, remove(Versions.idOf(damaged(7).value))) do
      assert(VersionPlan.needs(Never, Some(damaged(7)), change) == Needs(Set.empty, next = false, all = true))
      assert(plan(Never, view(Some(damaged(7))), change) == gone.copy(freed = Vector.empty))

  test("Never: a current value with a version means that the record is stale, for every change"):
    val currentMarker = Held(Versions.withVersion(marker(6), ObjectVersion(400, 9)), revision(6))
    for held <- List(versioned, currentNull, currentMarker) do
      for change <- changes.map(_._2) ::: List(remove(Versions.idOf(held.value)), remove(OtherId)) do
        assertThrows[StaleRecord](plan(Never, view(Some(held)), change))

  test("Never: an archived version under a damaged value means the same, for every change"):
    for change <- changes.map(_._2) ::: List(remove(Versions.idOf(damaged(7).value)), remove(OldId)) do
      assert(VersionPlan.needs(Never, Some(damaged(7)), change) == Needs(Set.empty, next = false, all = true))
      assertThrows[StaleRecord](plan(Never, view(Some(damaged(7)), Map(OldId -> old)), change))

  test("a null version named that is not there is no longer named by a Suspended write, and its removal is nothing"):
    val write = VersionChange.Write(entry(9))
    assert(VersionPlan.needs(Suspended, Some(versioned), write) == Needs(Set(NullId), next = false))
    assert(plan(Suspended, view(Some(versioned)), write) == VersionPlan(
      Some(NewIndex.Put(Versions.withVersion(obj(9), ObjectVersion(Now, 71, isNull = true, lastPromotion = 44)))),
      Some(VersionedId -> versionedArchived.toByteString), Vector.empty, Vector.empty, Some(NewId)))
    for state <- List(Enabled, Suspended) do
      assert(plan(state, view(Some(versioned)), remove(NullId)) == Unchanged)

  test("a damaged version that came back is archived, and comes back again, with its bytes as they were"):
    def back(version: ObjectVersion): Held =
      Held.read("key", IndexEntries.unreadable(version, DamagedBytes).toByteArray, revision(6))
    val current = back(ObjectVersion(OldId.ordinal, OldId.random, nullVersion = bytes(NullId), lastPromotion = 44))
    val archived = IndexEntries.unreadable(ObjectVersion(OldId.ordinal, OldId.random, noncurrentMillis = Now),
      DamagedBytes)
    assert(plan(Enabled, view(Some(current)), VersionChange.Write(entry(9))) == VersionPlan(
      Some(NewIndex.Put(Versions.withVersion(obj(9), ObjectVersion(Now, 71, nullVersion = bytes(NullId),
        lastPromotion = 44)))),
      Some(OldId -> archived.toByteString), Vector.empty, Vector.empty, Some(NewId)))
    val again = Held.read("key", archived.toByteArray, revision(8))
    assert(plan(Enabled, view(Some(versioned), next = Some(OldId -> again)), remove(VersionedId)).index.contains(
      NewIndex.Put(IndexEntries.unreadable(ObjectVersion(OldId.ordinal, OldId.random, nullVersion = bytes(NullId),
        lastPromotion = 71), DamagedBytes))))
    // As any other version, but that its data is not known: it needs no walk, and tells that a record is stale
    assert(VersionPlan.needs(Enabled, Some(current), VersionChange.Write(entry(9))) == Needs(Set.empty, next = false))
    assert(VersionPlan.needs(Enabled, Some(current), remove(OldId)) == Needs(Set.empty, next = true))
    assert(plan(Enabled, view(Some(current)), remove(OldId)) ==
      VersionPlan(Some(NewIndex.Tombstone), None, Vector.empty, Vector.empty, None))
    assert(plan(Enabled, view(Some(current), Map(NullId -> archivedNull)), remove(NullId)).index.contains(
      NewIndex.Put(IndexEntries.unreadable(ObjectVersion(OldId.ordinal, OldId.random, lastPromotion = 44),
        DamagedBytes))))
    assertThrows[StaleRecord](plan(Never, view(Some(current)), VersionChange.Write(entry(9))))

  test("a value read is held as it is, and a damaged one keeps its bytes"):
    assert(Held.read("key", versioned.value.toByteArray, revision(2)) == versioned)
    assert(damaged(7).damaged.contains(DamagedBytes))
    assertThrows[IllegalArgumentException](Held(damaged(7).value, revision(7)))

  // -- Locks --

  private val OnHold = ObjectLock(hold = Some(LegalHold.On))
  private def retained(mode: RetentionMode, until: Long): ObjectLock =
    ObjectLock(Some(ObjectRetention(mode, Instant.ofEpochMilli(until))))

  private val Compliance = retained(RetentionMode.Compliance, Now + 1)
  private val Governance = retained(RetentionMode.Governance, Now + 1)

  /** `held`, an object, with `lock` */
  private def locked(held: Held, lock: ObjectLock = OnHold): Held =
    held.copy(value = IndexValue().withEntry(EntryLocks.set(held.value.getEntry, lock)))

  /** Each lock, and whether it keeps a version at `Now`, without bypass and with */
  private val lockCases = List(
    (ObjectLock.None, false, false),
    (OnHold, true, true),
    (ObjectLock(hold = Some(LegalHold.Off)), false, false),
    (Compliance, true, true),
    (Governance, true, false),
    (Governance.copy(hold = Some(LegalHold.Off)), true, false),
    (Governance.copy(hold = Some(LegalHold.On)), true, true),
    (retained(RetentionMode.Compliance, Now), false, false),
    (retained(RetentionMode.Governance, Now), false, false))

  test("which versions are kept: those locked, whatever the bucket's record says, and no marker"):
    for (lock, plainly, bypassed) <- lockCases; (bypass, isKept) <- List(false -> plainly, true -> bypassed) do
      for bucketLocks <- List(false, true) do
        val terms = LockTerms(bucketLocks, bypass)
        withClue(s"$lock, $terms: "):
          val seen = view(Some(locked(versioned, lock)), Map(OldId -> locked(old, lock), OldMarkerId -> oldMarker))
          val some = Set(VersionedId, OldId, OldMarkerId, OtherId)
          assert(VersionPlan.kept(seen, some, terms, Now) == (if isKept then Set(VersionedId, OldId) else Set.empty))
          assert(VersionPlan.kept(seen, Set(OldId), terms, Now) == (if isKept then Set(OldId) else Set.empty))

  test("a lock that cannot be read keeps its version, bypass or not"):
    val entry = old.value.getEntry
    for damagedLock <- List(entry.withRetainUntilMillis(1), entry.withLegalHold(codec.LegalHold.fromValue(7))) do
      val seen = view(Some(versioned), Map(OldId -> old.copy(value = IndexValue().withEntry(damagedLock))))
      for terms <- List(NoLocks, LockTerms(bucketLocks = false, bypass = true)) do
        assert(plan(Enabled, seen, remove(OldId), terms = terms) == Unchanged.copy(kept = Set(OldId)))

  test("locks are judged by their own time, not by that of the new version"):
    val seen = view(Some(versioned), Map(OldId -> locked(old, Compliance)))
    assert(plan(Enabled, seen, remove(OldId), now = Now + 5, judgedAt = Now).kept == Set(OldId))
    assert(plan(Enabled, seen, remove(OldId), now = Now, judgedAt = Now + 1).kept.isEmpty)
    val currentLocked = view(Some(locked(currentNull, Compliance)))
    assertThrows[StaleRecord](plan(Suspended, currentLocked, VersionChange.Write(entry(9)), now = Now + 5))
    assert(plan(Suspended, currentLocked, VersionChange.Write(entry(9)), judgedAt = Now + 1).freed.size == 1)

  for state <- List(Enabled, Suspended) do

    test(s"Remove, $state, of a locked current version and a free older one: only that goes, the index untouched"):
      val seen = view(Some(locked(versioned)), Map(OldId -> old), Some(NullId -> archivedNull))
      assert(plan(state, seen, remove(VersionedId, OldId), terms = Locks) ==
        VersionPlan(None, None, Vector(OldId -> revision(5)), Vector(old.value), None, Set(VersionedId)))

    test(s"Remove, $state, of a locked current version and the free null one: the index no longer names it"):
      val current = locked(versioned)
      assert(plan(state, view(Some(current), Map(NullId -> archivedNull)), remove(VersionedId, NullId)) == VersionPlan(
        Some(NewIndex.Put(Versions.withoutNullVersion(current.value))), None, Vector(NullId -> revision(1)),
        Vector(archivedNull.value), None, Set(VersionedId)))

    test(s"Remove, $state, of a free current version and a locked older one: that comes back with its lock"):
      val kept = locked(old, Compliance)
      // `next` is the newest that was not named, older than the one kept
      for next <- List(None, Some(VersionId(100, 1) -> old)) do
        assert(plan(state, view(Some(versioned), Map(OldId -> kept), next), remove(VersionedId, OldId)) == VersionPlan(
          Some(NewIndex.Put(Versions.withVersion(kept.value, ObjectVersion(300, 8, nullVersion = bytes(NullId),
            lastPromotion = 71)))),
          None, Vector(OldId -> revision(5)), Vector(versioned.value), None, Set(OldId)))

    test(s"Remove, $state, of a free current version and a locked one: a newer one that was not named comes back"):
      val newerId = VersionId(600, 1)
      val newer = Held(Versions.withVersion(obj(8), ObjectVersion(600, 1, noncurrentMillis = 700)), revision(8))
      val made = plan(state, view(Some(versioned), Map(OldId -> locked(old)), Some(newerId -> newer)),
        remove(VersionedId, OldId))
      assert(made.remove == Vector(newerId -> revision(8)) && made.kept == Set(OldId))
      assert(made.freed == Vector(versioned.value))

    test(s"Remove, $state, of the locked null version and the current one: that comes back and still names it"):
      val made = plan(state, view(Some(versioned), Map(NullId -> locked(archivedNull)), Some(OldMarkerId -> oldMarker)),
        remove(VersionedId, NullId))
      // The null version is the newer of the two
      assert(made.remove == Vector(NullId -> revision(1)) && made.kept == Set(NullId))
      val older = plan(state, view(Some(versioned), Map(NullId -> locked(archivedNull)),
        Some(VersionId(600, 1) -> old)), remove(VersionedId, NullId))
      assert(older.index.exists { case NewIndex.Put(value) => Versions.nullVersion(value).contains(NullId); case _ =>
        false })

    test(s"Remove, $state, of locked versions alone: no change at all"):
      val seen = view(Some(locked(versioned)), Map(OldId -> locked(old, Governance), NullId -> locked(archivedNull)),
        Some(VersionId(1, 1) -> old))
      assert(plan(state, seen, remove(VersionedId, OldId, NullId, OtherId)) ==
        Unchanged.copy(kept = Set(VersionedId, OldId, NullId)))
      // Bypass ends governance alone
      val bypassed = plan(state, seen, remove(VersionedId, OldId, NullId), terms = Bypass)
      assert(bypassed.kept == Set(VersionedId, NullId) && bypassed.remove == Vector(OldId -> revision(5)))

    test(s"Remove, $state: a damaged version is kept where the bucket has Object Lock, bypass or not, else it goes"):
      val unknownId = Versions.idOf(damaged(7).value)
      val back = Held.read("key", IndexEntries.unreadable(ObjectVersion(1000, 6), DamagedBytes).toByteArray,
        revision(2))
      val cases = List(
        (view(Some(damaged(7))), unknownId),
        (view(Some(versioned), Map(OldId -> damaged(5))), OldId),
        (view(Some(back)), VersionedId))
      for (seen, id) <- cases do
        for terms <- List(Locks, Bypass) do
          assert(plan(state, seen, remove(id), terms = terms) == Unchanged.copy(kept = Set(id)))
        for terms <- List(NoLocks, NoLocks.copy(bypass = true)) do
          val made = plan(state, seen, remove(id), terms = terms)
          assert(made.kept.isEmpty && (made.index.isDefined || made.remove.nonEmpty))

    test(s"Remove, $state, under a damaged current value that is kept: the others go, and it is written as it is"):
      val unknownId = Versions.idOf(damaged(7).value)
      assert(plan(state, view(Some(damaged(7)), Map(NullId -> archivedNull)), remove(unknownId, NullId),
        terms = Locks) == VersionPlan(Some(NewIndex.AsStored(DamagedBytes)), None, Vector(NullId -> revision(1)),
          Vector(archivedNull.value), None, Set(unknownId)))

  test("where the bucket has Object Lock, a version whose value has unknown fields counts as locked, bypass or not"):
    val unknown = UnknownFieldSet(Map(100 -> UnknownFieldSet.Field(varint = Seq(1L))))
    def changed(held: Held)(change: IndexValue => IndexValue): Held = held.copy(value = change(held.value))
    val cases = List[IndexValue => IndexValue](
      _.copy(unknownFields = unknown),
      value => value.withEntry(value.getEntry.copy(unknownFields = unknown)),
      value => value.withEntry(value.getEntry.copy(version =
        value.getEntry.version.map(_.copy(unknownFields = unknown)))),
      value => value.withEntry(value.getEntry.withTags(Seq(codec.Tag("a", "b", unknownFields = unknown)))))
    for change <- cases do
      val seen = view(Some(changed(versioned)(change)))
      // As a write archives it, and as it is current again
      val (id, stored) = plan(Enabled, seen, VersionChange.Write(entry(9)), terms = Locks).archive.get
      val archived = Held.read("key", stored.toByteArray, revision(8))
      val over = view(Some(old), Map(id -> archived))
      assert(plan(Enabled, over, remove(id), terms = Bypass) == Unchanged.copy(kept = Set(id)))
      val back = plan(Enabled, view(Some(old), next = Some(id -> archived)), remove(OldId), terms = Locks).index
      val current = back.collect { case NewIndex.Put(value) => Held(value, revision(9)) }
      assert(plan(Enabled, view(current), remove(id), terms = Bypass) == Unchanged.copy(kept = Set(id)))
      for terms <- List(Locks, Bypass) do
        assert(plan(Enabled, seen, remove(VersionedId), terms = terms) == Unchanged.copy(kept = Set(VersionedId)))
      assert(plan(Enabled, seen, remove(VersionedId)).index.contains(NewIndex.Tombstone))
      val overNull = view(Some(changed(currentNull)(change)))
      assertThrows[StaleRecord](plan(Suspended, overNull, VersionChange.Write(entry(9)), terms = Locks))
      assert(plan(Suspended, overNull, VersionChange.Write(entry(9))).freed.size == 1)

  test("Never: a locked version is kept from its removal"):
    val seen = view(Some(locked(unversioned)))
    assert(plan(Never, seen, remove(VersionId(800, 0))) == Unchanged.copy(kept = Set(VersionId(800, 0))))
    assert(plan(Never, view(Some(locked(unversioned, Governance))), remove(VersionId(800, 0)),
      terms = NoLocks.copy(bypass = true)).index.contains(NewIndex.Tombstone))

  for (what, change, value) <- changes do

    test(s"$what over a locked null version, by a record that would destroy it: the record is stale, bypass or not"):
      for (lock, plainly, _) <- lockCases; bypass <- List(false, true); bucketLocks <- List(false, true) do
        val terms = LockTerms(bucketLocks, bypass)
        val destroying = List(
          Never -> view(Some(locked(unversioned, lock))),
          Suspended -> view(Some(locked(unversioned, lock))),
          Suspended -> view(Some(locked(currentNull, lock))),
          Suspended -> view(Some(versioned), Map(NullId -> locked(archivedNull, lock))))
        for (state, seen) <- destroying do
          withClue(s"$lock, $terms, $state, $seen: "):
            assert(VersionPlan.isStale(state, seen, change, terms, Now) == plainly)
            if plainly then assertThrows[StaleRecord](plan(state, seen, change, terms = terms))
            else assert(plan(state, seen, change, terms = terms).freed.size == 1)
          // An up-to-date one archives it, or leaves it where it is
          val made = plan(Enabled, seen, change, terms = terms)
          assert(made.freed.isEmpty && made.remove.isEmpty && made.archive.isDefined && made.kept.isEmpty)

    test(s"$what, Suspended, over a locked version with an id: archived with its lock"):
      val current = locked(Held(Versions.withoutNullVersion(versioned.value), revision(2)))
      val made = plan(Suspended, view(Some(current)), change)
      assert(made.archive.exists((id, stored) => id == VersionedId &&
        IndexValue.parseFrom(stored.toByteArray).getEntry.legalHold == codec.LegalHold.HOLD_ON))

    test(s"$what, Enabled, over a damaged value in a bucket with Object Lock: archived as it is, just below the new"):
      val AheadId = VersionId(Now + 10, 3)
      val ahead = Held(Versions.withVersion(obj(7), ObjectVersion(Now + 10, 3)), revision(9))
      val cases = List(
        (Map.empty[VersionId, Held], Now, ByteString.EMPTY),
        (Map(NullId -> archivedNull, OldId -> old), Now, bytes(NullId)),
        (Map(NullId -> archivedNull, AheadId -> ahead), Now + 11, bytes(NullId)))
      for (archived, ordinal, named) <- cases; terms <- List(Locks, Bypass) do
        assert(VersionPlan.needs(Enabled, Some(damaged(7)), change) == Needs(Set.empty, next = false, all = true))
        assert(plan(Enabled, view(Some(damaged(7)), archived), change, terms = terms) == VersionPlan(
          Some(NewIndex.Put(Versions.withVersion(value, ObjectVersion(ordinal + 1, 71, nullVersion = named,
            lastPromotion = 72)))),
          Some(VersionId(ordinal, 73) -> DamagedBytes), Vector.empty, Vector.empty, Some(VersionId(ordinal + 1, 71))))

    test(s"$what, by a record with Object Lock and no versioning, over a damaged value: the record is stale"):
      assertThrows[StaleRecord](plan(Never, view(Some(damaged(7))), change, terms = Locks))

  test("`archives` says of a damaged current value whether the bucket has Object Lock"):
    for state <- List(Enabled, Suspended, Never); bucketLocks <- List(false, true) do
      assert(VersionPlan.archives(state, Some(damaged(7)), bucketLocks) == (bucketLocks && state != Never))
      assert(VersionPlan.archives(state, Some(versioned), bucketLocks) == (state != Never))
      assert(!VersionPlan.archives(state, None, bucketLocks))

  // -- The model --

  /** A version as the model has it. `value` is what was written, without its version; `noncurrent` since when it is
    * archived; `plain` that it was written while versioning was never set, so that it has no message while current;
    * `wrapped`, of a damaged one, that it has become current since, so that it says which version it is
    */
  private case class Version(value: IndexValue, id: VersionId, isNull: Boolean, plain: Boolean = false,
                             noncurrent: Long = 0, damaged: Boolean = false, wrapped: Boolean = false):
    /** What tells it from any other: two objects written in one millisecond without versioning have the same id */
    def writeId: UUID = Versions.writeId(value)

    def isUnknown: Boolean = damaged && !wrapped

    /** What the trees hold of it, with `message` */
    def isStoredAs(stored: ByteString, message: Option[ObjectVersion]): Boolean =
      if isUnknown then stored == DamagedBytes
      else if damaged then stored == IndexEntries.unreadable(message.get, DamagedBytes).toByteString
      else
        val found = IndexValue.parseFrom(stored.toByteArray)
        bare(found) == value && messageOf(found) == message

  private def bare(value: IndexValue): IndexValue =
    if value.value.isMarker then
      IndexValue().withMarker(value.getMarker.clearVersion)
    else
      IndexValue().withEntry(value.getEntry.clearVersion)

  private def messageOf(value: IndexValue): Option[ObjectVersion] =
    value.value.entry.flatMap(_.version).orElse(value.value.marker.flatMap(_.version))

  /** One key: as the two trees hold it, changed by plans alone, and as the model has it, a list of versions, the newest
    * first, changed as the design's table says. With `locks`, its bucket gets Object Lock once it is Enabled, which it
    * then stays, and its versions get locks, that end as the clock goes on
    */
  private class OneKey(random: Random, damage: Boolean, locks: Boolean):
    private var state: Versioning = Never
    private var bucketLocks = false
    // What the plans met: how many versions were kept from a removal, went in one that kept others, and made a
    // record stale by their locks, and how many damaged ones were archived
    var kept, wentBesides, staleByLock, archivedAsStored = 0
    private var clock = 1_000_000L
    private var writes = 0L
    private var revisions = 0L

    // The trees: the bytes under each key, with their revision
    private var index: Option[(ByteString, ObjectRevision)] = None
    private var versions = TreeMap.empty[VersionId, (ByteString, ObjectRevision)]

    private var model = List.empty[Version]
    private var promotion = 0L
    private val freedEver = mutable.Set.empty[UUID]

    val history = mutable.ListBuffer.empty[String]

    private def nextRevision(): ObjectRevision =
      revisions += 1
      revision(revisions)

    private def held(stored: (ByteString, ObjectRevision)): Held =
      Held.read("key", stored._1.toByteArray, stored._2)

    private def currentHeld: Option[Held] =
      index.filterNot((bytes, _) => bytes == TombstoneBytes).map(held)

    /** What a client names the version by: one damaged in the index has the id that stands for it */
    private def nameOf(version: Version): VersionId =
      if version.isUnknown && model.headOption.contains(version) then
        Versions.idOf(damagedValue)
      else
        version.id

    def step(): Unit =
      // Clocks of several gateways: mostly forwards, now and then far back
      clock += (if random.nextInt(5) == 0 then -random.nextInt(5000) else random.nextInt(1000))
      random.nextInt(20) match
        case 0 | 1 =>
          if state == Enabled && locks then
            bucketLocks = true
            history += "Object Lock"
          else
            state = if random.nextBoolean() then Enabled else Suspended
            history += s"$state"
        case 2 if damage && model.nonEmpty => damageOne()
        case 3 | 4 | 5 if bucketLocks => lockOne()
        case _ => change()
      check()

    /** Gives a version that can be read a lock, or takes it away */
    private def lockOne(): Unit =
      val some = model.filter(version => !version.damaged && version.value.value.isEntry)
      if some.nonEmpty then
        val hit = some(random.nextInt(some.size))
        val mode = if random.nextBoolean() then RetentionMode.Governance else RetentionMode.Compliance
        val lock = ObjectLock(
          Option.when(random.nextInt(3) > 0)(ObjectRetention(mode, Instant.ofEpochMilli(clock + random.nextInt(4000)))),
          Option.when(random.nextInt(3) == 0)(LegalHold.values(random.nextInt(2))))
        history += s"$lock on ${hit.id}"
        // With its version, or without, as the tree or the model has it
        def withLock(value: IndexValue) = IndexValue().withEntry(EntryLocks.set(value.getEntry, lock))
        def rewritten(stored: (ByteString, ObjectRevision)) =
          (withLock(IndexValue.parseFrom(stored._1.toByteArray)).toByteString, nextRevision())
        if model.head eq hit then
          index = index.map(rewritten)
        else
          versions = versions.updated(hit.id, rewritten(versions(hit.id)))
        model = model.map(version => if version eq hit then hit.copy(value = withLock(hit.value)) else version)

    /** Whether `version` must not be destroyed now. In the words of the rule, not by the planner's functions */
    private def isProtected(version: Version, terms: LockTerms): Boolean =
      if version.damaged then
        terms.bucketLocks
      else
        val lock = version.value.value.entry.fold(ObjectLock.None)(EntryLocks.of)
        lock.hold.contains(LegalHold.On) || lock.retention.exists: retention =>
          clock < retention.until.toEpochMilli && (retention.mode == RetentionMode.Compliance || !terms.bypass)

    private def damageOne(): Unit =
      val at = random.nextInt(model.size)
      val hit = model(at)
      history += s"damage ${hit.id}"
      if at == 0 then
        index = Some((DamagedBytes, nextRevision()))
      else
        versions = versions.updated(hit.id, (DamagedBytes, nextRevision()))
      model = model.updated(at, hit.copy(damaged = true, wrapped = false))
      forgetDamagedNull()

    /** Which archived version is the null one is known from itself or from the current one: if neither says so it is a
      * version like others
      */
    private def forgetDamagedNull(): Unit =
      if model.headOption.exists(_.isUnknown) then
        model = model.map(version => if version.isUnknown then version.copy(isNull = false) else version)

    private def change(): Unit =
      writes += 1
      val change = random.nextInt(5) match
        case 0 | 1 => VersionChange.Write(entry(writes, clock))
        case 2 => VersionChange.Delete(Owner, writeId(writes))
        case _ =>
          val each = random.nextInt(4) + 1
          val named = model.filter(_ => random.nextInt(each) == 0).map(nameOf)
          val nowhere = Option.when(random.nextInt(4) == 0)(VersionId(clock, random.nextLong()))
          VersionChange.Remove((named ++ nowhere).toSet)
      // Now and then by a record read before versioning was set, or before a bucket with Object Lock was Enabled. Over
      // a damaged value only an archived version tells that it is stale
      val stale = state != Never && random.nextInt(if bucketLocks then 5 else 15) == 0
      val by =
        if !stale then state
        else if bucketLocks && random.nextBoolean() then Suspended
        else Never
      val terms = LockTerms(bucketLocks && !stale, bypass = random.nextInt(3) == 0)
      history += s"$by at $clock, $terms: ${describe(change)}"
      def made() = VersionPlan(by, viewFor(by, change), change, clock, () => random.nextLong(), terms, clock)
      val replaced = change match
        case VersionChange.Remove(_) => None
        case _ if by == Never => model.headOption
        case _ if by == Suspended => model.find(_.isNull)
        case _ => None
      val destroysLocked = replaced.exists(isProtected(_, terms.copy(bypass = false)))
      val isOld =
        by == Never && model.headOption.exists(head => if head.isUnknown then model.size > 1 else !head.plain)
      if isOld || destroysLocked then
        assertThrows[StaleRecord](made())
        if !isOld then staleByLock += 1
      else
        val plan = made()
        val asked = change match
          case VersionChange.Remove(ids) => model.filter(version => ids(nameOf(version)))
          case _ => Nil
        val (stay, go) = asked.partition(isProtected(_, terms))
        assert(plan.kept == stay.map(nameOf).toSet)
        kept += stay.size
        if stay.nonEmpty then wentBesides += go.size
        val leaving = changeModel(by, change, plan, terms)
        assert(stay.forall(version => model.exists(_.writeId == version.writeId)))
        applyChange(plan, leaving)

    private def applyChange(made: VersionPlan, leaving: List[UUID]): Unit =
      val freed = made.freed.map(Versions.writeId)
      assert(freed.size == leaving.size && freed.toSet == leaving.toSet)
      for id <- leaving do
        assert(freedEver.add(id), s"$id is freed twice")
      applyPlan(made)

    private def describe(change: VersionChange): String = change match
      case VersionChange.Write(_) => s"write $writes"
      case VersionChange.Delete(_, _) => s"delete $writes"
      case VersionChange.Remove(ids) => s"remove $ids"

    /** What `needs` asks for and nothing else, so that a plan never goes by what it did not ask for: of a walk, what
      * `Needs` says must be kept of it
      */
    private def viewFor(by: Versioning, change: VersionChange): KeyView =
      val current = currentHeld
      val needs = VersionPlan.needs(by, current, change)
      val removed = change match
        case VersionChange.Remove(ids) => ids
        case _ => Set.empty[VersionId]
      val newestLeft = versions.keys.find(!removed(_))
      def isMet(id: VersionId, held: Held): Boolean =
        needs.all && (newestLeft.contains(id) || removed(id) || (!held.isUnknown && Versions.isNull(held.value)))
      val archived = versions.map((id, stored) => id -> held(stored))
        .filter((id, held) => needs.ids(id) || isMet(id, held))
      val next =
        if needs.next then
          versions.find((id, _) => !removed(id)).map((id, stored) => id -> held(stored))
        else
          None
      KeyView(current, index.map(_._2), archived.toMap, next)

    /** One transaction, with its requirements */
    private def applyPlan(made: VersionPlan): Unit =
      for (id, required) <- made.remove do
        assert(versions.get(id).exists(_._2 == required), s"$id is not there at its revision")
        versions = versions.removed(id)
      assert(made.remove.map(_._1).distinct == made.remove.map(_._1))
      for (id, value) <- made.archive do
        assert(!versions.contains(id), s"$id is archived twice")
        versions = versions.updated(id, (value, nextRevision()))
      made.index.foreach:
        case NewIndex.Put(value) => index = Some((value.toByteString, nextRevision()))
        case NewIndex.AsStored(bytes) => index = Some((bytes, nextRevision()))
        case NewIndex.Tombstone => index = Some((TombstoneBytes, nextRevision()))

    /** Changes the model, and answers the write ids of what leaves it with its data known */
    private def changeModel(by: Versioning, change: VersionChange, made: VersionPlan, terms: LockTerms): List[UUID] =
      val before = model
      change match
        case VersionChange.Write(written) => add(by, IndexValue().withEntry(written), made, terms)
        case VersionChange.Delete(_, writeId) if by == Never => model = Nil
        case VersionChange.Delete(_, writeId) => add(by, Versions.marker(Owner, writeId, clock), made, terms)
        case VersionChange.Remove(ids) =>
          model = before.filter(version => !ids(nameOf(version)) || isProtected(version, terms))
          if model.isEmpty then
            promotion = 0
          else if model.head.writeId != before.head.writeId then
            val back = model.head
            model = back.copy(noncurrent = 0, plain = false, wrapped = back.damaged) :: model.tail
            newPromotion()
      if model.isEmpty then
        promotion = 0
      forgetDamagedNull()
      val left = model.map(_.writeId).toSet
      before.filterNot(version => left(version.writeId) || version.damaged).map(_.writeId)

    private def add(by: Versioning, value: IndexValue, made: VersionPlan, terms: LockTerms): Unit =
      if by == Never then
        assert(made.written.isEmpty)
        model = List(Version(value, VersionId(clock, 0), isNull = true, plain = true))
        promotion = 0
      else
        // A current version damaged in the index is lost, or, with Object Lock, archived under an id made up for it
        val unknown = model.headOption.exists(_.isUnknown)
        val lost = unknown && !terms.bucketLocks
        val kept =
          if lost then
            model.tail
          else if unknown then
            val (id, _) = made.archive.get
            assert(id.ordinal == model.tail.headOption.fold(clock)(newest => math.max(clock, newest.id.ordinal + 1)))
            archivedAsStored += 1
            model.head.copy(id = id) :: model.tail
          else
            model
        val ordinal = kept.headOption.fold(clock)(newest => math.max(clock, newest.id.ordinal + 1))
        val id = made.written.get
        assert(id.ordinal == ordinal)
        val archived = kept match
          case newest :: older if !lost => newest.copy(noncurrent = clock, plain = false) :: older
          case all => all
        val stay = if by == Suspended then archived.filterNot(_.isNull) else archived
        model = Version(value, id, isNull = by == Suspended) :: stay
        if unknown then
          newPromotion()

    /** The current version has a mark that it did not have before: taken from the index once the plan is applied */
    private def newPromotion(): Unit =
      promotionBefore = Some(promotion)

    private var promotionBefore: Option[Long] = None

    def check(): Unit =
      model match
        case Nil =>
          assert(index.forall(_._1 == TombstoneBytes))
          assert(versions.isEmpty, "archived versions without a current one")
        case current :: archived =>
          val (stored, _) = index.get
          assert(model.count(_.isNull) <= 1)
          if current.isUnknown then
            assert(stored == DamagedBytes)
            promotionBefore = None
          else
            val value = IndexValue.parseFrom(stored.toByteArray)
            for before <- promotionBefore do
              promotion = messageOf(value).get.lastPromotion
              assert(promotion != before && promotion != 0)
            promotionBefore = None
            val named = archived.find(_.isNull).fold(ByteString.EMPTY)(version => bytes(version.id))
            val message = ObjectVersion(current.id.ordinal, current.id.random, current.isNull, named, promotion)
            assert(current.isStoredAs(stored, Option.when(!current.plain)(message)))
          assert(versions.keys.toList == archived.map(_.id))
          for version <- archived do
            val (stored, _) = versions(version.id)
            assert(version.isStoredAs(stored, Some(ObjectVersion(version.id.ordinal, version.id.random, version.isNull,
              noncurrentMillis = version.noncurrent))))

  private val TombstoneBytes: ByteString = IndexEntries.tombstone(writeId(0), 0).toByteString

  private lazy val damagedValue: IndexValue = damaged(0).value

  private def runModel(runs: Int, damage: Boolean, locks: Boolean = false): Seq[OneKey] =
    val seed = givenSeed.getOrElse(System.nanoTime())
    info(s"seed $seed")
    val random = new Random(seed)
    for run <- 1 to runs yield
      val key = new OneKey(random, damage, locks)
      for _ <- 1 to 40 do
        withClue(s"seed $seed, run $run, after ${key.history.mkString("\n  ", "\n  ", "\n")}"):
          key.step()
      key

  test("the trees hold what a list of versions would, whatever is done to a key"):
    runModel(2000, damage = false)

  test("the same with values that get damaged"):
    runModel(500, damage = true)

  test("no locked version is ever destroyed, and each that is not locked goes, whatever is done to a key"):
    val keys = runModel(2000, damage = false, locks = true)
    // The runs met what they are for
    assert(keys.map(_.kept).sum > 100 && keys.map(_.wentBesides).sum > 100 && keys.map(_.staleByLock).sum > 20)

  test("the same with values that get damaged, which count as locked"):
    val keys = runModel(1000, damage = true, locks = true)
    assert(keys.map(_.kept).sum > 100 && keys.map(_.wentBesides).sum > 100 && keys.map(_.staleByLock).sum > 5 &&
      keys.map(_.archivedAsStored).sum > 100)
