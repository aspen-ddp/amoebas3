package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, BucketVersioning, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue, Versioning}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.tree.EntryRoom
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{DeleteCondition, DeleteResult, ObjectInfo, VersionIds, WritePrecondition}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, KeyValueListNode, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyAlreadyExists, ObjectRevision, Value}

import com.google.protobuf.ByteString

import java.security.SecureRandom
import java.time.Instant
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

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

  /** The id that stands for a current value of an unknown version. No version has it: their ordinals are times */
  private val Unknown = VersionId(0, 0)

  /** What the `versionId` of a request names */
  private[objects] enum Named:
    /** The key's null version, wherever it is. A current value of an unknown version counts as that while it is there
      */
    case Null
    /** The version of that id, which is not a null version: those have none that a client is shown */
    case Id(id: VersionId)

  private[objects] object Named:
    /** InvalidArgument for what is no id */
    def read(versionId: String): Either[S3Error, Named] =
      if versionId == VersionIds.Null then
        Right(Null)
      else
        VersionId.parse(versionId).map(Id(_))
          .toRight(S3Error.InvalidArgument("Invalid version id specified", Some("versionId" -> versionId)))

    def parse(versionId: String): Future[Named] = read(versionId).fold(Future.failed, Future.successful)

  /** Where the index says that a version is: it is the current one, or archived under `id` if it is there at all */
  private enum Target:
    case Current(held: Held)
    case Archived(id: VersionId)

  /** Where the version is that `named` names, by the current one. None: the key has no null version */
  private def targetOf(current: Option[Held], named: Named): Option[Target] = named match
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
  private def answers(named: Named, held: Held): Boolean = named match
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
  private[objects] def removalOf(view: KeyView, named: Named): Option[Removal] =
    targetOf(view.current, named).flatMap:
      case Target.Current(held) => Some(Removal(Versions.idOf(held.value), held, view))
      case Target.Archived(id) => view.archived.get(id).filter(answers(named, _)).map(Removal(id, _, view))

/** The versions of a bucket's keys, as its index and its versions tree hold them: reads what `VersionPlan` needs to
  * know of a key, and stages what it decides. Goes through the seams of `store` where they are
  */
private[amoebas3] class VersionStore(gateway: Gateway, buckets: BucketRegistry, store: ObjectStore):
  import ObjectStore.{ConditionFailed, HeldEntry, UncertainDelete}
  import VersionStore.{answers, removalOf, targetOf, Named, Removal, StagedMarker, StagedWrite, Target}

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
    val current = currentOf(key, held)
    val needs = VersionPlan.needs(BucketVersioning.of(record), current, change)
    for
      (archived, next) <-
        if needs.all then
          walk(name, record, key, needs, removed(change))
        else
          for
            asked <- lookUp(name, record, key, needs.ids)
            next <- if needs.next then newestLeft(name, record, key, change) else Future.successful(None)
          yield
            (asked, next)
    yield
      KeyView(current, held.map(_.revision), archived, next)

  /** The versions that `change` removes for good */
  private def removed(change: VersionChange): Set[VersionId] = change match
    case VersionChange.Remove(ids) => ids
    case _ => Set.empty

  /** The newest archived version of `key` that `change` leaves */
  private def newestLeft(name: String, record: BucketRecord, key: String,
                         change: VersionChange): Future[Option[(VersionId, Held)]] =
    walk(name, record, key, VersionPlan.Needs(Set.empty, next = true), removed(change)).map(_._2)

  /** The `view` of each of several keys, or why its reads failed. `index` is what a settled read of the index found at
    * each, and `change` says, by the current version, what the view of a key is for: it is called again if the key is
    * read again. Archived versions looked up by their ids are read together, `lanes` runs of neighbours at once, and as
    * many keys are walked at once.
    *
    * A version that a `Remove` names and that is not in its view is not there, as `find` has it: the index is read
    * again for the keys that lack one, together, and a key where the version may have become current since is viewed
    * anew. Only under a current value of an unknown version, which is then unchanged, nobody can tell
    */
  private[objects] def views(name: String, record: BucketRecord, index: Vector[(String, Option[ValueState])],
                             lanes: Int)
                            (change: (String, Option[Held]) => VersionChange): Future[Map[String, Try[KeyView]]] =
    final case class Asked(key: String, held: Option[ValueState]):
      val current: Option[Held] = currentOf(key, held)
      val purpose: VersionChange = change(key, current)
      val needs: VersionPlan.Needs = VersionPlan.needs(BucketVersioning.of(record), current, purpose)

      def walked: Future[(Map[VersionId, Held], Option[(VersionId, Held)])] =
        if needs.all then walk(name, record, key, needs, removed(purpose))
        else newestLeft(name, record, key, purpose).map((Map.empty, _))

      def view(found: Map[VersionId, Held], next: Option[(VersionId, Held)]): KeyView =
        KeyView(current, held.map(_.revision), found, next)

      /** The versions to remove that `view` lacks, if they may have become current since it was read */
      def missing(view: KeyView): Set[VersionId] =
        if current.forall(held => !held.isUnknown && BucketVersioning.of(record).isVersioningNever) then Set.empty
        else removed(purpose) -- current.map(held => Versions.idOf(held.value)) -- view.archived.keySet

    val asked = index.map(Asked(_, _))
    val ids = asked.filterNot(_.needs.all).flatMap(a => a.needs.ids.toVector.map(a.key -> _))
    for
      _ <- if ids.isEmpty then Future.unit else indexRead()
      looked <- lookUpAll(name, record, ids, lanes)
      walks <- atOnce(asked.filter(a => a.needs.all || a.needs.next), lanes)(a => a.walked.map(a.key -> _))
      walked = walks.collect { case Success(done) => done }.toMap
      unwalked = walks.collect { case Failure(err) => err }.headOption
      seen = asked.map: a =>
        val view =
          for
            found <- looked.getOrElse(a.key, Success(Map.empty))
            (kept, next) <-
              if a.needs.all || a.needs.next then walked.get(a.key).toRight(unwalked.get).toTry
              else Success((Map.empty, None))
          yield
            a.view(found ++ kept, next)
        a -> view
      again <- viewsAgain(name, record, seen.collect { case (a, Success(view)) if a.missing(view).nonEmpty =>
        (a.key, a.current, a.missing(view)) }, lanes)(change)
    yield
      seen.map((a, view) => a.key -> view).toMap ++ again

  /** The views anew of those of `lacking`, keys with their current versions as read and the versions that were then not
    * found, whose missing versions may have become current since
    */
  private def viewsAgain(name: String, record: BucketRecord, lacking: Vector[(String, Option[Held], Set[VersionId])],
                         lanes: Int)
                        (change: (String, Option[Held]) => VersionChange): Future[Map[String, Try[KeyView]]] =
    if lacking.isEmpty then
      Future.successful(Map.empty)
    else
      val tree = buckets.indexTree(name, record, deadlinePerRead = true)
      BulkDelete.held(tree, lacking.map((key, _, _) => IndexEntries.indexKey(key))).transformWith:
        case Failure(err) => Future.successful(lacking.map((key, _, _) => key -> Failure(err)).toMap)
        case Success(found) =>
          val moved = lacking.flatMap: (key, was, missing) =>
            val now = found.get(IndexEntries.indexKey(key))
            Option.when(was.exists(mayHaveReturned(_, currentOf(key, now), missing)))(key -> now)
          if moved.isEmpty then Future.successful(Map.empty) else views(name, record, moved, lanes)(change)

  /** Whether one of the versions `missing`, not found archived after the index held `was`, may be current now that it
    * holds `now`, or be named by it: as `find` says. A key without a current version has none
    */
  private def mayHaveReturned(was: Held, now: Option[Held], missing: Set[VersionId]): Boolean =
    now.exists: is =>
      was.revision != is.revision && (
        was.isUnknown || is.isUnknown || Versions.lastPromotion(was.value) != Versions.lastPromotion(is.value) ||
          Versions.nullVersion(was.value).exists(missing))

  /** `f` of each of `values`, `lanes` at once, and its failures */
  private def atOnce[A, B](values: Vector[A], lanes: Int)(f: A => Future[B]): Future[Vector[Try[B]]] =
    values.grouped(math.max(1, lanes)).foldLeft(Future.successful(Vector.empty[Try[B]])): (done, some) =>
      for
        all <- done
        more <- Future.traverse(some)(value => Future.delegate(f(value)).transform(Success(_)))
      yield
        all ++ more

  /** Those of the archived versions `ids` that are there, by key, or why the read of a key's failed: `lanes` runs of
    * neighbours are read at once
    */
  private def lookUpAll(name: String, record: BucketRecord, ids: Vector[(String, VersionId)],
                        lanes: Int): Future[Map[String, Try[Map[VersionId, Held]]]] =
    if ids.isEmpty then
      Future.successful(Map.empty)
    else
      val tree = buckets.versionsTree(name, record, deadlinePerRead = true)
      val sorted = ids.map((key, id) => (VersionId.treeKey(key, id), key, id)).sortBy(_._1)(using ByteArrayKeyOrdering)
      val runs = sorted.grouped(math.max(1, (sorted.size + lanes - 1) / lanes)).toVector
      Future.traverse(runs): run =>
        BulkDelete.held(tree, run.map(_._1)).transform: outcome =>
          Success(run.map((treeKey, key, id) => (key, id, outcome.map(_.get(treeKey)))))
      .map: read =>
        read.flatten.groupMap(_._1)((_, id, held) => id -> held).map: (key, found) =>
          key -> Try(found.flatMap((id, held) => held.get.map(vs => id -> Held.read(key, vs.value.bytes, vs.revision)))
            .toMap)

  /** The current version, where a settled read of the index found `held` */
  private[objects] def currentOf(key: String, held: Option[ValueState]): Option[Held] =
    held.map(vs => Held.read(key, vs.value.bytes, vs.revision)).filterNot(_.value.value.isTombstone)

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
    * `needs.next`, and, if `needs.all`, those that a plan goes by: that one, the null version, and those of `needs.ids`
    * and `leaving` that it meets. A key may have any number of versions, so no others are kept. Without `needs.all` it
    * ends at the newest that stays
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
            val isNamed = needs.ids(id) || leaving(id)
            if needs.all && (isNewest || isNamed || (!held.isUnknown && Versions.isNull(held.value))) then
              kept += id -> held
      Future.unit

    walkStarts().flatMap: _ =>
      buckets.versionsTree(name, record, deadlinePerRead = true).foreachFrom(Key(start), visit, () => stop)
    .map: _ =>
      failure.foreach(err => throw err)
      (kept, newest.filter(_ => needs.next))

  /** Called between the read of the index and the walk of a key's archived versions. A seam: tests change the key here
    */
  private[objects] def walkStarts(): Future[Unit] = Future.unit

  /** The version `versionId` names (None: the current one) of `key`, in the bucket `record` describes, from settled
    * reads (`find`). A marker is no object: NoSuchKey with its id if none was named, DeleteMarkerRead if it was. Fails
    * NoSuchKey without one if the key has no version, NoSuchVersion if it has none that is so named, InvalidArgument
    * for what is no id, and IllegalStateException for a value that does not parse
    */
  def read(name: String, record: BucketRecord, key: String, versionId: Option[String]): Future[HeldEntry] =
    versionId match
      case None =>
        readIndex(name, record, key).map: held =>
          held.map(vs => (IndexEntries.parse(vs.value.bytes), vs.revision)) match
            case Some((value, revision)) if value.value.isEntry =>
              HeldEntry(record, value.getEntry, revision, Place.Index)
            case Some((value, _)) if value.value.isMarker =>
              throw S3Error.NoSuchKey(key, marker = Some(Versions.shownId(value)))
            case _ => throw S3Error.NoSuchKey(key)
      case Some(asked) =>
        for
          named <- Named.parse(asked)
          found <- find(name, record, key, named):
            case (_, Target.Current(held)) => Future.successful(Some(held -> Place.Index))
            case (_, Target.Archived(id)) =>
              lookUp(name, record, key, Set(id)).map(_.get(id).filter(answers(named, _)).map(_ -> Place.Archive(id)))
        yield
          val (held, place) = found.getOrElse(throw S3Error.NoSuchVersion(key, asked))
          val value = held.readable
          value.value.marker.foreach: marker =>
            throw S3Error.DeleteMarkerRead(asked, Instant.ofEpochMilli(marker.createdMillis))
          HeldEntry(record, value.getEntry, held.revision, place)

  /** What `look` makes of the version that `named` names, None if there is none. `look` is given what a settled read of
    * the index found, and where the version then is by that, and answers None if it is not there, by settled reads that
    * follow. The index is then read again, as the version may have become current in between, and if so all of it
    * starts again:
    *  - for an id, if the key's last promotion is another one since. A write takes that over, so writes alone never
    *    cause it
    *  - for the null version, if the entry changed at all. It is then current, or named by the new entry, or gone
    *  - for either, if one of the two values is of an unknown version and they are not the same. Nothing more is known
    *    of it
    *
    * It fails IllegalStateException, and so ends, if the current value is of an unknown version and has not changed: it
    * may be the version asked for, which nobody can tell, and the client must not be told that there is none
    */
  private def find[T](name: String, record: BucketRecord, key: String, named: Named)
                     (look: (Option[ValueState], Target) => Future[Option[T]]): Future[Option[T]] =
    readIndex(name, record, key).flatMap: held =>
      val before = currentOf(key, held)

      def movedSince(): Future[Boolean] =
        // A key without a current version had none at all
        if before.isEmpty then
          Future.successful(false)
        else
          readIndex(name, record, key).map: now =>
            (before, currentOf(key, now)) match
              case (Some(was), Some(is)) if was.isUnknown || is.isUnknown =>
                if was.revision == is.revision then
                  throw new IllegalStateException(s"The current value of $key in bucket $name is damaged, and may be " +
                    "the version asked for")
                true
              case (Some(was), Some(is)) =>
                named match
                  case Named.Null => was.revision != is.revision
                  case Named.Id(_) => Versions.lastPromotion(was.value) != Versions.lastPromotion(is.value)
              case _ => false

      targetOf(before, named) match
        case None => Future.successful(None)
        case Some(target) =>
          for
            _ <- if target.isInstanceOf[Target.Archived] then indexRead() else Future.unit
            found <- look(held, target)
            moved <- if found.isEmpty then movedSince() else Future.successful(false)
            result <- if moved then find(name, record, key, named)(look) else Future.successful(found)
          yield
            result

  /** A settled read of `key` in the index, for all but the changes that `view` serves. A seam: tests change the key
    * before it
    */
  private[objects] def readIndex(name: String, record: BucketRecord, key: String): Future[Option[ValueState]] =
    buckets.indexTree(name, record).get(IndexEntries.indexKey(key))

  /** Called between the read of the index and that of the versions tree, of a request that names a version. A seam:
    * tests change the key here
    */
  private[objects] def indexRead(): Future[Unit] = Future.unit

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
          case VersionPlan.NewIndex.Put(value) => fitting(record, key, value).toByteArray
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

  /** Whether the index has room for `changed` in place of `held`, a version of `key` in either tree: an archived one
    * may become current again, and must fit then. As in `stageVersion`, both count with the fields that they may get by
    * that, in a bucket that keeps versions
    */
  private[objects] def roomForChange(record: BucketRecord, key: String, changed: IndexValue,
                                     held: IndexValue): Either[S3Error, Unit] =
    def counted(value: IndexValue): IndexValue =
      if BucketVersioning.of(record).isVersioningNever then value else Versions.atFullLength(value)
    room(record, key, counted(changed), Some(counted(held).toByteArray))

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

  /** The id of the current version of `seen`, if it says which it is */
  private def currentId(seen: KeyView): Option[VersionId] =
    seen.current.filterNot(_.isUnknown).map(held => Versions.idOf(held.value))

  /** `stageWrite` in a bucket that keeps versions. The key is read settled first, though it be new, as the version's
    * ordinal depends on what is there
    */
  private def stageVersion(name: String, record: BucketRecord, state: Versioning, key: String,
                           entry: IndexValue.ObjectEntry, precondition: Option[WritePrecondition], takesOver: Boolean)
                          (using tx: Transaction): Future[StagedWrite] =
    val change = VersionChange.Write(entry)
    for
      seen <- view(name, record, key, change)
      decided = planOf(record, seen, change, entry.lastModifiedMillis)
      plan = decided.copy(freed = freedBy(decided, seen, takesOver))
      written = plan.index match
        case Some(VersionPlan.NewIndex.Put(value)) => value
        case other => throw new IllegalStateException(s"A write of an object is planned as $other")
      _ =
        judge(key, seen.current.map(_.value), precondition).foreach(failed => tx.abortAndThrow(failed))
        // It may get both fields later, by becoming current again, which must not fail then
        val replaced = seen.current.map(_.stored.toByteArray)
        room(record, key, Versions.atFullLength(written), replaced).left.foreach(tooLarge => tx.abortAndThrow(tooLarge))
      cleanups <- stage(name, record, Vector((key, seen, plan)), IndexEntries.writeId(entry),
        System.currentTimeMillis())
    yield
      StagedWrite(written.getEntry, IndexEntries.info(key, written.getEntry, record), seen.indexRevision,
        currentId(seen), plan.remove, cleanups)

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
      StagedWrite(entry, IndexEntries.info(key, entry, record), seen.indexRevision, currentId(seen), plan.remove,
        frees)

  /** `VersionPlan` of `change`, made at `now` in the bucket `record` describes */
  private[objects] def planOf(record: BucketRecord, seen: KeyView, change: VersionChange, now: Long): VersionPlan =
    VersionPlan(BucketVersioning.of(record), seen, change, now, () => random.nextLong())

  /** The plan of `change` by `record`, which says that versioning was never set. A key with a version says that it was,
    * before that version was written, so before `seen` was read: a record read now must say so too, and the caller
    * starts again (StaleRecord). One that does not is damaged, and starting again would never end
    */
  private def planned(name: String, record: BucketRecord, seen: KeyView, change: VersionChange,
                      now: Long): Future[VersionPlan] =
    Future.delegate:
      Future.successful(planOf(record, seen, change, now))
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

  /** `value` for the index at `key`. That of an unreadable version leaves its bytes out if the index has no room for
    * them: it can never be read, and must not keep the version before it from being deleted
    */
  private def fitting(record: BucketRecord, key: String, value: IndexValue): IndexValue =
    IndexEntries.unreadableOf(value) match
      case Some((version, bytes)) if room(record, key, value, None).isLeft =>
        scribe.error(s"A damaged version of $key becomes current again, without its ${bytes.size} bytes: they are " +
          "too large for the index")
        IndexEntries.unreadable(version, ByteString.EMPTY)
      case _ => value

  /** The object that the write `writeId` made at `key`, if it is archived by now under one of `ids`: settled reads.
    * Read after the index, it finds what was archived before that read
    */
  def archivedWrite(name: String, record: BucketRecord, key: String, writeId: UUID,
                    ids: Set[VersionId]): Future[Option[IndexValue.ObjectEntry]] =
    lookUp(name, record, key, ids).map: found =>
      found.values.flatMap(_.value.value.entry).find(IndexEntries.writeId(_) == writeId)

  /** What a DELETE finds at `key` where `record` says that versioning was never set, and a settled read of the index
    * `held`. Fails as `planned` if the key has versions: they must not be deleted by such a record
    */
  def unversioned(name: String, record: BucketRecord, key: String, held: Option[ValueState],
                  deleteId: UUID): Future[Option[Held]] =
    val change = VersionChange.Delete(Buckets.owner(name, record), deleteId)
    for
      seen <- viewOver(name, record, key, change, held)
      _ <- planned(name, record, seen, change, System.currentTimeMillis())
    yield
      seen.current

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
        planned(name, record, seen, change, now).flatMap: plan =>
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
          cleanups <- stage(name, live, Vector((key, seen, plan)), writeId, now)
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
      made <- markerOf(name, record, key, currentOf(key, held), earlier)
      result <- made match
        case Some(marker) => Future.successful(answer(marker))
        case None => viewOver(name, record, key, change, held).flatMap(over)
    yield
      result

  /** The marker that one of the attempts `earlier` made at `key`: `current`, or archived since */
  private def markerOf(name: String, record: BucketRecord, key: String, current: Option[Held],
                       earlier: List[UncertainDelete]): Future[Option[IndexValue]] =
    val markers = earlier.flatMap(attempt => attempt.marker.map(_.id -> attempt.writeId)).toMap
    def isOne(value: IndexValue) = value.value.isMarker && markers.values.exists(_ == Versions.writeId(value))
    current.map(_.value).filter(isOne) match
      case found @ Some(_) => Future.successful(found)
      case None => lookUp(name, record, key, markers.keySet).map(_.values.map(_.value).find(isOne))

  /** One attempt at the permanent delete of the version of `key` that `versionId` names, in one transaction: if it is
    * current, the newest one left takes its place. Neither a guard of the bucket, as for any delete that leaves no more
    * than was there, nor a write if the version is not there, which is success. The condition is judged on the version,
    * at the revision that the transaction requires; a marker, which has no object to judge it on, is deleted.
    *
    * `earlier` is the first attempt of the request whose outcome is unknown. Only its version is then deleted: another
    * null version was written since, and a value of an unknown version that changed may be another. That its version is
    * gone is success, by whomever. With a condition, another null version in its place is InternalError, as it is not
    * known whether the request deleted the one that the condition held on; so is, with or without one, a value found
    * damaged since that may be the same version: under the same id, or in the index and of an unknown version.
    *
    * `staged` is told what the attempt removes, before its transaction is sent. Fails InvalidArgument for what is no
    * id, and as `find`
    */
  def remove(name: String, record: BucketRecord, key: String, versionId: String, condition: Option[DeleteCondition],
             deleteId: UUID, earlier: Option[Removal])(staged: Removal => Unit): Future[DeleteResult] =
    def answer(removal: Removal): DeleteResult = removal.answer(versionId, record)

    def commit(removal: Removal): Future[DeleteResult] =
      val now = System.currentTimeMillis()
      for
        plan <- planned(name, record, removal.view, VersionChange.Remove(Set(removal.id)), now)
        _ <- client.transact: tx =>
          given Transaction = tx
          for
            cleanups <- stage(name, record, Vector((key, removal.view, plan)), deleteId, now)
            _ = staged(removal)
            _ <- store.prepareCleanups(cleanups)
            _ <- store.deletePrepared()
          yield ()
      yield
        answer(removal)

    for
      named <- Named.parse(versionId)
      found <- find(name, record, key, named): (held, target) =>
        val id = target match
          case Target.Current(current) => Versions.idOf(current.value)
          case Target.Archived(id) => id
        val change = VersionChange.Remove(Set(id))
        for
          view <- viewOver(name, record, key, change, held)
          removal = removalOf(view, named)
          // By a record that says Never no archived version is looked up, unless the current value is damaged and all
          // are walked. That the one asked for was not found tells nothing if the key has versions: the record is stale
          _ <-
            if removal.isEmpty && BucketVersioning.of(record).isVersioningNever then
              planned(name, record, view, change, System.currentTimeMillis())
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
