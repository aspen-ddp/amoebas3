package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets, BucketVersioning}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.ObjectStore.UncertainDelete
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.google.protobuf.ByteString

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success, Try}

object BulkDelete:
  /** The most changes one transaction makes: entries deleted, markers put, versions removed */
  val MaxBatch = 100

  /** The most bytes of entries, keys included, that one transaction moves between the index and the versions tree. One
    * key's entry may be moved whatever its size
    */
  val MaxMovedBytes: Int = 256 * 1024

  /** The largest cleanup entry of more than one key or segment: it must fit a node of the queue beside others */
  val MaxCleanupBytes = 4096

  /** How many failures of a batch halve it, and how many of a single key set it aside or give it up */
  private val BatchAttempts = 2
  private val AsideAttempts = 2
  private val ItemAttempts = 5

  /** An object's index entry, sound, as a settled read found it at `revision` */
  final case class Item(key: String, entry: IndexValue.ObjectEntry, revision: ObjectRevision)

  /** The deletion of what is at a key when no version is named: what `VersionPlan` makes of it depends on the bucket's
    * versioning. The engine gives it the bucket's owner, and as its write id the delete id of the attempt
    */
  val DeleteCurrent: VersionChange.Delete = VersionChange.Delete(AccountIds.Unknown, new UUID(0, 0))

  /** One key's change, a deletion. `DeleteCurrent` is the one that names no version */
  final case class KeyChange(key: String, change: VersionChange):
    require(!change.isInstanceOf[VersionChange.Write], "a bulk delete writes no object")

    /** How many versions it names, at least 1: a batch has at most `MaxBatch` of them */
    def size: Int = change match
      case VersionChange.Remove(ids) => math.max(1, ids.size)
      case _ => 1

  /** `spared`: changed since they were judged, and either gone or no longer wanted. That includes an item which an
    * attempt of unknown outcome deleted, if nothing proves it: an object no longer wanted was written over it, and over
    * every other item of that attempt, before they were read again. `failed`: given up on. `stopped`: `proceed`
    * answered false, and the items not yet deleted were left. If the attempt before it had an unknown outcome, its
    * items may be deleted though they are not counted. Of `BulkDelete.change` it counts the changes, not the versions
    */
  final case class Result(deleted: Int, spared: Int, failed: Vector[String], stopped: Boolean)

  /** What the last attempt of this call was to change at a key: the current version, which `writeId` marks (all zeros
    * if there was none), in the bucket that `record` describes. `unchanged`: the index has the key now at the revision
    * it went by, or absent as then. `uncertain`: the outcome of an attempt is unknown; it may be an earlier one, of
    * another object, if the policy had the key deleted anew since. `proven`: one of those is known to have committed.
    * `unknown`: those attempts themselves
    */
  final case class Previous(record: BucketRecord, writeId: UUID, unchanged: Boolean, uncertain: Boolean,
                            proven: Boolean, unknown: Option[UncertainDelete] = None)

  /** What to do with a key read: make `change`, leave it, or leave it to the caller. A `Remove` may name fewer versions
    * than `Policy.wanted` did, no others
    */
  enum Decision:
    case Do(change: VersionChange)
    case Leave, SetAside

  /** What became of a key */
  enum Fate:
    /** Deleted by this call, whatever is at the key now */
    case Deleted
    /** Nothing there, or left there */
    case Spared
    /** Left to the caller. `uncertain`: the attempts at it whose outcome is unknown, if there were any */
    case SetAside(uncertain: Option[UncertainDelete])
    /** It failed too often, or the bucket's record says for good that it never had versioning, and the key has versions
      */
    case GivenUp
    /** Not settled because of `err`, which also fails the call, unless it is the failed read of a key under
      * `Policy.setsAside`. `uncertain`: the outcome of an attempt at the key is unknown
      */
    case Failed(err: Throwable, uncertain: Boolean)

  /** What a caller of the engine decides. Its methods are called for one batch at a time. Attempts are counted since
    * the batch was last halved
    */
  trait Policy:
    /** The site of `RetryCounters` that failed attempts count under */
    def site: String

    /** The record of the bucket, read for each attempt that reads the keys */
    def record(): Future[BucketRecord]

    /** The change that `key` is read for, whose current version is `current`: it decides what else is read before
      * `judge`. A `Remove` names at most `MaxBatch` versions, and all keys of a batch together no more. Without
      * effects, as it is called again if the key is read again
      */
    def wanted(key: String, current: Option[Held]): VersionChange

    /** What to do with `key`, just read as `view`. That a version `wanted` named is not in the view means that it is
      * not there (`VersionStore.views`). A change that changes nothing spares the key. `previous`: None if no attempt
      * was made at the key. Not called for a key whose read failed under `setsAside`
      */
    def judge(record: BucketRecord, key: String, view: KeyView, previous: Option[Previous]): Decision

    /** Told, just before the key is settled as `Fate.Deleted`, what the attempt that is known to have committed did.
      * Must not throw
      */
    def committed(key: String, attempt: Attempt): Unit = ()

    /** Called once per key, unless the call was stopped. Must not throw. `Fate.SetAside` need not follow a
      * `judge` of the key that answered it: a key that fails alone, or whose read failed, is set aside too
      */
    def settled(key: String, fate: Fate): Unit

    /** Stages what every transaction must hold besides */
    def guard(using Transaction): Unit = ()

    /** Asked after each failed attempt: false stops the call */
    def proceed(): Future[Boolean] = Future.successful(true)

    /** How many reads of a batch's keys run at once, each of a run of neighbours */
    def readLanes: Int = 1

    /** Whether a key that fails alone, or whose read fails, is set aside: after 2 attempts. Else given up after 5 */
    def setsAside: Boolean = false

    /** Whether `judge` leaves alone a key that has versions though the record says that the bucket never had
      * versioning. Else the record is read again before the key is judged
      */
    def leavesVersions: Boolean = false

  /** The cleanup of `items` deleted by `deleteId`, with due times: the purges of their tombstones, due
    * `IndexEntries.TombstonePurgeDelay` after `now`, and the frees of their segments and root objects, due `grace`
    * after it. Many keys share a purge and many segments a FreeData, up to `MaxCleanupBytes`; each reference to a root
    * object has a FreeObject of its own, as each lowers its count once
    */
  def cleanup(bucket: String, record: BucketRecord, items: Seq[Item], deleteId: UUID, now: Long,
              grace: FiniteDuration): List[(CleanupEntry, Long)] =
    purges(bucket, record, items.map(_.key), deleteId, now) ++ frees(items.map(_.entry), now, grace)

  /** The purges of `cleanup`, of the tombstones that `deleteId` put at `emptied` */
  def purges(bucket: String, record: BucketRecord, emptied: Seq[String], deleteId: UUID,
             now: Long): List[(CleanupEntry, Long)] =
    val id = idBytes(deleteId)
    cut(emptied.map(key => ByteString.copyFrom(IndexEntries.indexKey(key).bytes))): keys =>
      CleanupEntry(CleanupEntry.Entry.PurgeTombstone(CleanupEntry.PurgeTombstone(
        bucket = bucket,
        creationId = record.creationId,
        keys = keys,
        deleteId = id)))
    .map(_ -> (now + IndexEntries.TombstonePurgeDelay.toMillis))

  /** The frees of `cleanup`, of the data of `entries` */
  def frees(entries: Seq[IndexValue.ObjectEntry], now: Long, grace: FiniteDuration): List[(CleanupEntry, Long)] =
    val (data, others) = entries.flatMap(IndexEntries.dataCleanup).partition(_.entry.isFreeData)
    val segments = cut(data.flatMap(_.getFreeData.segments)): segments =>
      CleanupEntry(CleanupEntry.Entry.FreeData(CleanupEntry.FreeData(segments)))
    (segments ++ others).map(_ -> (now + grace.toMillis))

  /** The entries `entry` makes of `values`, in order, each of as many as `MaxCleanupBytes` allows, at least one */
  private def cut(values: Seq[ByteString])(entry: Seq[ByteString] => CleanupEntry): List[CleanupEntry] =
    values.foldLeft(List.empty[Vector[ByteString]]):
      case (last :: full, value) if entry(last :+ value).serializedSize <= MaxCleanupBytes => (last :+ value) :: full
      case (all, value) => Vector(value) :: all
    .reverse.map(entry)

  /** What `tree` holds at `keys`, those absent left out. Reads each leaf that holds some of them, one after another,
    * so neighbouring keys cost few reads. A key that its leaf lacks costs a descent and a read of that leaf of its own
    */
  private[amoebas3] def held(tree: TieredKeyValueList, keys: Seq[Key])
                            (using ExecutionContext): Future[Map[Key, ValueState]] =
    def next(left: List[Key], found: Map[Key, ValueState]): Future[Map[Key, ValueState]] = left match
      case Nil => Future.successful(found)
      case key :: others =>
        tree.getContainingNode(key).flatMap:
          case None => Future.successful(found)
          case Some(node) =>
            // One not in this node is absent or in another: it is looked for itself
            val (here, elsewhere) = others.partition(node.contains)
            next(elsewhere, found ++ (key :: here).flatMap(k => node.get(k).map(k -> _)))
    next(keys.toList, Map.empty)

  /** What attempts at a key are to do, in the bucket that `record` describes: `change`, by `view` */
  final case class Target(record: BucketRecord, view: KeyView, change: VersionChange):
    /** The write id of the version it goes by, all zeros if there is none */
    def writeId: UUID = view.current.fold(new UUID(0, 0))(held => Versions.writeId(held.value))

    /** The versions that it removes for good, as they are */
    def removals: Vector[VersionStore.Removal] = change match
      case VersionChange.Remove(ids) =>
        (view.current.map(held => Versions.idOf(held.value) -> held) ++ view.archived)
          .collect { case (id, held) if ids(id) => VersionStore.Removal(id, held, view) }.toVector
      case _ => Vector.empty

    /** Whether there is anything to change */
    def isNeeded: Boolean = change match
      case VersionChange.Remove(_) => removals.nonEmpty
      case _ => view.current.isDefined || !BucketVersioning.of(record).isVersioningNever

  /** One attempt at a key: what it was to do, and what its transaction staged for that under its `deleteId`, the id of
    * the tombstone or the write id of the marker that it puts there, if it puts one
    */
  final case class Attempt(target: Target, plan: VersionPlan, deleteId: UUID):
    /** This attempt, its outcome unknown, after those `before` it */
    def uncertain(before: Option[UncertainDelete]): UncertainDelete =
      val record = target.record
      val earlier = before.toList.flatMap(_.all)
      (plan.written, target.change) match
        case (Some(id), _) =>
          UncertainDelete(record, deleteId, Some(VersionStore.StagedMarker(id, target.view.indexRevision)),
            before = earlier)
        case (None, VersionChange.Remove(_)) =>
          UncertainDelete(record, deleteId, removed = target.removals, before = earlier)
        case (None, _) => UncertainDelete(record, target.writeId, before = earlier)

    /** The bytes of the entries of `key` that it moves from one tree to the other, with their keys there */
    def movedBytes(key: String): Long =
      val archived = plan.archive.map((id, value) => VersionId.treeKey(key, id).bytes.length + value.serializedSize)
      val promoted = (plan.index, target.change) match
        case (Some(VersionPlan.NewIndex.Put(value)), VersionChange.Remove(_)) if target.view.next.exists((id, _) =>
              plan.remove.exists(_._1 == id)) =>
          Some(IndexEntries.indexKey(key).bytes.length + value.serializedSize)
        case _ => None
      archived.getOrElse(0).toLong + promoted.getOrElse(0)

  /** A key not settled yet. `target`: what attempts at it are to do, as last judged; None before the first read.
    * `attempts`: those made at it, the latest first. `uncertain`: those of them whose outcome is unknown. None is ever
    * forgotten, as it may commit at any later time
    */
  private final case class Pending(key: String, target: Option[Target] = None, attempts: List[Attempt] = Nil,
                                   uncertain: Option[UncertainDelete] = None):
    def failed(err: Throwable): Fate = Fate.Failed(err, uncertain.isDefined)

  /** Keys to change together. `read`: they are read and judged before the first attempt */
  private final case class Batch(keys: Vector[Pending], read: Boolean):
    def halves(read: Boolean): List[Batch] = keys.grouped((keys.size + 1) / 2).toList.map(Batch(_, read))

  /** How a batch ended: with all of its keys settled, but for those it names here, and any left when it was stopped */
  private enum End:
    case Finished
    case Stopped
    case Halved(halves: List[Batch])
    case Failed(left: Vector[Pending], err: Throwable)

  private def idBytes(deleteId: UUID): ByteString = ByteString.copyFrom(uuid2byte(deleteId))

  /** The delete id of the attempt that put the tombstone, or the write id of the request that put the delete marker,
    * that the index holds as `bytes`. None for anything else
    */
  private def writtenBy(bytes: Array[Byte]): Option[ByteString] =
    Try(IndexValue.parseFrom(bytes)).toOption.flatMap: value =>
      value.value.tombstone.map(_.deleteId).orElse(value.value.marker.map(_.writeId))

  /** What the policies of background work share: they count what became of the keys */
  private abstract class Counting(guarding: Transaction ?=> Unit, goOn: () => Future[Boolean]) extends Policy:
    @volatile private var counts = Result(0, 0, Vector.empty, stopped = false)

    def result: Result = counts

    def site: String = "object.bulkDelete"

    def settled(key: String, fate: Fate): Unit =
      counts = fate match
        case Fate.Deleted => counts.copy(deleted = counts.deleted + 1)
        case Fate.Spared => counts.copy(spared = counts.spared + 1)
        case Fate.GivenUp => counts.copy(failed = counts.failed :+ key)
        // The call fails, and its result with it. Nothing is set aside
        case _: Fate.Failed | _: Fate.SetAside => counts

    override def guard(using Transaction): Unit = guarding

    override def proceed(): Future[Boolean] = goOn()

  /** The policy of `BulkDelete.delete`, which has its contract */
  private final class Judged(described: BucketRecord, isWanted: (String, IndexValue.ObjectEntry) => Boolean,
                             guarding: Transaction ?=> Unit, goOn: () => Future[Boolean])
      extends Counting(guarding, goOn):
    def record(): Future[BucketRecord] = Future.successful(described)

    def wanted(key: String, current: Option[Held]): VersionChange = DeleteCurrent

    override def leavesVersions: Boolean = true

    /** A key with versions, or damaged, is left */
    def judge(record: BucketRecord, key: String, view: KeyView, previous: Option[Previous]): Decision =
      if VersionPlan.isStale(BucketVersioning.of(record), view) then
        Decision.Leave
      else if view.current.exists(_.damaged.isDefined) then
        scribe.error(s"The index entry of $key is damaged: it is not deleted")
        Decision.Leave
      else if previous.exists(_.unchanged) || view.current.flatMap(_.value.value.entry).exists(isWanted(key, _)) then
        Decision.Do(DeleteCurrent)
      else
        Decision.Leave

  /** The policy of `BulkDelete.change`, which has its contract, for the batch `changes`. `latest` reads the bucket's
    * record, and `isSame` tells whether it is of the bucket that the call began with
    */
  private final class Changing(changes: Map[String, KeyChange], latest: () => Future[BucketRecord],
                               isSame: BucketRecord => Boolean, isWanted: (KeyChange, KeyView) => Boolean,
                               guarding: Transaction ?=> Unit, goOn: () => Future[Boolean])
      extends Counting(guarding, goOn):
    /** The keys whose versions are gone since an attempt of unknown outcome was to remove them */
    @volatile private var gone = Set.empty[String]

    def record(): Future[BucketRecord] = latest()

    def wanted(key: String, current: Option[Held]): VersionChange = changes(key).change

    def judge(record: BucketRecord, key: String, view: KeyView, previous: Option[Previous]): Decision =
      val asked = changes(key)
      // One known to be made is not made again: there may be another version by now that `isWanted` would take
      if !isSame(record) || previous.exists(_.proven) then
        Decision.Leave
      else if !Target(record, view, asked.change).isNeeded then
        if asked.change.isInstanceOf[VersionChange.Remove] && previous.exists(_.uncertain) then
          gone += key
        Decision.Leave
      else if isWanted(asked, view) then
        Decision.Do(asked.change)
      else
        Decision.Leave

    override def settled(key: String, fate: Fate): Unit =
      super.settled(key, if fate == Fate.Spared && gone(key) then Fate.Deleted else fate)

/** Deletes at many keys of a bucket: the bulk form of `ObjectStore.delete`, of objects and of versions. One engine does
  * it, which reports what became of each key, and a `Policy` decides what differs between its callers: `deleteKeys`
  * starts from keys, `change`, for background work, from changes, and `delete`, also for that, from entries already
  * judged. What becomes of the versions of a key is `VersionPlan`'s to decide. Whatever is deleted is deleted only at
  * the revision at which it was judged
  */
class BulkDelete(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore):
  import BulkDelete.*

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Deletes `items` (their keys distinct) of the bucket `bucket`, which `record` describes, in batches of `batch` (at
    * most `MaxBatch`), one after another, as `Engine` says. The first attempt at a batch goes by the items as given,
    * without a read. `guard` stages what every transaction must hold besides.
    *
    * After a failed transaction `proceed` is asked first: false ends the call. Of the keys then read again, one at its
    * revision is tried again, and an object changed since is deleted as it is now if `wanted` says so. Anything else
    * is spared, a damaged entry included, unless it is proven that an attempt deleted the item. A single item is given
    * up on, and logged, after `ItemAttempts`.
    *
    * Only for a bucket whose versioning was never set: it knows no versions. If `record` says that it was, every item
    * is spared at once, and so is an item, or an object found in its place, that has a version. Nothing sees to it that
    * `record` is not out of date but `guard`, which must fail once versioning was set after `record` was read: an item
    * from before that is the null version by then.
    *
    * Fails with the failure of `proceed` or of such a read, and with `BucketRegistry.answeringGone`'s error if a
    * transaction finds the bucket gone; what was deleted before stays so. A read of a bucket that is gone finds
    * nothing, so its items may also count as spared
    */
  def delete(bucket: String, record: BucketRecord, items: Vector[Item], batch: Int = MaxBatch)
            (wanted: (String, IndexValue.ObjectEntry) => Boolean, guard: Transaction ?=> Unit,
             proceed: () => Future[Boolean]): Future[Result] =
    require(batch > 0 && batch <= MaxBatch, s"a batch of $batch")
    val (versioned, known) =
      if BucketVersioning.of(record).isVersioningNever then items.partition(_.entry.version.isDefined)
      else (items, Vector.empty)
    val policy = new Judged(record, wanted, guard, proceed)
    versioned.foreach(item => policy.settled(item.key, Fate.Spared))
    val batches = known.grouped(batch).toList.map: some =>
      Batch(some.map(item => Pending(item.key, Some(targetOf(item, record)))), read = false)
    new Engine(bucket, policy).run(batches).map: finished =>
      policy.result.copy(stopped = !finished)

  private def targetOf(item: Item, record: BucketRecord): Target =
    val held = Held(IndexValue().withEntry(item.entry), item.revision)
    Target(record, KeyView(Some(held), Some(item.revision), Map.empty, None), DeleteCurrent)

  /** Makes `changes`, deletions, in the bucket `bucket`, whose versioning may have been set: for background work. They
    * go in batches of up to `MaxBatch` versions, one after another and in order, as `Engine` says; the changes of one
    * key, of which there may be several, go in different ones. No change may be of more versions than that.
    *
    * Every key is read and judged before the first attempt at it, and again after a failed one: `wanted` is given the
    * change and the key as it is then, and false leaves it. It must look where the versions are by now: one that was
    * archived may have become current. A version that is gone, or a change of which nothing is left, is not asked
    * about, and spared, or counted as deleted once an attempt of unknown outcome was to remove it. A change that such
    * an attempt is known to have made is not made again. The view of a key damaged is judged like others. `guard`
    * stages what every transaction must hold besides.
    *
    * After a failed transaction `proceed` is asked first: false ends the call. A change is given up on, and logged,
    * after `ItemAttempts` alone. A bucket created again under the name since the first read is left alone: its keys
    * are spared. That it is the bucket the caller judged is for `guard` to see to.
    *
    * Fails with the failure of `proceed` or of a read, and with NoSuchBucket or OperationAborted if the bucket is gone
    * or being deleted; what was changed before stays so
    */
  def change(bucket: String, changes: Vector[KeyChange])
            (wanted: (KeyChange, KeyView) => Boolean, guard: Transaction ?=> Unit,
             proceed: () => Future[Boolean]): Future[Result] =
    changes.foreach(change => require(change.size <= MaxBatch, s"a change of ${change.size} versions"))
    @volatile var first: Option[ByteString] = None

    def isSame(record: BucketRecord): Boolean =
      if first.isEmpty then
        first = Some(record.creationId)
      first.contains(record.creationId)

    def next(left: Vector[KeyChange], before: Result): Future[Result] =
      if left.isEmpty then
        Future.successful(before)
      else
        val batch = firstBatch(left)
        val policy = new Changing(batch.map(change => change.key -> change).toMap, () => objects.recordNow(bucket),
          isSame, wanted, guard, proceed)
        new Engine(bucket, policy).run(List(Batch(batch.map(change => Pending(change.key)), read = true))).flatMap:
          finished =>
            val made = policy.result
            val all = Result(before.deleted + made.deleted, before.spared + made.spared, before.failed ++ made.failed,
              stopped = !finished)
            if finished then next(left.drop(batch.size), all) else Future.successful(all)

    next(changes, Result(0, 0, Vector.empty, stopped = false))

  /** The most of the first of `changes` that one batch takes, at least one: no key twice */
  private def firstBatch(changes: Vector[KeyChange]): Vector[KeyChange] =
    val sizes = changes.scanLeft(0)(_ + _.size).tail
    val fitting = sizes.takeWhile(_ <= MaxBatch).size
    val repeated = changes.take(fitting).map(_.key).zipWithIndex.groupMap(_._1)(_._2).values.flatMap(_.lift(1))
    changes.take(repeated.minOption.getOrElse(fitting))

  /** Does what `policy` says at `keys`, distinct and at most `MaxBatch`, of the bucket `bucket`, as one batch, which
    * is read before the first attempt (`Engine`). Completes once every key is settled, or once `policy` stopped it.
    * Fails with the failure of the policy's `record` or `proceed`, of a read unless `setsAside`, and with
    * `BucketRegistry.answeringGone`'s error if a transaction finds the bucket gone; the keys not settled by then are
    * settled as `Failed` first
    */
  private[objects] def deleteKeys(bucket: String, keys: Vector[String], policy: Policy): Future[Unit] =
    require(keys.size <= MaxBatch, s"a batch of ${keys.size}")
    new Engine(bucket, policy).run(List(Batch(keys.map(Pending(_)), read = true))).map(_ => ())

  /** One call's changes at batches of keys of the bucket `bucket`, one after another.
    *
    * One transaction makes a batch's changes, as `VersionStore.stage` says, each by the view of its key that it was
    * judged by: what it writes over or removes it requires at the revisions read (the pins), and the tombstones, all of
    * one delete id, and the data that nothing names any more are queued for cleanup. As for a single delete, the bucket
    * is guarded, live and the same, only if there is a delete marker among what it writes. The policy's `guard` stages
    * what every transaction must hold besides. A batch that would move more than `MaxMovedBytes` is halved before it is
    * tried.
    *
    * After a failed transaction, whether it aborted or its outcome is unknown, the policy's `proceed` is asked, and the
    * batch's keys are read (settled) and judged again, by the bucket's record as it is then. After `BatchAttempts`
    * failures the batch is halved, and a single key is set aside after `AsideAttempts`, or given up on, and logged,
    * after `ItemAttempts`. The client's retry strategy spaces the attempts.
    *
    * A key found to have versions, where the record says that versioning was never set, says that the record is out of
    * date: it is read again, and the keys by it, which is no failure. If it still says so it is damaged, and the key is
    * set aside or given up on at once, the others going on.
    *
    * Every attempt has a delete id of its own, which is the write id of its markers too. So a tombstone or a marker
    * tells which attempt wrote it, and as an attempt makes all of its changes or none, it proves each of them made,
    * whatever is there now. And an object written after such an attempt, and deleted by a later one, gets a tombstone
    * that the earlier one's purge, due sooner, leaves alone
    */
  private final class Engine(bucket: String, policy: Policy):
    /** The delete ids of the tombstones, and the write ids of the markers, read so far: those of this call's attempts
      * among them are of ones that committed
      */
    @volatile private var idsSeen = Set.empty[ByteString]

    private val versions = objects.versions

    /** Settles every key of `batches`, in order. Answers false if the policy stopped it. If it fails, every key left
      * was settled as `Failed`
      */
    def run(batches: List[Batch]): Future[Boolean] = batches match
      case Nil => Future.successful(true)
      case batch :: others =>
        attemptAll(batch).flatMap:
          case End.Finished => run(others)
          case End.Stopped => Future.successful(false)
          case End.Halved(halves) => run(halves ::: others)
          case End.Failed(left, err) =>
            (left ++ others.flatMap(_.keys)).foreach(pending => policy.settled(pending.key, pending.failed(err)))
            Future.failed(err)

    /** Attempts at `batch` until it is done, stopped, or has failed too often. Never fails */
    private def attemptAll(batch: Batch): Future[End] =
      @volatile var left = batch.keys
      @volatile var read = batch.read
      @volatile var failures = 0
      @volatile var ended: Option[End] = None

      // `ended` is only acted on by the next attempt, which the retry strategy delays: so what follows this batch, its
      // halves above all, is spaced from the failure too
      def onFailure(err: Throwable): Future[Unit] = err match
        case gone: S3Error => Future.failed(StopRetrying(gone))
        case _ =>
          failures += 1
          read = true
          err match
            case _: TransactionOutcomeUnknown =>
              left = left.map: p =>
                p.copy(uncertain = p.attempts.headOption.map(_.uncertain(p.uncertain)).orElse(p.uncertain))
            case _ => ()
          Future.delegate(policy.proceed()).transform:
            case Failure(e) => Failure(StopRetrying(e))
            case Success(false) =>
              ended = Some(End.Stopped)
              Success(())
            case Success(true) =>
              if left.size > 1 && failures >= BatchAttempts then
                ended = Some(End.Halved(Batch(left, read = true).halves(read = true)))
              else if left.size == 1 && failures >= (if policy.setsAside then AsideAttempts else ItemAttempts) then
                settleFailing(left.head, err)
                left = Vector.empty
                ended = Some(End.Finished)
              Success(())

      /** Reads and judges the keys, if they must be */
      def current(): Future[Unit] =
        if !read then
          Future.unit
        else
          Future.delegate(judged(left)).transform:
            case Failure(e) => Failure(StopRetrying(e))
            case Success(outcomes) =>
              left = outcomes.collect { case Right(pending) => pending }
              read = false
              outcomes.foreach:
                case Left((pending, Right(attempt))) => settleDeleted(pending.key, attempt)
                case Left((pending, Left(fate))) => policy.settled(pending.key, fate)
                case Right(_) => ()
              Success(())

      def attempt(): Future[End] =
        current().flatMap: _ =>
          if left.isEmpty then
            Future.successful(End.Finished)
          else
            val deleteId = UUID.randomUUID()
            val now = System.currentTimeMillis()
            val attempts = left.map(p => p.key -> planned(p.target.get, deleteId, now))
            if left.size > 1 && attempts.map((key, attempt) => attempt.movedBytes(key)).sum > MaxMovedBytes then
              // As they were just judged
              Future.successful(End.Halved(Batch(left, read = false).halves(read = false)))
            else
              left = left.zip(attempts).map { case (p, (_, attempt)) => p.copy(attempts = attempt :: p.attempts) }
              commit(attempts, deleteId, now).map: _ =>
                left = Vector.empty
                attempts.foreach((key, attempt) => settleDeleted(key, attempt))
                End.Finished

      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting(policy.site)(onFailure)):
        ended.fold(attempt())(Future.successful)
      .recover:
        case err => End.Failed(left, err)

    /** Settles a key that failed too often alone, the last time with `err` */
    private def settleFailing(pending: Pending, err: Throwable): Unit =
      if policy.setsAside then
        policy.settled(pending.key, Fate.SetAside(pending.uncertain))
      else
        scribe.error(s"Object ${pending.key} of bucket $bucket could not be deleted in $ItemAttempts attempts", err)
        policy.settled(pending.key, Fate.GivenUp)

    private def settleDeleted(key: String, attempt: Attempt): Unit =
      policy.committed(key, attempt)
      policy.settled(key, Fate.Deleted)

    /** An attempt at `target`, made at `now` */
    private def planned(target: Target, deleteId: UUID, now: Long): Attempt =
      val change = target.change match
        case VersionChange.Delete(_, _) => VersionChange.Delete(Buckets.owner(bucket, target.record), deleteId)
        case other => other
      Attempt(target, versions.planOf(target.record, target.view, change, now), deleteId)

    /** What a read made of a key: settled, by the attempt that is known to have committed if that is it, or to be tried
      */
    private type Outcome = Either[(Pending, Either[Fate, Attempt]), Pending]

    /** Reads `keys` and judges each: its fate, or what the next attempt is to do */
    private def judged(keys: Vector[Pending]): Future[Vector[Outcome]] =
      policy.record().flatMap(judgedBy(_, keys))

    private def judgedBy(record: BucketRecord, keys: Vector[Pending]): Future[Vector[Outcome]] =
      for
        (held, unread) <- readAll(buckets.indexTree(bucket, record, deadlinePerRead = true), keys.map(_.key))
        index = keys.map(_.key).filterNot(unread.contains).map(key => key -> held.get(IndexEntries.indexKey(key)))
        views <- versions.views(bucket, record, index, policy.readLanes)(policy.wanted)
        failed = unread ++ views.collect { case (key, Failure(err)) => key -> err }
        _ = if !policy.setsAside then failed.values.headOption.foreach(err => throw err)
        seen = views.collect { case (key, Success(view)) => key -> view }
        stale =
          if policy.leavesVersions then Set.empty[String]
          else seen.collect { case (key, view) if VersionPlan.isStale(BucketVersioning.of(record), view) => key }.toSet
        latest <- if stale.isEmpty then Future.successful(record) else policy.record()
        isLasting = latest.creationId == record.creationId && BucketVersioning.of(latest).isVersioningNever
        outcomes <-
          if stale.nonEmpty && !isLasting then
            judgedBy(latest, keys)
          else
            // All of them before any key is judged: what one holds tells of the others
            idsSeen ++= held.values.flatMap(vs => writtenBy(vs.value.bytes))
            Future.successful(keys.map: pending =>
              seen.get(pending.key) match
                case None => ofUnread(pending, failed(pending.key))
                case Some(_) if stale(pending.key) => ofDamagedRecord(pending)
                case Some(view) => judgedAs(record, pending, view))
      yield
        outcomes

    /** An attempt at the key of `pending` that is known to have committed, by what was read so far */
    private def proven(pending: Pending): Option[Attempt] =
      pending.attempts.find(attempt => idsSeen(idBytes(attempt.deleteId)))

    private def left(pending: Pending, fate: Fate): Outcome = Left(pending -> proven(pending).toRight(fate))

    private def ofUnread(pending: Pending, err: Throwable): Outcome =
      left(pending, if pending.uncertain.isDefined then pending.failed(err) else Fate.SetAside(None))

    /** The key has versions, and the bucket's record says for good that it never had versioning */
    private def ofDamagedRecord(pending: Pending): Outcome =
      scribe.error(s"The record of bucket $bucket says that it never had versioning, and ${pending.key} has " +
        "versions: it is not deleted with others")
      left(pending, if policy.setsAside then Fate.SetAside(pending.uncertain) else Fate.GivenUp)

    /** What `tree` holds at `keys`, and the failures of those that could not be read, which fail it unless the policy
      * sets such keys aside. The keys are read in `readLanes` runs of neighbours at once
      */
    private def readAll(tree: TieredKeyValueList, keys: Vector[String])
        : Future[(Map[Key, ValueState], Map[String, Throwable])] =
      val size = math.max(1, (keys.size + policy.readLanes - 1) / policy.readLanes)
      val lanes = keys.sortBy(IndexEntries.indexKey)(using ByteArrayKeyOrdering).grouped(size).toVector
      Future.traverse(lanes): lane =>
        Future.delegate(read(tree, lane.map(IndexEntries.indexKey))).map((_, Map.empty[String, Throwable])).recover:
          case err if policy.setsAside =>
            scribe.warn(s"${lane.size} keys of bucket $bucket, from ${lane.head} on, could not be read: each " +
              "is set aside, unless an earlier attempt at it settles it", err)
            (Map.empty[Key, ValueState], lane.map(_ -> err).toMap)
      .map: reads =>
        (reads.flatMap(_._1).toMap, reads.flatMap(_._2).toMap)

    private def judgedAs(record: BucketRecord, pending: Pending, view: KeyView): Outcome =
      val previous = pending.target.map: target =>
        Previous(target.record, target.writeId, unchanged = view.indexRevision == target.view.indexRevision,
          uncertain = pending.uncertain.isDefined, proven = proven(pending).isDefined, unknown = pending.uncertain)
      policy.judge(record, pending.key, view, previous) match
        case Decision.Do(change) =>
          val target = change match
            case VersionChange.Remove(ids) => Target(record, view.leaving(ids), change)
            case _ => Target(record, view, change)
          if target.isNeeded then Right(pending.copy(target = Some(target))) else left(pending, Fate.Spared)
        case Decision.Leave => left(pending, Fate.Spared)
        case Decision.SetAside => left(pending, Fate.SetAside(pending.uncertain))

    /** The transaction of `attempts`, each at another key, all in the bucket as one record describes it */
    private def commit(attempts: Vector[(String, Attempt)], deleteId: UUID, now: Long): Future[Unit] =
      val record = attempts.head._2.target.record
      val plans = attempts.map((key, attempt) => (key, attempt.target.view, attempt.plan))
      val isPinned = plans.exists((_, view, plan) =>
        plan.remove.nonEmpty || (plan.index.isDefined && view.indexRevision.isDefined))
      client.transact: tx =>
        given Transaction = tx
        buckets.answeringGone(bucket, record):
          policy.guard
          for
            // A marker makes the bucket non-empty
            live <-
              if plans.exists(_._3.written.isDefined) then buckets.prepareGuardSame(bucket, record)
              else Future.successful(record)
            cleanups <- versions.stage(bucket, live, plans, deleteId, now)
            _ = if !isPinned then tx.replaySafe("tombstones: a key is absent only after its replay window closed")
            _ <- objects.prepareCleanups(cleanups)
            _ <- prepared(attempts.map(_._1))
          yield ()

  /** The read of a run of neighbouring keys: a seam for tests */
  private[objects] def read(tree: TieredKeyValueList, keys: Seq[Key]): Future[Map[Key, ValueState]] = held(tree, keys)

  /** Called once a batch is staged, before its commit: a seam for tests */
  private[amoebas3] def prepared(keys: Seq[String]): Future[Unit] = Future.unit
