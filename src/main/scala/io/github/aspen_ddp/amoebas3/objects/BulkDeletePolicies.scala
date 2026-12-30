package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.aspen.client.Transaction

import scala.concurrent.Future

/** The policies of `BulkDelete` for background work */
private[objects] object BulkDeletePolicies:
  import BulkDelete.{Attempt, Decision, DeleteCurrent, Fate, KeyChange, Policy, Previous, Result, Target}

  /** What the policies of background work share: they count what became of the keys */
  abstract class Counting(guarding: Transaction ?=> Unit, goOn: () => Future[Boolean]) extends Policy:
    @volatile private var counts = Result(0, 0, Vector.empty, stopped = false)

    def result: Result = counts

    def site: String = "object.bulkDelete"

    override def committed(key: String, attempt: Attempt): Unit = countRemoved(attempt.target.removals.size)

    protected def countRemoved(versions: Int): Unit = counts = counts.copy(removed = counts.removed + versions)

    def settled(key: String, fate: Fate): Unit =
      counts = fate match
        case Fate.Deleted => counts.copy(deleted = counts.deleted + 1)
        case Fate.Spared => counts.copy(spared = counts.spared + 1)
        case Fate.GivenUp => counts.copy(failed = counts.failed :+ key)
        // The call fails, and its result with it. Nothing is set aside
        case _: Fate.Failed | _: Fate.SetAside => counts

    override def guard(using Transaction): Unit = guarding

    override def proceed(): Future[Boolean] = goOn()

  /** The policy of `BulkDelete.delete`, which has its contract. `isStale` tells whether `described` is out of date for
    * the key of a view (`VersionStore.isStale`)
    */
  final class Judged(described: BucketRecord, isWanted: (String, IndexValue.ObjectEntry) => Boolean,
                     isStale: KeyView => Boolean, guarding: Transaction ?=> Unit, goOn: () => Future[Boolean])
      extends Counting(guarding, goOn):
    def record(): Future[BucketRecord] = Future.successful(described)

    def wanted(key: String, current: Option[Held]): VersionChange = DeleteCurrent

    override def leavesVersions: Boolean = true

    /** A key with versions or a lock, or damaged, is left */
    def judge(record: BucketRecord, key: String, view: KeyView, previous: Option[Previous]): Decision =
      if isStale(view) then
        Decision.Leave
      else if view.current.exists(_.damaged.isDefined) then
        scribe.error(s"The index entry of $key is damaged: it is not deleted")
        Decision.Leave
      else if previous.exists(_.unchanged) || view.current.flatMap(_.value.value.entry).exists(isWanted(key, _)) then
        Decision.Do(DeleteCurrent)
      else
        Decision.Leave

  /** The policy of `BulkDelete.change`, which has its contract, for the batch `changes`. `latest` reads the bucket's
    * record, and `isSame` tells whether it is of the bucket that the caller judged
    */
  final class Changing(changes: Map[String, KeyChange], latest: () => Future[BucketRecord],
                       isSame: BucketRecord => Boolean, isWanted: (KeyChange, KeyView) => Boolean,
                       guarding: Transaction ?=> Unit, goOn: () => Future[Boolean])
      extends Counting(guarding, goOn):
    /** The keys whose versions are gone since attempts of unknown outcome were to remove them, and how many */
    @volatile private var gone = Map.empty[String, Int]

    def record(): Future[BucketRecord] = latest()

    def wanted(key: String, current: Option[Held]): VersionChange = changes(key).change

    def judge(record: BucketRecord, key: String, view: KeyView, previous: Option[Previous]): Decision =
      val asked = changes(key)
      // One known to be made is not made again: there may be another version by now that `isWanted` would take
      if !isSame(record) || previous.exists(_.proven) then
        Decision.Leave
      else if !Target(record, view, asked.change).isNeeded then
        noteGone(key, view, previous)
        Decision.Leave
      else if isWanted(asked, view) then
        Decision.Do(asked.change)
      else
        Decision.Leave

    /** With nothing left but what is locked the key is spared, though an attempt may have removed the rest */
    override def kept(key: String, view: KeyView, ids: Set[VersionId], previous: Option[Previous]): Unit =
      changes(key).change match
        case VersionChange.Remove(asked) if (asked & idsOf(view)) == ids => noteGone(key, view, previous)
        case _ => ()

    private def idsOf(view: KeyView): Set[VersionId] =
      view.archived.keySet ++ view.current.map(held => Versions.idOf(held.value))

    /** Notes how many of the versions that attempts of unknown outcome were to remove are not in `view`, if any */
    private def noteGone(key: String, view: KeyView, previous: Option[Previous]): Unit =
      val missing = previous.flatMap(_.unknown).toList.flatMap(_.all).flatMap(_.removed).map(_.id).toSet -- idsOf(view)
      if missing.nonEmpty then gone += key -> missing.size

    override def settled(key: String, fate: Fate): Unit =
      gone.get(key).filter(_ => fate == Fate.Spared) match
        case Some(versions) =>
          countRemoved(versions)
          super.settled(key, Fate.Deleted)
        case None => super.settled(key, fate)
