package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, BucketVersioning}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.ByteArrayKeyOrdering

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** Reads the versions of many keys at once, as `store` does those of one */
private[objects] final class VersionViews(buckets: BucketRegistry, store: VersionStore)(using ExecutionContext):
  import store.reads.{currentOf, indexRead, newestLeft, removed, walk}

  /** The `VersionReads.view` of each of several keys, or why its reads failed. `index` is what a settled read of the
    * index found at each, and `change` says, by the current version, what the view of a key is for: it is called
    * again if the key is read again. Archived versions looked up by their ids are read together, `lanes` runs of
    * neighbours at once, and as many keys are walked at once.
    *
    * A version that a `Remove` names and that is not in its view is not there, as `VersionReads.find` has it: the
    * index is read again for the keys that lack one, together, and a key where the version may have become current
    * since is viewed anew. Only under a current value of an unknown version, which is then unchanged, nobody can tell
    */
  def views(name: String, record: BucketRecord, index: Vector[(String, Option[ValueState])],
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
    * holds `now`, or be named by it: as `VersionReads.find` says. A key without a current version has none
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
      // A tree that cannot be had fails the keys that need it, not the others
      val tree = Try(buckets.versionsTree(name, record, deadlinePerRead = true))
      val sorted = ids.map((key, id) => (VersionId.treeKey(key, id), key, id)).sortBy(_._1)(using ByteArrayKeyOrdering)
      val runs = sorted.grouped(math.max(1, (sorted.size + lanes - 1) / lanes)).toVector
      Future.traverse(runs): run =>
        Future.delegate(BulkDelete.held(tree.get, run.map(_._1))).transform: outcome =>
          Success(run.map((treeKey, key, id) => (key, id, outcome.map(_.get(treeKey)))))
      .map: read =>
        read.flatten.groupMap(_._1)((_, id, held) => id -> held).map: (key, found) =>
          key -> Try(found.flatMap((id, held) => held.get.map(vs => id -> Held.read(key, vs.value.bytes, vs.revision)))
            .toMap)
