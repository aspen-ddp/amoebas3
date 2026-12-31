package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, BucketVersioning}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.KeyValueListNode
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}

import java.time.Instant
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** The reads of the versions of a bucket's keys, in its index and its versions tree: what `VersionPlan` needs to know
  * of a key, and the version that a request names. Goes through the seams of `store` where they are
  */
private[amoebas3] class VersionReads(gateway: Gateway, buckets: BucketRegistry, store: ObjectStore):
  import ObjectStore.HeldEntry
  import VersionStore.{answers, targetOf, Named, Target}

  private given ExecutionContext = gateway.service.client.clientContext

  /** What `VersionPlan` needs to know of `key`, in the bucket `record` describes, for `change`. Settled reads: the
    * index first, then the archived versions `VersionPlan.needs` asks for. The index key may change between them: a
    * plan that goes by its value requires it unchanged
    */
  def view(name: String, record: BucketRecord, key: String, change: VersionChange): Future[KeyView] =
    store.confirmHeld(name, record, IndexEntries.indexKey(key)).flatMap(viewOver(name, record, key, change, _))

  /** `view`, where a settled read of the index found `held` */
  private[amoebas3] def viewOver(name: String, record: BucketRecord, key: String, change: VersionChange,
                                 held: Option[ValueState]): Future[KeyView] =
    viewOf(name, record, key, change, currentOf(key, held), held.map(_.revision))

  /** `view`, where a settled read of the index found the current version `current`, and `revision` */
  private[objects] def viewOf(name: String, record: BucketRecord, key: String, change: VersionChange,
                              current: Option[Held], revision: Option[ObjectRevision]): Future[KeyView] =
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
      KeyView(current, revision, archived, next)

  /** The versions that `change` removes for good */
  private[objects] def removed(change: VersionChange): Set[VersionId] = change match
    case VersionChange.Remove(ids) => ids
    case _ => Set.empty

  /** The newest archived version of `key` that `change` leaves */
  private[objects] def newestLeft(name: String, record: BucketRecord, key: String,
                                  change: VersionChange): Future[Option[(VersionId, Held)]] =
    walk(name, record, key, VersionPlan.Needs(Set.empty, next = true), removed(change)).map(_._2)

  /** The current version, where a settled read of the index found `held` */
  private[amoebas3] def currentOf(key: String, held: Option[ValueState]): Option[Held] =
    held.map(vs => Held.read(key, vs.value.bytes, vs.revision)).filterNot(_.value.value.isTombstone)

  /** Those of the archived versions `ids` of `key` that are there */
  private[objects] def lookUp(name: String, record: BucketRecord, key: String, ids: Set[VersionId])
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
  private[objects] def walk(name: String, record: BucketRecord, key: String, needs: VersionPlan.Needs,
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
      case None => readIndex(name, record, key).map(currentObject(record, key, _))
      case Some(asked) => readNamed(name, record, key, asked)(_ => ())

  /** `read` of the current version, where a settled read of the index found `held` */
  private[amoebas3] def currentObject(record: BucketRecord, key: String, held: Option[ValueState]): HeldEntry =
    held.map(vs => (IndexEntries.parse(vs.value.bytes), vs.revision)) match
      case Some((value, revision)) if value.value.isEntry =>
        HeldEntry(record, value, revision, Place.Index)
      case Some((value, _)) if value.value.isMarker =>
        throw S3Error.NoSuchKey(key, marker = Some(Versions.shownId(value)))
      case _ => throw S3Error.NoSuchKey(key)

  /** `read` of the version that `asked` names, `check` being that of `find` */
  private[amoebas3] def readNamed(name: String, record: BucketRecord, key: String, asked: String)
                                 (check: Option[ValueState] => Unit): Future[HeldEntry] =
    for
      named <- Named.parse(asked)
      found <- find(name, record, key, named, check): (_, target) =>
        target match
          case Target.Current(held) => Future.successful(Some(held -> Place.Index))
          case Target.Archived(id) =>
            lookUp(name, record, key, Set(id)).map(_.get(id).filter(answers(named, _)).map(_ -> Place.Archive(id)))
    yield
      val (held, place) = found.getOrElse(throw S3Error.NoSuchVersion(key, asked))
      val value = held.readable
      value.value.marker.foreach: marker =>
        throw S3Error.DeleteMarkerRead(asked, Instant.ofEpochMilli(marker.createdMillis))
      HeldEntry(record, value, held.revision, place)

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
    * may be the version asked for, which nobody can tell, and the client must not be told that there is none.
    *
    * `check` is given what the index read of each start found, also if that alone shows that there is no such version,
    * and stops the search by throwing
    */
  private[amoebas3] def find[T](name: String, record: BucketRecord, key: String, named: Named,
                                check: Option[ValueState] => Unit = _ => ())
                               (look: (Option[ValueState], Target) => Future[Option[T]]): Future[Option[T]] =
    readIndex(name, record, key).flatMap: held =>
      check(held)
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
            result <- if moved then find(name, record, key, named, check)(look) else Future.successful(found)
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
