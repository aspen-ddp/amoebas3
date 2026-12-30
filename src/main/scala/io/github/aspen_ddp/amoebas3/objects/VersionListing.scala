package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.tree.TreeListing
import io.github.aspen_ddp.asyncs3.storage.{Listed, ListedVersion, Listing, ListingPage, ListObjectVersionsRequest,
  ListObjectVersionsResult, VersionIds}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key}

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import scala.concurrent.{ExecutionContext, Future}

/** A page of ListObjectVersions: of each key the current version, from the bucket's index, and then the archived ones,
  * from its versions tree, newest first. The library's pager decides what is listed.
  *
  * There is no snapshot of both trees. Settled reads of three kinds follow each other: a page of the index, the same
  * range of keys in the versions tree, and the index again at the keys that may have archived versions. What was
  * current at the first read is listed as that, and of the archived versions those older than it. So a version archived
  * in between is listed once, and one written in between not at all. Only one that became current again in between can
  * be missed, which gives the key a new last promotion, or a null version that another replaced, which the current
  * version then names no more. And two null versions can be found one under the other, if the first was deleted for
  * good in between. Such a key is read again by itself, in the same three steps: until no version may have been missed
  * under the read (`mayHaveMissed`), but only once for two null versions.
  *
  * A page ends while others keep writing its keys. A write takes over the last promotion, and at most once drops the
  * name of the null version, until the bucket's versioning is set again, so it is no reason to read a key again more
  * than once; and versions written meanwhile are in front of where the walk of a key's versions has come. A key is read
  * again and again only while somebody deletes its current version for good each time, and a page only while all it
  * found is deleted. For two null versions a key is read again once at most (`foundTwoNulls`): damage can leave two for
  * good, and any write may then change the key under each read.
  *
  * Two null versions that stay are both listed, as `null`. A marker `null` goes on after the one that the current
  * version is or names, so a page that ends on another gives the id under which that one is archived as its marker.
  * Every page then goes on after the one before, and no version is left out.
  *
  * What does not parse is listed as an empty object, by an id that deletes it. An archived version has it in its key,
  * and keeps it when it becomes current; if the current version names it as the null version, that is `null`. A value
  * that was damaged in the index is `null`, whatever version it was. An archived null version under such a current one
  * is then not reachable, and not listed: with two entries of the id `null` in one key a listing could not tell where
  * to go on. A page that lists the damaged one ends before the null version under it. So who deletes what each page
  * lists, before asking for the next, is given that version then; who does not is never given it
  */
private[amoebas3] class VersionListing(buckets: BucketRegistry, versions: VersionStore)(using ExecutionContext):
  import VersionListing.*
  import VersionStore.Named

  /** The page that `r` asks for, of its bucket, which `record` describes. Fails InvalidArgument for a version id marker
    * that is no id
    */
  def page(record: BucketRecord, r: ListObjectVersionsRequest): Future[ListObjectVersionsResult] =
    r.afterVersionId.fold(Future.successful(None))(Named.parse(_).map(Some(_))).flatMap: id =>
      pageAfter(record, r, r.afterKey.zip(id))

  /** `page`, after the version `marker` names, if given, else after all of `r.afterKey` */
  private def pageAfter(record: BucketRecord, r: ListObjectVersionsRequest,
                        marker: Option[(String, Named)]): Future[ListObjectVersionsResult] =
    val page = new Page(r, after = if marker.isDefined then None else r.afterKey)

    // What follows the marker within its key
    val within = marker match
      case Some((key, named)) if !page.done && key.startsWith(r.prefix) =>
        versionsOf(r.bucket, record, key, Some(named), page.left + 1).map(page.add(key, _))
      case _ => Future.unit

    within.flatMap(_ => if page.done then Future.unit else addKeys(record, r, page, marker.map(_._1)))
      .flatMap: _ =>
        // Nothing to go on after: all that the page found was deleted meanwhile
        if page.isVain then pageAfter(record, r, marker)
        else Future.successful(page.result)

  /** Adds the keys that follow `past`, or those that `page` starts with */
  private def addKeys(record: BucketRecord, r: ListObjectVersionsRequest, page: Page,
                      past: Option[String]): Future[Unit] =
    val limit = math.max(page.left, 1)
    val pager = page.pagerOf[Held](limit)
    val start = past.fold(pager.startBytes): key =>
      val next = page.lastGroup.fold(key.getBytes(UTF_8) :+ 0.toByte)(Listing.successorBytes)
      if compare(next, pager.startBytes) > 0 then next else pager.startBytes

    def current(key: Key, vs: ValueState): Option[(String, Held)] =
      val objectKey = new String(key.bytes, UTF_8)
      versions.reads.currentOf(objectKey, Some(vs)).map(objectKey -> _)

    for
      index <- TreeListing.page(buckets.indexTree(r.bucket, record, deadlinePerRead = true), pager, start, identity,
        None, current, indexWalkStarted)
      _ <- indexWalked()
      archived <- archivedOf(r.bucket, record, page, index.items, limit)
      _ <- versionsWalked()
      // Of a key past the last one walked nothing is known yet
      items = archived.nextAfter.fold(index.items): last =>
        index.items.takeWhile(item => Listing.Utf8Order.lteq(nameOf(item), last))
      asked = items.collect { case Listed.Entry(key, held) if mayHaveArchived(held) => IndexEntries.indexKey(key) }
      now <-
        if asked.isEmpty then Future.successful(Map.empty)
        else BulkDelete.held(buckets.indexTree(r.bucket, record, deadlinePerRead = true), asked)
      found = archived.items.collect { case Listed.Entry(key, Some(version)) => key -> version }.groupMap(_._1)(_._2)
      _ <- addItems(record, r.bucket, page, items, found, now)
    yield
      if index.truncated || archived.truncated then page.leaveOff()

  /** The archived versions of the keys of `items`, a page of the index, that are older than the current one, up to
    * `limit`: one walk, which passes over the groups of the page. None stands for a group
    */
  private def archivedOf(name: String, record: BucketRecord, page: Page, items: Vector[Listed[Held]], limit: Int)
      : Future[ListingPage[Option[Archived]]] =
    val asked = items.collect { case Listed.Entry(key, held) if mayHaveArchived(held) => key }
    if asked.isEmpty then
      Future.successful(ListingPage(Vector.empty, truncated = false))
    else
      val byName = new java.util.TreeMap[String, Listed[Held]](Listing.Utf8Order)
      items.foreach(item => byName.put(nameOf(item), item))

      def read(treeKey: Key, vs: ValueState): Option[(String, Option[Archived])] =
        val (key, id) = VersionId.keyParts(treeKey)
        // A key of a group comes after the group's name and before that of any other item
        Option(byName.floorEntry(key)).map(_.getValue).flatMap:
          case Listed.Entry(`key`, current) if placeOf(current).forall(isOlder(id, _)) =>
            Some(key -> Some(Archived.under(current, id, Held.read(key, vs.value.bytes, vs.revision))))
          case Listed.CommonPrefix(group) if key.startsWith(group) => Some(key -> None)
          case _ => None

      TreeListing.page(buckets.versionsTree(name, record, deadlinePerRead = true), page.pagerOf(limit, from = None),
        VersionId.keyStart(asked.head), VersionId.prefixStart, Some(VersionId.keyEnd(asked.last)), read,
        versionsWalkStarted)

  /** Adds `items`, a page of the index, to `page`: each key with those of the archived versions `found` that are its,
    * unless `now`, what the index held at the keys after that, shows that one may be missing: it is then read again
    */
  private def addItems(record: BucketRecord, name: String, page: Page, items: Vector[Listed[Held]],
                       found: Map[String, Vector[Archived]], now: Map[Key, ValueState]): Future[Unit] =
    def versionsAt(key: String, was: Held): Future[KeyVersions] =
      if !mayHaveArchived(was) then
        Future.successful(KeyVersions(Some(was), Vector.empty))
      else
        val archived = found.getOrElse(key, Vector.empty)
        versions.reads.currentOf(key, now.get(IndexEntries.indexKey(key))) match
          case None => Future.successful(KeyVersions.Gone)
          case Some(is) if mayHaveMissed(was, is) || foundTwoNulls(was, is, archived) =>
            versionsOf(name, record, key, None, page.left + 1, foundTwoNulls(was, is, archived))
          case _ => Future.successful(KeyVersions(Some(was), archived))

    items.grouped(ReadsAtOnce).foldLeft(Future.unit): (done, some) =>
      done.flatMap: _ =>
        if page.done then
          Future.unit
        else
          Future.traverse(some):
            case Listed.Entry(key, was) => versionsAt(key, was).map(all => () => page.add(key, all))
            case Listed.CommonPrefix(group) => Future.successful(() => page.addGroup(group))
          .map(_.foreach(add => add()))

  /** The versions of `key`, up to `limit` archived ones, which is not told, so that a caller asks for one more than it
    * takes: all, or those after the one that `after` names. That one need not be there, as its id says where it was;
    * but if it is the null version, and there is none, all are. `twoNullsSeen`: the key is read again as it had two
    * null versions, which is then no reason to do so once more
    */
  private def versionsOf(name: String, record: BucketRecord, key: String, after: Option[Named], limit: Int,
                         twoNullsSeen: Boolean = false): Future[KeyVersions] =
    /** What of the key follows `after`: whether `current` does, and the version whose archived elders do, None: all */
    def following(current: Held): (Boolean, Option[VersionId]) =
      val place = placeOf(current)
      after match
        case None => (true, place)
        // One of an unknown version was never archived, or it would have its id: no marker says that it is to come
        case Some(Named.Id(id)) =>
          if place.exists(isOlder(_, id)) then (true, place) else (false, Some(id))
        case Some(Named.Null) =>
          if current.isUnknown || Versions.isNull(current.value) then (false, place)
          else Versions.nullVersion(current.value).fold((true, place))(id => (false, Some(id)))

    versions.reads.readIndex(name, record, key).map(versions.reads.currentOf(key, _)).flatMap:
      case None => Future.successful(KeyVersions.Gone)
      case Some(was) =>
        val (isListed, from) = following(was)
        val current = Option.when(isListed)(was)
        if !mayHaveArchived(was) then
          Future.successful(KeyVersions(current, Vector.empty))
        else
          def read(treeKey: Key, vs: ValueState): Option[(String, Archived)] =
            val version = Archived.under(was, VersionId.keyParts(treeKey)._2,
              Held.read(key, vs.value.bytes, vs.revision))
            // Under a current one of an unknown version that is listed, `Page.add` sees to it
            Option.unless(!isListed && was.isUnknown && version.isNull)(key -> version)

          for
            _ <- indexWalked()
            archived <- TreeListing.page(buckets.versionsTree(name, record, deadlinePerRead = true),
              Listing.Pager[Archived]("", None, None, limit),
              from.fold(VersionId.keyStart(key))(id => VersionId.treeKey(key, id).bytes :+ 0.toByte),
              VersionId.prefixStart, Some(VersionId.keyEnd(key)), read, versionsWalkStarted)
            _ <- versionsWalked()
            now <- versions.reads.readIndex(name, record, key).map(versions.reads.currentOf(key, _))
            result <- now match
              case None => Future.successful(KeyVersions.Gone)
              case Some(is) =>
                val twoNulls = foundTwoNulls(was, is, archived.entries)
                if mayHaveMissed(was, is) || (twoNulls && !twoNullsSeen) then
                  versionsOf(name, record, key, after, limit, twoNullsSeen || twoNulls)
                else
                  Future.successful(KeyVersions(current, archived.entries))
          yield
            result

  /** Called after each first read of the index, of a page or of a key read by itself. A seam: tests change keys here */
  private[objects] def indexWalked(): Future[Unit] = Future.unit

  /** Called after each read of the versions tree, before the index is read again. A seam: tests change keys here */
  private[objects] def versionsWalked(): Future[Unit] = Future.unit

  /** Told the key each walk of the index starts at. A seam: tests count the walks */
  private[objects] def indexWalkStarted(from: Array[Byte]): Unit = ()

  /** Told the key each walk of the versions tree starts at. A seam: tests count the walks */
  private[objects] def versionsWalkStarted(from: Array[Byte]): Unit = ()

private[amoebas3] object VersionListing:
  /** How many keys of a page are read again at once */
  private val ReadsAtOnce = 16

  /** An archived version, under `id` in the versions tree. `isNull`: it is the null version, and listed as that.
    * `isUnnamed`: it is that, but the current version, one of a known version, neither is the null version nor names
    * this one. So a marker `null` does not go on after it
    */
  private final case class Archived(id: VersionId, held: Held, isNull: Boolean, isUnnamed: Boolean):
    def shownId: String = if isNull then VersionIds.Null else id.render

  private object Archived:
    /** The version `held`, found under `current`, which tells whether one that does not say so is the null version */
    def under(current: Held, id: VersionId, held: Held): Archived =
      val isNamed = Versions.nullVersion(current.value).contains(id)
      val isNull = if held.isUnknown then isNamed else Versions.isNull(held.value)
      Archived(id, held, isNull,
        isUnnamed = isNull && !current.isUnknown && (Versions.isNull(current.value) || !isNamed))

  /** What is to be listed of a key, in order: its current version, unless a marker is past it, and archived ones */
  private final case class KeyVersions(current: Option[Held], archived: Vector[Archived])

  private object KeyVersions:
    val Gone: KeyVersions = KeyVersions(None, Vector.empty)

  /** The page being built. Not thread safe */
  private final class Page(r: ListObjectVersionsRequest, after: Option[String]):
    private val maxKeys = math.max(r.maxKeys, 0)
    // None is the value of a group, which the pager drops
    private val pager = pagerOf[Option[ListedVersion]](maxKeys)
    private var size = 0
    private var group: Option[String] = None
    /** The page ends here, though more follows and the pager would take it */
    private var ended = false
    /** The marker of the next page, if it is not the last version listed */
    private var next: Option[VersionId] = None

    /** A pager of up to `limit` items that groups and starts as this page does, or after `from` */
    def pagerOf[A](limit: Int, from: Option[String] = after): Listing.Pager[A] =
      Listing.Pager[A](r.prefix, r.delimiter, from, limit)

    def done: Boolean = ended || pager.done

    /** How many more items the page takes */
    def left: Int = maxKeys - size

    /** The group listed last */
    def lastGroup: Option[String] = group

    /** Offers a version, or a group by its name, and answers whether it is now listed by itself. Nothing is once the
      * page has ended
      */
    private def offer(key: String, version: Option[ListedVersion]): Boolean =
      if ended then
        false
      else
        pager.offer(key, version) match
          case Listing.Step.Continue =>
            size += 1
            next = None
            true
          case Listing.Step.SkipGroup(found) =>
            if !group.contains(found) then
              size += 1
              group = Some(found)
            false
          case Listing.Step.Done => false

    /** Ends the page: more may follow, but is not known */
    def leaveOff(): Unit = ended = true

    def addGroup(name: String): Unit = offer(name, None)

    /** Adds what is found of `key`, as far as the page goes. It ends before the archived null version if it lists a
      * current one of an unknown version, which is `null` too
      */
    def add(key: String, found: KeyVersions): Unit =
      val isListed = found.current.exists(held => offer(key, Some(listed(key, held, None))))
      val afterUnknown = isListed && found.current.exists(_.isUnknown)
      found.archived.iterator.takeWhile(_ => !done).zipWithIndex.foreach: (version, i) =>
        if afterUnknown && version.isNull then
          leaveOff()
        else
          if offer(key, Some(listed(key, version.held, Some(version)))) && version.isUnnamed then
            next = Some(version.id)
        // `null` may name another version by the time the next page is asked for: one that was not listed
        if done && afterUnknown && i == 0 then
          next = Some(version.id.justNewer)

    /** Read once nothing more is offered */
    private lazy val page: ListingPage[Option[ListedVersion]] =
      val found = pager.result
      found.copy(truncated = found.truncated || ended)

    /** Whether more follows, but nothing is listed after which to go on */
    def isVain: Boolean = page.truncated && page.items.isEmpty

    def result: ListObjectVersionsResult =
      val lastId = page.items.lastOption.filter(_ => page.truncated).collect:
        case Listed.Entry(_, Some(version)) => next.fold(shownId(version))(_.render)
      ListObjectVersionsResult(page.entries.flatten, page.commonPrefixes, page.truncated, page.nextAfter, lastId)

  /** The version `held` of `key` as it is listed. `archived`: it as found in the versions tree, None for the current
    * one
    */
  private def listed(key: String, held: Held, archived: Option[Archived]): ListedVersion =
    val shown = archived.fold(Versions.shownId(held.value))(_.shownId)
    held.value.value.marker match
      case Some(marker) =>
        ListedVersion.Marker(key, shown, Instant.ofEpochMilli(marker.createdMillis),
          AccountIds.decode(marker.owner, s"the owner of a delete marker of $key"), isLatest = archived.isEmpty)
      case None =>
        val info = IndexEntries.info(key, held.value.getEntry)
        ListedVersion.Object(info.copy(versionId = Some(shown)), isLatest = archived.isEmpty)

  private def shownId(version: ListedVersion): String = version match
    case ListedVersion.Object(info, _) => info.versionId.get
    case ListedVersion.Marker(_, id, _, _, _) => id

  /** Whether a key may have archived versions, as its current one was read. A value without a version was written while
    * versioning was never set, and has not been archived since: no other was before it
    */
  private def mayHaveArchived(current: Held): Boolean =
    current.isUnknown || Versions.hasVersion(current.value)

  /** Where the current version is among those of its key; None if nobody knows */
  private def placeOf(current: Held): Option[VersionId] =
    Option.unless(current.isUnknown)(Versions.idOf(current.value))

  private def isOlder(a: VersionId, b: VersionId): Boolean = Ordering[VersionId].gt(a, b)

  /** Whether a read of the versions tree may have missed a version that was there all the time, or the key's null
    * version, as the current one was `was` before the read and is `is` after it. Of one of an unknown version nothing
    * is known but that it is the same
    */
  private def mayHaveMissed(was: Held, is: Held): Boolean =
    if was.isUnknown || is.isUnknown then
      was.revision != is.revision
    else
      Versions.lastPromotion(was.value) != Versions.lastPromotion(is.value) ||
        Versions.nullVersion(was.value).exists(id => !Versions.nullVersion(is.value).contains(id))

  /** Whether a read of the versions tree found, in `archived`, another null version besides the current one, which was
    * `was` before the read and is `is` after it. If the key changed, `was` may have been deleted for good, and the
    * other written since by a gateway whose clock is behind: another read then finds one. If not, it is damage, which
    * would be there again
    */
  private def foundTwoNulls(was: Held, is: Held, archived: Vector[Archived]): Boolean =
    was.revision != is.revision && !was.isUnknown && Versions.isNull(was.value) && archived.exists(_.isNull)

  private def nameOf(item: Listed[?]): String = item match
    case Listed.Entry(key, _) => key
    case Listed.CommonPrefix(group) => group

  private def compare(a: Array[Byte], b: Array[Byte]): Int = ByteArrayKeyOrdering.compare(Key(a), Key(b))
