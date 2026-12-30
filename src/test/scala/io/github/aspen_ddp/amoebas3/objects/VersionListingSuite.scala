package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec.ObjectVersion
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.common.objects.ByteArrayKeyOrdering

import com.google.protobuf.ByteString
import org.scalatest.Assertion

import scala.concurrent.Future
import scala.util.Random

/** ListObjectVersions, from the index and the versions tree */
class VersionListingSuite extends VersionFixtures:

  private val Garbage = Array[Byte](-1, -1, -1)
  private val Null = VersionIds.Null

  private def small(seed: Int): Array[Byte] = bytesOf(10, seed)

  /** A version as listed or stored */
  private case class Row(key: String, id: String, isLatest: Boolean, isMarker: Boolean)

  private def row(listed: ListedVersion): Row = listed match
    case ListedVersion.Object(info, isLatest) => Row(info.key, info.versionId.get, isLatest, false)
    case ListedVersion.Marker(key, id, _, _, isLatest) => Row(key, id, isLatest, true)

  extension (f: Fixture)
    private def seams: VersionSeams = f.store.asInstanceOf[VersionSeams]

    private def list(prefix: String = "", delimiter: Option[String] = None, after: Option[String] = None,
                     afterId: Option[String] = None, maxKeys: Int = 1000): Future[ListObjectVersionsResult] =
      f.store.listVersions(
        ListObjectVersionsRequest(Authorize.Always, Bucket, prefix, delimiter, after, afterId, maxKeys))

    private def rows(prefix: String = "", after: Option[String] = None, afterId: Option[String] = None)
        : Future[Vector[Row]] =
      f.list(prefix, after = after, afterId = afterId).map: page =>
        page.truncated shouldBe false
        page.versions.map(row)

    /** Every page of `maxKeys`, each after what the one before says. `between` is given each before the next */
    private def pages(maxKeys: Int, prefix: String = "", delimiter: Option[String] = None)
                     (between: ListObjectVersionsResult => Future[Any] = _ => Future.unit)
        : Future[Vector[ListObjectVersionsResult]] =
      def from(key: Option[String], id: Option[String], done: Vector[ListObjectVersionsResult])
          : Future[Vector[ListObjectVersionsResult]] =
        if done.size > 2000 then fail("the listing does not end")
        for
          page <- f.list(prefix, delimiter, key, id, maxKeys)
          _ = (page.versions.size + page.commonPrefixes.size) should be <= maxKeys
          _ = page.nextAfterKey.isDefined shouldBe page.truncated
          _ <- between(page)
          all <-
            if page.truncated then from(page.nextAfterKey, page.nextAfterVersionId, done :+ page)
            else Future.successful(done :+ page)
        yield all
      from(None, None, Vector.empty)

    /** What the trees hold, in the order of a listing */
    private def stored: Future[Vector[Row]] = f.versions.map: all =>
      all.toVector.sortBy((key, _) => IndexEntries.indexKey(key))(using ByteArrayKeyOrdering).flatMap: (key, of) =>
        of.map(v => Row(key, Versions.shownId(v.value), v.current, v.value.value.isMarker))

    private def ids(key: String): Future[Vector[String]] = f.versionsOf(key).map(_.map(v => Versions.shownId(v.value)))

    private def putId(key: String, seed: Int = 1): Future[String] = f.put(key, small(seed)).map(_.versionId.get)

    /** A write of the null version, in a bucket that is Enabled before and after */
    private def putNull(key: String): Future[Unit] =
      for
        _ <- f.turn(Suspended)
        _ <- f.put(key, small(7))
        _ <- f.turn(Enabled)
      yield ()

    private def removeCurrent(key: String): Future[Any] =
      f.ids(key).flatMap(_.headOption.fold(Future.unit)(id => f.remove(key, Some(id))))

    /** `removeCurrent`, by the id that a listing gives */
    private def removeCurrentListed(key: String): Future[Any] =
      f.list(key, maxKeys = 1).flatMap(page => f.remove(key, Some(row(page.versions.head).id)))

    private def noLongerDisturbed(): Unit =
      f.seams.indexWalked = _ => Future.unit
      f.seams.versionsWalked = _ => Future.unit
      f.seams.indexListings.set(0)
      f.seams.versionsListings.set(0)

  // -- Without changes --

  tested("keys that hold NULs and begin alike list in the order of the index, each with its versions"): f =>
    val nul = "\u0000"
    val keys = Vector(nul * 1024, "a", s"a$nul", s"a$nul${nul}b", s"a${nul}b", "\u00e9")
    for
      _ <- f.turn(Enabled)
      _ <- each(1 to 3)(seed => each(keys.reverse)(f.putId(_, seed)))
      _ <- f.remove("a")
      whole <- f.rows()
      stored <- f.stored
      singly <- f.pages(1)()
    yield
      whole shouldBe stored
      whole.map(_.key).distinct shouldBe keys
      whole.size shouldBe 19
      singly.flatMap(_.versions.map(row)) shouldBe stored

  tested("pages of any size, prefix and delimiter list what the trees of small nodes hold"): f =>
    val random = new Random(5)
    val keys = Vector("a", "b/1", "b/2", "b/2/x", "b/3", "ba", "c/", "c/1", "d", "e/1/1", "e/1/2", "e/2")
    def change(i: Int): Future[Any] =
      val key = keys(random.nextInt(keys.size))
      random.nextInt(10) match
        case 0 => f.turnSmall(if random.nextBoolean() then Enabled else Suspended)
        case 1 | 2 => f.remove(key)
        case 3 => f.removeCurrent(key)
        case _ => f.put(key, small(i))
    def expected(stored: Vector[Row], prefix: String, delimiter: Option[String]): ListingPage[Row] =
      Listing.page(stored.iterator.map(r => r.key -> r), prefix, delimiter, None, 1000)
    for
      _ <- f.put("a", small(1))
      _ <- f.turnSmall(Enabled)
      _ <- each(1 to 150)(change)
      stored <- f.stored
      nodes <- Future.sequence(List(f.buckets.indexTree(Bucket, f.record), f.buckets.versionsTree(Bucket, f.record))
        .map(_.foldLeft(0)((n, _) => n + 1)))
      asked = for prefix <- List("", "b/", "e/1", "none"); delimiter <- List(None, Some("/")) yield (prefix, delimiter)
      found <- each(asked): (prefix, delimiter) =>
        each(List(1, 2, 3, 7, 1000))(size => f.pages(size, prefix, delimiter)().map(size -> _))
    yield
      nodes.foreach(_ should be > 5)
      stored.map(_.id) should contain (Null)
      for
        ((prefix, delimiter), bySize) <- asked.zip(found)
        (size, pages) <- bySize
      do
        withClue(s"$prefix, $delimiter, $size: "):
          val whole = expected(stored, prefix, delimiter)
          pages.flatMap(_.versions.map(row)) shouldBe whole.entries
          pages.flatMap(_.commonPrefixes) shouldBe whole.commonPrefixes
          pages.size shouldBe math.max(1, (whole.items.size + size - 1) / size)

  tested("a listed version says what HEAD of it says"): f =>
    for
      _ <- f.put("k", small(1))
      _ <- f.turn(Enabled)
      _ <- f.put("k", small(2))
      _ <- f.remove("k")
      listed <- f.list()
      heads <- each(listed.versions.map(row).filterNot(_.isMarker))(r => f.head("k", Some(r.id)))
      stored <- f.versionsOf("k")
    yield
      listed.versions.collect { case ListedVersion.Object(info, _) => info } shouldBe heads
      listed.versions.collect { case m: ListedVersion.Marker => m.lastModified.toEpochMilli } shouldBe
        Vector(stored.head.value.getMarker.createdMillis)

  tested("a group of many versions is passed over by one seek in the versions tree"): f =>
    for
      _ <- f.turnSmall(Enabled)
      _ <- each(Vector("a", "a", "e", "e"))(f.putId(_))
      _ <- each(1 to 40)(f.putId("d/1", _))
      page <- f.list(delimiter = Some("/"))
    yield
      page.versions.map(row(_).key) shouldBe Vector("a", "a", "e", "e")
      page.commonPrefixes shouldBe Vector("d/")
      f.seams.versionsWalkStarts shouldBe List(VersionId.prefixStart(Listing.successorBytes("d/")).toSeq,
        VersionId.keyStart("a").toSeq)

  tested("after a version within a group, the group is listed again and the index walked on past it"): f =>
    for
      _ <- f.turnSmall(Enabled)
      _ <- each((1 to 20).map(i => f"d/$i%02d") :+ "e")(k => each(1 to 2)(f.putId(k, _)))
      ids <- f.ids("d/03")
      page <- f.list(delimiter = Some("/"), after = Some("d/03"), afterId = Some(ids.head))
    yield
      page.commonPrefixes shouldBe Vector("d/")
      page.versions.map(row(_).key) shouldBe Vector("e", "e")
      f.seams.indexWalkStarts shouldBe List(Listing.successorBytes("d/").toSeq)

  tested("within a key of many versions the versions tree alone is walked on"): f =>
    for
      _ <- f.turnSmall(Enabled)
      _ <- each(1 to 20)(f.putId("k", _))
      _ <- f.putId("l")
      ids <- f.ids("k")
      page <- f.list(after = Some("k"), afterId = Some(ids(3)), maxKeys = 5)
    yield
      page.versions.map(row(_).id) shouldBe ids.slice(4, 9)
      page.nextAfterVersionId shouldBe Some(ids(8))
      f.seams.indexWalkStarts shouldBe Nil
      f.seams.versionsWalkStarts.size shouldBe 1

  atest("a page costs one walk of the index, and in a bucket that keeps versions one of them and the index again"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        f = base.copy(buckets = buckets).through(new VersionSeams(base.gateway, buckets))
        _ <- each(List("a", "b", "c"))(f.put(_, small(1)))
        (never, _) <- buckets.costOf(audit)(f.list())
        _ <- f.turn(Enabled)
        (unversioned, _) <- buckets.costOf(audit)(f.list())
        _ <- each(List("a", "b", "c"))(f.put(_, small(2)))
        (enabled, _) <- buckets.costOf(audit)(f.list())
      yield
        never shouldBe Cost(1, 0, 1, 0, 0, Nil)
        unversioned shouldBe never
        enabled shouldBe Cost(1, 0, 2, 1, 0, Nil)

  tested("access is judged before a marker that is no id"): f =>
    val refused: Authorize = _ => Left(S3Error.AccessDenied())
    def asked(authorize: Authorize, key: Option[String]) =
      f.store.listVersions(ListObjectVersionsRequest(authorize, Bucket, afterKey = key, afterVersionId = Some("x")))
    for
      denied <- asked(refused, Some("k")).failed
      invalid <- asked(Authorize.Always, Some("k")).failed
      alone <- asked(Authorize.Always, None).failed
    yield
      denied shouldBe a[S3Error.AccessDenied]
      invalid shouldBe S3Error.InvalidArgument("Invalid version id specified", Some("versionId" -> "x"))
      alone shouldBe invalid

  tested("a record from before versioning was set hides no version"): f =>
    for
      _ <- f.put("k", small(1))
      _ <- f.turn(Enabled)
      _ <- each(2 to 3)(f.putId("k", _))
      stored <- f.stored
      buckets = new StaleRegistry(f.gateway.service, f.record)
      listed <- f.copy(buckets = buckets).through(new VersionSeams(f.gateway, buckets)).rows()
    yield
      listed shouldBe stored
      listed.size shouldBe 3

  // -- Changes between the reads --

  /** What a key holds before a listing, the oldest first */
  private val Starts: List[(String, (Fixture, String) => Future[Any])] = List(
    "one version" -> ((f, k) => f.putId(k)),
    "versions with ids" -> ((f, k) => each(1 to 3)(f.putId(k, _))),
    "an archived null version" -> ((f, k) => f.putNull(k).flatMap(_ => each(1 to 2)(f.putId(k, _)))),
    "a current null version" -> ((f, k) => each(1 to 2)(f.putId(k, _)).flatMap(_ => f.putNull(k))),
    "a current marker" -> ((f, k) => each(1 to 2)(f.putId(k, _)).flatMap(_ => f.remove(k))))

  private val Changes: List[(String, (Fixture, String) => Future[Any])] = List(
    "nothing" -> ((_, _) => Future.unit),
    "a PUT" -> ((f, k) => f.putId(k, 8)),
    "a DELETE" -> ((f, k) => f.remove(k)),
    "a PUT when Suspended" -> ((f, k) => f.putNull(k)),
    "the removal of the current version" -> ((f, k) => f.removeCurrent(k)),
    "the removal of two current versions" -> ((f, k) => f.removeCurrent(k).flatMap(_ => f.removeCurrent(k))),
    "the removal of the null version" -> ((f, k) => f.remove(k, Some(Null))),
    "the removal of all" -> ((f, k) => f.removeAll(Some(k))))

  /** Each start with each two changes, the first once the index was read, the second once the versions tree was */
  private val Races =
    for (start, fill) <- Starts; (first, one) <- Changes; (second, two) <- Changes
    yield (s"$start, $first, $second", fill, one, two)

  /** `listed`, of one key, against what the key held before each change and after: what was there all the time is
    * listed, and nothing twice, nor what never was. `marker`: the version that the listing went on after. `nullStayed`:
    * the null version is the same. If another replaced it, it is the newest and before any marker: then a listing need
    * not have it
    */
  private def check(listed: Vector[Row], held: Seq[Vector[Row]], marker: Option[String],
                    nullStayed: Boolean = true): Assertion =
    val ids = listed.map(_.id)
    ids shouldBe ids.distinct
    held.flatten.map(r => (r.id, r.isMarker)) should contain allElementsOf listed.map(r => (r.id, r.isMarker))
    val always = held.map(_.map(_.id)).reduce(_ intersect _).filterNot(marker.contains)
      .filter(id => id != Null || nullStayed)
    ids should contain allElementsOf always
    // In the order they were in whenever they were there together
    for rows <- held do
      val together = rows.map(_.id).filter(id => ids.contains(id) && id != Null)
      ids.filter(together.contains) shouldBe together
    listed.count(_.isLatest) should be <= 1
    if marker.isEmpty then listed.map(_.isLatest) shouldBe listed.indices.map(_ == 0)
    for latest <- listed.find(_.isLatest) do held.flatMap(_.headOption).map(_.id) should contain (latest.id)
    if held.last.isEmpty then listed shouldBe empty else succeed

  tested("a page of keys that all change between its reads has once each version that was there all the time"): f =>
    val races = Races.zipWithIndex.map { case ((name, fill, one, two), i) => (f"k$i%03d", name, fill, one, two) }
    @volatile var held = Vector.empty[Map[String, Vector[Row]]]
    def note(): Future[Unit] = f.stored.map(rows => held = held :+ rows.groupBy(_.key))
    for
      _ <- f.turn(Enabled)
      _ <- each(races)((key, _, fill, _, _) => fill(f, key))
      _ <- note()
      _ = f.seams.indexWalked = n =>
        if n == 1 then each(races)((key, _, _, one, _) => one(f, key)).flatMap(_ => note()) else Future.unit
      _ = f.seams.versionsWalked = n =>
        if n == 1 then each(races)((key, _, _, _, two) => two(f, key)).flatMap(_ => note()) else Future.unit
      page <- f.list()
      _ = f.noLongerDisturbed()
    yield
      page.truncated shouldBe false
      held.size shouldBe 3
      val listed = page.versions.map(row).groupBy(_.key)
      for (key, name, _, _, _) <- races do
        withClue(s"$name: "):
          check(listed.getOrElse(key, Vector.empty), held.map(_.getOrElse(key, Vector.empty)), None)

  tested("a page that goes on within a key that changes has once each older version that was there all the time"): f =>
    def nullId(): Future[Option[VersionId]] =
      f.versionsOf("k").map(_.find(v => Versions.isNull(v.value)).map(_.id))
    each(Races): (name, fill, one, two) =>
      for
        _ <- f.turn(Enabled)
        _ <- fill(f, "k")
        before <- f.stored
        nullBefore <- nullId()
        _ = f.seams.indexWalked = n => if n == 1 then one(f, "k") else Future.unit
        middle = new java.util.concurrent.atomic.AtomicReference(before)
        _ = f.seams.versionsWalked = n =>
          if n == 1 then f.stored.map(middle.set).flatMap(_ => two(f, "k")) else Future.unit
        listed <- f.rows(after = Some("k"), afterId = Some(before.head.id))
        wasRead = f.seams.versionsListings.get > 0
        _ = f.noLongerDisturbed()
        after <- f.stored
        nullAfter <- nullId()
        _ <- f.removeAll()
      yield
        withClue(s"$name: "):
          wasRead shouldBe true
          check(listed, Vector(before, middle.get, after), Some(before.head.id), nullBefore == nullAfter)
          if before.head.id != Null then listed.map(_.id) should not contain before.head.id

  // One change at each seam, and just what is then listed
  for (seam, atIndex) <- List("the index" -> true, "the versions tree" -> false) do
    def disturb(f: Fixture)(change: => Future[Any]): Unit =
      val once: Int => Future[Any] = n => if n == 1 then change else Future.unit
      if atIndex then f.seams.indexWalked = once else f.seams.versionsWalked = once

    tested(s"an overwrite once $seam was read: each version of before once, the one of then the latest"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- each(1 to 3)(f.putId("k", _))
        before <- f.stored
        _ = disturb(f)(f.putId("k", 4))
        listed <- f.rows()
      yield
        listed shouldBe before
        f.seams.indexListings.get shouldBe 1

    tested(s"the current version removed once $seam was read: the one that came back is listed as the latest"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- each(1 to 3)(f.putId("k", _))
        _ = disturb(f)(f.removeCurrent("k"))
        listed <- f.rows()
        after <- f.stored
      yield
        listed shouldBe after
        listed.size shouldBe 2

    tested(s"all removed once $seam was read: nothing is listed"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- each(1 to 3)(f.putId("k", _))
        _ = disturb(f)(f.removeAll())
        listed <- f.rows()
      yield
        listed shouldBe empty

    tested(s"the null version replaced once $seam was read, by a write when Suspended: one is listed"): f =>
      for
        _ <- f.put("k", small(1))
        _ <- f.turn(Enabled)
        _ <- f.putId("k", 2)
        _ = disturb(f)(f.putNull("k"))
        listed <- f.rows()
        after <- f.stored
      yield
        listed shouldBe after
        listed.map(_.id).count(_ == Null) shouldBe 1

    tested(s"all that a page found removed once $seam was read: it lists what follows"): f =>
      for
        _ <- f.turn(Enabled)
        _ <- each(List("a", "b"))(f.putId(_))
        _ = disturb(f)(f.removeAll(Some("a")))
        page <- f.list(maxKeys = 1)
      yield
        page.versions.map(row(_).key) shouldBe Vector("b")
        page.truncated shouldBe false

  tested("a key loses the versions that filled a page: the page is short, and the next have all that follows"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(1 to 6)(f.putId("k", _))
      _ <- each(1 to 2)(i => each(List("l", "m"))(f.putId(_, i)))
      _ = f.seams.versionsWalked = n => if n == 1 then each(1 to 5)(_ => f.removeCurrent("k")) else Future.unit
      pages <- f.pages(3)()
      after <- f.stored
    yield
      pages.flatMap(_.versions.map(row)) shouldBe after
      after.map(_.key) shouldBe Vector("k", "l", "l", "m", "m")
      pages.map(_.versions.size) shouldBe Vector(1, 3, 1)

  // When Suspended, the first write removes the archived null version that three of them have
  for (state, again) <- List(Enabled -> 0, Suspended -> 3) do
    tested(s"four keys written at every step of a page, when $state: it ends, with $again keys read again, once"): f =>
      val keys = Vector("a", "b", "c", "current null")
      def busy(n: Int): Future[Any] = each(1 to 20)(i => each(keys)(f.put(_, small(i))))
      for
        _ <- each(keys)(f.put(_, small(1)))
        _ <- f.turn(Enabled)
        _ <- each(2 to 3)(i => each(keys)(f.putId(_, i)))
        _ <- f.putNull("current null")
        before <- f.stored
        _ <- f.turn(state)
        _ = f.seams.indexWalked = busy
        _ = f.seams.versionsWalked = busy
        listed <- f.rows()
        reads = f.seams.indexListings.get
        _ = f.noLongerDisturbed()
      yield
        reads shouldBe 1 + again
        val withIds = before.filter(_.id != Null)
        listed.map(r => (r.key, r.id)) should contain allElementsOf withIds.map(r => (r.key, r.id))
        listed.count(_.id == Null) shouldBe keys.size
        listed.count(_.isLatest) shouldBe keys.size
        listed shouldBe listed.distinct

  tested("the null version removed, and another written by a clock that is behind and archived: one is listed"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- f.putNull("k")
      first <- f.versionsOf("k").map(_.head)
      ahead = first.message.copy(ordinal = first.id.ordinal + 3_600_000)
      _ <- f.overwrite("k", Versions.withVersion(first.value, ahead).toByteArray)
      _ = f.seams.indexWalked = n =>
        if n == 1 then f.removeCurrent("k").flatMap(_ => f.putNull("k")).flatMap(_ => f.putId("k")) else Future.unit
      listed <- f.rows()
      after <- f.stored
    yield
      listed shouldBe after
      listed.size shouldBe 2

  /** Deletes every version as a client does that deletes each page of one before it asks for the next */
  private def removeAsListed(f: Fixture): Future[Any] =
    f.pages(1)(page => each(page.versions.map(row))(r => f.remove(r.key, Some(r.id))))

  /** Makes `k` a key of an object with an id, a null version, two more with ids, and a current one that is the null
    * version too, by damage, or else, if not `isNull`, has an id. It `names` the null version, or not. Answers what a
    * listing has
    */
  private def twoNulls(f: Fixture, isNull: Boolean, names: Boolean = false): Future[Vector[Row]] =
    for
      _ <- f.turn(Enabled)
      first <- f.putId("k")
      _ <- f.putNull("k")
      others <- each(1 to 3)(f.putId("k", _))
      last <- f.putId("l")
      current <- f.versionsOf("k").map(_.head)
      named = if names then current.message.nullVersion else ByteString.EMPTY
      damaged = ObjectVersion(current.id.ordinal, current.id.random, isNull, named)
      _ <- f.overwrite("k", Versions.withVersion(current.value, damaged).toByteArray)
    yield
      Vector(Row("k", if isNull then Null else others(2), true, false), Row("k", others(1), false, false),
        Row("k", others(0), false, false), Row("k", Null, false, false), Row("k", first, false, false),
        Row("l", last, true, false))

  for (what, isNull, names) <- List(("besides a current one", true, false),
      ("besides a current one that names it", true, true), ("that the current version does not name", false, false)) do
    tested(s"an archived null version $what, by damage: pages of any size end, and list each version once"): f =>
      for
        expected <- twoNulls(f, isNull, names)
        paged <- each(List(1, 2, 3, 4, 5, 1000))(f.pages(_)())
        // Of two null versions the first deleted may leave the marker `null` to the other, further on: hence twice
        _ <- each(1 to 2)(_ => removeAsListed(f))
        left <- f.stored
      yield
        for pages <- paged do pages.flatMap(_.versions.map(row)) shouldBe expected
        left shouldBe empty

  tested("two null versions of a key, by damage, that is written under every read: it is read again once"): f =>
    for
      expected <- twoNulls(f, isNull = true)
      _ <- f.turn(Suspended)
      // The null version replaced by another, its revision and not its last promotion being changed
      _ = f.seams.versionsWalked = n => if n > 10 then fail("the key is read for ever") else f.put("k", small(n))
      whole <- f.rows()
      reads = f.seams.versionsListings.getAndSet(0)
      within <- f.rows(after = Some("k"), afterId = Some(Null))
      readsWithin = f.seams.versionsListings.getAndSet(0)
      _ = f.noLongerDisturbed()
      _ <- removeAsListed(f)
    yield
      whole shouldBe expected
      within shouldBe expected.tail
      reads shouldBe 2
      // The key, again, and then the page of what follows
      readsWithin shouldBe 3

  tested("two null versions of a key, by damage, are listed, and not read for ever"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- f.putNull("k")
      _ <- f.putId("k")
      current <- f.versionsOf("k").map(_.head)
      damaged = Versions.withVersion(current.value, ObjectVersion(current.id.ordinal, current.id.random, true))
      _ <- f.overwrite("k", damaged.toByteArray)
      listed <- f.rows()
      _ <- f.remove("k", Some(Null))
    yield
      listed shouldBe Vector(Row("k", Null, true, false), Row("k", Null, false, false))
      f.seams.versionsListings.get shouldBe 1

  // -- Markers --

  tested("a marker null whose version is gone: the key starts again; one that is there: what is older"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- f.putId("k", 1)
      _ <- f.putNull("k")
      _ <- f.putId("k", 2)
      _ <- f.putId("l", 1)
      all <- f.rows()
      archived <- f.rows(after = Some("k"), afterId = Some(Null))
      _ <- f.removeCurrent("k")
      current <- f.rows(after = Some("k"), afterId = Some(Null))
      _ <- f.remove("k", Some(Null))
      gone <- f.rows(after = Some("k"), afterId = Some(Null))
      after <- f.stored
    yield
      archived shouldBe all.drop(2)
      current shouldBe all.drop(2)
      gone shouldBe after
      gone.map(_.key) shouldBe Vector("k", "l")

  // -- Damage --

  tested("a damaged object of a bucket that never kept versions is listed as null, and deleted by it"): f =>
    for
      _ <- f.put("k", small(1))
      _ <- f.overwrite("k", Garbage)
      listed <- f.list()
      _ <- f.remove("k", Some(Null))
      after <- f.rows()
    yield
      listed.versions.map(row) shouldBe Vector(Row("k", Null, true, false))
      listed.versions.collect { case ListedVersion.Object(info, _) => info.size } shouldBe Vector(0L)
      after shouldBe empty

  tested("a damaged archived version is listed by the id of its key, and deleted by it"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(1 to 3)(f.putId("k", _))
      ids <- f.ids("k")
      _ <- f.overwriteArchived("k", VersionId.parse(ids(1)).get, Garbage)
      listed <- f.rows()
      singly <- f.pages(1)()
      _ <- f.remove("k", Some(ids(1)))
      after <- f.rows()
    yield
      listed shouldBe Vector(Row("k", ids(0), true, false), Row("k", ids(1), false, false),
        Row("k", ids(2), false, false))
      singly.flatMap(_.versions.map(row)) shouldBe listed
      after shouldBe Vector(listed(0), listed(2))

  tested("a damaged archived version that becomes current is listed by its id still, and deleted by it"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- each(1 to 3)(f.putId("k", _))
      ids <- f.ids("k")
      _ <- f.overwriteArchived("k", VersionId.parse(ids(1)).get, Garbage)
      _ = f.seams.indexWalked = n => if n == 1 then f.remove("k", Some(ids(0))) else Future.unit
      listed <- f.rows()
      _ <- f.remove("k", Some(ids(1)))
      after <- f.rows()
    yield
      listed shouldBe Vector(Row("k", ids(1), true, false), Row("k", ids(2), false, false))
      after shouldBe Vector(Row("k", ids(2), true, false))

  /** Where four versions of a key are damaged, the newest 0, and which one is the null version */
  private val Damages: List[(Set[Int], Option[Int])] =
    for
      damaged <- (0 to 3).toSet.subsets().toList
      if damaged.nonEmpty
      isNull <- None :: List(0, 1, 2, 3).map(Some(_))
    yield (damaged, isNull)

  /** Writes four versions of `k`, damages them as said, and answers the ids they are to be listed by. The null version
    * is `null` if it, or the current one, can say so, or if it is the current one that is damaged. It has no id if it
    * is hidden while the current one is damaged
    */
  private def damagedAt(f: Fixture, damaged: Set[Int], isNull: Option[Int]): Future[Vector[Option[String]]] =
    for
      _ <- f.turn(Enabled)
      _ <- each(3 to 0 by -1)(i => if isNull.contains(i) then f.putNull("k") else f.putId("k", i + 1))
      before <- f.versionsOf("k")
      _ <- each(damaged.toSeq.sorted.reverse)(i =>
        if i == 0 then f.overwrite("k", Garbage) else f.overwriteArchived("k", before(i).id, Garbage))
    yield
      before.zipWithIndex.map: (version, i) =>
        if i == 0 && damaged(0) then Some(Null)
        else if !isNull.contains(i) then Some(version.id.render)
        else if !damaged(0) then Some(Null)
        else if damaged(i) then Some(version.id.render)
        else None

  for size <- List(1, 2, 3, 1000); newestFirst <- List(true, false) do
    tested(s"versions damaged anywhere: who deletes each page of $size, " + (if newestFirst then "the newest" else
        "the oldest") + " first, before asking for the next leaves none"): f =>
      each(Damages): (damaged, isNull) =>
        for
          _ <- damagedAt(f, damaged, isNull)
          _ <- f.pages(size): page =>
            val found = page.versions.map(row)
            each(if newestFirst then found else found.reverse)(r => f.remove(r.key, Some(r.id)))
          left <- f.stored
        yield
          withClue(s"damaged $damaged, null $isNull: ")(left shouldBe empty)

  for size <- List(1, 2, 3, 1000) do
    tested(s"versions damaged anywhere, the current one removed between two pages of $size: each is listed once"): f =>
      each(Damages): (damaged, isNull) =>
        for
          ids <- damagedAt(f, damaged, isNull)
          whole <- f.pages(1000)()
          pages <- f.pages(size)(page => if page.truncated then f.removeCurrentListed("k") else Future.unit)
          _ <- f.pages(1)(page => f.removeCurrentListed("k"))
        yield
          withClue(s"damaged $damaged, null $isNull: "):
            whole.flatMap(_.versions.map(row(_).id)) shouldBe ids.flatten
            val listed = pages.flatMap(_.versions.map(row(_).id))
            // One that is hidden comes to light once the current one is gone, before or after its place was passed
            if ids.contains(None) then listed.distinct should contain allElementsOf ids.flatten.distinct
            else listed shouldBe ids.flatten

  /** Fills `k`, the oldest first, `true` for the null version, and then damages one more, its current version */
  private def damaged(f: Fixture, older: List[Boolean]): Future[Unit] =
    for
      _ <- f.turn(Enabled)
      _ <- each(older)(isNull => if isNull then f.putNull("k") else f.putId("k"))
      _ <- f.putId("k")
      _ <- f.putId("l")
      _ <- f.overwrite("k", Garbage)
    yield ()

  for older <- List(Nil, List(false, false), List(true), List(true, false), List(false, true),
      List(false, true, false), List(false, false, true, false, false)) do
    val name = older.map(isNull => if isNull then "null" else "id").mkString("[", ", ", "]")

    tested(s"a damaged current version over $name: pages of any size end, list it as null, and no other null"): f =>
      for
        _ <- damaged(f, older)
        paged <- each(List(1, 2, 3, 4, 1000))(f.pages(_)())
        _ <- f.remove("k", Some(Null))
        after <- f.rows()
      yield
        val others = after.filter(r => r.key == "k" && r.id != Null).map(_.id)
        for pages <- paged do
          val listed = pages.flatMap(_.versions.map(row))
          listed.map(r => (r.key, r.id)).init shouldBe (("k", Null) +: others.map("k" -> _))
          listed.map(_.isLatest) shouldBe (true +: others.map(_ => false) :+ true)
        after.count(r => r.key == "k" && r.id == Null) shouldBe older.count(identity)

    tested(s"a damaged current version over $name: who deletes each page before asking for the next leaves none"): f =>
      each(List(1, 2, 3, 4, 1000)): size =>
        for
          _ <- damaged(f, older)
          _ <- f.pages(size)(page => each(page.versions.map(row))(r => f.remove(r.key, Some(r.id))))
          left <- f.stored
        yield
          withClue(s"pages of $size: ")(left shouldBe empty)

  tested("a damaged current version in a group is part of it, and does not end the page"): f =>
    for
      _ <- damaged(f, List(false, true))
      page <- f.list(delimiter = Some("k"))
      _ <- f.remove("k", Some(Null))
    yield
      page.commonPrefixes shouldBe Vector("k")
      page.versions.map(row(_).key) shouldBe Vector("l")
      page.truncated shouldBe false

  // -- Plain listings --

  tested("a plain listing, whole or in pages, has no delete marker, archived version or id"): f =>
    def plain(after: Option[String] = None, maxKeys: Int = 1000, delimiter: Option[String] = None) =
      f.store.list(ListObjectsRequest(Authorize.Always, Bucket, "", delimiter, after, maxKeys))
    for
      _ <- f.turn(Enabled)
      _ <- each(Vector("a", "b", "b", "c", "d/1"))(f.putId(_))
      _ <- each(Vector("b", "d/1", "e"))(f.remove(_))
      whole <- plain()
      grouped <- plain(delimiter = Some("/"))
      first <- plain(maxKeys = 1)
      second <- plain(after = first.nextAfter, maxKeys = 1)
    yield
      whole.objects.map(o => (o.key, o.versionId)) shouldBe Vector(("a", None), ("c", None))
      grouped shouldBe whole
      first.objects.map(_.key) shouldBe Vector("a")
      second.objects.map(_.key) shouldBe Vector("c")
      second.truncated shouldBe false
