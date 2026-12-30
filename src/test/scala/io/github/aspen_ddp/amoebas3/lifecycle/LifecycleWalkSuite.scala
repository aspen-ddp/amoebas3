package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.codec.{IndexValue, UploadRecord}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, VersionFixtures, VersionId, Versions}
import io.github.aspen_ddp.amoebas3.uploads.UploadKeys
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key}

import com.google.protobuf.ByteString

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.Future
import scala.jdk.CollectionConverters.*

/** The pages of the walks: which keys they pass over, and what they make items of */
class LifecycleWalkSuite extends LifecycleFixtures:
  import LifecycleWalk.{Noncurrent, Page}

  private def indexPage(f: LifecycleFixture, prefixes: Vector[String], after: Option[Key], limit: Int)
      : Future[Page[String]] =
    for
      record <- f.record
      page <- LifecycleWalk.index(f.buckets.indexTree(Bucket, record), prefixes, after, limit)
    yield
      Page(page.items.map(_.key), page.last, page.done, page.passed)

  private def uploadsPage(f: LifecycleFixture, prefixes: Vector[String], after: Option[Key], limit: Int)
      : Future[Page[String]] =
    for
      record <- f.record
      page <- LifecycleWalk.uploads(f.buckets.uploadsTree(Bucket, record), prefixes, after, limit)
    yield
      Page(page.items.map((key, _, _) => UploadKeys.uploadKeyParts(key)._1), page.last, page.done, page.passed)

  /** Every page of a walk, each beginning where the one before ended */
  private def pages(page: Option[Key] => Future[Page[String]], after: Option[Key] = None)
      : Future[Vector[Page[String]]] =
    page(after).flatMap: found =>
      if found.done then Future.successful(Vector(found))
      else pages(page, found.last).map(found +: _)

  private def versionsPage(f: LifecycleFixture, prefixes: Vector[String], after: Option[Key], limit: Int,
                           most: Int): Future[Page[Noncurrent]] =
    f.record.flatMap: record =>
      LifecycleWalk.versions(f.buckets.versionsTree(Bucket, record), prefixes, after, limit, most)

  private def versionPages(f: LifecycleFixture, limit: Int, most: Int,
                           after: Option[Key] = None): Future[Vector[Page[Noncurrent]]] =
    versionsPage(f, Vector(""), after, limit, most).flatMap: found =>
      if found.done then Future.successful(Vector(found))
      else versionPages(f, limit, most, found.last).map(found +: _)

  /** The size of each version, its key and how many are newer */
  private def numbered(items: Vector[Noncurrent]): Vector[(String, Long, Int)] =
    items.map(item => (item.key, item.value.getEntry.size, item.newer))

  private def indexKeyOf(key: String): Option[Key] = Some(IndexEntries.indexKey(key))

  atest("only the keys under the prefixes are walked, in order, in pages of the limit"):
    audited: _ =>
      for
        f <- lifecycleSetup()()
        _ <- f.putAll(Seq("a", "a.", "a/1", "a/2", "a/3", "a0", "b", "c", "c1", "c2", "d"))
        found <- pages(indexPage(f, Vector("a/", "c"), _, 2))
        all <- indexPage(f, Vector(""), None, 100)
        exact <- pages(indexPage(f, Vector("a/"), _, 3))
      yield
        found.map(_.items) shouldBe Vector(Vector("a/1", "a/2"), Vector("a/3", "c"), Vector("c1", "c2"), Vector.empty)
        found.map(_.last) shouldBe Vector("a/2", "c", "c2", "c2").map(indexKeyOf)
        found.map(_.passed) shouldBe Vector(2, 2, 2, 0)
        all.items.size shouldBe 11
        all.done shouldBe true
        exact.map(_.passed) shouldBe Vector(3, 0)

  atest("a walk begins after its position, within a prefix, past one, and past them all"):
    audited: _ =>
      for
        f <- lifecycleSetup()()
        _ <- f.putAll(Seq("a/1", "a/2", "a/3", "b", "c1", "c2", "d"))
        from = (after: String) => indexPage(f, Vector("a/", "c"), indexKeyOf(after), 10)
        within <- from("a/1")
        absent <- from("a/15")
        past <- from("b")
        last <- from("c2")
        beyond <- from("d")
      yield
        within.items shouldBe Vector("a/2", "a/3", "c1", "c2")
        absent.items shouldBe Vector("a/2", "a/3", "c1", "c2")
        past.items shouldBe Vector("c1", "c2")
        List(last, beyond).map(p => (p.items, p.done, p.last)) shouldBe
          List((Vector.empty, true, indexKeyOf("c2")), (Vector.empty, true, indexKeyOf("d")))

  atest("tombstones, delete markers, damaged entries and entries without a time are passed over"):
    audited: _ =>
      for
        f <- lifecycleSetup()()
        _ <- f.putAll(Seq("k1", "k2", "k3", "k4", "k5", "k6", "k7"))
        _ <- f.delete("k2")
        record <- f.record
        tree = f.buckets.indexTree(Bucket, record, settled = false)
        entry <- f.entryOf("k4")
        write = (key: String, bytes: Array[Byte]) => overwrite(tree, IndexEntries.indexKey(key), bytes)
        _ <- write("k3", Array[Byte](-1, -1))
        _ <- write("k4", IndexValue().withEntry(entry.copy(writeId = ByteString.EMPTY)).toByteArray)
        _ <- write("k5", IndexValue().withEntry(entry.copy(lastModifiedMillis = 0)).toByteArray)
        _ <- write("k6", Versions.marker(Owner, UUID.randomUUID(), 1).toByteArray)
        page <- indexPage(f, Vector(""), None, 100)
      yield
        page.items shouldBe Vector("k1", "k7")
        page.passed shouldBe 7

  atest("a prefix finds the same keys in both walks as String.startsWith does"):
    audited: _ =>
      val keys = Vector("e", "é", "é1", "éa/b", "ê", "z", "a", "a\u0000", "a\u0000b", "a\u0000\u0000", "a\u0001", "ab")
      val prefixes = Vector("é", "a\u0000", "a", "")
      for
        f <- lifecycleSetup()()
        _ <- f.putAll(keys)
        _ <- keys.foldLeft(Future.unit)((done, key) => done.flatMap(_ => f.begin(key)).map(_ => ()))
        found <- Future.traverse(prefixes): prefix =>
          for
            index <- pages(indexPage(f, Vector(prefix), _, 2))
            uploads <- pages(uploadsPage(f, Vector(prefix), _, 2))
          yield
            (index.flatMap(_.items), uploads.flatMap(_.items))
      yield
        prefixes.zip(found).foreach: (prefix, both) =>
          val expected = keys.filter(_.startsWith(prefix)).sorted(using Listing.Utf8Order)
          withClue(prefix):
            both shouldBe (expected, expected)
        succeed

  atest("ended uploads, part records and damaged upload records are passed over"):
    audited: _ =>
      for
        f <- lifecycleSetup()()
        live <- f.begin("a")
        ended <- f.begin("b")
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "b",
          UploadKeys.render(UploadKeys.uploadKeyParts(ended)._2)))
        garbage <- f.begin("c")
        timeless <- f.begin("d")
        unreadable <- f.begin("e")
        other <- f.begin("f")
        record <- f.record
        tree = f.buckets.uploadsTree(Bucket, record, settled = false)
        _ <- overwrite(tree, garbage, Array[Byte](-1, -1))
        _ <- overwrite(tree, timeless, UploadRecord().withLive(UploadRecord.Live()).toByteArray)
        _ <- overwrite(tree, unreadable, UploadRecord().withLive(UploadRecord.Live(
          initiatedMillis = 1, checksumAlgorithm = "none such")).toByteArray)
        page <- LifecycleWalk.uploads(f.buckets.uploadsTree(Bucket, record), Vector(""), None, 100)
        held <- tree.get(live)
      yield
        page.items.map(_._1) shouldBe Vector(live, other)
        page.items.head._3 shouldBe held.get.revision
        page.passed shouldBe 6
        page.done shouldBe true

  atest("pages of any size count the newer versions of a key as one page does, damaged and timeless ones among them"):
    audited: _ =>
      val keys = Vector("a", "a\u0000", "a\u0000b", "b")
      for
        f <- lifecycleSetup()()
        _ <- f.turn(BucketVersioning.Enabled)
        // The sizes 1 to 5 are archived, 5 the newest
        _ <- keys.foldLeft(Future.unit)((done, key) => done.flatMap(_ => f.putSizes(key, 1 to 6*)))
        _ <- f.alterArchived("a", 1)(_ => Array[Byte](-1, -1))
        _ <- f.alterArchived("a", 3)(value => Versions.archived(value, 0).toByteArray)
        found <- Future.traverse(List(0, 1, 2, 3, 100)): most =>
          for
            whole <- versionsPage(f, Vector(""), None, 100, most)
            paged <- Future.traverse((1 to 7).toList)(limit => versionPages(f, limit, most))
          yield
            (most, whole, paged)
      yield
        for (most, whole, paged) <- found do
          val sound = Vector((4L, 1), (2L, 3), (1L, 4)).map("a" -> _) ++
            keys.tail.flatMap(key => (0 to 4).map(newer => key -> (5L - newer, newer)))
          withClue(s"most $most: "):
            numbered(whole.items) shouldBe sound.map { case (key, (size, newer)) => (key, size, newer.min(most)) }
            whole.passed shouldBe 20
            for (pages, limit) <- paged.zip(1 to 7) do
              withClue(s"pages of $limit: "):
                pages.flatMap(_.items) shouldBe whole.items
                pages.init.map(_.passed).toSet shouldBe Set(limit)
        succeed

  atest("a walk of versions reads only the keys under its prefixes, and begins after its position"):
    audited: _ =>
      val keys = Vector("a", "a/1", "a/2", "a0", "b", "c\u0000d", "d")
      for
        f <- lifecycleSetup()()
        _ <- f.turn(BucketVersioning.Enabled)
        _ <- keys.foldLeft(Future.unit)((done, key) => done.flatMap(_ => f.putSizes(key, 1, 2)))
        all <- versionsPage(f, Vector("a/", "b", "c\u0000"), None, 100, 1)
        from = (after: Key) => versionsPage(f, Vector("a/", "c"), Some(after), 100, 1).map(_.items.map(_.key))
        within <- f.versions.flatMap(some => from(VersionId.treeKey("a/1", some("a/1")(1)._1)))
        past <- from(VersionId.treeKey("b", VersionId(1, 1)))
        // Not a key of the tree: as good a position as any
        odd <- from(Key("a/1".getBytes("UTF-8")))
      yield
        all.items.map(_.key) shouldBe Vector("a/1", "a/2", "b", "c\u0000d")
        all.passed shouldBe 4
        within shouldBe Vector("a/2", "c\u0000d")
        past shouldBe Vector("c\u0000d")
        odd shouldBe Vector("a/1", "a/2", "c\u0000d")

  atest("a version whose value names another is no item"):
    audited: _ =>
      for
        f <- lifecycleSetup()()
        _ <- f.turn(BucketVersioning.Enabled)
        _ <- f.putSizes("k", 1, 2, 3)
        _ <- f.alterArchived("k", 1): value =>
          Versions.archived(Versions.current(value, VersionId(1, 1), isNull = false, None, 0), 1).toByteArray
        page <- versionsPage(f, Vector(""), None, 100, 5)
      yield
        numbered(page.items) shouldBe Vector(("k", 1L, 1))

  atest("a walk of current versions has the objects and the delete markers, and no damaged or timeless ones"):
    audited: _ =>
      for
        f <- lifecycleSetup()()
        _ <- f.put("tombstone")
        _ <- f.delete("tombstone")
        _ <- f.turn(BucketVersioning.Enabled)
        _ <- f.putAll(Seq("damaged", "marked", "object", "timeless"))
        _ <- f.delete("marked")
        _ <- f.delete("lone")
        _ <- f.delete("timeless marker")
        _ <- f.alterCurrent("damaged")(_ => Array[Byte](-1, -1))
        _ <- f.alterCurrent("timeless"): v =>
          IndexValue().withEntry(v.getEntry.copy(lastModifiedMillis = 0)).toByteArray
        _ <- f.alterCurrent("timeless marker"): v =>
          IndexValue().withMarker(v.getMarker.copy(createdMillis = 0)).toByteArray
        record <- f.record
        page <- LifecycleWalk.current(f.buckets.indexTree(Bucket, record), Vector(""), None, 100)
      yield
        page.items.map(item => item.key -> item.value.value.isMarker) shouldBe
          Vector("lone" -> true, "marked" -> true, "object" -> false)
        page.passed shouldBe 7

  test("prefixes are merged as the library merges those of one kind"):
    LifecycleWalk.merged(Vector("b", "a/x", "é", "a/", "b", "z\u0000")) shouldBe Vector("a/", "b", "z\u0000", "é")
    LifecycleWalk.merged(Vector("b", "")) shouldBe Vector("")
    LifecycleWalk.merged(Vector.empty) shouldBe empty

  atest("which keys have versions, by at most two reads of a leaf, those whose versions begin in the next one too"):
    audited: _ =>
      val keys = Vector("a", "a\u0000", "a\u0000b", "a\u0001") ++ Vector.tabulate(40)(i => f"b$i%02d") :+ "c"
      val over = keys.zipWithIndex.collect { case (key, i) if i % 5 != 0 => key }
      for
        f <- lifecycleSetup()()
        _ <- VersionFixtures.onSmallNodes(f.gateway.service, f.buckets, Bucket)(f.turn(BucketVersioning.Enabled))
        _ <- over.zipWithIndex.foldLeft(Future.unit): (done, key) =>
          done.flatMap(_ => f.putSizes(key._1, 0 to 1 + key._2 % 3*))
        _ <- waitForTransactionsToComplete()
        nodes <- f.archiveNodes
        record <- f.record
        look = (some: Vector[String]) =>
          net.countReads(LifecycleWalk.withVersions(f.buckets.versionsTree(Bucket, record), some))
        (all, reads) <- look(keys)
        (few, readsOfFew) <- look(Vector("a", "c"))
        (none, _) <- look(Vector.empty)
        alone <- Future.traverse(keys)(key => look(Vector(key)).map((found, _) => key -> found.contains(key)))
        starts = new ConcurrentLinkedQueue[Key]
        _ <- f.buckets.versionsTree(Bucket, record).foreachFrom(Key.AbsoluteMinimum, (node, _, _) =>
          starts.add(node.minimum)
          Future.unit)
      yield
        val leaves = nodes(0)
        leaves.size should be > 10
        // The start of some key's versions is in one leaf, and its versions are in the next
        over.count(key => starts.asScala.exists(minimum => ByteArrayKeyOrdering.compare(Key(VersionId.keyStart(key)),
          minimum) < 0 && minimum.bytes.startsWith(VersionId.keyStart(key)))) should be > 0
        all shouldBe over.toSet
        alone.filter(_._2).map(_._1) shouldBe over
        few shouldBe over.toSet.intersect(Set("a", "c"))
        none shouldBe empty
        leaves.toList.map(reads.getOrElse(_, 0)).max should be <= 2
        (nodes - 0).values.flatten.map(reads.getOrElse(_, 0)).foreach(_ should be <= 2)
        leaves.count(readsOfFew.contains) should be <= 4
