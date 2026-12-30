package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.codec.{IndexValue, UploadRecord}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, Versions}
import io.github.aspen_ddp.amoebas3.uploads.UploadKeys
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.common.objects.Key

import com.google.protobuf.ByteString

import java.util.UUID
import scala.concurrent.Future

/** The pages of the two walks: which keys they pass over, and what they make items of */
class LifecycleWalkSuite extends LifecycleFixtures:
  import LifecycleWalk.Page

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
