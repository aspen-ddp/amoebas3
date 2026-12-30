package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.lifecycle.LifecycleWalk
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}

import com.google.protobuf.ByteString

import scala.concurrent.Future

/** An archived version whose bytes do not parse, and that becomes current again: it is still the version it was, and
  * for all that would read it as damaged as before
  */
class DamagedVersionSuite extends VersionFixtures:

  private val Garbage = Array[Byte](-1, -1, -1)
  private val Null = VersionIds.Null

  private def small(seed: Int): Array[Byte] = bytesOf(10, seed)

  private def shown(version: Stored): String = Versions.shownId(version.value)

  /** Leaves three versions of `k`, the newest a damaged one that came back, the null version if `asNull`. Answers what
    * they were before, the newest, now removed, first
    */
  private def cameBack(f: Fixture, asNull: Boolean = false, bytes: Array[Byte] = Garbage): Future[Vector[Stored]] =
    for
      _ <- f.turn(Enabled)
      _ <- each(1 to 2)(seed => f.put("k", small(seed)))
      _ <- if asNull then f.turn(Suspended) else Future.unit
      _ <- f.put("k", small(3))
      _ <- f.turn(Enabled)
      _ <- f.put("k", small(4))
      before <- f.versionsOf("k")
      _ <- f.overwriteArchived("k", before(1).id, bytes)
      _ <- f.remove("k", Some(shown(before.head)))
    yield before

  for asNull <- List(false, true) do
    val which = if asNull then "the null version" else "a version with an id"

    tested(s"$which, damaged, comes back, is archived and comes back again as itself, its bytes not nested"): f =>
      for
        before <- cameBack(f, asNull)
        id = before(1).id
        first <- f.inIndex("k")
        put <- f.put("k", small(5))
        archived <- f.inArchive("k", id)
        over <- f.versionsOf("k")
        _ <- f.remove("k", put.versionId)
        second <- f.inIndex("k")
        marker <- f.remove("k")
        _ <- f.remove("k", marker.versionId)
        after <- f.versionsOf("k")
        removed <- f.remove("k", Some(shown(before(1))))
        left <- f.versionsOf("k")
      yield
        for stored <- List(first, archived, second) do
          val (version, bytes) = IndexEntries.unreadableIn(stored).get
          bytes shouldBe ByteString.copyFrom(Garbage)
          (VersionId(version.ordinal, version.random), version.isNull) shouldBe (id, asNull)
          version.nullVersion shouldBe ByteString.EMPTY
        over.map(_.id).tail shouldBe before.tail.map(_.id)
        after.map(_.id) shouldBe before.tail.map(_.id)
        // Which object it was, or whether it was a delete marker, is not known
        removed shouldBe DeleteResult(Some(if asNull then Null else id.render))
        left.map(_.id) shouldBe before.drop(2).map(_.id)

  tested("a damaged null version that came back is replaced when Suspended, and one with an id is archived"): f =>
    for
      before <- cameBack(f, asNull = true)
      _ <- f.turn(Suspended)
      _ <- f.put("k", small(5))
      replaced <- f.versionsOf("k")
      _ <- f.removeAll()
      other <- cameBack(f)
      _ <- f.turn(Suspended)
      _ <- f.remove("k")
      kept <- f.versionsOf("k")
    yield
      replaced.tail.map(_.id) shouldBe before.drop(2).map(_.id)
      kept.tail.map(_.id) shouldBe other.drop(1).map(_.id)

  for state <- List(Enabled, Suspended) do
    tested(s"under a value damaged in the index a write when $state finds a damaged null version that came back"): f =>
      for
        before <- cameBack(f, asNull = true)
        _ <- f.put("k", small(5))
        hidden <- f.head("k", Some(before(1).id.render)).failed
        // So that the null version is not the newest archived one
        _ <- f.put("k", small(6))
        _ <- f.overwrite("k", Garbage)
        _ <- f.turn(state)
        _ <- f.put("k", small(7))
        // Which also sees to it that the current version names the null version
        after <- f.versionsOf("k")
      yield
        // A null version is not found by its id
        hidden shouldBe S3Error.NoSuchVersion("k", before(1).id.render)
        after.drop(2).map(_.id) shouldBe before.drop(if state == Enabled then 1 else 2).map(_.id)

  tested("a listing goes on past a damaged version that came back, and writes do not make it read the key again"): f =>
    for
      _ <- f.turn(Suspended)
      _ <- f.put("k", small(9))
      before <- cameBack(f)
      seams = f.store.asInstanceOf[VersionSeams]
      _ = seams.indexWalked = n => f.put("k", small(5))
      listed <- f.store.listVersions(ListObjectVersionsRequest(Authorize.Always, Bucket))
    yield
      listed.truncated shouldBe false
      listed.versions.collect { case ListedVersion.Object(info, _) => info.versionId.get } shouldBe
        before.tail.map(shown)
      before.map(shown).last shouldBe Null
      seams.versionsListings.get shouldBe 1

  tested("a damaged delete marker is a version like others, and its removal does not say that it was one"): f =>
    for
      _ <- f.turn(Enabled)
      _ <- f.put("k", small(1))
      _ <- f.remove("k")
      newest <- f.put("k", small(2))
      before <- f.versionsOf("k")
      _ <- f.overwriteArchived("k", before(1).id, Garbage)
      _ <- f.remove("k", newest.versionId)
      listed <- f.store.listVersions(ListObjectVersionsRequest(Authorize.Always, Bucket))
      removed <- f.remove("k", Some(shown(before(1))))
    yield
      listed.versions.map:
        case ListedVersion.Object(info, isLatest) => (info.versionId, isLatest)
        case marker => marker
      .shouldBe(Vector((Some(shown(before(1))), true), (Some(shown(before(2))), false)))
      removed shouldBe DeleteResult(Some(shown(before(1))))

  // 16 KiB nodes have room for entries of 12,800 bytes
  for (size, fits) <- List(12_700 -> true, 12_790 -> false, 20_000 -> false) do
    tested(s"a damaged version of $size bytes comes back whatever its size, " + (if fits then "with" else "without") +
        " its bytes"): f =>
      val bytes = Array.fill[Byte](size)(-1)
      for
        before <- cameBack(f, bytes = bytes)
        stored <- f.inIndex("k")
        // The node splits around it
        _ <- each(1 to 60)(i => each(List("j", "k", "l"))(k => f.put(s"$k$i", bytesOf(200, 1))))
        put <- f.put("k", small(5))
        _ <- f.remove("k", put.versionId)
        after <- f.versionsOf("k")
        _ <- f.remove("k", Some(shown(before(1))))
      yield
        IndexEntries.unreadableIn(stored).get._2 shouldBe
          (if fits then ByteString.copyFrom(bytes) else ByteString.EMPTY)
        after.map(_.id) shouldBe before.tail.map(_.id)

  tested("whatever reads the object at a key fails on a damaged version that came back, and changes nothing"): f =>
    for
      before <- cameBack(f)
      id = Some(shown(before(1)))
      stored <- f.inIndex("k")
      failures <- each(List[(String, () => Future[Any])](
        "HEAD" -> (() => f.head("k")),
        "HEAD by id" -> (() => f.head("k", id)),
        "GET" -> (() => f.get("k")),
        "GET by id" -> (() => f.get("k", id)),
        "copy" -> (() => f.copy("k", "to")),
        "copy onto itself" -> (() => f.copyOntoItself("k")),
        "PutObjectAcl" -> (() => f.store.putAcl(PutObjectAclRequest(Authorize.Always, Bucket, "k",
          CannedAcl.PublicRead))),
        "PutObjectTagging" -> (() => f.tag("k", "a" -> "b"))))((name, read) => read().failed.map(name -> _))
      walked <- LifecycleWalk.index(f.buckets.indexTree(Bucket, f.record), Vector(""), None, 10)
      listed <- f.store.list(ListObjectsRequest(Authorize.Always, Bucket))
      _ <- f.put("l", small(1))
      item <- f.items.map(_.find(_.key == "l").get.copy(key = "k"))
      bulk <- new BulkDelete(f.gateway, f.buckets, f.store).delete(Bucket, f.record, Vector(item))(
        (_, _) => true, (), () => Future.successful(true))
      after <- f.inIndex("k")
      notEmpty <- f.buckets.delete(Bucket, f.gateway, Authorize.Always).failed
    yield
      for (name, err) <- failures do
        withClue(s"$name: ")(err shouldBe an[IllegalStateException])
      walked.items shouldBe empty
      walked.passed shouldBe 1
      listed.objects.map(o => (o.key, o.size)) shouldBe Vector(("k", 0L))
      bulk shouldBe BulkDelete.Result(0, 1, Vector.empty, stopped = false)
      after shouldBe stored
      notEmpty shouldBe a[S3Error.BucketNotEmpty]
