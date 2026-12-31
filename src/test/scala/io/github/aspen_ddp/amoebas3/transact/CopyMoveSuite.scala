package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketGrants, BucketPublicAccess, BucketSettings}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.objects.{VersionFixtures, Versions}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.client.Transaction

import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** Copies and moves in a transaction of the application's. Each test ends with every root object counting just the
  * versions that name it, and no data left that nothing names (`prepares`)
  */
class CopyMoveSuite extends TransactFixtures:

  override def testTimeout: FiniteDuration = 3.minutes

  private val Large = Sizes(2)._2
  private val States = List(None, Some(Enabled), Some(Suspended))
  private val Tags = ObjectTags.stored(Vector("a" -> "1"))
  private val Metadata = ObjectMetadata(contentType = Some("a/b"), user = Vector("x" -> "y"))
  private val NewTags = ObjectTags.stored(Vector("b" -> "2"))
  private val NewMetadata = ObjectMetadata(contentType = Some("c/d"))

  private def turn(s: Setup, state: Option[BucketVersioning]): Future[Unit] = state.fold(Future.unit)(s.f.turn)

  /** An object with `Tags` and `Metadata`, as HTTP puts it */
  private def source(s: Setup, key: String, size: Int, seed: Int, acl: ObjectAcl = ObjectAcl()): Future[ObjectInfo] =
    val bytes = bytesOf(size, seed)
    s.store.put(PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
      Future.successful(BodyDigests.of(bytes)), Owner, Metadata, acl = acl, tags = Tags))

  private def written(result: ChangeResult): ObjectInfo = result match
    case ChangeResult.Written(info) => info
    case other => fail(s"$other")

  private def seeds(size: Int, seeds: Int*): Vector[Seq[Byte]] = seeds.toVector.map(bytesOf(size, _).toSeq)

  private def grant(s: Setup, bucket: String, account: AccountId, permissions: Permission*): Future[Any] =
    new BucketGrants(s.gateway.service).set(bucket, account, permissions.toSet)

  // -- Copies --

  prepares("each form, within and between buckets, in each versioning state"): s =>
    each(for state <- States; form <- Sizes yield (state, form)): (state, form) =>
      val (name, size) = form
      val key = s"$name $state"
      for
        _ <- turn(s, state)
        old <- source(s, key, size, 1)
        results <- s.transact(Copy(Bucket -> key, Bucket -> s"$key copy"), Copy(Bucket -> key, OtherBucket -> key),
          Copy(Bucket -> key, Bucket -> s"$key new", metadata = Some(NewMetadata), tags = Some(NewTags)))
        List(here, there, renewed) = results.map(written).toList: @unchecked
        read <- each(List(Bucket -> key, Bucket -> s"$key copy", OtherBucket -> key, Bucket -> s"$key new")):
          (bucket, name) => s.bytesAt(bucket, name)
        heads <- each(List(Bucket -> s"$key copy", OtherBucket -> key, Bucket -> s"$key new"))(s.head(_, _))
      yield
        withClue(s"$key: "):
          read.toSet shouldBe Set(bytesOf(size, 1).toSeq)
          heads shouldBe Vector(here, there, renewed)
          for info <- List(here, there, renewed) do
            (info.etag, info.size, info.checksum, info.owner) shouldBe (old.etag, old.size, old.checksum, Owner)
          for info <- List(here, there) do
            (info.metadata, info.tags) shouldBe (Metadata, Tags)
          (renewed.metadata, renewed.tags) shouldBe (NewMetadata, NewTags)
          here.versionId.isDefined shouldBe state.isDefined
          there.versionId shouldBe None

  for (form, size) <- Sizes do
    prepares(s"a version named by its id is copied, archived, current or null, and restored, of the $form"): s =>
      for
        _ <- source(s, "k", size, 1)
        _ <- s.f.turn(Enabled)
        second <- source(s, "k", size, 2)
        third <- source(s, "k", size, 3)
        _ <- s.transact(Copy(Bucket -> "k", Bucket -> "a", Some("null")),
          Copy(Bucket -> "k", OtherBucket -> "b", second.versionId),
          Copy(Bucket -> "k", Bucket -> "c", third.versionId))
        read <- each(List(Bucket -> "a", OtherBucket -> "b", Bucket -> "c"))(s.bytesAt(_, _))
        _ <- s.transact(Copy(Bucket -> "k", Bucket -> "k", second.versionId))
        restored <- s.f.contents("k")
        _ <- s.f.turn(Suspended)
        // The copy removes the archived version that it is made of
        _ <- s.transact(Copy(Bucket -> "k", Bucket -> "k", Some("null")))
        ofNull <- s.f.contents("k")
        // The current one, whose data it takes over
        _ <- s.transact(Copy(Bucket -> "k", Bucket -> "d"), Copy(Bucket -> "k", Bucket -> "k", Some("null")))
        after <- s.f.contents("k")
        shown <- s.head(Bucket, "k")
      yield
        read shouldBe seeds(size, 1, 2, 3)
        restored shouldBe seeds(size, 2, 3, 2, 1)
        ofNull shouldBe seeds(size, 1, 2, 3, 2)
        after shouldBe ofNull
        shown.versionId shouldBe Some("null")

    prepares(s"a version copied by the transaction that deletes it, or the one over it, of the $form"): s =>
      for
        _ <- s.f.turn(Enabled)
        first <- source(s, "k", size, 1)
        second <- source(s, "k", size, 2)
        third <- source(s, "k", size, 3)
        // The one copied is deleted
        _ <- s.transact(Copy(Bucket -> "k", Bucket -> "a", first.versionId), Delete(Bucket, "k", first.versionId),
          Copy(Bucket -> "k", OtherBucket -> "a", first.versionId))
        // The one copied becomes current, and then the current one is archived
        _ <- s.transact(Copy(Bucket -> "k", Bucket -> "b", second.versionId), Delete(Bucket, "k", third.versionId))
        _ <- s.transact(Put(Bucket, "k", bytesOf(10, 4)), Copy(Bucket -> "k", Bucket -> "c", second.versionId))
        _ <- s.f.drain()
        read <- each(List(Bucket -> "a", OtherBucket -> "a", Bucket -> "b", Bucket -> "c"))(s.bytesAt(_, _))
        left <- s.f.contents("k")
      yield
        read shouldBe seeds(size, 1, 1, 2, 2)
        left shouldBe Vector(bytesOf(10, 4).toSeq, bytesOf(size, 2).toSeq)

    for state <- States do
      prepares(s"keep the old, then overwrite, versioning ${state.getOrElse("never set")}, of the $form"): s =>
        for
          _ <- turn(s, state)
          _ <- source(s, "doc", size, 1)
          _ <- s.transact(Copy(Bucket -> "doc", Bucket -> "old"), Put(Bucket, "doc", bytesOf(5000, 2)))
          _ <- s.f.drain()
          old <- s.bytesAt(Bucket, "old")
          doc <- s.bytesAt(Bucket, "doc")
        yield
          old shouldBe bytesOf(size, 1).toSeq
          doc shouldBe bytesOf(5000, 2).toSeq

      prepares(s"a copy onto itself with new metadata keeps its data, versioning ${state.getOrElse("never set")}, " +
          s"of the $form"): s =>
        val onto = Copy(Bucket -> "k", Bucket -> "k", metadata = Some(NewMetadata))
        // The versions of the key that name the data, once all is freed
        val versions = if state.contains(Enabled) then 3 else 1
        for
          _ <- turn(s, state)
          _ <- source(s, "k", size, 1)
          _ <- s.transact(onto)
          frees <- s.f.frees
          alone <- s.bytesAt(Bucket, "k")
          _ <- s.transact(Copy(Bucket -> "k", OtherBucket -> "copy"), onto, Require(Bucket, "k", Requirement.Exists))
          freesBeside <- s.f.frees
          _ <- s.f.drain()
          contents <- s.f.contents("k")
          copy <- s.bytesAt(OtherBucket, "copy")
          head <- s.head(Bucket, "k")
          count <- if size == Large then s.countOf(Bucket, "k") else Future.successful(versions + 1L)
        yield
          frees shouldBe empty
          freesBeside shouldBe empty
          alone shouldBe bytesOf(size, 1).toSeq
          contents shouldBe seeds(size, List.fill(versions)(1)*)
          copy shouldBe bytesOf(size, 1).toSeq
          (head.metadata, head.tags) shouldBe (NewMetadata, Tags)
          count shouldBe versions + 1

  prepares("several copies of one root object change its count once"): s =>
    for
      _ <- source(s, "k", Large, 1)
      reads = s.store.rootReads.get
      _ <- s.transact(Copy(Bucket -> "k", Bucket -> "a"), Copy(Bucket -> "k", OtherBucket -> "b"),
        Copy(Bucket -> "k", Bucket -> "c"))
      readOnce = s.store.rootReads.get - reads
      three <- s.countOf(Bucket, "k")
      // Of different keys that share it, one of them over a key that names it too
      _ <- s.transact(Copy(Bucket -> "k", Bucket -> "d"), Copy(Bucket -> "a", Bucket -> "e"),
        Copy(OtherBucket -> "b", Bucket -> "c"))
      six <- s.countOf(Bucket, "k")
      _ <- s.f.drain()
      left <- s.countOf(Bucket, "k")
      read <- each(List("a", "c", "d", "e"))(s.bytesAt(Bucket, _))
    yield
      readOnce shouldBe 1
      three shouldBe 4
      six shouldBe 7
      left shouldBe 6
      read.toSet shouldBe seeds(Large, 1).toSet

  prepares("copies over the same root object, and all but one of its names deleted"): s =>
    for
      _ <- source(s, "k", Large, 1)
      _ <- s.f.copy("k", "a")
      _ <- s.transact(Move(Bucket -> "k", Bucket -> "a"))
      moved <- s.countOf(Bucket, "a")
      _ <- s.f.drain()
      left <- s.countOf(Bucket, "a")
      read <- s.bytesAt(Bucket, "a")
    yield
      moved shouldBe 3
      left shouldBe 1
      read shouldBe bytesOf(Large, 1).toSeq

  prepares("many copies, their source in a leaf that splits"): s =>
    val names = Vector.tabulate(99)(i => f"k$i%03d")
    for
      _ <- VersionFixtures.onSmallNodes(s.gateway.service, s.buckets, Bucket)(Future.unit)
      _ <- source(s, "k050x", Large, 1)
      _ <- s.transact(names.map(name => Copy(Bucket -> "k050x", Bucket -> name))*)
      _ <- waitForTransactionsToComplete()
      count <- s.countOf(Bucket, "k050x")
      // Moved among each other's neighbours
      _ <- s.transact(names.map(name => Move(Bucket -> name, Bucket -> s"${name}m"))*)
      _ <- s.f.drain()
      objects <- s.f.objects
      after <- s.countOf(Bucket, "k050x")
    yield
      count shouldBe 100
      objects shouldBe ("k050x" +: names.map(_ + "m")).sorted
      after shouldBe 100

  prepares("a copy gets the lock asked for, or the bucket's default, never its source's"): s =>
    val hold = ObjectLock(hold = Some(LegalHold.On))
    for
      _ <- s.f.turn(Enabled)
      _ <- s.f.turnLocksOn()
      _ <- s.httpPut(Bucket, "k", bytesOf(5000, 1), hold)
      _ <- s.httpPut(Bucket, "x", bytesOf(5000, 2), hold)
      _ <- s.transact(Copy(Bucket -> "k", Bucket -> "a"), Copy(Bucket -> "k", Bucket -> "b", lock = hold),
        Copy(Bucket -> "k", Bucket -> "x"), Move(Bucket -> "k", OtherBucket -> "k"))
      locks <- each(List("a", "b", "x"))(s.head(Bucket, _).map(_.lock))
      kept <- s.f.contents("x")
      source <- s.f.versionsOf("k")
    yield
      locks shouldBe Vector(ObjectLock.None, hold, ObjectLock.None)
      kept shouldBe seeds(5000, 1, 2)
      source should have size 2

  // -- Moves --

  prepares("a move of a root object"): s =>
    each(States): state =>
      val key = s"k $state"
      for
        _ <- turn(s, state)
        _ <- source(s, key, Large, 1)
        Vector(moved) <- s.transact(Move(Bucket -> key, OtherBucket -> key))
        raised <- s.countOf(OtherBucket, key)
        _ <- s.f.drain()
        count <- s.countOf(OtherBucket, key)
        read <- s.bytesAt(OtherBucket, key)
        gone <- s.head(Bucket, key).failed
        head <- s.head(OtherBucket, key)
        versions <- s.f.versionsOf(key)
      yield
        withClue(s"$key: "):
          raised shouldBe 2
          read shouldBe bytesOf(Large, 1).toSeq
          gone shouldBe a [S3Error.NoSuchKey]
          moved match
            case ChangeResult.Moved(info, source) =>
              info shouldBe head
              source shouldBe (if state.isEmpty then DeleteResult()
                else DeleteResult(versions.headOption.map(v => Versions.shownId(v.value)), deleteMarker = true))
            case other => fail(s"$other")
          // Under the marker when Enabled. The null version that a marker replaces when Suspended is gone
          val kept = state.contains(Enabled)
          versions.map(_.value.value.isMarker) shouldBe
            (if state.isEmpty then Vector.empty else if kept then Vector(true, false) else Vector(true))
          count shouldBe (if kept then 2 else 1)

  prepares("moves of each form, within and between buckets, beside other changes"): s =>
    for
      _ <- each(Sizes)((form, size) => source(s, form, size, 1))
      _ <- each(Sizes)((form, size) => source(s, s"$form b", size, 2))
      results <- s.transact(Sizes.flatMap((form, _) => List(Move(Bucket -> form, OtherBucket -> form),
        Move(Bucket -> s"$form b", Bucket -> s"$form c", metadata = Some(NewMetadata)))) :+
        Put(Bucket, "last", bytesOf(10, 3))*)
      objects <- s.f.objects
      _ <- s.f.drain()
      there <- each(Sizes)((form, _) => s.bytesAt(OtherBucket, form))
      here <- each(Sizes)((form, _) => s.bytesAt(Bucket, s"$form c"))
    yield
      results should have size 7
      results.init.foreach(_ shouldBe a [ChangeResult.Moved])
      written(results.last).key shouldBe "last"
      objects shouldBe (Sizes.map((form, _) => s"$form c") :+ "last").sorted
      there shouldBe Sizes.map((_, size) => bytesOf(size, 1).toSeq)
      here shouldBe Sizes.map((_, size) => bytesOf(size, 2).toSeq)

  // -- Refusals --

  /** `changes`, made by `account` beside one that is allowed to it, are refused at the last with `code`, and nothing is
    * stored
    */
  private def refusedAlone(s: Setup, account: AccountId, code: String, changes: Change*): Future[ChangeRefused] =
    for
      before <- s.everything
      refusal <- withClue(s"$account, ${changes.last}: "):
        refused(changes.size - 1, code)(s.transact(changes*)(using s.as(account)))
      after <- s.everything
    yield
      after shouldBe before
      refusal

  prepares("access"): s =>
    val ok = Put(OtherBucket, "ok", bytesOf(5000, 9))
    val access = new BucketPublicAccess(s.gateway.service, s.buckets, new BucketSettings(s.gateway.service, s.buckets))
    for
      _ <- source(s, "k", 5000, 1)
      _ <- grant(s, OtherBucket, Reader, Permission.Read, Permission.Write)
      _ <- grant(s, OtherBucket, Stranger, Permission.Write)
      // Neither the right to read, nor the one to write
      _ <- refusedAlone(s, Writer, "AccessDenied", ok, Copy(Bucket -> "k", OtherBucket -> "copy"))
      _ <- refusedAlone(s, Writer, "AccessDenied", ok, Copy(Bucket -> "none", OtherBucket -> "copy"))
      _ <- refusedAlone(s, Stranger, "AccessDenied", ok, Copy(Bucket -> "k", OtherBucket -> "copy"))
      _ <- refusedAlone(s, Reader, "AccessDenied", ok, Copy(Bucket -> "k", Bucket -> "copy"))
      // Who may list is told what is missing
      _ <- refusedAlone(s, Reader, "NoSuchKey", ok, Copy(Bucket -> "none", OtherBucket -> "copy"))
      _ <- refusedAlone(s, Owner, "NoSuchBucket", ok, Copy("missing" -> "k", OtherBucket -> "copy"))
      _ <- refusedAlone(s, Owner, "NoSuchBucket", ok, Copy(Bucket -> "k", "missing" -> "copy"))
      // The one to delete
      _ <- refusedAlone(s, Reader, "AccessDenied", ok, Move(Bucket -> "k", OtherBucket -> "copy"))
      _ <- s.transact(ok, Copy(Bucket -> "k", OtherBucket -> "copy"))(using s.as(Reader))
      // A stranger may read what its ACL says, and nothing else is told, nor its tags
      _ <- access.setOwnership(Bucket, new AccessCheck(Authorize.Always), Some(ObjectOwnership.ObjectWriter))
      _ <- access.setBlock(Bucket, new AccessCheck(Authorize.Always), None)
      _ <- source(s, "open", 5000, 1, ObjectAcl(CannedAcl.PublicRead))
      _ <- refusedAlone(s, Stranger, "AccessDenied", ok, Copy(Bucket -> "k", OtherBucket -> "copy"))
      _ <- refusedAlone(s, Stranger, "AccessDenied", ok, Copy(Bucket -> "none", OtherBucket -> "copy"))
      tags <- refusedAlone(s, Stranger, "AccessDenied", ok, Copy(Bucket -> "open", OtherBucket -> "copy"))
      Vector(copy) <- s.transact(Copy(Bucket -> "open", OtherBucket -> "copy", tags = Some(ObjectTags.Empty)))(using
        s.as(Stranger))
      head <- s.head(OtherBucket, "copy")
    yield
      tags.error.getMessage should include ("tags")
      written(copy) shouldBe head
      (head.owner, head.tags, head.acl) shouldBe (Stranger, ObjectTags.Empty, ObjectAcl())

  prepares("what CopyObject refuses"): s =>
    val ok = Put(OtherBucket, "ok", bytesOf(5000, 9))
    for
      _ <- s.f.turn(Enabled)
      _ <- source(s, "k", 5000, 1)
      _ <- source(s, "marked", 5000, 1)
      marker <- s.f.remove("marked")
      _ <- s.httpPut(OtherBucket, "there", bytesOf(10, 1))
      _ <- refusedAlone(s, Owner, "NoSuchKey", ok, Copy(Bucket -> "marked", Bucket -> "copy"))
      _ <- refusedAlone(s, Owner, "InvalidRequest", ok, Copy(Bucket -> "marked", Bucket -> "copy", marker.versionId))
      _ <- refusedAlone(s, Owner, "NoSuchVersion", ok, Copy(Bucket -> "k", Bucket -> "copy", Some("0" * 32)))
      _ <- refusedAlone(s, Owner, "InvalidArgument", ok, Copy(Bucket -> "k", Bucket -> "copy", Some("none")))
      _ <- refusedAlone(s, Owner, "PreconditionFailed", ok,
        Copy(Bucket -> "k", Bucket -> "k", metadata = Some(NewMetadata),
          condition = Some(WritePrecondition.IfNoneMatch)))
      _ <- refusedAlone(s, Owner, "NoSuchKey", ok,
        Copy(Bucket -> "k", Bucket -> "none", condition = Some(WritePrecondition.IfMatch("*"))))
      _ <- refusedAlone(s, Owner, "PreconditionFailed", ok,
        Move(Bucket -> "k", OtherBucket -> "there", condition = Some(WritePrecondition.IfNoneMatch)))
      _ <- refusedAlone(s, Owner, "NoSuchKey", ok, Move(Bucket -> "none", Bucket -> "k2"))
      _ <- refusedAlone(s, Owner, "InvalidRequest", ok,
        Copy(Bucket -> "k", OtherBucket -> "x", lock = ObjectLock(hold = Some(LegalHold.On))))
    yield ()

  prepares("a damaged source fails, and is no missing one"): s =>
    for
      _ <- source(s, "k", 10, 1)
      _ <- s.f.overwrite("k", Array[Byte](1, 2, 3))
      err <- s.transact(Copy(Bucket -> "k", Bucket -> "copy")).failed
      _ <- s.f.remove("k")
      _ <- s.f.turn(Enabled)
      _ <- source(s, "v", 10, 1)
      _ <- source(s, "v", 10, 2)
      archived <- s.f.versionsOf("v").map(_(1).id)
      id = Some(archived.render)
      _ <- s.f.overwriteArchived("v", archived, Array[Byte](1, 2, 3))
      before <- s.everything
      named <- s.transact(Copy(Bucket -> "v", Bucket -> "copy", id),
        Put(Bucket, "beside", bytesOf(5000, 1))).failed
      after <- s.everything
      _ <- s.f.remove("v", id)
    yield
      err shouldBe an [IllegalStateException]
      named shouldBe an [IllegalStateException]
      after shouldBe before

  prepares("a source segment larger than the target's segments"): s =>
    val store = new NotingStore(s.gateway, s.buckets):
      override def segmentSize(record: BucketRecord): Future[Int] =
        Future.successful(if record.creationId == s.f.record.creationId then Segment else 4500)
    val s3 = s.through(new Combined(s.gateway, s.buckets, store))
    for
      _ <- source(s, "k", 5000, 1)
      _ <- source(s, "large", Large, 1)
      before <- s.everything
      err <- refused(1, "NotImplemented"):
        s.transact(Put(Bucket, "a", bytesOf(5000, 2)), Copy(Bucket -> "k", OtherBucket -> "copy"))(using s3)
      after <- s.everything
      // Its segments are not copied
      _ <- s.transact(Copy(Bucket -> "large", OtherBucket -> "large"), Copy(Bucket -> "k", Bucket -> "copy"))(using s3)
      _ = s.store.segments.addAll(store.segments)
      read <- s.bytesAt(OtherBucket, "large")
    yield
      err.change shouldBe a [Copy]
      after shouldBe before
      store.segments.size shouldBe 2
      read shouldBe bytesOf(Large, 1).toSeq
