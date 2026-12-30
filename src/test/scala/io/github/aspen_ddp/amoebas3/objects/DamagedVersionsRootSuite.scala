package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.S3Errors
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.amoebas3.uploads.Uploads
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.Value

import com.google.protobuf.ByteString

import java.security.MessageDigest
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** A bucket whose record does not lead to its versions tree any more: what needs the tree fails, rather than take it
  * for empty, and the rest goes on. Once the root is repaired nothing is lost
  */
class DamagedVersionsRootSuite extends VersionFixtures:
  // A write that is tried again without end fails its test
  override def testTimeout: FiniteDuration = 60.seconds

  private val Damages = List("damaged" -> ByteString.copyFrom(Array[Byte](1, 2, 3)), "lost" -> ByteString.EMPTY)
  private val Garbage = Damages.head._2
  private val Null = Some(VersionIds.Null)

  private def small(seed: Int): Array[Byte] = bytesOf(10, seed)

  private def changeRecord(f: Fixture)(change: BucketRecord => BucketRecord): Future[Unit] =
    val registry = f.gateway.service.tree(ServiceTree.Buckets, settled = false)
    val key = Buckets.registryKey(Bucket)
    for
      _ <- waitForTransactionsToComplete()
      held <- registry.get(key).map(_.get)
      changed = change(BucketRecord.parseFrom(held.value.bytes))
      _ <- client.transact: tx =>
        given Transaction = tx
        val insert = TKVLInsert(key, Value(changed.toByteArray), requiredRevision = Some(held.revision))
        registry.prepareUpdates(List(insert), Nil)
      _ <- waitForTransactionsToComplete()
    yield ()

  /** Runs `body` while the root of the versions tree is `root`, and puts the sound one back */
  private def damaged[A](f: Fixture, root: ByteString = Garbage)(body: => Future[A]): Future[A] =
    for
      sound <- f.buckets.getUnchecked(Bucket).map(_.get.versionsRoot)
      _ <- changeRecord(f)(_.withVersionsRoot(root))
      result <- body
      _ <- changeRecord(f)(_.withVersionsRoot(sound))
    yield result

  private case class Ids(a1: Option[String], a2: Option[String], marker: Option[String], c2: Option[String],
                         d1: Option[String])

  /** `old`, the null version, from before versioning; `a` = 1, 2; `b` = 3 under a marker; `c` = 4, 5; `d` = 6 */
  private def fill(f: Fixture): Future[Ids] =
    for
      _ <- f.put("old", small(9))
      _ <- f.turn(Enabled)
      a1 <- f.put("a", small(1))
      a2 <- f.put("a", small(2))
      _ <- f.put("b", small(3))
      marker <- f.remove("b")
      _ <- f.put("c", small(4))
      c2 <- f.put("c", small(5))
      d1 <- f.put("d", small(6))
    yield
      Ids(a1.versionId, a2.versionId, marker.versionId, c2.versionId, d1.versionId)

  private def complete(f: Fixture, key: String, bytes: Array[Byte]): Future[ObjectInfo] =
    val uploads = new Uploads(f.gateway, f.buckets, f.store)
    for
      created <- uploads.create(CreateUploadRequest(Authorize.Always, Bucket, key, Owner))
      digests = BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)
      part <- uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, key, created.uploadId, 1, bytes.length,
        ByteStream(bytes), Future.successful(digests)))
      info <- uploads.complete(CompleteUploadRequest(Authorize.Always, Bucket, key, created.uploadId,
        Vector(CompletedPart(part.partNumber, part.etag))))
    yield info

  /** What a client is answered by each of `requests`, one after another: its error, or None */
  private def answers(requests: (String, () => Future[Any])*): Future[Vector[(String, Option[S3Error])]] =
    each(requests): (name, request) =>
      request().transform(outcome => scala.util.Success(name -> outcome.failed.toOption.map(S3Errors.toS3Error)))

  private def allFail(answered: Vector[(String, Option[S3Error])]) =
    answered.filterNot(_._2.exists(_.isInstanceOf[S3Error.InternalError])) shouldBe empty

  private def allSucceed(answered: Vector[(String, Option[S3Error])]) =
    answered.filter(_._2.isDefined) shouldBe empty

  private def listed(f: Fixture): Future[Vector[ListedVersion]] =
    f.store.listVersions(ListObjectVersionsRequest(Authorize.Always, Bucket)).map(_.versions)

  private def namesOf(versions: Vector[ListedVersion]): Vector[(String, String)] = versions.map:
    case ListedVersion.Object(info, _) => info.key -> info.versionId.get
    case ListedVersion.Marker(key, id, _, _, _) => key -> id

  private def objects(f: Fixture): Future[Vector[String]] =
    f.store.list(ListObjectsRequest(Authorize.Always, Bucket)).map(_.objects.map(_.key))

  for
    (what, root) <- Damages
    state <- List(Enabled, Suspended)
  do
    tested(s"a versions root that is $what, when $state: what needs an old version fails, the rest works"): f =>
      for
        ids <- fill(f)
        _ <- f.turn(state)
        before <- f.versions
        shown <- listed(f)
        (refused, served, names) <- damaged(f, root):
          for
            refused <- answers(
              "GET" -> (() => f.get("a", ids.a1)),
              "HEAD" -> (() => f.head("a", ids.a1)),
              "parts" -> (() => f.parts("a", ids.a1)),
              "tags" -> (() => f.tagged("a", ids.a1, "k" -> "v")),
              "ACL" -> (() => f.closed("a", ids.a1, CannedAcl.PublicRead)),
              "copy" -> (() => f.copyVersion("a", ids.a1, "copied")),
              "list" -> (() => listed(f)))
            served <- answers(
              "GET" -> (() => f.get("a")),
              "GET by id" -> (() => f.get("a", ids.a2)),
              "GET null" -> (() => f.get("old", Null)),
              "HEAD" -> (() => f.head("a")),
              "tags" -> (() => f.tagged("d", None, "k" -> "v")),
              "PUT of a new key" -> (() => f.put("new", small(7))),
              "copy to a new key" -> (() => f.copy("a", "out")),
              "Complete of a new key" -> (() => complete(f, "completed", small(8))),
              "DELETE of a key that is not there" -> (() => f.remove("absent")))
            names <- objects(f)
          yield (refused, served, names)
        after <- f.versions
        a1 <- f.bytes("a", ids.a1)
        shownAfter <- listed(f)
      yield
        allFail(refused)
        allSucceed(served)
        names shouldBe Vector("a", "c", "completed", "d", "new", "old", "out")
        for (key, versions) <- before do
          after(key).map(_.id) shouldBe versions.map(_.id)
        a1 shouldBe small(1).toSeq
        namesOf(shownAfter).filter((key, _) => before.contains(key)) shouldBe namesOf(shown)

    tested(s"a versions root that is $what, when $state: no version is deleted, brought back or written over"): f =>
      val seams = f.store.asInstanceOf[VersionSeams]
      for
        ids <- fill(f)
        _ <- f.turn(state)
        before <- f.versions
        writes <- damaged(f, root):
          @volatile var tries = 0
          seams.beforeArchiveWrite = _ =>
            tries += 1
            Future.unit
          for
            refused <- answers(
              "DELETE of an old version" -> (() => f.remove("a", ids.a1)),
              "DELETE of the current version" -> (() => f.remove("a", ids.a2)),
              "DELETE of a marker" -> (() => f.remove("b", ids.marker)),
              "DELETE of the only version" -> (() => f.remove("d", ids.d1)))
            archiving <- answers(
              "PUT" -> (() => f.put("a", small(7))),
              "large PUT" -> (() => f.put("a", bytesOf(Segment + 10, 7))),
              "copy" -> (() => f.copy("d", "a")),
              "copy onto itself" -> (() => f.copyOntoItself("a")),
              "Complete" -> (() => complete(f, "a", small(7))),
              "DELETE" -> (() => f.remove("a")),
              "DELETE over a marker" -> (() => f.remove("b")))
          yield
            allFail(refused)
            allFail(archiving)
            (tries, archiving.size)
        after <- f.versions
        undeleted <- f.remove("b", ids.marker)
        b1 <- f.bytes("b")
      yield
        // Each is tried once
        writes._1 shouldBe writes._2
        after shouldBe before
        undeleted.deleteMarker shouldBe true
        b1 shouldBe small(3).toSeq

  tested("DeleteObjects over a damaged versions root: each key that needs it fails, the others are done"): f =>
    def mention(key: String, id: Option[String] = None) = ObjectIdentifier(key, id)
    for
      ids <- fill(f)
      before <- f.versions
      asked = Vector(mention("a", ids.a1), mention("b", ids.marker), mention("c", ids.c2), mention("d", ids.d1),
        mention("absent"))
      plain = Vector(mention("a"), mention("c"), mention("old"), mention("missing"))
      (byId, byKey) <- damaged(f):
        for
          byId <- f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket, asked))
          byKey <- f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket, plain))
        yield (byId, byKey)
      after <- f.versions
    yield
      byId.map((id, answer) => id.key -> answer.isRight) shouldBe
        Vector("a" -> false, "b" -> false, "c" -> false, "d" -> false, "absent" -> true)
      byKey.map((id, answer) => id.key -> answer.isRight) shouldBe
        Vector("a" -> false, "c" -> false, "old" -> false, "missing" -> true)
      (byId ++ byKey).flatMap(_._2.left.toOption).foreach(_ shouldBe a[S3Error.InternalError])
      after -- List("absent", "missing") shouldBe before

  tested("when Suspended the null version is replaced and deleted over a damaged versions root"): f =>
    for
      _ <- fill(f)
      _ <- f.put("other", small(1))
      _ <- f.turn(Suspended)
      _ <- f.put("null", small(1))
      answered <- damaged(f):
        for
          one <- answers("PUT" -> (() => f.put("old", small(8))), "DELETE" -> (() => f.remove("null")))
          many <- f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket,
            Vector(ObjectIdentifier("old"), ObjectIdentifier("other"))))
        yield
          many.map((id, answer) => id.key -> answer.isRight) shouldBe Vector("old" -> true, "other" -> false)
          one
      old <- f.versionsOf("old")
    yield
      allSucceed(answered)
      old.map(_.value.value.isMarker) shouldBe Vector(true)

  for (what, root) <- Damages do
    tested(s"a bucket whose versioning was never set, its versions root $what, serves as it did"): f =>
      for
        _ <- f.put("a", small(1))
        _ <- f.put("b", small(1))
        _ <- changeRecord(f)(_.withVersionsRoot(root))
        _ <- f.put("a", small(2))
        held <- f.bytes("a", Null)
        all <- listed(f)
        missing <- f.get("a", Some(VersionId(1, 2).render)).failed
        _ <- f.remove("a", Null)
        many <- f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket,
          Vector(ObjectIdentifier("b"), ObjectIdentifier("a", Null))))
        left <- objects(f)
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        gone <- f.buckets.getUnchecked(Bucket)
      yield
        held shouldBe small(2).toSeq
        all should have size 2
        missing shouldBe a[S3Error.NoSuchVersion]
        many.forall(_._2.isRight) shouldBe true
        left shouldBe empty
        gone shouldBe None

  tested("a bucket with a damaged versions root is not deleted while it has versions, and stays in use"): f =>
    for
      _ <- fill(f)
      refused <- damaged(f):
        for
          refused <- f.buckets.delete(Bucket, f.gateway, Authorize.Always).failed
          _ <- f.put("new", small(7))
        yield refused
    yield
      refused shouldBe S3Error.BucketNotEmpty(Bucket)

  atest("a bucket with a damaged versions root and no version left is deleted, and the rest of it freed"):
    for
      f <- setup()
      _ <- f.turn(Enabled)
      put <- f.put("a", small(1))
      _ <- f.remove("a", put.versionId)
      record <- f.buckets.getUnchecked(Bucket).map(_.get)
      _ <- changeRecord(f)(_.withVersionsRoot(Garbage))
      _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
      gone <- f.buckets.getUnchecked(Bucket)
      _ <- f.drain()
      freed <- freed(List(Buckets.stateObject(record), Buckets.settingsObject(record)))
    yield
      gone shouldBe None
      freed should contain only true

  for (what, root) <- Damages do
    atest(s"a bucket that keeps versions and whose versions root is $what is removed by an administrator"):
      for
        f <- setup()
        _ <- fill(f)
        sound <- f.buckets.removeDamaged(Bucket).failed
        _ <- changeRecord(f)(_.withVersionsRoot(root))
        _ <- f.buckets.removeDamaged(Bucket)
        gone <- f.buckets.getUnchecked(Bucket)
        again <- new BucketRegistry(f.gateway.service).create(Bucket, Owner)
        // What was queued for the bucket ends
        _ <- f.drain()
      yield
        sound.getMessage should include("not damaged")
        gone shouldBe None
        again.name shouldBe Bucket
