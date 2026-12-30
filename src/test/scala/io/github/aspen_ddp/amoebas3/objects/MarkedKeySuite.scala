package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.codec.{IndexValue, ObjectVersion}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, DeleteObjectsRequest, HeadObjectRequest, ListObjectsRequest,
  BucketVersioning, DeleteResult, ObjectIdentifier}

import java.util.UUID
import scala.concurrent.Future

/** What the requests that know no versions yet make of a delete marker in the index: no object is there */
class MarkedKeySuite extends VersionFixtures:

  private val Marked = "k1"

  private def marker: IndexValue =
    Versions.withVersion(Versions.marker(Owner, UUID.randomUUID(), 5), ObjectVersion(ordinal = 5, random = 6))

  /** Objects at `k0` and `k2`, and `value` at `k1` between them */
  private def marked(value: IndexValue): Future[Fixture] =
    for
      f <- setup()
      _ <- f.putAll(List("k0", Marked, "k2"))
      _ <- f.overwrite(Marked, value.toByteArray)
    yield f

  private def held(f: Fixture): Future[Option[IndexValue]] =
    f.index.map(_.collectFirst { case (Marked, value, _) => value })

  private def head(f: Fixture): Future[Any] = f.store.head(HeadObjectRequest(Authorize.Always, Bucket, Marked))

  atest("a marked key is not found, copied, tagged or listed"):
    val value = marker
    audited: _ =>
      for
        f <- marked(value)
        failures <- Future.sequence(List(head(f).failed, f.copy(Marked, "to").failed, f.tag(Marked, "a" -> "b").failed))
        listed <- f.store.list(ListObjectsRequest(Authorize.Always, Bucket)).map(_.objects.map(_.key))
        now <- held(f)
      yield
        failures.foreach(_ shouldBe a[S3Error.NoSuchKey])
        listed shouldBe Vector("k0", "k2")
        now shouldBe Some(value)

  atest("a delete of a marked key puts another marker over it; by a record that knows no versions, one in a batch " +
    "fails alone, and leaves the marker"):
    val value = marker
    audited: _ =>
      for
        f <- marked(value)
        results <- f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket,
          Vector("k0", Marked, "k2").map(ObjectIdentifier(_))))
        batch <- held(f)
        left <- f.objects
        // Only a bucket that keeps versions has markers
        _ <- f.turn(BucketVersioning.Enabled)
        _ <- f.delete(Marked)
        alone <- f.versionsOf(Marked)
      yield
        results.map(_._2) shouldBe
          Vector(Right(DeleteResult()), Left(S3Error.InternalError()), Right(DeleteResult()))
        batch shouldBe Some(value)
        left shouldBe empty
        alone.map(_.value.value.isMarker) shouldBe Vector(true, true)
        alone.last.id shouldBe Versions.idOf(value)

  atest("a bulk delete of an object that a marker replaced since leaves the marker"):
    val value = marker
    audited: _ =>
      for
        f <- setup()
        _ <- f.putAll(List("k0", Marked))
        items <- f.items
        _ <- f.overwrite(Marked, value.toByteArray)
        _ <- new SeamDelete(f).delete(Bucket, f.record, items)((_, _) => true, (), () => Future.successful(true))
        now <- held(f)
        left <- f.objects
      yield
        now shouldBe Some(value)
        left shouldBe empty

  atest("a PUT over a marker makes the key's object, and archives the marker"):
    val value = marker
    audited: _ =>
      for
        f <- marked(value)
        // Only a bucket that keeps versions has markers
        _ <- f.turn(BucketVersioning.Enabled)
        _ <- f.putAll(List(Marked))
        _ <- head(f)
        left <- f.objects
        versions <- f.versionsOf(Marked)
      yield
        left shouldBe Vector("k0", "k1", "k2")
        versions.map(_.value.value.isMarker) shouldBe Vector(false, true)
        versions.last.id shouldBe Versions.idOf(value)
