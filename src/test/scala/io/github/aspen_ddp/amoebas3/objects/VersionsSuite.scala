package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.codec.{IndexValue, ObjectVersion}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, DeleteObjectsRequest, HeadObjectRequest, ListObjectsRequest,
  ObjectAcl, ObjectIdentifier, ObjectMetadata, ObjectTags}

import com.google.protobuf.ByteString
import org.scalatest.funsuite.AnyFunSuite

import java.util.{HexFormat, UUID}
import scala.concurrent.Future

class VersionsSuite extends AnyFunSuite:

  private val WriteId = new UUID(1, 2)
  private val Millis = 1700000000000L

  private val entry = IndexValue().withEntry(IndexEntries.objectEntry("key", 5,
    BodyDigests(5, Array.tabulate(16)(_.toByte), None), AccountId.hashOf("golden"),
    ObjectMetadata(contentType = Some("text/plain")), ObjectAcl(), ObjectTags.stored(Seq("a" -> "b")), WriteId, Millis,
    IndexValue.ObjectEntry.Data.Inline(ByteString.copyFromUtf8("hello"))))

  private val marker = Versions.marker(Owner, WriteId, Millis)

  private val values = List("an object" -> entry, "a marker" -> marker)

  private val nullVersion = VersionId(7, 8)

  /** A current version's message, with everything such a one can have */
  private val current = ObjectVersion(ordinal = 9, random = -3, nullVersion = ByteString.copyFrom(nullVersion.bytes),
    lastPromotion = 11)

  private def versionOf(value: IndexValue): Option[ObjectVersion] =
    value.value.entry.flatMap(_.version).orElse(value.value.marker.flatMap(_.version))

  // Recorded before index entries could have a version
  test("an entry without a version is encoded as it was before there were any"):
    val before = "126c08051210000102030405060708090a0b0c0d0e0f220c0a0a746578742f706c61696e2880d095ffbc313220dd56de41" +
      "37951d9c92681b03416ec15f886b4482a27e3a517d32f085244cbe5d3a1000000000000000010000000000000002420568656c6c6f" +
      "7a060a0161120162"
    assert(HexFormat.of().formatHex(entry.toByteArray) == before)

  test("a marker has its owner, time and write id, and no version yet"):
    val made = marker.getMarker
    assert(AccountIds.decode(made.owner, "the marker's owner") == Owner)
    assert(made.createdMillis == Millis)
    assert(Versions.writeId(marker) == WriteId)
    assert(made.version.isEmpty)

  for (what, value) <- values do
    test(s"$what without a version is the null version, of its time"):
      assert(Versions.idOf(value) == VersionId(Millis, 0))
      assert(Versions.isNull(value))
      assert(Versions.shownId(value) == "null")
      assert(Versions.nullVersion(value).isEmpty)
      assert(Versions.writeId(value) == WriteId)

    test(s"$what with a version is shown by its id, or as null"):
      val versioned = Versions.withVersion(value, current)
      assert(Versions.idOf(versioned) == VersionId(9, -3))
      assert(!Versions.isNull(versioned))
      assert(Versions.shownId(versioned) == VersionId(9, -3).render)
      assert(Versions.nullVersion(versioned).contains(nullVersion))
      val asNull = Versions.withVersion(value, current.withIsNull(true))
      assert(Versions.idOf(asNull) == VersionId(9, -3))
      assert(Versions.shownId(asNull) == "null")

    test(s"$what archived keeps its id and all else, and says since when it is not current"):
      val archived = Versions.archived(Versions.withVersion(value, current), 1234)
      assert(versionOf(archived).contains(ObjectVersion(ordinal = 9, random = -3, noncurrentMillis = 1234)))
      assert(Versions.withVersion(archived, current) == Versions.withVersion(value, current))

    test(s"$what without a version stays the null version when archived"):
      val archived = Versions.archived(value, 1234)
      assert(versionOf(archived).contains(ObjectVersion(ordinal = Millis, isNull = true, noncurrentMillis = 1234)))
      assert(Versions.idOf(archived) == Versions.idOf(value))
      assert(Versions.shownId(archived) == "null")

    test(s"$what promoted is no longer noncurrent, and takes over the null version"):
      val archived = Versions.archived(Versions.withVersion(value, current), 1234)
      val promoted = Versions.promoted(archived, Some(nullVersion), 99)
      assert(versionOf(promoted).contains(current.withLastPromotion(99)))
      assert(Versions.nullVersion(Versions.promoted(archived, None, 99)).isEmpty)

  test("a tombstone is no version"):
    val tombstone = IndexEntries.tombstone(WriteId, Millis)
    assertThrows[IllegalArgumentException](Versions.idOf(tombstone))
    assertThrows[IllegalArgumentException](Versions.writeId(tombstone))
    assertThrows[IllegalArgumentException](Versions.archived(tombstone, 1))

  test("a sound marker and a sound version are read, and damaged ones count as damaged"):
    def read(value: IndexValue): IndexValue = IndexEntries.parseSound("key", value.toByteArray)
    for (_, value) <- values; sound <- List(value, Versions.withVersion(value, current)) do
      assert(read(sound) == sound)
      assert(IndexEntries.parseOrDamaged("key", sound.toByteArray) == sound)
    val short = ByteString.copyFrom(Array[Byte](1, 2, 3))
    val damaged = IndexValue().withMarker(marker.getMarker.withWriteId(short)) ::
      values.map((_, value) => Versions.withVersion(value, current.withNullVersion(short)))
    for value <- damaged do
      assertThrows[IllegalStateException](read(value))
      assert(IndexEntries.parseOrDamaged("key", value.toByteArray).value.isEntry)

/** What the requests that know no versions yet make of a delete marker in the index: no object is there */
class MarkedKeySuite extends DeleteFixtures:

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

  atest("a delete of a marked key, alone or in a batch, succeeds and leaves the marker"):
    val value = marker
    audited: _ =>
      for
        f <- marked(value)
        _ <- f.delete(Marked)
        alone <- held(f)
        results <- f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket,
          Vector("k0", Marked, "k2").map(ObjectIdentifier(_))))
        batch <- held(f)
        left <- f.objects
      yield
        results.map(_._2.isRight) shouldBe Vector(true, true, true)
        (alone, batch) shouldBe (Some(value), Some(value))
        left shouldBe empty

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

  atest("a PUT over a marker makes the key's object"):
    audited: _ =>
      for
        f <- marked(marker)
        _ <- f.putAll(List(Marked))
        _ <- head(f)
        left <- f.objects
      yield left shouldBe Vector("k0", "k1", "k2")
