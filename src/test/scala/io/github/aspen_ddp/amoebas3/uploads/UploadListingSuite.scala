package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.ObjectStore
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.Value

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Future

class UploadListingSuite extends AmoebaS3Suite:

  private val Bucket = "bucket-a"

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  /** Uploads that record where each listing walk starts */
  private class WalkRecording(gateway: Gateway, buckets: BucketRegistry)
    extends Uploads(gateway, buckets, new ObjectStore(gateway, buckets)):
    val walks: ArrayBuffer[Seq[Byte]] = ArrayBuffer.empty
    override private[uploads] def listWalkStarted(from: Array[Byte]): Unit = synchronized:
      walks += from.toSeq

    def walkCount: Int = synchronized(walks.size)

  private case class Fixture(buckets: BucketRegistry, uploads: WalkRecording):
    /** Starts an upload of each of `keys` in turn, with `pad` bytes of user metadata each */
    def create(keys: Seq[String], pad: Int = 0): Future[Vector[UploadInfo]] =
      val metadata = if pad == 0 then ObjectMetadata() else ObjectMetadata(user = Vector("pad" -> "x" * pad))
      keys.foldLeft(Future.successful(Vector.empty[UploadInfo])): (prev, key) =>
        prev.flatMap(acc =>
          uploads.create(CreateUploadRequest(Authorize.Always, Bucket, key, Owner, metadata)).map(acc :+ _))

    def list(prefix: String = "", delimiter: Option[String] = None, afterKey: Option[String] = None,
             afterUploadId: Option[String] = None, maxUploads: Int = 1000): Future[ListUploadsResult] =
      uploads.listUploads(ListUploadsRequest(Authorize.Always, Bucket, prefix, delimiter, afterKey, afterUploadId,
        maxUploads))

  private def setup(): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      Fixture(buckets, new WalkRecording(started, buckets))

  /** The listing order: by key in UTF-8 byte order, then id */
  private def ordered(infos: Seq[UploadInfo]): Vector[(String, String)] =
    infos.map(u => u.key -> u.uploadId).toVector.sorted(using Ordering.Tuple2(using Listing.Utf8Order, Ordering.String))

  private def pairs(r: ListUploadsResult): Vector[(String, String)] = r.uploads.map(u => u.key -> u.uploadId)

  // Uploads with 4000 bytes of metadata: a 16 KiB node holds about three, so 30 of them span about ten nodes
  private val Pad = 4000
  private val spanning = (0 until 30).map(i => f"d/$i%02d")

  atest("uploads list by key then id, ended ones skipped"):
    audited: _ =>
      for
        f <- setup()
        infos <- f.create(Seq("b", "a", "c", "a", "b", "a"))
        aborted = infos(4)
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, aborted.key, aborted.uploadId))
        r <- f.list()
        missing <- f.uploads.listUploads(ListUploadsRequest(Authorize.Always, "nope")).failed
      yield
        pairs(r) shouldBe ordered(infos.filterNot(_ == aborted))
        r.uploads.head shouldBe infos.filter(_.key == "a").minBy(_.uploadId)
        r.commonPrefixes shouldBe empty
        r.truncated shouldBe false
        r.nextAfterKey shouldBe None
        r.nextAfterUploadId shouldBe None
        missing shouldBe S3Error.NoSuchBucket("nope")

  atest("several uploads of one key count one each towards maxUploads"):
    audited: _ =>
      for
        f <- setup()
        infos <- f.create(Seq("k", "k", "k", "m"))
        first <- f.list(maxUploads = 2)
        rest <- f.list(afterKey = first.nextAfterKey, afterUploadId = first.nextAfterUploadId, maxUploads = 2)
        none <- f.list(maxUploads = 0)
      yield
        val all = ordered(infos)
        pairs(first) shouldBe all.take(2)
        first.truncated shouldBe true
        first.nextAfterKey shouldBe Some("k")
        first.nextAfterUploadId shouldBe Some(all(1)._2)
        pairs(rest) shouldBe all.drop(2)
        rest.truncated shouldBe false
        none shouldBe ListUploadsResult(Vector.empty, Vector.empty, truncated = false)

  atest("afterKey alone skips every upload of that key; with afterUploadId resumes after that upload"):
    audited: _ =>
      for
        f <- setup()
        infos <- f.create(Seq("j", "k", "k", "k", "m"))
        all = ordered(infos)
        alone <- f.list(afterKey = Some("k"))
        resumed <- f.list(afterKey = Some("k"), afterUploadId = Some(all(1)._2))
        malformed <- f.list(afterKey = Some("k"), afterUploadId = Some("g"))
        beforeAll <- f.list(afterKey = Some("k"), afterUploadId = Some("0"))
      yield
        pairs(alone) shouldBe all.filter(_._1 == "m")
        pairs(resumed) shouldBe all.drop(2)
        // Not an id: compared as a string, as the in-memory backend does ("0" before every id, "g" after)
        pairs(malformed) shouldBe all.filter(_._1 == "m")
        pairs(beforeAll) shouldBe all.drop(1)

  atest("prefix and delimiter give common prefixes, seeking past them"):
    audited: _ =>
      for
        f <- setup()
        a <- f.create(Seq("a"))
        d <- f.create(spanning, Pad)
        z <- f.create(Seq("z"))
        grouped <- f.list(delimiter = Some("/"))
        groupedWalks = f.uploads.walkCount
        prefixed <- f.list(prefix = "d/1")
      yield
        pairs(grouped) shouldBe ordered(a ++ z)
        grouped.commonPrefixes shouldBe Vector("d/")
        groupedWalks shouldBe 2
        f.uploads.walks(1) shouldBe UploadKeys.keyPrefix(Listing.successorBytes("d/")).toSeq
        pairs(prefixed) shouldBe ordered(d.filter(_.key.startsWith("d/1")))
        f.uploads.walkCount shouldBe 3
        f.uploads.walks(2) shouldBe UploadKeys.keyPrefix("d/1".getBytes(UTF_8)).toSeq

  atest("keys a, a\\u0000x and a/b under delimiter / group right"):
    audited: _ =>
      for
        f <- setup()
        infos <- f.create(Seq("a/b", "a\u0000x", "a", "a/c", "a\u0000y"))
        slash <- f.list(delimiter = Some("/"))
        nul <- f.list(delimiter = Some("\u0000"))
        afterGroup <- f.list(delimiter = Some("/"), afterKey = Some("a/"))
      yield
        pairs(slash) shouldBe ordered(infos.filter(u => u.key == "a" || u.key.startsWith("a\u0000")))
        slash.commonPrefixes shouldBe Vector("a/")
        pairs(nul) shouldBe ordered(infos.filter(u => u.key == "a" || u.key.startsWith("a/")))
        nul.commonPrefixes shouldBe Vector("a\u0000")
        pairs(afterGroup) shouldBe empty
        afterGroup.commonPrefixes shouldBe empty

  atest("nextAfterUploadId is None when a page ends on a common prefix"):
    audited: _ =>
      for
        f <- setup()
        infos <- f.create(Seq("a", "d/1", "d/2", "z"))
        r <- f.list(delimiter = Some("/"), maxUploads = 2)
        rest <- f.list(delimiter = Some("/"), afterKey = r.nextAfterKey, afterUploadId = r.nextAfterUploadId)
      yield
        pairs(r) shouldBe ordered(infos.filter(_.key == "a"))
        r.commonPrefixes shouldBe Vector("d/")
        r.truncated shouldBe true
        r.nextAfterKey shouldBe Some("d/")
        r.nextAfterUploadId shouldBe None
        pairs(rest) shouldBe ordered(infos.filter(_.key == "z"))
        rest.commonPrefixes shouldBe empty

  atest("an upload record that does not parse is left out of the listing"):
    for
      f <- setup()
      _ <- f.create(Seq("a", "c"))
      record <- f.buckets.getUnchecked(Bucket).map(_.get)
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: an insert of a key absent until now")
        f.buckets.uploadsTree(Bucket, record, settled = false).prepareUpdates(
          List(TKVLInsert(UploadKeys.uploadKey("b", UploadKeys.newUploadId()), Value(Array[Byte](1)))), Nil)
      r <- f.list()
    yield
      pairs(r).map(_._1) shouldBe Vector("a", "c")
