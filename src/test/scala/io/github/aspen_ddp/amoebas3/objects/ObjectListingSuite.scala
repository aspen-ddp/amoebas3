package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.Value

import java.security.MessageDigest
import java.util.UUID
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Future

class ObjectListingSuite extends AmoebaS3Suite:

  private val Bucket = "bucket-a"
  private val Owner = "AKEY"

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  /** An object store that records where each listing walk starts */
  private class WalkRecording(gateway: Gateway, buckets: BucketRegistry) extends ObjectStore(gateway, buckets):
    val walks: ArrayBuffer[Seq[Byte]] = ArrayBuffer.empty
    override private[objects] def listWalkStarted(from: Array[Byte]): Unit = synchronized:
      walks += from.toSeq

    def walkCount: Int = synchronized(walks.size)

  private case class Fixture(buckets: BucketRegistry, store: WalkRecording):
    def record: Future[BucketRecord] = buckets.get(Bucket).map(_.get)

    def put(key: String, size: Int = 1): Future[ObjectInfo] =
      val bytes = Array.fill[Byte](size)(7)
      store.put(PutObjectRequest(Bucket, key, bytes.length, ByteStream(bytes),
        Future.successful(BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)), Owner))

    def putAll(keys: Seq[String], size: Int = 1): Future[Unit] =
      keys.foldLeft(Future.unit)((prev, key) => prev.flatMap(_ => put(key, size).map(_ => ())))

    def deleteAll(keys: Seq[String]): Future[Unit] =
      keys.foldLeft(Future.unit): (prev, key) =>
        prev.flatMap(_ => store.delete(DeleteObjectRequest(Bucket, key)).map(_ => ()))

    def list(prefix: String = "", delimiter: Option[String] = None, after: Option[String] = None,
             maxKeys: Int = 1000): Future[ListObjectsResult] =
      store.list(ListObjectsRequest(Bucket, prefix, delimiter, after, maxKeys))

    /** Writes raw `bytes` at `key`, as a test only may: unguarded, under DoesNotExist alone */
    def insertRaw(key: String, bytes: Array[Byte]): Future[Unit] =
      record.flatMap: r =>
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: an insert of a key absent until now")
          buckets.indexTree(Bucket, r, settled = false)
            .prepareUpdates(List(TKVLInsert(IndexEntries.indexKey(key), Value(bytes))), Nil)

  private def setup(): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      Fixture(buckets, new WalkRecording(started, buckets))

  private def keys(r: ListObjectsResult): Vector[String] = r.objects.map(_.key)

  atest("a listing skips tombstones, and a run of them before a live key"):
    val bs = (1 to 20).map(i => f"b$i%02d")
    for
      f <- setup()
      _ <- f.putAll(Seq("a") ++ bs ++ Seq("c"))
      _ <- f.deleteAll(bs)
      all <- f.list()
      first <- f.list(maxKeys = 1)
      rest <- f.list(after = Some("a"))
    yield
      keys(all) shouldBe Vector("a", "c")
      all.truncated shouldBe false
      keys(first) shouldBe Vector("a")
      first.truncated shouldBe true
      first.nextAfter shouldBe Some("a")
      keys(rest) shouldBe Vector("c")
      rest.truncated shouldBe false

  atest("keys list in UTF-8 byte order"):
    for
      f <- setup()
      _ <- f.putAll(Seq("\uE000", "\uD83D\uDE00", "z"))
      all <- f.list()
    yield
      keys(all) shouldBe Vector("z", "\uE000", "\uD83D\uDE00")

  atest("a listing reports what HEAD reports"):
    for
      f <- setup()
      segmentSize <- f.record.flatMap(f.store.segmentSize)
      _ <- f.put("inline", 100)
      _ <- f.put("segment", segmentSize)
      all <- f.list()
      heads <- Future.sequence(Seq("inline", "segment").map(k => f.store.head(HeadObjectRequest(Bucket, k))))
    yield
      all.objects shouldBe heads.toVector

  atest("a missing bucket is NoSuchBucket; maxKeys 0 is an empty untruncated page read without a walk"):
    for
      f <- setup()
      _ <- f.put("a")
      empty <- f.list(maxKeys = 0)
      missing <- f.store.list(ListObjectsRequest("no-such-bucket")).failed
    yield
      empty shouldBe ListObjectsResult(Vector.empty, Vector.empty, false, None)
      f.store.walkCount shouldBe 0
      missing shouldBe a[S3Error.NoSuchBucket]

  atest("an index value that does not parse fails the listing"):
    for
      f <- setup()
      _ <- f.putAll(Seq("a", "c"))
      _ <- f.insertRaw("bad", Array.emptyByteArray)
      err <- f.list().failed
    yield
      err shouldBe an[IllegalStateException]
