package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.cleanup.{CleanupDrainer, CleanupFixtures}
import io.github.aspen_ddp.amoebas3.codec.CleanupEntry
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, RootObjects, SmallTreeStore}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectPointer, Value}

import org.scalatest.Assertion

import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.util.Random

/** UploadPartCopy through AspenBackend while its source, or its upload, changes under it. What it copies otherwise is
  * the library's conformance suite's
  */
class PartCopySuite extends AmoebaS3Suite with CleanupFixtures:

  private val Bucket = "bucket-a"
  private val Segment = 8192
  private val Segments = 6

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private def bytesOf(n: Int, seed: Int): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  private def digests(bytes: Array[Byte]): BodyDigests =
    BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)

  /** A backend of small segments. `duringCopy` runs once the first segment of the next object read has been handed to
    * its reader
    */
  private class Backend(gateway: Gateway, buckets: BucketRegistry)
      extends AspenBackend(gateway, buckets, new SmallTreeStore(gateway, buckets, Segment, 16 * 1024)):
    @volatile var duringCopy: () => Future[Unit] = () => Future.unit
    override def getObject(request: GetObjectRequest): Future[ObjectData] =
      super.getObject(request).map: data =>
        val reads = new AtomicInteger(0)
        data.copy(body = new ByteStream:
          def read(): Future[Option[ByteBuffer]] =
            if reads.incrementAndGet() == 2 then duringCopy().flatMap(_ => data.body.read()) else data.body.read()
          def cancel(): Unit = data.body.cancel())

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry, backend: Backend, upload: UploadInfo):

    def put(key: String, bytes: Array[Byte]): Future[ObjectInfo] =
      backend.putObject(PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
        Future.successful(digests(bytes)), Owner))

    def part(number: Int, bytes: Array[Byte]): Future[PartInfo] =
      backend.uploadPart(UploadPartRequest(Authorize.Always, Bucket, "dst", upload.uploadId, number, bytes.length,
        ByteStream(bytes), Future.successful(digests(bytes))))

    /** Copies all of `src` to part `number`, running `during` in the middle, which must have run by the end */
    def copyPart(number: Int)(during: => Future[Unit]): Future[PartInfo] =
      val ran = new AtomicInteger(0)
      backend.duringCopy = () =>
        ran.incrementAndGet()
        during
      backend.uploadPartCopy(UploadPartCopyRequest(Authorize.Always, Authorize.Always, Bucket, "dst", upload.uploadId,
        number, CopySource(Bucket, "src")))
        .andThen(_ => backend.duringCopy = () => Future.unit)
        .transform: outcome =>
          ran.get shouldBe 1
          outcome

    def parts: Future[Vector[PartInfo]] =
      backend.listParts(ListPartsRequest(Authorize.Always, Bucket, "dst", upload.uploadId)).map(_.parts)

    def sourceSegments: Future[List[ObjectPointer]] =
      for
        record <- buckets.getUnchecked(Bucket).map(_.get)
        held <- buckets.indexTree(Bucket, record).get(IndexEntries.indexKey("src"))
        root = IndexEntries.rootObject(IndexEntries.parse(held.get.value.bytes).getEntry).get
        tree <- segmentTree(client, root)
      yield
        tree.entries.sortBy((k, _) => RootObjects.offsetOf(k)).map((_, v) => ObjectPointer(v.bytes))

    /** Once a copy failed: its root object is queued to be freed, and after cleanup has emptied the queue that object,
      * its tree's nodes and its segments are gone, and so is every in-flight entry
      */
    def leavesNothing(): Future[Assertion] =
      val now = new java.util.concurrent.atomic.AtomicLong(System.currentTimeMillis() + 1.day.toMillis)
      val drainer = CleanupDrainer.create(gateway, buckets, () => now.get)
      def drained(rounds: Int): Future[Unit] =
        for
          _ <- waitForTransactionsToComplete()
          _ <- drainer.drainOnce()
          left <- queued(gateway)
          _ <-
            if left.isEmpty then Future.unit
            else if rounds <= 1 then Future.failed(new AssertionError(s"The cleanup queue does not drain: $left"))
            else
              now.addAndGet(CleanupDrainer.MaxBackoff.toMillis)
              drained(rounds - 1)
        yield ()
      for
        _ <- waitForTransactionsToComplete()
        queue <- queued(gateway)
        roots = queue.collect:
          case (_, CleanupEntry(CleanupEntry.Entry.FreeObject(o), _)) => KeyValueObjectPointer(o.rootObject.toByteArray)
        trees <- Future.sequence(roots.map(segmentTree(client, _)))
        objects = roots ++ trees.flatMap(t => t.nodes ++ t.segments)
        early <- Future.sequence(objects.map(provenDeleted(client, _)))
        _ <- drained(rounds = 10)
        freed <- Future.sequence(objects.map(provenDeleted(client, _)))
        inFlight <- gateway.inFlight().foldLeft(0)((n, contents) => n + contents.size)
      yield
        roots.size shouldBe 1
        trees.head.segments should not be empty
        early.exists(identity) shouldBe false
        freed.forall(identity) shouldBe true
        inFlight shouldBe 0

  /** With `src` of `source`'s bytes, and an upload of `dst` */
  private def setup(source: Array[Byte]): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
      backend = new Backend(started, buckets)
      upload <- backend.createMultipartUpload(CreateUploadRequest(Authorize.Always, Bucket, "dst", Owner))
      f = Fixture(started, buckets, backend, upload)
      _ <- f.put("src", source)
    yield
      f

  atest("a source overwritten during the copy gives the part its old bytes"):
    audited: _ =>
      val old = bytesOf(Segments * Segment - 5, 1)
      for
        f <- setup(old)
        copied <- f.copyPart(1)(f.put("src", bytesOf(3 * Segment, 2)).map(_ => ()))
        info <- f.backend.completeMultipartUpload(CompleteUploadRequest(Authorize.Always, Bucket, "dst",
          f.upload.uploadId, Vector(CompletedPart(1, copied.etag))))
        data <- f.backend.getObject(GetObjectRequest(Authorize.Always, Bucket, "dst"))
        read <- ByteStream.readAll(data.body, 1 << 20)
      yield
        copied.etag shouldBe digests(old).md5Hex
        info.size shouldBe old.length
        read.sameElements(old) shouldBe true

  atest("a source segment freed during the copy fails it InternalError, keeping the part there was and leaving " +
    "nothing"):
    audited: _ =>
      for
        f <- setup(bytesOf(Segments * Segment, 1))
        before <- f.part(1, bytesOf(100, 3))
        segments <- f.sourceSegments
        failure <- f.copyPart(1):
          client.read(DataObjectPointer(segments(4).toArray)).flatMap: state =>
            client.transact: tx =>
              tx.setRefcount(state.pointer, state.refcount, state.refcount.decrement())
              Future.unit
          .map(_ => ())
        .failed
        parts <- f.parts
        result <- f.leavesNothing()
      yield
        segments.size shouldBe Segments
        failure shouldBe a [S3Error.InternalError]
        parts shouldBe Vector(before)
        result

  atest("an upload aborted during the copy fails it NoSuchUpload, leaving nothing"):
    audited: _ =>
      for
        f <- setup(bytesOf(Segments * Segment, 1))
        failure <- f.copyPart(1):
          f.backend.abortMultipartUpload(AbortUploadRequest(Authorize.Always, Bucket, "dst", f.upload.uploadId))
        .failed
        result <- f.leavesNothing()
      yield
        failure shouldBe a [S3Error.NoSuchUpload]
        result

  atest("a damaged record of another part does not stop a copy"):
    audited: _ =>
      val source = bytesOf(2 * Segment, 1)
      for
        f <- setup(source)
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
        damaged = UploadKeys.partKey(UploadKeys.parseId(f.upload.uploadId).get, 2)
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: a part record of a live upload")
          // A truncated varint: no protobuf message parses from it
          f.buckets.uploadsTree(Bucket, record, settled = false).prepareUpdates(
            List(TKVLInsert(damaged, Value(Array[Byte](0x08, 0xFF.toByte)), requireDoesNotExist = true)), Nil)
        listing <- f.parts.failed
        copied <- f.copyPart(1)(Future.unit)
      yield
        listing shouldBe a [S3Error.InternalError]
        copied.etag shouldBe digests(source).md5Hex
