package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{CleanupEntry, IndexValue, PartRecord}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, RootObjects}
import io.github.aspen_ddp.amoebas3.uploads.{UploadKeys, UploadRecords}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.{AbortUploadRequest, Authorize, CompleteUploadRequest, CompletedPart,
  CreateBucketRequest, CreateUploadRequest, DeleteBucketRequest, DeleteObjectRequest, GetObjectRequest,
  PutObjectRequest, UploadPartRequest}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{Root, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectPointer}

import java.security.MessageDigest
import java.util.UUID
import scala.concurrent.Future
import scala.util.Random

/** A workload through AspenBackend, then its gateway's queue drained: what the workload allocated is freed, except
  * what the objects still present hold
  */
class CleanupEndToEndSuite extends AmoebaS3Suite with CleanupFixtures:

  private val Kept = "bucket-a"
  private val Dropped = "bucket-b"
  private val MiB = 1 << 20
  /** The backend's segments: 8 MiB */
  private val Segment = IndexEntries.MaxSegmentSize
  /** Above the inline limit: one segment */
  private val Small = 4096 + 1

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private def bytesOf(n: Int, seed: Int): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry):
    val backend = new AspenBackend(gateway, buckets)

    /** The drainer's clock */
    @volatile var now: Long = System.currentTimeMillis()

    val drainer: CleanupDrainer = CleanupDrainer.create(gateway, buckets, () => now)

    /** Every pointer the workload allocated that was seen, in the order seen */
    @volatile var allocated: Vector[ObjectPointer] = Vector.empty

    def saw(pointers: Seq[ObjectPointer]): Unit = synchronized:
      allocated = allocated ++ pointers

    def put(bucket: String, key: String, bytes: Array[Byte]): Future[Unit] =
      backend.putObject(PutObjectRequest(Authorize.Always, bucket, key, bytes.length, ByteStream(bytes),
        Future.successful(BodyDigests(bytes.length, md5(bytes), None)), Owner)).map(_ => ())

    def get(key: String): Future[Array[Byte]] =
      backend.getObject(GetObjectRequest(Authorize.Always, Kept, key))
        .flatMap(d => ByteStream.readAll(d.body, 16 << 20))

    /** The objects the index entry of `key` holds now (none if absent or inline) */
    def objectsOf(bucket: String, key: String): Future[List[ObjectPointer]] =
      buckets.getUnchecked(bucket).flatMap: r =>
        buckets.indexTree(bucket, r.get).get(IndexEntries.indexKey(key)).flatMap:
          case None => Future.successful(Nil)
          case Some(held) =>
            val value = IndexEntries.parse(held.value.bytes)
            if value.value.isEntry then entryObjects(value.getEntry) else Future.successful(Nil)

    /** Records the objects `key` holds, then writes it */
    def overwrite(bucket: String, key: String, bytes: Array[Byte]): Future[Unit] =
      objectsOf(bucket, key).flatMap: objects =>
        saw(objects)
        put(bucket, key, bytes)

    /** Records the objects `key` holds, then deletes it */
    def delete(bucket: String, key: String): Future[Unit] =
      objectsOf(bucket, key).flatMap: objects =>
        saw(objects)
        backend.deleteObject(DeleteObjectRequest(Authorize.Always, bucket, key)).map(_ => ())

    /** A new upload of `key` with parts of the sizes given, part n of seed `seed + n`; records each part's objects.
      * Its id, the parts' etags and their bytes
      */
    def uploaded(bucket: String, key: String, sizes: Seq[Int], seed: Int)
        : Future[(String, Vector[CompletedPart], Array[Byte])] =
      for
        info <- backend.createMultipartUpload(CreateUploadRequest(Authorize.Always, bucket, key, Owner))
        parts <- sizes.zipWithIndex.foldLeft(Future.successful(Vector.empty[(CompletedPart, Array[Byte])])):
          (done, si) =>
            val (size, i) = si
            val b = bytesOf(size, seed + i + 1)
            done.flatMap: acc =>
              backend.uploadPart(UploadPartRequest(Authorize.Always, bucket, key, info.uploadId, i + 1, b.length,
                ByteStream(b), Future.successful(BodyDigests(b.length, md5(b), None))))
                .map(p => acc :+ (CompletedPart(p.partNumber, p.etag), b))
        record <- buckets.getUnchecked(bucket).map(_.get)
        data <- Future.traverse((1 to sizes.size).toList): n =>
          buckets.uploadsTree(bucket, record).get(UploadKeys.partKey(UploadKeys.parseId(info.uploadId).get, n))
            .flatMap(held => partObjects(UploadRecords.parsePart(held.get.value.bytes)))
        _ = saw(data.flatten)
      yield
        (info.uploadId, parts.map(_._1), parts.flatMap(_._2).toArray)

  private def setup(): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID(), repackMinSavings = 100))
      _ = gateway = Some(started)
      f = Fixture(started, new BucketRegistry(service))
      _ <- f.backend.createBucket(CreateBucketRequest(Kept, Owner))
      _ <- f.backend.createBucket(CreateBucketRequest(Dropped, Owner))
    yield
      f

  /** Every object a part record's data holds: its segment, or its tree's segments, nodes and root object */
  private def partObjects(part: PartRecord): Future[List[ObjectPointer]] = part.data match
    case PartRecord.Data.Segment(bytes) => Future.successful(List(DataObjectPointer(bytes.toByteArray)))
    case PartRecord.Data.Tree(bytes) =>
      val root = KeyValueObjectPointer(bytes.toByteArray)
      segmentTree(client, root).map(t => root :: t.segments ++ t.nodes)
    case PartRecord.Data.Empty => Future.successful(Nil)

  /** Every object an object entry's data holds: its segment, or its tree's segments, nodes and root object, and its
    * part table
    */
  private def entryObjects(entry: IndexValue.ObjectEntry): Future[List[ObjectPointer]] =
    entry.data match
      case IndexValue.ObjectEntry.Data.Segment(bytes) => Future.successful(List(DataObjectPointer(bytes.toByteArray)))
      case IndexValue.ObjectEntry.Data.RootObject(bytes) =>
        val root = KeyValueObjectPointer(bytes.toByteArray)
        for
          tree <- segmentTree(client, root)
          info <- RootObjects.read(client, root, client.settledReader)
        yield root :: tree.segments ++ tree.nodes ++ info.partTable
      case _ => Future.successful(Nil)

  /** Runs passes at `f.now` until the queue is empty, at most `rounds` */
  private def drained(f: Fixture, rounds: Int = 5): Future[List[(Long, CleanupEntry)]] =
    f.drainer.drainOnce().flatMap: _ =>
      queued(f.gateway).flatMap: queue =>
        if queue.isEmpty || rounds <= 1 then Future.successful(queue) else drained(f, rounds - 1)

  atest("after a workload and a drained queue, only live objects' data remains"):
    audited: _ =>
      val expected = Map(
        "small" -> bytesOf(200, 2),
        "single" -> bytesOf(3 * Small, 4),
        "multi" -> bytesOf(Small, 6))
      for
        f <- setup()
        // Each kind written, then overwritten
        _ <- f.put(Kept, "small", bytesOf(100, 1))
        _ <- f.overwrite(Kept, "small", expected("small"))
        _ <- f.put(Kept, "single", bytesOf(2 * Small, 3))
        _ <- f.overwrite(Kept, "single", expected("single"))
        _ <- f.put(Kept, "multi", bytesOf(Segment + 5, 5))
        _ <- f.overwrite(Kept, "multi", expected("multi"))
        // Each kind written, then deleted
        _ <- f.put(Kept, "gone-small", bytesOf(50, 7))
        _ <- f.delete(Kept, "gone-small")
        _ <- f.put(Kept, "gone-single", bytesOf(Small, 8))
        _ <- f.delete(Kept, "gone-single")
        _ <- f.put(Kept, "gone-multi", bytesOf(Segment + 1, 9))
        _ <- f.delete(Kept, "gone-multi")
        // A completed upload whose first part is not a whole number of segments, and an aborted one
        (completedId, completedParts, mpBytes) <- f.uploaded(Kept, "mp", Seq(5 * MiB + 1, MiB + 3), 10)
        _ <- f.backend.completeMultipartUpload(CompleteUploadRequest(Authorize.Always, Kept, "mp", completedId,
          completedParts))
        (abortedId, _, _) <- f.uploaded(Kept, "ab", Seq(Small, MiB + 11), 20)
        _ <- f.backend.abortMultipartUpload(AbortUploadRequest(Authorize.Always, Kept, "ab", abortedId))
        // A second bucket filled, emptied, and deleted with an upload left in it
        _ <- f.put(Dropped, "x", bytesOf(Small, 30))
        _ <- f.put(Dropped, "y", bytesOf(30, 31))
        _ <- f.put(Dropped, "z", bytesOf(Segment + 2, 32))
        (_, _, _) <- f.uploaded(Dropped, "left", Seq(Small), 40)
        _ <- f.delete(Dropped, "x")
        _ <- f.delete(Dropped, "y")
        _ <- f.delete(Dropped, "z")
        dropped <- f.buckets.getUnchecked(Dropped).map(_.get)
        _ <- f.backend.deleteBucket(DeleteBucketRequest(Authorize.Always, Dropped))
        frees <- queued(f.gateway).map(_.collect:
          case (_, CleanupEntry(CleanupEntry.Entry.FreeBucket(b), _)) => b)
        index <- walk(client, Root(client, frees.head.indexRoot.toByteArray))
        uploads <- walk(client, Root(client, frees.head.uploadsRoot.toByteArray))
        _ = f.saw(index.nodes ++ uploads.nodes :+ Buckets.stateObject(dropped) :+ Buckets.settingsObject(dropped))
        queuedBefore <- queued(f.gateway)
        _ <- waitForTransactionsToComplete()
        _ = f.now = System.currentTimeMillis() + f.gateway.config.dataGracePeriod.toMillis + 60_000
        queue <- drained(f)
        present = expected + ("mp" -> mpBytes)
        live <- Future.traverse(present.keys.toList)(f.objectsOf(Kept, _)).map(_.flatten.toSet)
        allocated = f.allocated.distinct
        dead = allocated.filterNot(live.contains)
        deadFreed <- Future.traverse(dead.toList)(provenDeleted(client, _))
        liveFreed <- Future.traverse(live.toList)(provenDeleted(client, _))
        reads <- Future.traverse(present.toList)((k, bytes) => f.get(k).map(got => (k, got.toSeq == bytes.toSeq)))
      yield
        frees.size shouldBe 1
        // Every kind the workload queues (FreeTree only a failed assembly or the sweep does)
        queuedBefore.map(_._2.entry.getClass.getSimpleName).toSet shouldBe
          Set("FreeBucket", "PurgeTombstone", "FreeData", "FreeObject", "PurgeInFlight", "FreeUploadRemainder")
        index.nodes should not be empty
        uploads.nodes should not be empty
        // The completed upload's object took its parts' segments
        allocated.count(live.contains) should be >= 2
        // Segments 1 + 2 + 1 + 2 + 2 + 1 + 2 + 1, the three trees' root objects and at least a node each, the deleted
        // bucket's two trees (a node each), state object and settings object
        dead.size should be >= 22
        queue shouldBe empty
        deadFreed should contain only true
        liveFreed should contain only false
        reads.filterNot(_._2) shouldBe empty

  atest("an object whose data another entry shares is deleted: the data is freed only once the other entry is too"):
    audited: _ =>
      val bytes = bytesOf(Segment + 5, 1)
      def drainedLater(f: Fixture): Future[List[(Long, CleanupEntry)]] =
        f.now = System.currentTimeMillis() + f.gateway.config.dataGracePeriod.toMillis + 60_000
        drained(f)
      for
        f <- setup()
        _ <- f.put(Kept, "source", bytes)
        _ <- waitForTransactionsToComplete()
        data <- f.objectsOf(Kept, "source")
        // As a copy leaves them: a second entry naming the root object, and a count of 2
        record <- f.buckets.getUnchecked(Kept).map(_.get)
        held <- f.buckets.indexTree(Kept, record).get(IndexEntries.indexKey("source")).map(_.get)
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: a second entry")
          f.buckets.indexTree(Kept, record, settled = false).prepareUpdates(
            List(TKVLInsert(IndexEntries.indexKey("copy"), held.value, requireDoesNotExist = true)), Nil)
        _ <- setCount(client, KeyValueObjectPointer(data.head.toArray), 2)
        _ <- f.delete(Kept, "source")
        queue <- drainedLater(f)
        kept <- Future.traverse(data)(provenDeleted(client, _))
        read <- f.get("copy")
        _ <- f.delete(Kept, "copy")
        queueAfter <- drainedLater(f)
        freed <- Future.traverse(data)(provenDeleted(client, _))
      yield
        data.size should be >= 4
        queue shouldBe empty
        kept should contain only false
        read.toSeq shouldBe bytes.toSeq
        queueAfter shouldBe empty
        freed should contain only true
