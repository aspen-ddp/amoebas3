package io.github.aspen_ddp.amoebas3.cleanup

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, PartRecord, UploadRecord}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, SmallTreeStore}
import io.github.aspen_ddp.amoebas3.uploads.{UploadKeys, UploadRecords, Uploads}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.{AbortUploadRequest, Authorize, CompleteUploadRequest, CompletedPart,
  CreateUploadRequest, GetObjectRequest, PartInfo, UploadPartRequest}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectPointer}
import io.github.aspen_ddp.aspen.common.transaction.DataUpdate
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.Future
import scala.util.Random

class FreeUploadRemainderSuite extends AmoebaS3Suite with CleanupFixtures:

  private val Bucket = "bucket-a"
  /** Segments of 1 MiB, so a part of `Multipart.MinPartSize` (5 MiB) is a tree of several segments */
  private val MiB = 1 << 20
  /** Above the inline limit: a part of this size is one segment */
  private val Small = 4096 + 1
  /** A few entries to a node of a tree of segments */
  private val NodeSize = 256
  /** Past every due time of an upload's cleanups */
  private val Later =
    GatewayConfig("s3-test", UUID.randomUUID()).dataGracePeriod.toMillis + IndexEntries.TombstonePurgeDelay.toMillis

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry, segment: Int):
    val store = new SmallTreeStore(gateway, buckets, segment, NodeSize)
    val uploads = new Uploads(gateway, buckets, store)

    /** The drainer's clock */
    @volatile var now: Long = System.currentTimeMillis()

    def drainer(): CleanupDrainer = CleanupDrainer.create(gateway, buckets, () => now)

    def record: Future[BucketRecord] = buckets.getUnchecked(Bucket).map(_.get)

    def partRecord(id: String, number: Int): Future[Option[PartRecord]] =
      record.flatMap: r =>
        buckets.uploadsTree(Bucket, r).get(UploadKeys.partKey(UploadKeys.parseId(id).get, number)).map:
          _.map(vs => UploadRecords.parsePart(vs.value.bytes))

    def remainders: Future[List[CleanupEntry.FreeUploadRemainder]] =
      queued(gateway).map(_.collect { case (_, CleanupEntry(CleanupEntry.Entry.FreeUploadRemainder(r), _)) => r })

    /** The queue's purges of upload tombstones, with their due times */
    def purges: Future[List[(Long, CleanupEntry.PurgeTombstone)]] =
      queued(gateway).map(_.collect:
        case (due, CleanupEntry(CleanupEntry.Entry.PurgeTombstone(p), _)) if p.uploads => (due, p))

    def ended(id: String): Future[Option[UploadRecord.Ended]] =
      record.flatMap: r =>
        buckets.uploadsTree(Bucket, r).get(UploadKeys.uploadKey("k", UploadKeys.parseId(id).get)).map:
          _.flatMap(vs => UploadRecords.parse(vs.value.bytes).value.ended)

  private def setup(segment: Int): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID(), repackMinSavings = 100))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      Fixture(started, buckets, segment)

  private def bytesOf(n: Int, seed: Int): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)

  /** A part's objects: its segments (or segment), and, for a tree, its tree's nodes and root object */
  private case class PartObjects(segments: List[ObjectPointer], nodes: List[ObjectPointer],
                                 root: Option[ObjectPointer])

  private def objectsOf(part: PartRecord): Future[PartObjects] = part.data match
    case PartRecord.Data.Segment(bytes) =>
      Future.successful(PartObjects(List(DataObjectPointer(bytes.toByteArray)), Nil, None))
    case PartRecord.Data.Tree(bytes) =>
      val root = KeyValueObjectPointer(bytes.toByteArray)
      segmentTree(client, root).map(t => PartObjects(t.segments, t.nodes, Some(root)))
    case PartRecord.Data.Empty => Future.successful(PartObjects(Nil, Nil, None))

  /** A new upload of "k" with parts of the sizes given, part n of seed n, uploaded one after another; its id, the
    * parts' infos and bytes
    */
  private def uploaded(f: Fixture, sizes: Seq[Int]): Future[(String, Vector[PartInfo], Vector[Array[Byte]])] =
    val bytes = sizes.zipWithIndex.map((size, i) => bytesOf(size, i + 1)).toVector
    for
      info <- f.uploads.create(CreateUploadRequest(Authorize.Always, Bucket, "k", Owner))
      parts <- bytes.zipWithIndex.foldLeft(Future.successful(Vector.empty[PartInfo])): (done, bi) =>
        val (b, i) = bi
        done.flatMap: acc =>
          f.uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, "k", info.uploadId, i + 1, b.length,
            ByteStream(b), Future.successful(BodyDigests(b.length, md5(b), None)))).map(acc :+ _)
    yield
      (info.uploadId, parts, bytes)

  /** Every part's objects, part n at n - 1, with its record */
  private def partObjects(f: Fixture, id: String, count: Int): Future[Vector[PartObjects]] =
    Future.sequence((1 to count).toVector.map(n => f.partRecord(id, n).flatMap(r => objectsOf(r.get))))

  private def allProvenDeleted(pointers: Seq[ObjectPointer]): Future[List[Boolean]] =
    Future.traverse(pointers.toList)(provenDeleted(client, _))

  private def partRecords(f: Fixture, id: String, count: Int): Future[List[Option[PartRecord]]] =
    Future.traverse((1 to count).toList)(n => f.partRecord(id, n))

  atest("a completed upload's remainder frees unlisted parts whole and listed parts' trees only"):
    audited: _ =>
      val sizes = Seq(5 * MiB + 1000, 1000 + Small, 3 * MiB + 5, 2000 + Small)
      for
        f <- setup(MiB)
        (id, parts, bytes) <- uploaded(f, sizes)
        objects <- partObjects(f, id, 4)
        _ <- f.uploads.complete(CompleteUploadRequest(Authorize.Always, Bucket, "k", id,
          Vector(parts(0), parts(3)).map(p => CompletedPart(p.partNumber, p.etag))))
        remainders <- f.remainders
        _ <- waitForTransactionsToComplete()
        _ = f.now = System.currentTimeMillis() + Later
        _ <- f.drainer().drainOnce()
        records <- partRecords(f, id, 4)
        whole = objects(1).segments ++ objects(2).segments ++ objects(2).nodes ++ objects(2).root ++
          objects(0).nodes ++ objects(0).root
        freed <- allProvenDeleted(whole)
        kept <- allProvenDeleted(objects(0).segments ++ objects(3).segments)
        data <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, "k", _ => Right(None)))
        read <- ByteStream.readAll(data.body, 16 << 20)
        queue <- f.remainders
      yield
        remainders.map(r => UploadRecords.takenParts(r.taken)) shouldBe List(Set(1, 4))
        objects(0).segments.size should be > 1
        objects(0).nodes should not be empty
        objects(2).segments.size should be > 1
        objects(2).nodes should not be empty
        objects(1).root shouldBe None
        objects(3).root shouldBe None
        records shouldBe List(None, None, None, None)
        freed should contain only true
        kept should contain only false
        read.toSeq shouldBe (bytes(0) ++ bytes(3)).toSeq
        queue shouldBe empty

  atest("an aborted upload's remainder frees every part whole"):
    audited: _ =>
      for
        f <- setup(MiB)
        (id, _, _) <- uploaded(f, Seq(2 * MiB + 1, Small, 0))
        objects <- partObjects(f, id, 3)
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", id))
        _ <- waitForTransactionsToComplete()
        _ = f.now = System.currentTimeMillis() + Later
        _ <- f.drainer().drainOnce()
        records <- partRecords(f, id, 3)
        freed <- allProvenDeleted(objects.flatMap(o => o.segments ++ o.nodes ++ o.root))
        queue <- queued(f.gateway)
      yield
        objects(0).nodes should not be empty
        objects(2) shouldBe PartObjects(Nil, Nil, None)
        records shouldBe List(None, None, None)
        freed.size shouldBe objects(0).segments.size + objects(0).nodes.size + 2
        freed should contain only true
        queue shouldBe empty

  for (what, end) <- List(
    "a completed" -> ((f: Fixture, id: String, parts: Vector[PartInfo]) =>
      f.uploads.complete(CompleteUploadRequest(Authorize.Always, Bucket, "k", id,
        parts.take(1).map(p => CompletedPart(p.partNumber, p.etag)))).map(_ => ())),
    "an aborted" -> ((f: Fixture, id: String, _: Vector[PartInfo]) =>
      f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", id))))
  do
    atest(s"$what upload: its tombstone is purged only after its part records are gone"):
      audited: _ =>
        // Fails the last transaction of the remainder once: its first batch is then gone, the rest left
        val failed = new AtomicBoolean(false)
        for
          f <- setup(Small)
          (id, parts, _) <- uploaded(f, Seq.fill(CleanupHandlers.PartsBatch + 6)(Small))
          _ <- end(f, id, parts)
          before <- f.purges
          interrupted = new CleanupHandlers(f.gateway, f.buckets):
            override def prepareFinish(finish: Finish)(using Transaction): Future[Unit] = finish match
              case _: Finish.Remove if failed.compareAndSet(false, true) =>
                Future.failed(new Exception("test: interrupted"))
              case _ => super.prepareFinish(finish)
          // A purge, were there one, would be due
          _ = f.now = System.currentTimeMillis() + Later
          _ <- CleanupDrainer.create(f.gateway, f.buckets, () => f.now, Some(interrupted)).drainOnce()
          recordsBetween <- partRecords(f, id, parts.size)
          endedBetween <- f.ended(id)
          between <- f.purges
          start = System.currentTimeMillis()
          // The remainder is due; the purge it queues is not
          _ = f.now = start
          _ <- f.drainer().drainOnce()
          finish = System.currentTimeMillis()
          records <- partRecords(f, id, parts.size)
          ended <- f.ended(id)
          purges <- f.purges
          _ = f.now = System.currentTimeMillis() + Later
          _ <- f.drainer().drainOnce()
          purged <- f.ended(id)
          queue <- queued(f.gateway)
        yield
          before shouldBe empty
          failed.get shouldBe true
          recordsBetween.flatten.size shouldBe 6
          endedBetween should not be empty
          between shouldBe empty
          records.flatten shouldBe empty
          purges.size shouldBe 1
          val (due, purge) = purges.head
          val delay = IndexEntries.TombstonePurgeDelay.toMillis
          due should (be >= start + delay and be <= finish + delay)
          purge.keys.map(k => Key(k.toByteArray)) shouldBe Seq(UploadKeys.uploadKey("k", UploadKeys.parseId(id).get))
          purge.deleteId shouldBe ended.get.endId
          purged shouldBe None
          queue shouldBe empty

  atest("more parts than one batch"):
    audited: _ =>
      for
        f <- setup(Small)
        (id, _, _) <- uploaded(f, Seq.fill(70)(Small))
        objects <- partObjects(f, id, 70)
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", id))
        _ <- waitForTransactionsToComplete()
        _ = f.now = System.currentTimeMillis() + Later
        _ <- f.drainer().drainOnce()
        records <- partRecords(f, id, 70)
        freed <- allProvenDeleted(objects.flatMap(_.segments))
        queue <- queued(f.gateway)
      yield
        objects.map(_.segments.size) should contain only 1
        records.flatten shouldBe empty
        freed.size shouldBe 70
        freed should contain only true
        queue shouldBe empty

  atest("unknown outcomes on the batch transactions: the next pass completes"):
    audited: _ =>
      @volatile var firstPass = true
      for
        f <- setup(Small)
        // Part 1 a tree of segments, whose free runs again on the next pass
        (id, _, _) <- uploaded(f, (10 * Small) +: Seq.fill(70)(Small))
        objects <- partObjects(f, id, 71)
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", id))
        _ <- waitForTransactionsToComplete()
        // The remainder is due at once; the upload record's purge is not
        _ = f.now = System.currentTimeMillis()
        // Every transaction of the first pass is reported Unknown though it commits
        _ = net.reportCommitAsUnknown(txd => firstPass && !txd.requirements.exists(_.isInstanceOf[DataUpdate]),
          count = Int.MaxValue)
        drainer = f.drainer()
        first <- drainer.drainOnce()
        _ = firstPass = false
        _ <- waitForTransactionsToComplete()
        between <- f.remainders
        _ = f.now += CleanupDrainer.FirstBackoff.toMillis
        _ <- drainer.drainOnce()
        records <- partRecords(f, id, 71)
        freed <- allProvenDeleted(objects.flatMap(o => o.segments ++ o.nodes ++ o.root))
        queue <- f.remainders
      yield
        objects(0).nodes should not be empty
        first shouldBe 0
        between.size shouldBe 1
        records.flatten shouldBe empty
        freed should contain only true
        queue shouldBe empty

  atest("the bucket gone: the entry is dropped"):
    audited: _ =>
      for
        f <- setup(Small)
        (id, _, _) <- uploaded(f, Seq(Small))
        objects <- partObjects(f, id, 1)
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", id))
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        gone <- f.buckets.getUnchecked(Bucket)
        // The remainder is due; the bucket's FreeBucket is not
        _ = f.now = System.currentTimeMillis()
        _ <- f.drainer().drainOnce()
        queue <- f.remainders
        kept <- allProvenDeleted(objects.flatMap(_.segments))
      yield
        gone shouldBe None
        queue shouldBe empty
        // Left to FreeBucket
        kept shouldBe List(false)

  atest("a remainder with a bit past 10000 is skipped"):
    audited: _ =>
      val bitmap = new Array[Byte](1251)
      bitmap(1250) = 1
      for
        f <- setup(Small)
        record <- f.record
        entry = CleanupEntry(CleanupEntry.Entry.FreeUploadRemainder(CleanupEntry.FreeUploadRemainder(Bucket,
          record.creationId, ByteString.copyFrom(uuid2byte(UUID.randomUUID())), ByteString.copyFrom(bitmap))))
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: a remainder that does not parse")
          f.gateway.prepareQueue(entry, f.now)
        drainer = f.drainer()
        removed <- drainer.drainOnce()
        queue <- f.remainders
      yield
        removed shouldBe 0
        queue.size shouldBe 1
        drainer.skipped.size shouldBe 1
