package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.bucket.{BucketDeletionTask, BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, PartRecord, UploadRecord}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, ObjectStore}
import io.github.aspen_ddp.asyncs3.body.ChecksumAlgorithm
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import com.google.protobuf.ByteString

import java.nio.ByteBuffer
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.Future

class UploadsSuite extends AmoebaS3Suite:

  private val Bucket = "bucket-a"
  private val Owner = "AKEY"

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry, uploads: Uploads):
    def record: Future[BucketRecord] = buckets.get(Bucket).map(_.get)

    /** The uploads tree's entries, from a settled walk */
    def entries: Future[Map[Key, Array[Byte]]] =
      record.flatMap: r =>
        buckets.uploadsTree(Bucket, r).foldLeft(Map.empty[Key, Array[Byte]]): (acc, contents) =>
          acc ++ contents.map((k, vs) => k -> vs.value.bytes)

    def uploadRecord(key: String, id: String): Future[Option[UploadRecord]] =
      record.flatMap: r =>
        buckets.uploadsTree(Bucket, r).get(UploadKeys.uploadKey(key, UploadKeys.parseId(id).get)).map:
          _.map(vs => UploadRecords.parse(vs.value.bytes))

    def queued: Future[List[(Long, CleanupEntry)]] =
      gateway.cleanupQueue().foldLeft(List.empty[(Long, CleanupEntry)]): (acc, contents) =>
        acc ++ contents.map((k, vs) => (ByteBuffer.wrap(k.bytes).getLong, CleanupEntry.parseFrom(vs.value.bytes)))

    /** Inserts part records `numbers` of upload `id` directly, as UploadPart (Task 3) will */
    def insertParts(id: String, numbers: Seq[Int]): Future[Unit] =
      insertRaw(id, numbers.map: n =>
        val part = PartRecord(size = n.toLong, md5 = ByteString.copyFrom(Array.fill[Byte](16)(n.toByte)),
          lastModifiedMillis = 1000L * n, writeId = ByteString.copyFrom(uuid2byte(UUID.randomUUID())))
        n -> part.toByteArray)

    /** Inserts the values `parts` at part keys of upload `id` */
    def insertRaw(id: String, parts: Seq[(Int, Array[Byte])]): Future[Unit] =
      record.flatMap: r =>
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: part records of a live upload")
          val inserts = parts.toList.map: (n, bytes) =>
            TKVLInsert(UploadKeys.partKey(UploadKeys.parseId(id).get, n), Value(bytes), requireDoesNotExist = true)
          buckets.uploadsTree(Bucket, r, settled = false).prepareUpdates(inserts, Nil)

  private def setup(): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      Fixture(started, buckets, new Uploads(started, buckets, new ObjectStore(started, buckets)))

  private def createRequest(key: String, bucket: String = Bucket): CreateUploadRequest =
    CreateUploadRequest(bucket, key, Owner)

  private def markDeleting(f: Fixture): Future[Unit] =
    for
      record <- f.record
      (_, revision) <- f.buckets.readState(record)
      _ <- client.transact: tx =>
        given Transaction = tx
        Buckets.prepareSetState(record, BucketDeletionTask.deleting(UUID.randomUUID()), revision)
        Future.unit
    yield ()

  /** The key requirements of `txd`'s updates of KV objects */
  private def keyRequirements(txd: TransactionDescription): List[KeyValueUpdate.KeyRequirement] =
    txd.requirements.collect { case u: KeyValueUpdate => u.requirements }.flatten

  /** Reports the next transaction `matching` Unknown though it commits, once the others completed, and answers whether
    * one was reported
    */
  private def nextReportedUnknown(matching: TransactionDescription => Boolean): Future[() => Boolean] =
    val reported = new AtomicReference[TransactionDescription]()
    waitForTransactionsToComplete().map: _ =>
      net.reportCommitAsUnknown: txd =>
        val m = matching(txd)
        if m then
          reported.set(txd)
        m
      () => reported.get != null

  atest("create answers a sortable id and the record holds the request's metadata and checksum settings"):
    audited: _ =>
      val metadata = ObjectMetadata(contentType = Some("text/plain"), user = Vector("a" -> "1"))
      val request = CreateUploadRequest(Bucket, "k", Owner, metadata, Some(ChecksumAlgorithm.CRC32C),
        Some(ChecksumType.Composite))
      for
        f <- setup()
        before = System.currentTimeMillis()
        info <- f.uploads.create(request)
        after = System.currentTimeMillis()
        stored <- f.uploadRecord("k", info.uploadId)
        plain <- f.uploads.create(createRequest("k"))
        plainStored <- f.uploadRecord("k", plain.uploadId)
      yield
        info.uploadId should fullyMatch regex "[0-9a-f]{32}"
        val id = UploadKeys.parseId(info.uploadId).get
        id.version shouldBe 7
        // The id's leading 48 bits are its millisecond time: ids sort by creation
        (id.getMostSignificantBits >>> 16) should (be >= before and be <= after)
        val plainId = UploadKeys.parseId(plain.uploadId).get
        (plainId.getMostSignificantBits >>> 16) should be >= (id.getMostSignificantBits >>> 16)
        info.key shouldBe "k"
        info.owner shouldBe Owner
        info.metadata shouldBe metadata
        info.checksumAlgorithm shouldBe Some(ChecksumAlgorithm.CRC32C)
        info.checksumType shouldBe Some(ChecksumType.Composite)
        info.initiated.toEpochMilli should (be >= before and be <= after)
        stored.map(_.value) match
          case Some(UploadRecord.Value.Live(live)) => UploadRecords.info("k", id, live) shouldBe info
          case other => fail(s"not a live record: $other")
        plainStored.flatMap(_.value.live).map(UploadRecords.info("k", plainId, _)) shouldBe Some(plain)
        plain.checksumAlgorithm shouldBe None
        plain.checksumType shouldBe None

  atest("create in a missing bucket fails NoSuchBucket; in one marked deleting, OperationAborted"):
    audited: _ =>
      for
        f <- setup()
        missing <- f.uploads.create(createRequest("k", bucket = "no-such-bucket")).failed
        _ <- markDeleting(f)
        deleting <- f.uploads.create(createRequest("k")).failed
        entries <- f.entries
      yield
        missing shouldBe a [S3Error.NoSuchBucket]
        deleting shouldBe a [S3Error.OperationAborted]
        entries shouldBe empty

  atest("abort tombstones the record (completed = false), queues its purge and a remainder with nothing taken"):
    audited: _ =>
      val endId = UUID.randomUUID()
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        id = UploadKeys.parseId(info.uploadId).get
        queuedBefore <- f.queued
        before = System.currentTimeMillis()
        _ <- f.uploads.abort(AbortUploadRequest(Bucket, "k", info.uploadId), endId)
        after = System.currentTimeMillis()
        stored <- f.uploadRecord("k", info.uploadId)
        queue <- f.queued
        record <- f.record
      yield
        val ended = stored.flatMap(_.value.ended).getOrElse(fail(s"not ended: $stored"))
        ended.completed shouldBe false
        byte2uuid(ended.endId.toByteArray) shouldBe endId
        ended.endedMillis should (be >= before and be <= after)
        val added = queue.filterNot(queuedBefore.contains)
        added.size shouldBe 2
        val purges = added.collect { case (due, CleanupEntry(CleanupEntry.Entry.PurgeTombstone(p), _)) => (due, p) }
        purges.size shouldBe 1
        val (purgeDue, purge) = purges.head
        val delay = IndexEntries.TombstonePurgeDelay.toMillis
        purgeDue should (be >= before + delay and be <= after + delay)
        purge.uploads shouldBe true
        purge.bucket shouldBe Bucket
        purge.creationId shouldBe record.creationId
        Key(purge.key.toByteArray) shouldBe UploadKeys.uploadKey("k", id)
        byte2uuid(purge.deleteId.toByteArray) shouldBe endId
        val remainders = added.collect:
          case (due, CleanupEntry(CleanupEntry.Entry.FreeUploadRemainder(r), _)) => (due, r)
        remainders.size shouldBe 1
        val (remainderDue, remainder) = remainders.head
        remainderDue should (be >= before and be <= after)
        remainder.bucket shouldBe Bucket
        remainder.creationId shouldBe record.creationId
        byte2uuid(remainder.uploadId.toByteArray) shouldBe id
        UploadRecords.takenParts(remainder.taken) shouldBe empty

  atest("abort of an unknown id, of an id under another key, of a malformed id, and a second abort fail " +
    "NoSuchUpload"):
    audited: _ =>
      def abort(f: Fixture, key: String, id: String) = f.uploads.abort(AbortUploadRequest(Bucket, key, id)).failed
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        unknown <- abort(f, "k", UploadKeys.render(UploadKeys.newUploadId()))
        otherKey <- abort(f, "other", info.uploadId)
        malformed <- abort(f, "k", info.uploadId.toUpperCase)
        short <- abort(f, "k", "abc")
        _ <- f.uploads.abort(AbortUploadRequest(Bucket, "k", info.uploadId))
        second <- abort(f, "k", info.uploadId)
        missingBucket <- f.uploads.abort(AbortUploadRequest("no-such-bucket", "k", info.uploadId)).failed
      yield
        all(List(unknown, otherKey, malformed, short, second)) shouldBe a [S3Error.NoSuchUpload]
        missingBucket shouldBe a [S3Error.NoSuchBucket]

  atest("create and abort reported Unknown commit once"):
    audited: _ =>
      val id = UploadKeys.newUploadId()
      val key = UploadKeys.uploadKey("k", id)
      val endId = UUID.randomUUID()
      for
        f <- setup()
        // The uploads tree's first node is created by its first insert
        _ <- f.uploads.create(createRequest("other"))
        createReported <- nextReportedUnknown: txd =>
          keyRequirements(txd).exists:
            case KeyValueUpdate.DoesNotExist(k) => k == key
            case _ => false
        info <- f.uploads.create(createRequest("k"), id)
        afterCreate <- f.entries
        queuedBefore <- f.queued
        abortReported <- nextReportedUnknown: txd =>
          keyRequirements(txd).exists:
            case KeyValueUpdate.KeyRevision(k, _) => k == key
            case _ => false
        _ <- f.uploads.abort(AbortUploadRequest(Bucket, "k", info.uploadId), endId)
        stored <- f.uploadRecord("k", info.uploadId)
        queue <- f.queued
      yield
        createReported() shouldBe true
        abortReported() shouldBe true
        net.pendingUnknownCommits shouldBe 0
        info.uploadId shouldBe UploadKeys.render(id)
        afterCreate.size shouldBe 2
        afterCreate.keySet should contain (key)
        stored.flatMap(_.value.ended).map(e => byte2uuid(e.endId.toByteArray)) shouldBe Some(endId)
        queue.filterNot(queuedBefore.contains).size shouldBe 2

  atest("listParts of a fresh upload is empty and not truncated; of an aborted one NoSuchUpload"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        fresh <- f.uploads.listParts(ListPartsRequest(Bucket, "k", info.uploadId))
        _ <- f.uploads.abort(AbortUploadRequest(Bucket, "k", info.uploadId))
        aborted <- f.uploads.listParts(ListPartsRequest(Bucket, "k", info.uploadId)).failed
        malformed <- f.uploads.listParts(ListPartsRequest(Bucket, "k", "nope")).failed
        missingBucket <- f.uploads.listParts(ListPartsRequest("no-such-bucket", "k", info.uploadId)).failed
      yield
        fresh shouldBe ListPartsResult(info, Vector.empty, truncated = false)
        aborted shouldBe a [S3Error.NoSuchUpload]
        malformed shouldBe a [S3Error.NoSuchUpload]
        missingBucket shouldBe a [S3Error.NoSuchBucket]

  atest("listParts pages an upload's parts in order, from afterPart, and never another upload's"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        other <- f.uploads.create(createRequest("k"))
        _ <- f.insertParts(info.uploadId, Seq(3, 1, 10000, 2))
        _ <- f.insertParts(other.uploadId, Seq(1, 4))
        all <- f.uploads.listParts(ListPartsRequest(Bucket, "k", info.uploadId))
        first <- f.uploads.listParts(ListPartsRequest(Bucket, "k", info.uploadId, maxParts = 2))
        rest <- f.uploads.listParts(ListPartsRequest(Bucket, "k", info.uploadId, afterPart = Some(2)))
        exact <- f.uploads.listParts(ListPartsRequest(Bucket, "k", info.uploadId, afterPart = Some(2), maxParts = 2))
        none <- f.uploads.listParts(ListPartsRequest(Bucket, "k", info.uploadId, maxParts = 0))
        past <- f.uploads.listParts(ListPartsRequest(Bucket, "k", info.uploadId, afterPart = Some(10000)))
        others <- f.uploads.listParts(ListPartsRequest(Bucket, "k", other.uploadId))
      yield
        all.parts.map(_.partNumber) shouldBe Vector(1, 2, 3, 10000)
        all.truncated shouldBe false
        all.parts.head shouldBe PartInfo(1, "01" * 16, 1, java.time.Instant.ofEpochMilli(1000))
        all.upload shouldBe info
        first.parts.map(_.partNumber) shouldBe Vector(1, 2)
        first.truncated shouldBe true
        rest.parts.map(_.partNumber) shouldBe Vector(3, 10000)
        rest.truncated shouldBe false
        exact.parts.map(_.partNumber) shouldBe Vector(3, 10000)
        exact.truncated shouldBe false
        none shouldBe ListPartsResult(info, Vector.empty, truncated = false)
        past.parts shouldBe empty
        others.parts.map(_.partNumber) shouldBe Vector(1, 4)

  atest("listParts fails IllegalStateException on a part record that does not parse"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        _ <- f.insertParts(info.uploadId, Seq(1))
        // A truncated varint: no protobuf message parses from it
        _ <- f.insertRaw(info.uploadId, Seq(2 -> Array[Byte](0x08, 0xFF.toByte)))
        failure <- f.uploads.listParts(ListPartsRequest(Bucket, "k", info.uploadId)).failed
        // The record past a page is read too, to know the page is truncated
        pastPage <- f.uploads.listParts(ListPartsRequest(Bucket, "k", info.uploadId, maxParts = 1)).failed
      yield
        failure shouldBe an [IllegalStateException]
        pastPage shouldBe an [IllegalStateException]
