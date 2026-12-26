package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{BucketDeletionTask, BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, InFlightEntry, PartRecord, UploadRecord}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, InFlightEntries}
import io.github.aspen_ddp.amoebas3.objects.{ObjectStore, RootObjects}
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import com.google.protobuf.ByteString
import org.scalatest.Assertion

import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import scala.concurrent.{Future, Promise}
import scala.util.Random

class UploadsSuite extends AmoebaS3Suite:

  private val Bucket = "bucket-a"
  private val Segment = 8192

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry, uploads: Uploads):
    def record: Future[BucketRecord] = buckets.getUnchecked(Bucket).map(_.get)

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
        acc ++ contents.toList.map: (k, vs) =>
          (ByteBuffer.wrap(k.bytes).getLong, CleanupEntry.parseFrom(vs.value.bytes))

    def partRecord(id: String, number: Int): Future[Option[PartRecord]] =
      record.flatMap: r =>
        buckets.uploadsTree(Bucket, r).get(UploadKeys.partKey(UploadKeys.parseId(id).get, number)).map:
          _.map(vs => UploadRecords.parsePart(vs.value.bytes))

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
      val objects = new ObjectStore(started, buckets):
        override def segmentSize(record: BucketRecord): Future[Int] = Future.successful(Segment)
      Fixture(started, buckets, new Uploads(started, buckets, objects))

  private def createRequest(key: String, bucket: String = Bucket): CreateUploadRequest =
    CreateUploadRequest(Authorize.Always, bucket, key, Owner)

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
      val request = CreateUploadRequest(Authorize.Always, Bucket, "k", Owner, metadata, Some(ChecksumAlgorithm.CRC32C),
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

  atest("abort tombstones the record (completed = false) and queues a remainder with nothing taken, but no purge"):
    audited: _ =>
      val endId = UUID.randomUUID()
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        id = UploadKeys.parseId(info.uploadId).get
        queuedBefore <- f.queued
        before = System.currentTimeMillis()
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", info.uploadId), endId)
        after = System.currentTimeMillis()
        stored <- f.uploadRecord("k", info.uploadId)
        queue <- f.queued
        record <- f.record
      yield
        val ended = stored.flatMap(_.value.ended).getOrElse(fail(s"not ended: $stored"))
        ended.completed shouldBe false
        byte2uuid(ended.endId.toByteArray) shouldBe endId
        ended.endedMillis should (be >= before and be <= after)
        ended.taken.isEmpty shouldBe true
        // The purge is queued by the remainder's last transaction
        val added = queue.filterNot(queuedBefore.contains)
        added.size shouldBe 1
        val remainders = added.collect:
          case (due, CleanupEntry(CleanupEntry.Entry.FreeUploadRemainder(r), _)) => (due, r)
        remainders.size shouldBe 1
        val (remainderDue, remainder) = remainders.head
        remainderDue should (be >= before and be <= after)
        remainder.bucket shouldBe Bucket
        remainder.creationId shouldBe record.creationId
        byte2uuid(remainder.uploadId.toByteArray) shouldBe id
        UploadRecords.takenParts(remainder.taken) shouldBe empty
        Key(remainder.uploadKey.toByteArray) shouldBe UploadKeys.uploadKey("k", id)
        byte2uuid(remainder.endId.toByteArray) shouldBe endId

  atest("abort of an unknown id, of an id under another key, of a malformed id, and a second abort fail " +
    "NoSuchUpload"):
    audited: _ =>
      def abort(f: Fixture, key: String, id: String) =
        f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, key, id)).failed
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        unknown <- abort(f, "k", UploadKeys.render(UploadKeys.newUploadId()))
        otherKey <- abort(f, "other", info.uploadId)
        malformed <- abort(f, "k", info.uploadId.toUpperCase)
        short <- abort(f, "k", "abc")
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", info.uploadId))
        second <- abort(f, "k", info.uploadId)
        missingBucket <- f.uploads.abort(AbortUploadRequest(Authorize.Always, "no-such-bucket", "k",
          info.uploadId)).failed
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
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", info.uploadId), endId)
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
        queue.filterNot(queuedBefore.contains).size shouldBe 1

  atest("listParts of a fresh upload is empty and not truncated; of an aborted one NoSuchUpload"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        fresh <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId))
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", info.uploadId))
        aborted <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId)).failed
        malformed <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", "nope")).failed
        missingBucket <- f.uploads.listParts(ListPartsRequest(Authorize.Always, "no-such-bucket", "k",
          info.uploadId)).failed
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
        all <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId))
        first <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId, maxParts = 2))
        rest <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId, afterPart = Some(2)))
        exact <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId, afterPart = Some(2),
          maxParts = 2))
        none <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId, maxParts = 0))
        past <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId,
          afterPart = Some(10000)))
        others <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", other.uploadId))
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
        failure <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId)).failed
        // The record past a page is read too, to know the page is truncated
        pastPage <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId,
          maxParts = 1)).failed
      yield
        failure shouldBe an [IllegalStateException]
        pastPage shouldBe an [IllegalStateException]

  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)

  private def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xFF}%02x").mkString

  private def bytesOf(n: Int, seed: Int = 1): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  private def partRequest(key: String, id: String, number: Int, bytes: Array[Byte], body: Option[ByteStream] = None,
                          checksum: Option[(ChecksumAlgorithm, Array[Byte])] = None): UploadPartRequest =
    UploadPartRequest(Authorize.Always, Bucket, key, id, number, bytes.length, body.getOrElse(ByteStream(bytes)),
      Future.successful(BodyDigests(bytes.length, md5(bytes), checksum)))

  /** A body that records whether it was read or cancelled */
  private class RecordingStream(bytes: Array[Byte]) extends ByteStream:
    private val inner = ByteStream(bytes)
    @volatile var touched = false
    @volatile var cancelled = false
    def read(): Future[Option[ByteBuffer]] =
      touched = true
      inner.read()
    def cancel(): Unit =
      cancelled = true
      inner.cancel()

  /** A body serving its first chunk, then waiting for `gate`; `reading` completes once it waits */
  private class PausingStream(bytes: Array[Byte], reading: Promise[Unit], gate: Future[Unit]) extends ByteStream:
    private val inner = ByteStream(bytes.grouped(bytes.length / 2).toSeq*)
    private val reads = new AtomicLong(0)
    def read(): Future[Option[ByteBuffer]] =
      if reads.incrementAndGet() <= 1 then
        inner.read()
      else
        reading.trySuccess(())
        gate.flatMap(_ => inner.read())
    def cancel(): Unit = inner.cancel()

  private def segmentOf(part: PartRecord): Option[DataObjectPointer] =
    part.data.segment.map(b => DataObjectPointer(b.toByteArray))

  atest("parts of 0, 1, 4096 and 8192 bytes: records name no segment or one of that size, ListParts lists them " +
    "with md5 etags and sizes"):
    audited: _ =>
      val sizes = Vector(0, 1, 4096, Segment)
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        before = System.currentTimeMillis()
        answered <- Future.sequence(sizes.zipWithIndex.map: (n, i) =>
          f.uploads.uploadPart(partRequest("k", info.uploadId, i + 1, bytesOf(n, i))))
        after = System.currentTimeMillis()
        records <- Future.sequence(sizes.indices.map(i => f.partRecord(info.uploadId, i + 1).map(_.get)))
        segments <- Future.sequence(records.map(r => segmentOf(r) match
          case None => Future.successful(None)
          case Some(p) => client.read(p).map(s => Some(s.data.getByteArray.toSeq))))
        listed <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId))
      yield
        answered.map(_.size) shouldBe sizes.map(_.toLong)
        answered.zipWithIndex.foreach: (p, i) =>
          p.partNumber shouldBe i + 1
          p.etag shouldBe hex(md5(bytesOf(sizes(i), i)))
          p.lastModified.toEpochMilli should (be >= before and be <= after)
          p.checksum shouldBe None
        records.head.data.isEmpty shouldBe true
        records.map(_.data.tree) shouldBe Vector.fill(sizes.size)(None)
        segments.head shouldBe None
        segments.tail shouldBe sizes.tail.zipWithIndex.map((n, i) => Some(bytesOf(n, i + 1).toSeq))
        listed.parts shouldBe answered
        listed.truncated shouldBe false

  atest("a re-uploaded part replaces the record and queues the old segment after dataGracePeriod"):
    audited: _ =>
      val first = bytesOf(100, 1)
      val second = bytesOf(200, 2)
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        _ <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, first))
        old <- f.partRecord(info.uploadId, 1).map(_.get)
        queuedBefore <- f.queued
        before = System.currentTimeMillis()
        replaced <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, second))
        after = System.currentTimeMillis()
        current <- f.partRecord(info.uploadId, 1).map(_.get)
        queue <- f.queued
        listed <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId))
      yield
        current.size shouldBe 200
        current.md5.toByteArray.toSeq shouldBe md5(second).toSeq
        segmentOf(current) should not be segmentOf(old)
        listed.parts shouldBe Vector(replaced)
        val added = queue.filterNot(queuedBefore.contains)
        val grace = f.gateway.config.dataGracePeriod.toMillis
        added.size shouldBe 1
        val (due, entry) = added.head
        due should (be >= before + grace and be <= after + grace)
        entry.entry.freeData.map(_.segments.map(b => DataObjectPointer(b.toByteArray))) shouldBe
          Some(segmentOf(old).toSeq)

  atest("a part of an unknown, aborted or other-key upload fails NoSuchUpload before reading the body"):
    audited: _ =>
      val bytes = bytesOf(10)
      def failed(f: Fixture, key: String, id: String, bucket: String = Bucket) =
        val body = RecordingStream(bytes)
        f.uploads.uploadPart(partRequest(key, id, 1, bytes, Some(body)).copy(bucket = bucket)).failed.map: err =>
          body.touched shouldBe false
          body.cancelled shouldBe true
          err
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        aborted <- f.uploads.create(createRequest("k"))
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", aborted.uploadId))
        unknown <- failed(f, "k", UploadKeys.render(UploadKeys.newUploadId()))
        malformed <- failed(f, "k", "nope")
        ended <- failed(f, "k", aborted.uploadId)
        otherKey <- failed(f, "other", info.uploadId)
        missingBucket <- failed(f, "k", info.uploadId, bucket = "no-such-bucket")
        entries <- f.entries
      yield
        all(List(unknown, malformed, ended, otherKey)) shouldBe a [S3Error.NoSuchUpload]
        missingBucket shouldBe a [S3Error.NoSuchBucket]
        entries.keySet.exists(_.bytes.head == 0x02) shouldBe false

  atest("a part whose upload is aborted while its body streams fails NoSuchUpload and commits nothing"):
    audited: _ =>
      val bytes = bytesOf(1000)
      val reading = Promise[Unit]()
      val gate = Promise[Unit]()
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        part = f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytes,
          Some(PausingStream(bytes, reading, gate.future))))
        _ <- reading.future
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", info.uploadId))
        _ = gate.success(())
        err <- part.failed
        stored <- f.partRecord(info.uploadId, 1)
      yield
        err shouldBe a [S3Error.NoSuchUpload]
        stored shouldBe None

  atest("a checksum of another algorithm than the upload's fails InvalidRequest"):
    audited: _ =>
      val bytes = bytesOf(10)
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k").copy(checksumAlgorithm = Some(ChecksumAlgorithm.CRC32C)))
        wrong <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytes,
          checksum = Some(ChecksumAlgorithm.CRC32 -> Array[Byte](1, 2, 3, 4)))).failed
        none <- f.uploads.uploadPart(partRequest("k", info.uploadId, 2, bytes)).failed
        right <- f.uploads.uploadPart(partRequest("k", info.uploadId, 3, bytes,
          checksum = Some(ChecksumAlgorithm.CRC32C -> Array[Byte](1, 2, 3, 4))))
        listed <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId))
      yield
        wrong shouldBe a [S3Error.InvalidRequest]
        none shouldBe a [S3Error.InvalidRequest]
        right.checksum shouldBe Some(Checksum(ChecksumAlgorithm.CRC32C, ChecksumAlgorithm.CRC32C.encode(
          Array[Byte](1, 2, 3, 4))))
        listed.parts shouldBe Vector(right)

  atest("a part reported Unknown commits once"):
    audited: _ =>
      val bytes = bytesOf(100)
      val writeId = UUID.randomUUID()
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        partKey = UploadKeys.partKey(UploadKeys.parseId(info.uploadId).get, 1)
        reported <- nextReportedUnknown: txd =>
          keyRequirements(txd).exists:
            case KeyValueUpdate.DoesNotExist(k) => k == partKey
            case _ => false
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytes), writeId)
        stored <- f.partRecord(info.uploadId, 1)
        listed <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId))
        queue <- f.queued
      yield
        reported() shouldBe true
        net.pendingUnknownCommits shouldBe 0
        stored.map(p => byte2uuid(p.writeId.toByteArray)) shouldBe Some(writeId)
        listed.parts shouldBe Vector(part)
        queue shouldBe empty

  atest("ten concurrent parts of one upload all commit"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        parts <- Future.sequence((1 to 10).map(n =>
          f.uploads.uploadPart(partRequest("k", info.uploadId, n, bytesOf(Segment, n)))))
        listed <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId))
      yield
        listed.parts shouldBe parts.toVector
        listed.parts.map(_.etag) shouldBe (1 to 10).map(n => hex(md5(bytesOf(Segment, n)))).toVector

  atest("ListParts pages: afterPart and maxParts, truncated"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        parts <- Future.sequence(Seq(1, 2, 5, 7).map(n =>
          f.uploads.uploadPart(partRequest("k", info.uploadId, n, bytesOf(n, n)))))
        first <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId, maxParts = 2))
        second <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId,
          afterPart = Some(2), maxParts = 2))
        middle <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId,
          afterPart = Some(3), maxParts = 1))
      yield
        first.parts shouldBe parts.take(2).toVector
        first.truncated shouldBe true
        second.parts shouldBe parts.drop(2).toVector
        second.truncated shouldBe false
        middle.parts shouldBe Vector(parts(2))
        middle.truncated shouldBe true

  atest("two concurrent uploads of one part number both succeed; one remains and the other's segment is queued"):
    audited: _ =>
      val ids = Vector(UUID.randomUUID(), UUID.randomUUID())
      val bodies = Vector(bytesOf(100, 1), bytesOf(200, 2))
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        queuedBefore <- f.queued
        answered <- Future.sequence(ids.indices.map(i =>
          f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bodies(i)), ids(i))))
        stored <- f.partRecord(info.uploadId, 1).map(_.get)
        queue <- f.queued
        freed = queue.filterNot(queuedBefore.contains).flatMap(_._2.entry.freeData).flatMap(_.segments)
        freedBytes <- Future.sequence(freed.map(b => client.read(DataObjectPointer(b.toByteArray))
          .map(_.data.getByteArray.toSeq)))
        listed <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId))
      yield
        answered.map(_.size) shouldBe Vector(100L, 200L)
        val kept = ids.indexOf(byte2uuid(stored.writeId.toByteArray))
        kept should be >= 0
        listed.parts shouldBe Vector(answered(kept))
        freedBytes shouldBe List(bodies(1 - kept).toSeq)

  // Staged parts

  private def inFlight(f: Fixture, writeId: UUID): Future[Option[InFlightEntry]] =
    f.gateway.inFlight().get(InFlightEntries.key(writeId)).map(_.map(vs => InFlightEntries.parse(vs.value.bytes)))

  private def rootObjectOf(part: PartRecord): KeyValueObjectPointer =
    KeyValueObjectPointer(part.data.tree.getOrElse(fail(s"not a staged part: ${part.data}")).toByteArray)

  /** The bytes of the tree of segments in `rootObject`, in offset order (settled reads) */
  private def treeBytes(rootObject: KeyValueObjectPointer): Future[Array[Byte]] =
    RootObjects.tree(client, rootObject, Some(client.settledReader))
      .foldLeft(Vector.empty[(Key, DataObjectPointer)]): (acc, contents) =>
        acc ++ contents.map((k, v) => k -> DataObjectPointer(v.bytes))
      .flatMap: pairs =>
        Future.sequence(pairs.sortBy((k, _) => RootObjects.offsetOf(k)).map((_, p) => client.read(p)))
          .map(_.flatMap(_.data.getByteArray).toArray)

  private def freeObjects(queue: List[(Long, CleanupEntry)]): List[(Long, KeyValueObjectPointer)] =
    queue.collect:
      case (due, CleanupEntry(CleanupEntry.Entry.FreeObject(o), _)) =>
        due -> KeyValueObjectPointer(o.rootObject.toByteArray)

  private def inFlightPurges(queue: List[(Long, CleanupEntry)]): List[(Long, CleanupEntry.PurgeInFlight)] =
    queue.collect:
      case (due, CleanupEntry(CleanupEntry.Entry.PurgeInFlight(p), _)) => due -> p

  /** The commit of a staged part deletes the root object's Staging key under its revision */
  private def isStagedCommit(txd: TransactionDescription): Boolean =
    keyRequirements(txd).exists:
      case KeyValueUpdate.KeyRevision(k, _) => k == RootObjects.StagingKey
      case _ => false

  atest("parts of segment + 1 and of 3 segments are staged: the record names a root object without Staging key, " +
    "the in-flight entry is a committed tombstone"):
    audited: _ =>
      val sizes = Vector(Segment + 1, 3 * Segment)
      val writeIds = sizes.map(_ => UUID.randomUUID())
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        answered <- Future.sequence(sizes.indices.map: i =>
          f.uploads.uploadPart(partRequest("k", info.uploadId, i + 1, bytesOf(sizes(i), i)), writeIds(i)))
        records <- Future.sequence(sizes.indices.map(i => f.partRecord(info.uploadId, i + 1).map(_.get)))
        contents <- Future.sequence(records.map(r => client.settledReader.read(rootObjectOf(r)).map(_.contents)))
        stored <- Future.sequence(records.map(r => treeBytes(rootObjectOf(r))))
        entries <- Future.sequence(writeIds.map(inFlight(f, _)))
        listed <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId))
        queue <- f.queued
      yield
        answered.map(_.size) shouldBe sizes.map(_.toLong)
        answered.zipWithIndex.foreach: (p, i) =>
          p.partNumber shouldBe i + 1
          p.etag shouldBe hex(md5(bytesOf(sizes(i), i)))
        records.map(r => byte2uuid(r.writeId.toByteArray)) shouldBe writeIds
        contents.foreach: c =>
          c.keySet should contain (RootObjects.TreeKey)
          c.keySet should not contain RootObjects.StagingKey
        stored.map(_.toSeq) shouldBe sizes.indices.map(i => bytesOf(sizes(i), i).toSeq)
        entries.map(_.flatMap(_.value.tombstone).map(_.committed)) shouldBe Vector(Some(true), Some(true))
        listed.parts shouldBe answered.toVector
        inFlightPurges(queue).size shouldBe 2
        queue.size shouldBe 2

  atest("re-uploading a staged part queues FreeObject of the old root object"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        _ <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(2 * Segment, 1)))
        old <- f.partRecord(info.uploadId, 1).map(_.get)
        queuedBefore <- f.queued
        before = System.currentTimeMillis()
        replaced <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(2 * Segment + 3, 2)))
        after = System.currentTimeMillis()
        current <- f.partRecord(info.uploadId, 1).map(_.get)
        stored <- treeBytes(rootObjectOf(current))
        queue <- f.queued
      yield
        replaced.size shouldBe 2 * Segment + 3
        stored.toSeq shouldBe bytesOf(2 * Segment + 3, 2).toSeq
        rootObjectOf(current) should not be rootObjectOf(old)
        val added = queue.filterNot(queuedBefore.contains)
        val grace = f.gateway.config.dataGracePeriod.toMillis
        val freed = freeObjects(added)
        freed.map(_._2) shouldBe List(rootObjectOf(old))
        freed.head._1 should (be >= before + grace and be <= after + grace)
        inFlightPurges(added).size shouldBe 1
        added.size shouldBe 2

  /** Ends the upload `id` of `key` as a Complete would: its record replaced by an `Ended` tombstone (completed) */
  private def completeDirectly(f: Fixture, key: String, id: String): Future[Unit] =
    for
      record <- f.record
      uploadKey = UploadKeys.uploadKey(key, UploadKeys.parseId(id).get)
      held <- f.buckets.uploadsTree(Bucket, record).get(uploadKey).map(_.get)
      _ <- client.transact: tx =>
        given Transaction = tx
        val ended = UploadRecords.ended(UUID.randomUUID(), System.currentTimeMillis(), completed = true)
        f.buckets.uploadsTree(Bucket, record, settled = false).prepareUpdates(
          List(TKVLInsert(uploadKey, Value(ended.toByteArray), requiredRevision = Some(held.revision))), Nil)
    yield ()

  atest("a staged part whose upload is completed or aborted mid-body fails NoSuchUpload and queues FreeObject due " +
    "at once"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment)
      def endedMidBody(f: Fixture, end: String => Future[Unit]): Future[Assertion] =
        val reading = Promise[Unit]()
        val gate = Promise[Unit]()
        val writeId = UUID.randomUUID()
        for
          info <- f.uploads.create(createRequest("k"))
          queuedBefore <- f.queued
          before = System.currentTimeMillis()
          part = f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytes,
            Some(PausingStream(bytes, reading, gate.future))), writeId)
          _ <- reading.future
          _ <- end(info.uploadId)
          _ = gate.success(())
          err <- part.failed
          after = System.currentTimeMillis()
          stored <- f.partRecord(info.uploadId, 1)
          entry <- inFlight(f, writeId)
          queue <- f.queued
          added = queue.filterNot(queuedBefore.contains)
          freed = freeObjects(added)
          staging <- client.settledReader.read(freed.head._2)
            .map(s => RootObjects.parseStaging(s.contents(RootObjects.StagingKey).value.bytes))
        yield
          err shouldBe a [S3Error.NoSuchUpload]
          stored shouldBe None
          entry.flatMap(_.value.tombstone).map(_.committed) shouldBe Some(false)
          freed.size shouldBe 1
          freed.head._1 should (be >= before and be <= after)
          inFlightPurges(added).size shouldBe 1
          staging.uploadId shouldBe info.uploadId
          staging.partNumber shouldBe 1
          staging.key shouldBe "k"
          byte2uuid(staging.writeId.toByteArray) shouldBe writeId
      for
        f <- setup()
        _ <- endedMidBody(f, id => completeDirectly(f, "k", id))
        last <- endedMidBody(f, id => f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", id)))
      yield
        last

  atest("a part into a bucket marked deleting fails OperationAborted, of one segment and staged; the staged one " +
    "cleans up: its in-flight entry a tombstone not committed, FreeObject of its root object due at once"):
    audited: _ =>
      val small = bytesOf(100)
      val large = bytesOf(3 * Segment)
      val writeId = UUID.randomUUID()
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        _ <- markDeleting(f)
        queuedBefore <- f.queued
        single <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, small)).failed
        before = System.currentTimeMillis()
        staged <- f.uploads.uploadPart(partRequest("k", info.uploadId, 2, large), writeId).failed
        after = System.currentTimeMillis()
        stored <- Future.sequence(List(1, 2).map(f.partRecord(info.uploadId, _)))
        entry <- inFlight(f, writeId)
        queue <- f.queued
        added = queue.filterNot(queuedBefore.contains)
      yield
        single shouldBe a [S3Error.OperationAborted]
        staged shouldBe a [S3Error.OperationAborted]
        stored shouldBe List(None, None)
        entry.flatMap(_.value.tombstone).map(_.committed) shouldBe Some(false)
        val freed = freeObjects(added)
        freed.size shouldBe 1
        freed.head._1 should (be >= before and be <= after)
        inFlightPurges(added).size shouldBe 1
        added.size shouldBe 2

  atest("a staged part's commit reported Unknown commits once"):
    audited: _ =>
      val bytes = bytesOf(3 * Segment + 5)
      val writeId = UUID.randomUUID()
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        reported <- nextReportedUnknown(isStagedCommit)
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytes), writeId)
        stored <- f.partRecord(info.uploadId, 1).map(_.get)
        data <- treeBytes(rootObjectOf(stored))
        entry <- inFlight(f, writeId)
        listed <- f.uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, "k", info.uploadId))
        queue <- f.queued
      yield
        reported() shouldBe true
        net.pendingUnknownCommits shouldBe 0
        byte2uuid(stored.writeId.toByteArray) shouldBe writeId
        data.toSeq shouldBe bytes.toSeq
        part.etag shouldBe hex(md5(bytes))
        listed.parts shouldBe Vector(part)
        entry.flatMap(_.value.tombstone).map(_.committed) shouldBe Some(true)
        inFlightPurges(queue).size shouldBe 1
        queue.size shouldBe 1

  atest("a staged part with a checksum of the wrong algorithm fails InvalidRequest and cleans up"):
    audited: _ =>
      val bytes = bytesOf(2 * Segment + 1)
      val writeId = UUID.randomUUID()
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k").copy(checksumAlgorithm = Some(ChecksumAlgorithm.CRC32C)))
        before = System.currentTimeMillis()
        err <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytes,
          checksum = Some(ChecksumAlgorithm.CRC32 -> Array[Byte](1, 2, 3, 4))), writeId).failed
        after = System.currentTimeMillis()
        stored <- f.partRecord(info.uploadId, 1)
        entry <- inFlight(f, writeId)
        queue <- f.queued
      yield
        err shouldBe a [S3Error.InvalidRequest]
        stored shouldBe None
        entry.flatMap(_.value.tombstone).map(_.committed) shouldBe Some(false)
        val freed = freeObjects(queue)
        freed.size shouldBe 1
        freed.head._1 should (be >= before and be <= after)
        inFlightPurges(queue).size shouldBe 1
