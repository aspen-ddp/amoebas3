package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.bucket.{BucketDeletionTask, BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue, PartRecord, UploadRecord}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, ObjectStore}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import scala.concurrent.{Future, Promise}
import scala.util.Random

class CompleteSuite extends AmoebaS3Suite:

  private val Bucket = "bucket-a"
  private val Owner = "AKEY"
  // Parts at Multipart.MinPartSize would be 5 MiB: objects here are one part or empty, each part one segment
  private val Segment = IndexEntries.MaxSegmentSize

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore, uploads: Uploads):
    def record: Future[BucketRecord] = buckets.get(Bucket).map(_.get)

    /** The uploads tree's entries, from a settled walk */
    def entries: Future[Map[Key, Seq[Byte]]] =
      record.flatMap: r =>
        buckets.uploadsTree(Bucket, r).foldLeft(Map.empty[Key, Seq[Byte]]): (acc, contents) =>
          acc ++ contents.map((k, vs) => k -> vs.value.bytes.toSeq)

    /** The index's entries, from a settled walk */
    def index: Future[Map[Key, Seq[Byte]]] =
      record.flatMap: r =>
        buckets.indexTree(Bucket, r).foldLeft(Map.empty[Key, Seq[Byte]]): (acc, contents) =>
          acc ++ contents.map((k, vs) => k -> vs.value.bytes.toSeq)

    def uploadRecord(key: String, id: String): Future[Option[UploadRecord]] =
      record.flatMap: r =>
        buckets.uploadsTree(Bucket, r).get(UploadKeys.uploadKey(key, UploadKeys.parseId(id).get)).map:
          _.map(vs => UploadRecords.parse(vs.value.bytes))

    def partRecord(id: String, number: Int): Future[Option[PartRecord]] =
      record.flatMap: r =>
        buckets.uploadsTree(Bucket, r).get(UploadKeys.partKey(UploadKeys.parseId(id).get, number)).map:
          _.map(vs => UploadRecords.parsePart(vs.value.bytes))

    def entry(key: String): Future[Option[IndexValue]] =
      record.flatMap: r =>
        buckets.indexTree(Bucket, r).get(IndexEntries.indexKey(key))
          .map(_.map(vs => IndexEntries.parse(vs.value.bytes)))

    def queued: Future[List[(Long, CleanupEntry)]] =
      gateway.cleanupQueue().foldLeft(List.empty[(Long, CleanupEntry)]): (acc, contents) =>
        acc ++ contents.map((k, vs) => (ByteBuffer.wrap(k.bytes).getLong, CleanupEntry.parseFrom(vs.value.bytes)))

  private def setup(beforeCommit: () => Future[Unit] = () => Future.unit): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      val objects = new ObjectStore(started, buckets):
        override def segmentSize(record: BucketRecord): Future[Int] = Future.successful(Segment)
      val uploads = new Uploads(started, buckets, objects):
        override private[uploads] def completeRead(): Future[Unit] = beforeCommit()
      Fixture(started, buckets, objects, uploads)

  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)

  private def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xFF}%02x").mkString

  private def bytesOf(n: Int, seed: Int = 1): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  private def createRequest(key: String): CreateUploadRequest = CreateUploadRequest(Bucket, key, Owner)

  private def partRequest(key: String, id: String, number: Int, bytes: Array[Byte],
                          body: Option[ByteStream] = None): UploadPartRequest =
    UploadPartRequest(Bucket, key, id, number, bytes.length, body.getOrElse(ByteStream(bytes)),
      Future.successful(BodyDigests(bytes.length, md5(bytes), None)))

  private def completeRequest(key: String, id: String, parts: PartInfo*): CompleteUploadRequest =
    CompleteUploadRequest(Bucket, key, id, parts.map(p => CompletedPart(p.partNumber, p.etag)).toVector)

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

  private def multipartEtag(parts: Array[Byte]*): String =
    val digest = MessageDigest.getInstance("MD5")
    parts.foreach(p => digest.update(md5(p)))
    s"${hex(digest.digest())}-${parts.size}"

  private def remainders(queue: List[(Long, CleanupEntry)]): List[(Long, CleanupEntry.FreeUploadRemainder)] =
    queue.collect { case (due, CleanupEntry(CleanupEntry.Entry.FreeUploadRemainder(r), _)) => due -> r }

  private def purges(queue: List[(Long, CleanupEntry)]): List[(Long, CleanupEntry.PurgeTombstone)] =
    queue.collect { case (due, CleanupEntry(CleanupEntry.Entry.PurgeTombstone(p), _)) => due -> p }

  private def partTableOf(entry: IndexValue.ObjectEntry): Future[Vector[(Long, Option[Checksum])]] =
    client.read(IndexEntries.partTable(entry).getOrElse(fail("no part table")))
      .map(s => PartTables.decode(s.data.getByteArray))

  atest("an upload of one empty part completes to an empty object with etag -1"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, Array.emptyByteArray))
        done <- f.uploads.complete(completeRequest("k", info.uploadId, part))
        stored <- f.entry("k")
        entry = stored.flatMap(_.value.entry).getOrElse(fail(s"no entry: $stored"))
        table <- partTableOf(entry)
        got <- f.objects.get(GetObjectRequest(Bucket, "k"))
        body <- ByteStream.readAll(got.body, 1)
      yield
        done.size shouldBe 0
        done.etag shouldBe multipartEtag(Array.emptyByteArray)
        done.etag should endWith ("-1")
        done.partsCount shouldBe Some(1)
        entry.data.inline.map(_.size) shouldBe Some(0)
        table shouldBe Vector(0L -> None)
        got.info shouldBe done
        body shouldBe empty

  atest("an upload of one single-segment part completes to an entry naming that part's segment, partsCount 1, a " +
    "part table, and a remainder taking part 1"):
    audited: _ =>
      val bytes = bytesOf(10000)
      val endId = UUID.randomUUID()
      val metadata = ObjectMetadata(contentType = Some("text/plain"), user = Vector("a" -> "1"))
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k").copy(metadata = metadata))
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytes))
        partRecord <- f.partRecord(info.uploadId, 1).map(_.get)
        record <- f.record
        before = System.currentTimeMillis()
        done <- f.uploads.complete(completeRequest("k", info.uploadId, part), endId, UUID.randomUUID())
        after = System.currentTimeMillis()
        stored <- f.entry("k")
        entry = stored.flatMap(_.value.entry).getOrElse(fail(s"no entry: $stored"))
        table <- partTableOf(entry)
        upload <- f.uploadRecord("k", info.uploadId)
        queue <- f.queued
        got <- f.objects.get(GetObjectRequest(Bucket, "k"))
        body <- ByteStream.readAll(got.body, bytes.length)
      yield
        done.etag shouldBe multipartEtag(bytes)
        done.size shouldBe bytes.length
        done.partsCount shouldBe Some(1)
        done.owner shouldBe Owner
        done.metadata shouldBe metadata
        done.lastModified.toEpochMilli should (be >= before and be <= after)
        IndexEntries.segment(entry) shouldBe partRecord.data.segment.map(b => DataObjectPointer(b.toByteArray))
        entry.partsCount shouldBe 1
        IndexEntries.info("k", entry) shouldBe done
        table shouldBe Vector(bytes.length.toLong -> part.checksum)
        val ended = upload.flatMap(_.value.ended).getOrElse(fail(s"not ended: $upload"))
        ended.completed shouldBe true
        byte2uuid(ended.endId.toByteArray) shouldBe endId
        queue.size shouldBe 2
        val (remainderDue, remainder) = remainders(queue).head
        remainderDue should (be >= before and be <= after)
        remainder.bucket shouldBe Bucket
        remainder.creationId shouldBe record.creationId
        byte2uuid(remainder.uploadId.toByteArray) shouldBe UploadKeys.parseId(info.uploadId).get
        UploadRecords.takenParts(remainder.taken) shouldBe Set(1)
        val (purgeDue, purge) = purges(queue).head
        val delay = IndexEntries.TombstonePurgeDelay.toMillis
        purgeDue should (be >= before + delay and be <= after + delay)
        purge.uploads shouldBe true
        Key(purge.key.toByteArray) shouldBe UploadKeys.uploadKey("k", UploadKeys.parseId(info.uploadId).get)
        byte2uuid(purge.deleteId.toByteArray) shouldBe endId
        got.info shouldBe done
        body.toSeq shouldBe bytes.toSeq

  atest("unlisted parts are left to the remainder"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        parts <- Future.sequence((1 to 3).map(n => f.uploads.uploadPart(partRequest("k", info.uploadId, n,
          bytesOf(100 * n, n)))))
        second <- f.partRecord(info.uploadId, 2).map(_.get)
        done <- f.uploads.complete(completeRequest("k", info.uploadId, parts(1)))
        stored <- f.entry("k")
        records <- Future.sequence((1 to 3).map(f.partRecord(info.uploadId, _)))
        queue <- f.queued
      yield
        done.etag shouldBe multipartEtag(bytesOf(200, 2))
        stored.flatMap(_.value.entry).flatMap(IndexEntries.segment) shouldBe
          second.data.segment.map(b => DataObjectPointer(b.toByteArray))
        records.forall(_.isDefined) shouldBe true
        remainders(queue).map(r => UploadRecords.takenParts(r._2.taken)) shouldBe List(Set(2))

  atest("InvalidPart, InvalidPartOrder and a wrong x-amz-mp-object-size fail as the library says, changing nothing"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        one <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100, 1)))
        two <- f.uploads.uploadPart(partRequest("k", info.uploadId, 2, bytesOf(100, 2)))
        entries <- f.entries
        index <- f.index
        queue <- f.queued
        wrongEtag <- f.uploads.complete(completeRequest("k", info.uploadId, one.copy(etag = "0" * 32))).failed
        missing <- f.uploads.complete(completeRequest("k", info.uploadId, one.copy(partNumber = 3))).failed
        order <- f.uploads.complete(completeRequest("k", info.uploadId, two, one)).failed
        size <- f.uploads.complete(completeRequest("k", info.uploadId, one).copy(objectSize = Some(99))).failed
        entriesAfter <- f.entries
        indexAfter <- f.index
        queueAfter <- f.queued
      yield
        wrongEtag shouldBe a [S3Error.InvalidPart]
        missing shouldBe a [S3Error.InvalidPart]
        order shouldBe a [S3Error.InvalidPartOrder]
        size shouldBe a [S3Error.InvalidRequest]
        entriesAfter shouldBe entries
        indexAfter shouldBe index
        queueAfter shouldBe queue

  atest("complete over an existing object queues its data"):
    audited: _ =>
      val old = bytesOf(5000, 9)
      for
        f <- setup()
        _ <- f.objects.put(PutObjectRequest(Bucket, "k", old.length, ByteStream(old),
          Future.successful(BodyDigests(old.length, md5(old), None)), Owner))
        replaced <- f.entry("k").map(_.flatMap(_.value.entry).get)
        info <- f.uploads.create(createRequest("k"))
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100)))
        before = System.currentTimeMillis()
        _ <- f.uploads.complete(completeRequest("k", info.uploadId, part))
        after = System.currentTimeMillis()
        queue <- f.queued
      yield
        val grace = f.gateway.config.dataGracePeriod.toMillis
        val freed = queue.collect { case (due, CleanupEntry(CleanupEntry.Entry.FreeData(d), _)) => due -> d }
        freed.map(_._2.segments.map(b => DataObjectPointer(b.toByteArray))) shouldBe
          List(IndexEntries.segment(replaced).toSeq)
        freed.head._1 should (be >= before + grace and be <= after + grace)
        queue.size shouldBe 3

  atest("a completion retried after it committed answers the object (Multipart.retried); with other parts " +
    "NoSuchUpload"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        one <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100, 1)))
        two <- f.uploads.uploadPart(partRequest("k", info.uploadId, 2, bytesOf(100, 2)))
        done <- f.uploads.complete(completeRequest("k", info.uploadId, one))
        again <- f.uploads.complete(completeRequest("k", info.uploadId, one))
        other <- f.uploads.complete(completeRequest("k", info.uploadId, two)).failed
        wrongSize <- f.uploads.complete(completeRequest("k", info.uploadId, one).copy(objectSize = Some(1))).failed
      yield
        again shouldBe done
        other shouldBe a [S3Error.NoSuchUpload]
        wrongSize shouldBe a [S3Error.InvalidRequest]

  atest("a complete reported Unknown commits once"):
    audited: _ =>
      val endId = UUID.randomUUID()
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100)))
        uploadKey = UploadKeys.uploadKey("k", UploadKeys.parseId(info.uploadId).get)
        reported <- nextReportedUnknown: txd =>
          keyRequirements(txd).exists:
            case KeyValueUpdate.KeyRevision(k, _) => k == uploadKey
            case _ => false
        done <- f.uploads.complete(completeRequest("k", info.uploadId, part), endId, UUID.randomUUID())
        stored <- f.entry("k")
        upload <- f.uploadRecord("k", info.uploadId)
        queue <- f.queued
      yield
        reported() shouldBe true
        net.pendingUnknownCommits shouldBe 0
        stored.flatMap(_.value.entry).map(IndexEntries.info("k", _)) shouldBe Some(done)
        upload.flatMap(_.value.ended).map(e => byte2uuid(e.endId.toByteArray)) shouldBe Some(endId)
        queue.size shouldBe 2

  atest("complete after abort fails NoSuchUpload"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100)))
        _ <- f.uploads.abort(AbortUploadRequest(Bucket, "k", info.uploadId))
        err <- f.uploads.complete(completeRequest("k", info.uploadId, part)).failed
        malformed <- f.uploads.complete(completeRequest("k", "nope", part)).failed
        missingBucket <- f.uploads.complete(completeRequest("k", info.uploadId, part).copy(bucket = "none")).failed
        stored <- f.entry("k")
      yield
        err shouldBe a [S3Error.NoSuchUpload]
        malformed shouldBe a [S3Error.NoSuchUpload]
        missingBucket shouldBe a [S3Error.NoSuchBucket]
        stored shouldBe None

  atest("a part committing after complete fails NoSuchUpload"):
    audited: _ =>
      val bytes = bytesOf(1000, 2)
      val reading = Promise[Unit]()
      val gate = Promise[Unit]()
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        one <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100)))
        late = f.uploads.uploadPart(partRequest("k", info.uploadId, 2, bytes,
          Some(PausingStream(bytes, reading, gate.future))))
        _ <- reading.future
        _ <- f.uploads.complete(completeRequest("k", info.uploadId, one))
        _ = gate.success(())
        err <- late.failed
        stored <- f.partRecord(info.uploadId, 2)
      yield
        err shouldBe a [S3Error.NoSuchUpload]
        stored shouldBe None

  atest("a part re-uploaded between complete's read and its commit fails the completion InvalidPart"):
    audited: _ =>
      val raced = Promise[Unit]()
      @volatile var fixture: Option[Fixture] = None
      @volatile var id = ""
      def reupload(): Future[Unit] =
        if raced.isCompleted then
          Future.unit
        else
          raced.success(())
          fixture.get.uploads.uploadPart(partRequest("k", id, 1, bytesOf(100, 7))).map(_ => ())
      for
        f <- setup(() => reupload())
        _ = fixture = Some(f)
        info <- f.uploads.create(createRequest("k"))
        _ = id = info.uploadId
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100)))
        err <- f.uploads.complete(completeRequest("k", info.uploadId, part)).failed
        upload <- f.uploadRecord("k", info.uploadId)
        stored <- f.entry("k")
      yield
        err shouldBe a [S3Error.InvalidPart]
        upload.flatMap(_.value.live) should not be empty
        stored shouldBe None

  atest("complete into a bucket marked deleting fails OperationAborted"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100)))
        _ <- markDeleting(f)
        err <- f.uploads.complete(completeRequest("k", info.uploadId, part)).failed
        upload <- f.uploadRecord("k", info.uploadId)
      yield
        err shouldBe a [S3Error.OperationAborted]
        upload.flatMap(_.value.live) should not be empty

  atest("a precondition fails NotImplemented"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100)))
        err <- f.uploads.complete(completeRequest("k", info.uploadId, part)
          .copy(precondition = Some(WritePrecondition.IfNoneMatch))).failed
        upload <- f.uploadRecord("k", info.uploadId)
      yield
        err shouldBe a [S3Error.NotImplemented]
        upload.flatMap(_.value.live) should not be empty
