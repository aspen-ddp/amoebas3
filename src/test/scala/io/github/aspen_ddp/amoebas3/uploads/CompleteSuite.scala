package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.bucket.{BucketDeletionTask, BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, InFlightEntry, IndexValue, PartRecord,
  UploadRecord}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, InFlightEntries}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, ObjectStore, PartTables, RootObjects}
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.TestNetwork
import io.github.aspen_ddp.aspen.client.{ObjectAllocator, Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer}
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, KeyValueUpdate, TransactionDescription,
  TransactionId}
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.{Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}
import scala.concurrent.{Future, Promise}
import scala.util.Random

class CompleteSuite extends AmoebaS3Suite:

  private val Bucket = "bucket-a"
  private val Owner = "AKEY"
  // Segments of 1 MiB: a part of Multipart.MinPartSize (5 MiB) is staged in five
  private val Segment = 1 << 20
  private val MiB5 = (5 << 20)

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore, uploads: Uploads,
                             dataAllocations: AtomicInteger, segmentReads: AtomicInteger):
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
        acc ++ contents.toList.map: (k, vs) =>
          (ByteBuffer.wrap(k.bytes).getLong, CleanupEntry.parseFrom(vs.value.bytes))

  /** Segments of `Segment` bytes, counting the uses of the data allocator and the segment reads; an assembly of
    * `batch` pointers a step
    */
  private def setup(beforeCommit: () => Future[Unit] = () => Future.unit, batch: Int = 100): Future[Fixture] =
    val dataAllocations = new AtomicInteger(0)
    val segmentReads = new AtomicInteger(0)
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      val objects = new ObjectStore(started, buckets):
        override def segmentSize(record: BucketRecord): Future[Int] = Future.successful(Segment)
        override private[amoebas3] def dataAllocator(record: BucketRecord): Future[ObjectAllocator] =
          dataAllocations.incrementAndGet()
          super.dataAllocator(record)
        override private[amoebas3] def readSegment(pointer: DataObjectPointer, offset: Int, length: Int,
                                                   segmentBytes: Int): Future[ByteBuffer] =
          segmentReads.incrementAndGet()
          super.readSegment(pointer, offset, length, segmentBytes)
      val uploads = new Uploads(started, buckets, objects):
        override private[uploads] def completeRead(): Future[Unit] = beforeCommit()
        override private[uploads] def assemblyBatch: Int = batch
      Fixture(started, buckets, objects, uploads, dataAllocations, segmentReads)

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

  private def frees(queue: List[(Long, CleanupEntry)]): List[(Long, CleanupEntry.FreeTree)] =
    queue.collect { case (due, CleanupEntry(CleanupEntry.Entry.FreeTree(t), _)) => due -> t }

  /** A tree of segments' entries, (offset, encoded pointer) in offset order, from a settled walk */
  private def treeEntries(rootObject: KeyValueObjectPointer): Future[Vector[(Long, Seq[Byte])]] =
    RootObjects.tree(client, rootObject, Some(client.settledReader))
      .foldLeft(Vector.empty[(Long, Seq[Byte])]): (acc, contents) =>
        acc ++ contents.map((k, v) => RootObjects.offsetOf(k) -> v.bytes.toSeq)
      .map(_.sortBy(_._1))

  /** A part's segments, (offset in the part, encoded pointer) */
  private def segmentsOf(part: PartRecord): Future[Vector[(Long, Seq[Byte])]] = part.data match
    case PartRecord.Data.Segment(bytes) => Future.successful(Vector(0L -> bytes.toByteArray.toSeq))
    case PartRecord.Data.Tree(rootObject) => treeEntries(KeyValueObjectPointer(rootObject.toByteArray))
    case PartRecord.Data.Empty => Future.successful(Vector.empty)

  /** The tree an assembly of `parts` makes: each part's segments at its object offset plus their own */
  private def assembledFrom(parts: Seq[PartRecord]): Future[Vector[(Long, Seq[Byte])]] =
    val offsets = parts.scanLeft(0L)(_ + _.size)
    Future.sequence(parts.map(segmentsOf)).map: segments =>
      segments.zip(offsets).flatMap((s, at) => s.map((offset, pointer) => (at + offset) -> pointer)).toVector

  /** Uploads parts of the sizes given to a new upload of `key`, part n of seed n; answers the upload id, the parts'
    * infos, bytes and records
    */
  private def uploaded(f: Fixture, key: String, sizes: Int*)
      : Future[(String, Vector[PartInfo], Vector[Array[Byte]], Vector[PartRecord])] =
    val bytes = sizes.zipWithIndex.map((size, i) => bytesOf(size, i + 1)).toVector
    for
      info <- f.uploads.create(createRequest(key))
      parts <- Future.sequence(bytes.zipWithIndex.map((b, i) =>
        f.uploads.uploadPart(partRequest(key, info.uploadId, i + 1, b))))
      records <- Future.sequence(bytes.indices.map(i => f.partRecord(info.uploadId, i + 1).map(_.get)))
    yield
      (info.uploadId, parts, bytes, records.toVector)

  /** The in-flight tree's entries, from a settled walk */
  private def inFlightEntries(f: Fixture): Future[List[InFlightEntry]] =
    f.gateway.inFlight().foldLeft(List.empty[InFlightEntry]): (acc, contents) =>
      acc ++ contents.values.map(vs => InFlightEntries.parse(vs.value.bytes))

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

  atest("a part table larger than the index allocator's maxObjectSize comes from the data allocator, one of exactly " +
    "that size from the index allocator; either serves partNumber"):
    audited: _ =>
      // Completes an upload of `key` with the index allocator capped at the table's size less `under`; answers the
      // uses of the data allocator by the completion, the stored table and part 1 as GET serves it
      def completed(f: Fixture, key: String, under: Int): Future[(Int, Vector[(Long, Option[Checksum])], Array[Byte])] =
        for
          (id, parts, _, _) <- uploaded(f, key, 100)
          pool <- client.getStoragePool(radicle.poolId)
          cap = PartTables.encode(parts).length - under
          capped = new Uploads(f.gateway, f.buckets, f.objects):
            override private[uploads] def indexAllocator(record: BucketRecord): Future[ObjectAllocator] =
              Future.successful(new PoolObjectAllocator(client, pool):
                override def maxObjectSize: Option[Int] = Some(cap))
          before = f.dataAllocations.get
          _ <- capped.complete(completeRequest(key, id, parts*))
          uses = f.dataAllocations.get - before
          stored <- f.entry(key)
          table <- partTableOf(stored.flatMap(_.value.entry).getOrElse(fail(s"no entry: $stored")))
          part <- get(f, key, partNumber = Some(1)).flatMap(readAll)
        yield
          (uses, table, part)
      for
        f <- setup()
        (overUses, overTable, overPart) <- completed(f, "over", under = 1)
        (atUses, atTable, atPart) <- completed(f, "at", under = 0)
      yield
        overUses shouldBe 1
        atUses shouldBe 0
        all(List(overTable, atTable)) shouldBe Vector(100L -> None)
        overPart.toSeq shouldBe bytesOf(100, 1).toSeq
        atPart.toSeq shouldBe bytesOf(100, 1).toSeq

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

  atest("a complete reported Unknown though it committed, its key overwritten by a PUT before the retry, answers the " +
    "object by its endId, where Multipart.retried alone answers NoSuchUpload"):
    audited: _ =>
      val endId = UUID.randomUUID()
      val other = bytesOf(50, 9)
      val tclient = client.asInstanceOf[TestNetwork.TClient]
      val overwritten = new AtomicBoolean(false)
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100)))
        uploadKey = UploadKeys.uploadKey("k", UploadKeys.parseId(info.uploadId).get)
        reported <- nextReportedUnknown: txd =>
          keyRequirements(txd).exists:
            case KeyValueUpdate.KeyRevision(k, _) => k == uploadKey
            case _ => false
        _ = tclient.beforeRetry =
          case _: TransactionOutcomeUnknown if overwritten.compareAndSet(false, true) =>
            f.objects.put(PutObjectRequest(Bucket, "k", other.length, ByteStream(other),
              Future.successful(BodyDigests(other.length, md5(other), None)), Owner)).map(_ => ())
          case _ => Future.unit
        done <- f.uploads.complete(completeRequest("k", info.uploadId, part), endId, UUID.randomUUID())
        _ = tclient.beforeRetry = _ => Future.unit
        stored <- f.entry("k")
        upload <- f.uploadRecord("k", info.uploadId)
        fallback <- f.uploads.complete(completeRequest("k", info.uploadId, part)).failed
      yield
        reported() shouldBe true
        overwritten.get shouldBe true
        done.etag shouldBe multipartEtag(bytesOf(100))
        done.partsCount shouldBe Some(1)
        stored.flatMap(_.value.entry).map(IndexEntries.info("k", _).etag) shouldBe Some(hex(md5(other)))
        upload.flatMap(_.value.ended).map(e => byte2uuid(e.endId.toByteArray)) shouldBe Some(endId)
        fallback shouldBe a [S3Error.NoSuchUpload]

  atest("a complete whose attempt fails Unknown without committing finds the upload Live at the revision it " +
    "required, and commits on its retry"):
    audited: _ =>
      val prepared = new AtomicInteger(0)
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100)))
        failingFirst = new Uploads(f.gateway, f.buckets, f.objects):
          override private[uploads] def completePrepared(): Future[Unit] =
            if prepared.incrementAndGet() == 1 then
              Future.failed(TransactionOutcomeUnknown(TransactionDescription(TransactionId(UUID.randomUUID()),
                HLCTimestamp.now, radicle, 0, Nil, Nil, primaryObjectIDA = Replication(3, 2), poolIDAMap = Map.empty)))
            else
              Future.unit
        done <- failingFirst.complete(completeRequest("k", info.uploadId, part))
        stored <- f.entry("k")
        upload <- f.uploadRecord("k", info.uploadId)
        queue <- f.queued
      yield
        prepared.get shouldBe 2
        done.etag shouldBe multipartEtag(bytesOf(100))
        stored.flatMap(_.value.entry).map(IndexEntries.info("k", _)) shouldBe Some(done)
        upload.flatMap(_.value.ended) should not be empty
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

  atest("parts that are multiples of the segment size assemble into a uniform tree whose keys are object offsets and " +
    "whose pointers are the parts' own segments"):
    audited: _ =>
      for
        f <- setup()
        (id, parts, bytes, records) <- uploaded(f, "k", MiB5, MiB5, 1000)
        _ = f.dataAllocations.set(0)
        done <- f.uploads.complete(completeRequest("k", id, parts*))
        allocations = f.dataAllocations.get
        stored <- f.entry("k")
        entry = stored.flatMap(_.value.entry).getOrElse(fail(s"no entry: $stored"))
        tree = IndexEntries.tree(entry).getOrElse(fail(s"not a tree: ${entry.data}"))
        rootObject = KeyValueObjectPointer(tree.rootObject.toByteArray)
        entries <- treeEntries(rootObject)
        expected <- assembledFrom(records)
        rootContents <- client.settledReader.read(rootObject).map(_.contents)
        table <- partTableOf(entry)
        queue <- f.queued
        inFlight <- inFlightEntries(f)
        got <- f.objects.get(GetObjectRequest(Bucket, "k"))
        body <- ByteStream.readAll(got.body, 11 << 20)
      yield
        tree.uniform shouldBe true
        tree.segmentSize shouldBe Segment
        entries.map(_._1) shouldBe ((0 until 10).map(_.toLong * Segment) :+ 10L * Segment)
        entries shouldBe expected
        allocations shouldBe 0
        rootContents.keySet shouldBe Set(RootObjects.TreeKey)
        table.map(_._1) shouldBe Vector(MiB5.toLong, MiB5.toLong, 1000L)
        done.etag shouldBe multipartEtag(bytes*)
        done.size shouldBe 2L * MiB5 + 1000
        done.partsCount shouldBe Some(3)
        got.info shouldBe done
        body.toSeq shouldBe bytes.flatten
        frees(queue) shouldBe empty
        queue.collect { case (_, CleanupEntry(e, _)) if e.isFreeData || e.isFreeObject => e } shouldBe empty
        remainders(queue).map(r => UploadRecords.takenParts(r._2.taken)) shouldBe List(Set(1, 2, 3))
        inFlight.forall(_.value.isTombstone) shouldBe true

  atest("unaligned parts assemble into a non-uniform tree"):
    audited: _ =>
      for
        f <- setup()
        (id, parts, bytes, records) <- uploaded(f, "k", MiB5 + 1000, MiB5 + 1000, 1000)
        done <- f.uploads.complete(completeRequest("k", id, parts*))
        stored <- f.entry("k")
        entry = stored.flatMap(_.value.entry).getOrElse(fail(s"no entry: $stored"))
        tree = IndexEntries.tree(entry).getOrElse(fail(s"not a tree: ${entry.data}"))
        entries <- treeEntries(KeyValueObjectPointer(tree.rootObject.toByteArray))
        expected <- assembledFrom(records)
      yield
        tree.uniform shouldBe false
        tree.segmentSize shouldBe Segment
        val second = MiB5 + 1000L
        entries.map(_._1) shouldBe
          ((0 to 5).map(_.toLong * Segment) ++ (0 to 5).map(second + _.toLong * Segment) :+ 2 * second)
        entries shouldBe expected
        done.size shouldBe 2 * second + 1000
        done.etag shouldBe multipartEtag(bytes*)

  atest("a re-upload of a listed part during assembly fails InvalidPart, keeps the old object, queues FreeTree of " +
    "the assembly and nothing of the parts"):
    audited: _ =>
      val old = bytesOf(5000, 9)
      val raced = Promise[Unit]()
      @volatile var fixture: Option[Fixture] = None
      @volatile var id = ""
      def reupload(): Future[Unit] =
        if raced.isCompleted then
          Future.unit
        else
          raced.success(())
          fixture.get.uploads.uploadPart(partRequest("k", id, 1, bytesOf(MiB5, 7))).map(_ => ())
      for
        f <- setup(() => reupload())
        _ = fixture = Some(f)
        _ <- f.objects.put(PutObjectRequest(Bucket, "k", old.length, ByteStream(old),
          Future.successful(BodyDigests(old.length, md5(old), None)), Owner))
        before <- f.entry("k")
        (uploadId, parts, _, records) <- uploaded(f, "k", MiB5, 1000)
        _ = id = uploadId
        queueBefore <- f.queued
        err <- f.uploads.complete(completeRequest("k", uploadId, parts*)).failed
        after = System.currentTimeMillis()
        stored <- f.entry("k")
        upload <- f.uploadRecord("k", uploadId)
        queue <- f.queued.map(_.filterNot(queueBefore.contains))
        inFlight <- inFlightEntries(f)
      yield
        err shouldBe a [S3Error.InvalidPart]
        stored shouldBe before
        upload.flatMap(_.value.live) should not be empty
        val freedTrees = frees(queue)
        freedTrees.size shouldBe 1
        freedTrees.head._1 should be <= after
        val replacedPart = records.head.data.tree.getOrElse(fail("part 1 is not staged"))
        freedTrees.head._2.rootObject should not be replacedPart
        // The re-upload queues the part it replaced; the assembly queues none of the parts' data
        queue.collect { case (_, CleanupEntry(CleanupEntry.Entry.FreeObject(o), _)) => o.rootObject } shouldBe
          List(replacedPart)
        queue.collect { case (_, CleanupEntry(e, _)) if e.isFreeData => e } shouldBe empty
        inFlight.count(_.value.tombstone.exists(!_.committed)) shouldBe 1
        inFlight.forall(_.value.isTombstone) shouldBe true

  atest("two concurrent completes of one upload answer the same object, one FreeTree queued"):
    audited: _ =>
      val arrived = new AtomicInteger(0)
      val both = Promise[Unit]()
      def barrier(): Future[Unit] =
        if arrived.incrementAndGet() >= 2 then
          both.trySuccess(())
        both.future
      for
        f <- setup(() => barrier())
        (id, parts, bytes, _) <- uploaded(f, "k", MiB5, 1000)
        request = completeRequest("k", id, parts*)
        (one, two) <- f.uploads.complete(request).zip(f.uploads.complete(request))
        stored <- f.entry("k")
        queue <- f.queued
        inFlight <- inFlightEntries(f)
      yield
        one shouldBe two
        stored.flatMap(_.value.entry).map(IndexEntries.info("k", _)) shouldBe Some(one)
        one.etag shouldBe multipartEtag(bytes*)
        frees(queue).size shouldBe 1
        remainders(queue).size shouldBe 1
        inFlight.count(_.value.tombstone.exists(!_.committed)) shouldBe 1

  atest("assembly start, a step and the commit reported Unknown each commit once"):
    audited: _ =>
      val start: TransactionDescription => Boolean = txd =>
        keyRequirements(txd).exists:
          case KeyValueUpdate.DoesNotExist(k) => k.bytes.length == 16
          case _ => false
      val step: TransactionDescription => Boolean = txd =>
        !txd.requirements.exists(_.isInstanceOf[KeyValueUpdate]) && txd.requirements.exists(_.isInstanceOf[DataUpdate])
      def commit(key: String, id: String): TransactionDescription => Boolean = txd =>
        val uploadKey = UploadKeys.uploadKey(key, UploadKeys.parseId(id).get)
        keyRequirements(txd).exists:
          case KeyValueUpdate.KeyRevision(k, _) => k == uploadKey
          case _ => false
      def completed(f: Fixture, key: String, matching: String => TransactionDescription => Boolean)
          : Future[(Boolean, ObjectInfo, Option[IndexValue], Vector[(Long, Seq[Byte])], Vector[(Long, Seq[Byte])])] =
        for
          (id, parts, _, records) <- uploaded(f, key, MiB5, 1000)
          reported <- nextReportedUnknown(matching(id))
          done <- f.uploads.complete(completeRequest(key, id, parts*))
          stored <- f.entry(key)
          tree = stored.flatMap(_.value.entry).flatMap(IndexEntries.tree).getOrElse(fail(s"not a tree: $stored"))
          entries <- treeEntries(KeyValueObjectPointer(tree.rootObject.toByteArray))
          expected <- assembledFrom(records)
        yield
          (reported(), done, stored, entries, expected)
      for
        f <- setup(batch = 3)
        a <- completed(f, "a", _ => start)
        b <- completed(f, "b", _ => step)
        c <- completed(f, "c", id => commit("c", id))
        queue <- f.queued
        inFlight <- inFlightEntries(f)
      yield
        for ((reported, done, stored, entries, expected), key) <- List(a -> "a", b -> "b", c -> "c") do
          withClue(s"$key: "):
            reported shouldBe true
            stored.flatMap(_.value.entry).map(IndexEntries.info(key, _)) shouldBe Some(done)
            entries shouldBe expected
        net.pendingUnknownCommits shouldBe 0
        frees(queue) shouldBe empty
        remainders(queue).size shouldBe 3
        inFlight.forall(_.value.tombstone.exists(_.committed)) shouldBe true

  atest("an assembly spanning several step transactions"):
    audited: _ =>
      for
        f <- setup(batch = 3)
        (id, parts, bytes, records) <- uploaded(f, "k", MiB5, MiB5, 1000)
        done <- f.uploads.complete(completeRequest("k", id, parts*))
        stored <- f.entry("k")
        tree = stored.flatMap(_.value.entry).flatMap(IndexEntries.tree).getOrElse(fail(s"not a tree: $stored"))
        entries <- treeEntries(KeyValueObjectPointer(tree.rootObject.toByteArray))
        expected <- assembledFrom(records)
        got <- f.objects.get(GetObjectRequest(Bucket, "k"))
        body <- ByteStream.readAll(got.body, 11 << 20)
      yield
        entries.size shouldBe 11
        entries shouldBe expected
        got.info shouldBe done
        body.toSeq shouldBe bytes.flatten

  // GET of multipart objects

  private val timer = Executors.newSingleThreadScheduledExecutor: r =>
    val t = new Thread(r, "complete-suite-timer")
    t.setDaemon(true)
    t

  private def pause(millis: Long): Future[Unit] =
    val p = Promise[Unit]()
    timer.schedule((() => p.success(())): Runnable, millis, TimeUnit.MILLISECONDS)
    p.future

  private def get(f: Fixture, key: String, range: Option[ByteRange] = None,
                  partNumber: Option[Int] = None): Future[ObjectData] =
    f.objects.get(GetObjectRequest(Bucket, key, _ => Right(range), partNumber = partNumber))

  private def readAll(data: ObjectData): Future[Array[Byte]] = ByteStream.readAll(data.body, 16 << 20)

  /** A completed upload of `key` in parts of the sizes given, part n of seed n, each with a CRC32C checksum (not a
    * real one) of four bytes n; answers the object, the parts' infos and bytes
    */
  private def completedWithChecksums(f: Fixture, key: String, sizes: Int*)
      : Future[(ObjectInfo, Vector[PartInfo], Vector[Array[Byte]])] =
    val bytes = sizes.zipWithIndex.map((size, i) => bytesOf(size, i + 1)).toVector
    for
      info <- f.uploads.create(createRequest(key).copy(checksumAlgorithm = Some(ChecksumAlgorithm.CRC32C)))
      parts <- Future.sequence(bytes.zipWithIndex.map: (b, i) =>
        val crc = Array.fill[Byte](4)((i + 1).toByte)
        val digests = BodyDigests(b.length, md5(b), Some(ChecksumAlgorithm.CRC32C -> crc))
        f.uploads.uploadPart(partRequest(key, info.uploadId, i + 1, b).copy(digests = Future.successful(digests))))
      done <- f.uploads.complete(completeRequest(key, info.uploadId, parts*))
    yield
      (done, parts, bytes)

  // Unaligned parts: segments at 0, 1, ... 5 MiB of the first part (the last of 1000 bytes), then the second's from
  // 5 MiB + 1000, then the third's single segment
  private val Unaligned = Seq(MiB5 + 1000, MiB5 + 1000, 1000)

  atest("GET whole, ranges from a segment boundary, from a part boundary, across both, and the last byte"):
    audited: _ =>
      val second = MiB5 + 1000L
      val size = 2 * second + 1000
      val ranges = List(
        "from a segment boundary" -> ByteRange(Segment, Segment + 5000L),
        "the short segment ending the first part" -> ByteRange(MiB5.toLong, second - 1),
        "from a part boundary" -> ByteRange(second, second + Segment + 10L),
        "across a segment and a part boundary" -> ByteRange(MiB5 - 10L, second + 10L),
        "inside the short segment, to the next part's second segment" -> ByteRange(MiB5 + 10L, second + Segment + 1L),
        "into the last part" -> ByteRange(2 * second - 5, size - 2),
        "the first byte" -> ByteRange(0, 0),
        "the last byte" -> ByteRange(size - 1, size - 1))
      for
        f <- setup()
        (done, _, bytes) <- completedWithChecksums(f, "k", Unaligned*)
        whole <- get(f, "k")
        wholeBytes <- readAll(whole)
        results <- Future.sequence(ranges.map: (name, range) =>
          get(f, "k", Some(range)).flatMap(d => readAll(d).map(b => (name, range, d.range, b))))
      yield
        val all = bytes.flatten.toArray
        done.size shouldBe size
        whole.info shouldBe done
        whole.range shouldBe None
        whole.partChecksum shouldBe None
        wholeBytes.toSeq shouldBe all.toSeq
        results.foreach: (name, range, served, read) =>
          withClue(s"$name: "):
            served shouldBe Some(range)
            read.toSeq shouldBe all.slice(range.first.toInt, range.last.toInt + 1).toSeq
        succeed

  atest("every partNumber serves its part's bytes and checksum; partNumber past the count fails InvalidPart"):
    audited: _ =>
      for
        f <- setup()
        (done, parts, bytes) <- completedWithChecksums(f, "k", Unaligned*)
        served <- Future.sequence((1 to 3).map(n => get(f, "k", partNumber = Some(n)).flatMap(d =>
          readAll(d).map(d -> _))))
        past <- get(f, "k", partNumber = Some(4)).failed
      yield
        val offsets = bytes.scanLeft(0L)(_ + _.length)
        served.zipWithIndex.foreach:
          case ((data, read), i) =>
            withClue(s"part ${i + 1}: "):
              data.info shouldBe done
              data.range shouldBe Some(ByteRange(offsets(i), offsets(i + 1) - 1))
              data.partChecksum shouldBe parts(i).checksum
              data.partChecksum should not be empty
              read.toSeq shouldBe bytes(i).toSeq
        past shouldBe a [S3Error.InvalidPart]

  atest("HEAD and a listing report the -N etag and partsCount"):
    audited: _ =>
      for
        f <- setup()
        (done, _, bytes) <- completedWithChecksums(f, "k", Unaligned*)
        head <- f.objects.head(HeadObjectRequest(Bucket, "k"))
        listed <- f.objects.list(ListObjectsRequest(Bucket))
      yield
        done.etag shouldBe multipartEtag(bytes*)
        done.partsCount shouldBe Some(3)
        head shouldBe done
        listed.objects shouldBe Vector(done)

  atest("partNumber serves its part"):
    audited: _ =>
      for
        f <- setup()
        (id, parts, bytes, _) <- uploaded(f, "k", MiB5, MiB5, 1000)
        done <- f.uploads.complete(completeRequest("k", id, parts*))
        stored <- f.entry("k")
        served <- Future.sequence((1 to 3).map(n => get(f, "k", partNumber = Some(n)).flatMap(d =>
          readAll(d).map(d -> _))))
        past <- get(f, "k", partNumber = Some(4)).failed
      yield
        stored.flatMap(_.value.entry).flatMap(IndexEntries.tree).map(_.uniform) shouldBe Some(true)
        val offsets = bytes.scanLeft(0L)(_ + _.length)
        served.zipWithIndex.foreach:
          case ((data, read), i) =>
            withClue(s"part ${i + 1}: "):
              data.info shouldBe done
              data.range shouldBe Some(ByteRange(offsets(i), offsets(i + 1) - 1))
              data.partChecksum shouldBe None
              read.toSeq shouldBe bytes(i).toSeq
        past shouldBe a [S3Error.InvalidPart]

  atest("a cancelled GET of a non-uniform object reads no further segments"):
    audited: _ =>
      for
        f <- setup()
        _ <- completedWithChecksums(f, "k", Unaligned*)
        _ = f.segmentReads.set(0)
        data <- get(f, "k")
        first <- data.body.read()
        _ = data.body.cancel()
        readsAtCancel = f.segmentReads.get
        _ <- pause(300)
        err <- data.body.read().failed
      yield
        first.map(_.remaining()) shouldBe Some(Segment)
        readsAtCancel should be <= 2
        f.segmentReads.get shouldBe readsAtCancel
        err shouldBe a [StreamAborted]
