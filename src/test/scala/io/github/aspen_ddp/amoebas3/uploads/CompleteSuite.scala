package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.{AmoebaS3Suite, S3Errors}
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.cleanup.CleanupFixtures
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketDeletionTask, BucketObjectLock, BucketRegistry,
  BucketSettings, Buckets, BucketVersioning as Versioning}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, InFlightEntry, IndexValue, PartRecord,
  UploadRecord}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, InFlightEntries}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, ObjectStore, PartTables, RootInfo, RootObjects, TreeSlot}
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.{LogCapture, TestNetwork}
import io.github.aspen_ddp.aspen.client.{ObjectAllocator, ReadTimeout, Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Delete, Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, KeyValueUpdate, TransactionDescription,
  TransactionId}
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import org.scalatest.Assertion
import org.scalatest.Inspectors.forAll
import scalapb.UnknownFieldSet

import java.nio.ByteBuffer
import java.security.MessageDigest
import java.time.Instant
import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}
import scala.concurrent.{Future, Promise}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Random, Success, Try}

class CompleteSuite extends AmoebaS3Suite:

  private val Bucket = "bucket-a"
  // Segments of 1 MiB: a part of Multipart.MinPartSize (5 MiB) is staged in five
  private val Segment = 1 << 20
  private val MiB5 = (5 << 20)

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  /** An ObjectStore of segments of `Segment` bytes */
  private class Segments(gateway: Gateway, buckets: BucketRegistry) extends ObjectStore(gateway, buckets):
    override def segmentSize(record: BucketRecord): Future[Int] = Future.successful(Segment)

    // Runs inside the prepare of each transaction that writes the index, before that write is staged (for a Complete,
    // after its uploads write): a test writes there
    @volatile var inIndexWrite: () => Future[Unit] = () => Future.unit
    override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                              (using Transaction): Future[Option[ValueState]] =
      inIndexWrite().flatMap(_ => super.indexWrite(name, record, insert))

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry, objects: Segments, uploads: Uploads,
                             dataAllocations: AtomicInteger, segmentReads: AtomicInteger):
    def record: Future[BucketRecord] = buckets.getUnchecked(Bucket).map(_.get)

    /** Uploads over the same buckets that no seam of this fixture's reaches: what another request runs through */
    val others: Uploads = new Uploads(gateway, buckets, new Segments(gateway, buckets))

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
      CleanupFixtures.queued(gateway)

  /** Segments of `Segment` bytes, counting the uses of the data allocator and the segment reads; an assembly of
    * `batch` pointers a step
    */
  private def setup(beforeCommit: () => Future[Unit] = () => Future.unit, batch: Int = 100): Future[Fixture] =
    val dataAllocations = new AtomicInteger(0)
    val segmentReads = new AtomicInteger(0)
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID(), repackMinSavings = 100))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      val objects = new Segments(started, buckets):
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

  private def createRequest(key: String): CreateUploadRequest =
    CreateUploadRequest(Authorize.Always, Bucket, key, Owner)

  private def partRequest(key: String, id: String, number: Int, bytes: Array[Byte],
                          body: Option[ByteStream] = None): UploadPartRequest =
    UploadPartRequest(Authorize.Always, Bucket, key, id, number, bytes.length, body.getOrElse(ByteStream(bytes)),
      Future.successful(BodyDigests(bytes.length, md5(bytes), None)))

  private def putRequest(key: String, bytes: Array[Byte]): PutObjectRequest =
    PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
      Future.successful(BodyDigests(bytes.length, md5(bytes), None)), Owner)

  private def completeRequest(key: String, id: String, parts: PartInfo*): CompleteUploadRequest =
    CompleteUploadRequest(Authorize.Always, Bucket, key, id,
      parts.map(p => CompletedPart(p.partNumber, p.etag)).toVector)

  /** Where an upload's record can have fields that are not known, with a change that puts them there */
  private val unknownUploads: List[(String, UploadRecord => UploadRecord)] =
    val unknown = UnknownFieldSet(Map(100 -> UnknownFieldSet.Field(varint = Seq(1L))))
    def inLive(change: UploadRecord.Live => UploadRecord.Live)(record: UploadRecord) =
      record.withLive(change(record.getLive))
    List(
      "the record" -> (_.copy(unknownFields = unknown)),
      "the upload" -> inLive(_.copy(unknownFields = unknown)),
      "the metadata" -> inLive(live => live.withMetadata(live.getMetadata.copy(unknownFields = unknown))),
      "a tag" -> inLive(live => live.withTags(live.tags.map(_.copy(unknownFields = unknown)))))

  /** Makes `change` of the record of the upload `id` of `key` */
  private def changeUpload(f: Fixture, key: String, id: String)(change: UploadRecord => UploadRecord): Future[Unit] =
    val treeKey = UploadKeys.uploadKey(key, UploadKeys.parseId(id).get)
    for
      record <- f.record
      held <- f.buckets.uploadsTree(Bucket, record).get(treeKey).map(_.get)
      changed = change(UploadRecords.parse(held.value.bytes))
      _ <- client.transact: tx =>
        given Transaction = tx
        f.buckets.uploadsTree(Bucket, record, settled = false).prepareUpdates(
          List(TKVLInsert(treeKey, Value(changed.toByteArray), requiredRevision = Some(held.revision))), Nil)
    yield ()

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

  /** Whether a transaction is the commit of a Complete of the upload `id` of `key`: it requires the upload's record */
  private def isCommitOf(key: String, id: String)(txd: TransactionDescription): Boolean =
    val uploadKey = UploadKeys.uploadKey(key, UploadKeys.parseId(id).get)
    keyRequirements(txd).exists:
      case KeyValueUpdate.KeyRevision(k, _) => k == uploadKey
      case _ => false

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

  /** An Unknown outcome for a transaction never sent */
  private def unknown(): TransactionOutcomeUnknown =
    TransactionOutcomeUnknown(TransactionDescription(TransactionId(UUID.randomUUID()), HLCTimestamp.now, radicle, 0,
      Nil, Nil, primaryObjectIDA = Replication(3, 2), poolIDAMap = Map.empty))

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

  /** The root object `stored` names, which must be the entry of a segmented object */
  private def rootObjectOf(stored: Option[IndexValue]): KeyValueObjectPointer =
    stored.flatMap(_.value.entry).flatMap(IndexEntries.rootObject).getOrElse(fail(s"not a tree: $stored"))

  private def rootInfoOf(rootObject: KeyValueObjectPointer): Future[RootInfo] =
    RootObjects.read(client, rootObject, client.settledReader)

  private def partTableOf(root: RootInfo): Future[Vector[(Long, Option[Checksum])]] =
    client.read(root.partTable.getOrElse(fail("no part table"))).map(s => PartTables.decode(s.data.getByteArray))

  atest("an upload of one empty part completes to an empty object with etag -1"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, Array.emptyByteArray))
        done <- f.uploads.complete(completeRequest("k", info.uploadId, part))
        stored <- f.entry("k")
        entry = stored.flatMap(_.value.entry).getOrElse(fail(s"no entry: $stored"))
        got <- f.objects.get(GetObjectRequest(Authorize.Always, Bucket, "k"))
        body <- ByteStream.readAll(got.body, 1)
      yield
        done.size shouldBe 0
        done.etag shouldBe multipartEtag(Array.emptyByteArray)
        done.etag should endWith ("-1")
        done.partsCount shouldBe Some(1)
        entry.data.inline.map(_.size) shouldBe Some(0)
        got.info shouldBe done
        body shouldBe empty

  atest("an upload of one single-segment part completes to an entry naming that part's segment, partsCount 1, " +
    "and a remainder taking part 1"):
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
        upload <- f.uploadRecord("k", info.uploadId)
        queue <- f.queued
        got <- f.objects.get(GetObjectRequest(Authorize.Always, Bucket, "k"))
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
        IndexEntries.partChecksum(entry) shouldBe part.checksum
        val ended = upload.flatMap(_.value.ended).getOrElse(fail(s"not ended: $upload"))
        ended.completed shouldBe true
        byte2uuid(ended.endId.toByteArray) shouldBe endId
        UploadRecords.takenParts(ended.taken) shouldBe Set(1)
        // The purge of the upload's tombstone is queued by the remainder's last transaction
        queue.size shouldBe 1
        val (remainderDue, remainder) = remainders(queue).head
        remainderDue should (be >= before and be <= after)
        remainder.bucket shouldBe Bucket
        remainder.creationId shouldBe record.creationId
        byte2uuid(remainder.uploadId.toByteArray) shouldBe UploadKeys.parseId(info.uploadId).get
        UploadRecords.takenParts(remainder.taken) shouldBe Set(1)
        Key(remainder.uploadKey.toByteArray) shouldBe UploadKeys.uploadKey("k",
          UploadKeys.parseId(info.uploadId).get)
        byte2uuid(remainder.endId.toByteArray) shouldBe endId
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
        _ <- f.objects.put(PutObjectRequest(Authorize.Always, Bucket, "k", old.length, ByteStream(old),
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
        queue.size shouldBe 2

  atest("a part table larger than the index allocator's maxObjectSize comes from the data allocator, one of exactly " +
    "that size from the index allocator; either serves partNumber"):
    audited: _ =>
      // Completes an upload of `key` with the index allocator capped at the table's size less `under`; answers the
      // uses of the data allocator by the completion, the stored table and part 2 as GET serves it
      def completed(f: Fixture, key: String, under: Int): Future[(Int, Vector[(Long, Option[Checksum])], Array[Byte])] =
        for
          (id, parts, _, _) <- uploaded(f, key, MiB5, 100)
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
          table <- rootInfoOf(rootObjectOf(stored)).flatMap(partTableOf)
          part <- get(f, key, partNumber = Some(2)).flatMap(readAll)
        yield
          (uses, table, part)
      for
        f <- setup()
        (overUses, overTable, overPart) <- completed(f, "over", under = 1)
        (atUses, atTable, atPart) <- completed(f, "at", under = 0)
      yield
        overUses shouldBe 1
        atUses shouldBe 0
        all(List(overTable, atTable)) shouldBe Vector(MiB5.toLong -> None, 100L -> None)
        overPart.toSeq shouldBe bytesOf(100, 2).toSeq
        atPart.toSeq shouldBe bytesOf(100, 2).toSeq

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
        reported <- nextReportedUnknown(isCommitOf("k", info.uploadId))
        done <- f.uploads.complete(completeRequest("k", info.uploadId, part), endId, UUID.randomUUID())
        stored <- f.entry("k")
        upload <- f.uploadRecord("k", info.uploadId)
        queue <- f.queued
      yield
        reported() shouldBe true
        net.pendingUnknownCommits shouldBe 0
        stored.flatMap(_.value.entry).map(IndexEntries.info("k", _)) shouldBe Some(done)
        upload.flatMap(_.value.ended).map(e => byte2uuid(e.endId.toByteArray)) shouldBe Some(endId)
        queue.size shouldBe 1

  for (what, sizes) <- Seq("one segment" -> Seq(100), "an assembly" -> Seq(MiB5, 100)) do
    atest(s"an object of $what completed, its outcome unknown, and completed again, has its upload's tags"):
      audited: _ =>
        val tags = ObjectTags.of(Seq("a" -> "1", "b" -> "")).toOption.get
        for
          f <- setup()
          // Replaced, whose tags it does not take over
          _ <- f.objects.put(putRequest("k", bytesOf(10)).copy(tags = ObjectTags.stored(Seq("old" -> "1"))))
          info <- f.uploads.create(createRequest("k").copy(tags = tags))
          parts <- Future.sequence(sizes.zipWithIndex.map((size, i) =>
            f.uploads.uploadPart(partRequest("k", info.uploadId, i + 1, bytesOf(size)))))
          reported <- nextReportedUnknown(isCommitOf("k", info.uploadId))
          done <- f.uploads.complete(completeRequest("k", info.uploadId, parts*))
          again <- f.uploads.complete(completeRequest("k", info.uploadId, parts*))
          head <- f.objects.head(HeadObjectRequest(Authorize.Always, Bucket, "k"))
        yield
          reported() shouldBe true
          List(info.tags, done.tags) shouldBe List(tags, tags)
          List(again, head) shouldBe List(done, done)

    atest(s"an object of $what completed, its outcome unknown, and completed again, has the lock its upload asked for"):
      audited: _ =>
        // Its date has passed
        val lock = ObjectLock(Some(ObjectRetention(RetentionMode.Compliance, Instant.parse("2020-01-01T00:00:00Z"))),
          Some(LegalHold.On))
        for
          f <- setup()
          info <- f.uploads.create(createRequest("k").copy(lock = lock))
          parts <- Future.sequence(sizes.zipWithIndex.map((size, i) =>
            f.uploads.uploadPart(partRequest("k", info.uploadId, i + 1, bytesOf(size)))))
          reported <- nextReportedUnknown(isCommitOf("k", info.uploadId))
          done <- f.uploads.complete(completeRequest("k", info.uploadId, parts*))
          again <- f.uploads.complete(completeRequest("k", info.uploadId, parts*))
          head <- f.objects.head(HeadObjectRequest(Authorize.Always, Bucket, "k"))
        yield
          reported() shouldBe true
          List(info.lock, done.lock) shouldBe List(lock, lock)
          List(again, head) shouldBe List(done, done)

    atest(s"an upload whose record has unknown fields makes no object of $what under Object Lock, but can be aborted"):
      audited: _ =>
        val lock = ObjectLock(Some(ObjectRetention(RetentionMode.Compliance, Instant.parse("2100-01-01T00:00:00Z"))),
          Some(LegalHold.On))
        val racing = new AtomicReference[() => Future[Unit]](() => Future.unit)

        /** The Complete of an upload whose record `change` damages, with the lines that it logs */
        def completed(f: Fixture, key: String)(change: UploadRecord => UploadRecord)
            : Future[(CompleteUploadRequest, Try[ObjectInfo], List[String])] =
          val lines = new ConcurrentLinkedQueue[String]
          val handler = scribe.handler.LogHandler(scribe.Level.Error)(r => lines.add(r.logOutput.plainText))
          for
            info <- f.uploads.create(createRequest(key).copy(lock = lock, tags = ObjectTags.stored(Seq("a" -> "b"))))
            parts <- Future.sequence(sizes.zipWithIndex.map((size, i) =>
              f.uploads.uploadPart(partRequest(key, info.uploadId, i + 1, bytesOf(size)))))
            _ <- changeUpload(f, key, info.uploadId)(change)
            request = completeRequest(key, info.uploadId, parts*)
            outcome <- LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.uploads", handler):
              f.uploads.complete(request).transform(Success(_))
          yield
            (request, outcome, lines.asScala.toList.filter(_.contains(info.uploadId)))

        def refused(f: Fixture, key: String)(change: UploadRecord => UploadRecord): Future[Unit] =
          for
            allocated <- Future.successful(f.dataAllocations.get)
            (request, outcome, lines) <- completed(f, key)(change)
            left <- f.uploadRecord(key, request.uploadId)
            entry <- f.entry(key)
            _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, key, request.uploadId))
          yield
            outcome.failed.get shouldBe an[IllegalStateException]
            lines should have size 1
            lines.head should (include(Bucket) and include(key))
            left.exists(_.value.isLive) shouldBe true
            entry shouldBe None

        for
          f <- setup(() => racing.get()())
          (_, without, silent) <- completed(f, "without")(unknownUploads.head._2)
          settings = new BucketSettings(f.gateway.service, f.buckets)
          _ <- new Versioning(f.gateway.service, f.buckets, settings)
            .set(Bucket, new AccessCheck(Authorize.Always), BucketVersioning.Enabled)
          turnOn = () => new BucketObjectLock(f.gateway.service, f.buckets, settings)
            .set(Bucket, new AccessCheck(Authorize.Always), ObjectLockConfiguration())
          // Object Lock turned on between the Complete's read and its commit
          _ = racing.set(turnOn)
          _ <- refused(f, "raced")(unknownUploads.head._2)
          _ = racing.set(() => Future.failed(new AssertionError("The Complete went on")))
          _ <- unknownUploads.foldLeft(Future.unit): (done, unknown) =>
            done.flatMap(_ => refused(f, s"in ${unknown._1}")(unknown._2))
        yield
          without.isSuccess shouldBe true
          silent shouldBe empty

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
        reported <- nextReportedUnknown(isCommitOf("k", info.uploadId))
        _ = tclient.beforeRetry =
          case _: TransactionOutcomeUnknown if overwritten.compareAndSet(false, true) =>
            f.objects.put(PutObjectRequest(Authorize.Always, Bucket, "k", other.length, ByteStream(other),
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
              Future.failed(unknown())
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
        queue.size shouldBe 1

  atest("complete after abort fails NoSuchUpload"):
    audited: _ =>
      for
        f <- setup()
        info <- f.uploads.create(createRequest("k"))
        part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100)))
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", info.uploadId))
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

  // Conditional Completes

  // The parts' sizes of an upload committed in one transaction, and of one that needs an assembly
  private val Shapes = List("one segment" -> Seq(100), "assembled" -> Seq(MiB5, 1000))

  /** `run` on each of `cases`, one after the other, named by `clue` */
  private def inTurn[A](cases: Seq[A])(clue: A => String)(run: A => Future[Assertion]): Future[Assertion] =
    cases.foldLeft(Future.successful(succeed)): (prev, c) =>
      prev.flatMap(_ => run(c)).transform:
        case Failure(err) => Failure(new RuntimeException(s"${clue(c)}: $err", err))
        case done => done

  /** A seam's hook that runs `action` the first time it is called */
  private def once(action: () => Future[Unit]): () => Future[Unit] =
    val called = new AtomicBoolean(false)
    () => if called.compareAndSet(false, true) then action() else Future.unit

  private def partRecords(f: Fixture, id: String, count: Int): Future[Seq[Option[PartRecord]]] =
    Future.sequence((1 to count).map(f.partRecord(id, _)))

  atest("a Complete whose condition is false fails, its upload left usable"):
    audited: _ =>
      val conditions = List(
        ("If-None-Match over an object", true, WritePrecondition.IfNoneMatch),
        ("If-Match of another ETag", true, WritePrecondition.IfMatch("0" * 32)),
        ("If-Match over no object", false, WritePrecondition.IfMatch("*")))
      val cases = for shape <- Shapes; condition <- conditions yield (shape, condition)
      setup().flatMap: f =>
        inTurn(cases)((shape, condition) => s"${shape._1}, ${condition._1}"):
          case ((shape, sizes), (_, over, precondition)) =>
            val key = s"$shape-$over-$precondition"
            for
              _ <- if over then f.objects.put(putRequest(key, bytesOf(50, 9))) else Future.unit
              (id, parts, bytes, records) <- uploaded(f, key, sizes*)
              request = completeRequest(key, id, parts*)
              indexBefore <- f.index
              queueBefore <- f.queued
              inFlightBefore <- inFlightEntries(f)
              err <- f.uploads.complete(request.copy(precondition = Some(precondition))).failed
              index <- f.index
              queue <- f.queued
              inFlight <- inFlightEntries(f)
              upload <- f.uploadRecord(key, id)
              recordsAfter <- partRecords(f, id, parts.size)
              done <- f.uploads.complete(request)
              body <- get(f, key).flatMap(readAll)
            yield
              if over then
                err shouldBe a [S3Error.PreconditionFailed]
              else
                err shouldBe a [S3Error.NoSuchKey]
              index shouldBe indexBefore
              queue shouldBe queueBefore
              // No assembly started: it would have left an entry or a tombstone
              inFlight shouldBe inFlightBefore
              upload.flatMap(_.value.live) should not be empty
              recordsAfter.flatten shouldBe records
              done.etag shouldBe multipartEtag(bytes*)
              body.toSeq shouldBe bytes.flatten

  atest("a condition that turns false during the assembly fails 412, frees the tree and leaves the upload usable"):
    audited: _ =>
      val other = bytesOf(50, 9)
      for
        f <- setup()
        (id, parts, bytes, records) <- uploaded(f, "k", MiB5, 1000)
        request = completeRequest("k", id, parts*)
        queueBefore <- f.queued
        _ = f.objects.inIndexWrite = once(() => f.others.objects.put(putRequest("k", other)).map(_ => ()))
        err <- f.uploads.complete(request.copy(precondition = Some(WritePrecondition.IfNoneMatch))).failed
        kept <- get(f, "k").flatMap(readAll)
        queue <- f.queued.map(_.filterNot(queueBefore.contains))
        inFlight <- inFlightEntries(f)
        upload <- f.uploadRecord("k", id)
        recordsAfter <- partRecords(f, id, parts.size)
        done <- f.uploads.complete(request.copy(precondition = Some(WritePrecondition.IfMatch(hex(md5(other))))))
        body <- get(f, "k").flatMap(readAll)
      yield
        err shouldBe a [S3Error.PreconditionFailed]
        kept.toSeq shouldBe other.toSeq
        frees(queue).size shouldBe 1
        queue.collect { case (_, CleanupEntry(e, _)) if e.isFreeData || e.isFreeObject => e } shouldBe empty
        remainders(queue) shouldBe empty
        inFlight.count(_.value.tombstone.exists(!_.committed)) shouldBe 1
        inFlight.forall(_.value.isTombstone) shouldBe true
        upload.flatMap(_.value.live) should not be empty
        recordsAfter.flatten shouldBe records
        done.etag shouldBe multipartEtag(bytes*)
        body.toSeq shouldBe bytes.flatten

  atest("a condition that turns false between the early check and the commit of one segment fails 412"):
    audited: _ =>
      val other = bytesOf(50, 9)
      for
        f <- setup()
        (id, parts, _, records) <- uploaded(f, "k", 100)
        _ = f.objects.inIndexWrite = once(() => f.others.objects.put(putRequest("k", other)).map(_ => ()))
        err <- f.uploads.complete(completeRequest("k", id, parts*)
          .copy(precondition = Some(WritePrecondition.IfNoneMatch))).failed
        kept <- get(f, "k").flatMap(readAll)
        queue <- f.queued
        upload <- f.uploadRecord("k", id)
        recordsAfter <- partRecords(f, id, parts.size)
      yield
        err shouldBe a [S3Error.PreconditionFailed]
        kept.toSeq shouldBe other.toSeq
        queue shouldBe empty
        upload.flatMap(_.value.live) should not be empty
        recordsAfter.flatten shouldBe records

  /** For each shape, a Complete under `If-None-Match: *` of a new key and one under `If-Match` of the ETag of an object
    * put before. `overtake` is given the fixture, and the same request to run through `Fixture.others` once, where it
    * arranges. Both must answer the one object; an assembled Complete frees `trees` trees
    */
  private def overtaken(f: Fixture, trees: Int)(overtake: (() => Future[Unit]) => Unit): Future[Assertion] =
    val cases = for shape <- Shapes; over <- List(false, true) yield (shape, over)
    inTurn(cases)((shape, over) => s"${shape._1}, ${if over then "If-Match" else "If-None-Match"}"):
      case ((shape, sizes), over) =>
        val key = s"$shape-$over"
        val repeat = Promise[ObjectInfo]()
        for
          precondition <-
            if over then
              f.others.objects.put(putRequest(key, bytesOf(50, 9))).map(old => WritePrecondition.IfMatch(old.etag))
            else
              Future.successful(WritePrecondition.IfNoneMatch)
          (id, parts, bytes, _) <- uploaded(f, key, sizes*)
          request = completeRequest(key, id, parts*).copy(precondition = Some(precondition))
          queueBefore <- f.queued
          _ = overtake(once(() => repeat.completeWith(f.others.complete(request)).future.map(_ => ())))
          done <- f.uploads.complete(request)
          stored <- f.entry(key)
          queue <- f.queued.map(_.filterNot(queueBefore.contains))
        yield
          repeat.future.value shouldBe Some(Success(done))
          done.etag shouldBe multipartEtag(bytes*)
          stored.flatMap(_.value.entry).map(IndexEntries.info(key, _)) shouldBe Some(done)
          remainders(queue).size shouldBe 1
          frees(queue).size shouldBe (if sizes.size > 1 then trees else 0)

  atest("a Complete overtaken at its read by its own repeat answers the object"):
    audited: _ =>
      @volatile var atRead: () => Future[Unit] = () => Future.unit
      // The early check stops it before an assembly is built
      setup(() => atRead()).flatMap(f => overtaken(f, trees = 0)(repeat => atRead = repeat))

  atest("a Complete overtaken between its uploads write and its index write answers the object"):
    audited: _ =>
      setup().flatMap(f => overtaken(f, trees = 1)(repeat => f.objects.inIndexWrite = repeat))

  atest("a Complete whose upload is aborted while its condition turns false fails NoSuchUpload"):
    audited: _ =>
      @volatile var atRead: () => Future[Unit] = () => Future.unit
      for
        f <- setup(() => atRead())
        (id, parts, _, _) <- uploaded(f, "k", 100)
        _ = atRead = once: () =>
          for
            _ <- f.others.objects.put(putRequest("k", bytesOf(50, 9)))
            _ <- f.others.abort(AbortUploadRequest(Authorize.Always, Bucket, "k", id))
          yield ()
        err <- f.uploads.complete(completeRequest("k", id, parts*)
          .copy(precondition = Some(WritePrecondition.IfNoneMatch))).failed
      yield
        err shouldBe a [S3Error.NoSuchUpload]

  atest("a Complete under If-Match whose bucket is deleted before its early check fails NoSuchBucket and writes " +
    "nothing"):
    audited: _ =>
      @volatile var atRead: () => Future[Unit] = () => Future.unit
      setup(() => atRead()).flatMap: f =>
        inTurn(Shapes)(_._1): (key, sizes) =>
          val queuedByDelete = new AtomicReference(List.empty[(Long, CleanupEntry)])
          val reads = new AtomicInteger(0)
          for
            (id, parts, _, _) <- uploaded(f, key, sizes*)
            inFlightBefore <- inFlightEntries(f)
            _ = atRead = () =>
              reads.incrementAndGet()
              for
                _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
                queue <- f.queued
              yield
                queuedByDelete.set(queue)
            err <- f.uploads.complete(completeRequest(key, id, parts*)
              .copy(precondition = Some(WritePrecondition.IfMatch("*")))).failed
            queue <- f.queued
            // An assembly started would have left an entry or a tombstone
            inFlight <- inFlightEntries(f)
            _ <- f.buckets.create(Bucket, Owner)
          yield
            err shouldBe S3Error.NoSuchBucket(Bucket)
            reads.get shouldBe 1
            queue shouldBe queuedByDelete.get
            inFlight shouldBe inFlightBefore

  atest("a conditional Complete reported Unknown though it committed answers the object"):
    audited: _ =>
      setup().flatMap: f =>
        inTurn(Shapes)(_._1): (key, sizes) =>
          for
            (id, parts, bytes, _) <- uploaded(f, key, sizes*)
            queueBefore <- f.queued
            reported <- nextReportedUnknown(isCommitOf(key, id))
            done <- f.uploads.complete(completeRequest(key, id, parts*)
              .copy(precondition = Some(WritePrecondition.IfNoneMatch)))
            stored <- f.entry(key)
            queue <- f.queued.map(_.filterNot(queueBefore.contains))
          yield
            reported() shouldBe true
            net.pendingUnknownCommits shouldBe 0
            done.etag shouldBe multipartEtag(bytes*)
            stored.flatMap(_.value.entry).map(IndexEntries.info(key, _)) shouldBe Some(done)
            remainders(queue).size shouldBe 1
            frees(queue) shouldBe empty

  atest("a conditional Complete that fails Unknown without committing is judged again"):
    audited: _ =>
      val other = bytesOf(50, 9)

      /** A Complete of the upload `id` under `If-None-Match: *` whose first attempt fails Unknown, never sent, after
        * `beforeFailure`: its outcome and how many attempts were staged
        */
      def complete(f: Fixture, key: String, id: String, parts: Vector[PartInfo])
                  (beforeFailure: => Future[Any]): Future[(Try[ObjectInfo], Int)] =
        val prepared = new AtomicInteger(0)
        val failingFirst = new Uploads(f.gateway, f.buckets, f.objects):
          override private[uploads] def completePrepared(): Future[Unit] =
            if prepared.incrementAndGet() == 1 then
              beforeFailure.flatMap(_ => Future.failed(unknown()))
            else
              Future.unit
        failingFirst.complete(completeRequest(key, id, parts*)
          .copy(precondition = Some(WritePrecondition.IfNoneMatch)))
          .transform(outcome => Success((outcome, prepared.get)))

      for
        f <- setup()
        (aloneId, aloneParts, aloneBytes, _) <- uploaded(f, "alone", 100)
        (alone, aloneAttempts) <- complete(f, "alone", aloneId, aloneParts)(Future.unit)
        aloneBody <- get(f, "alone").flatMap(readAll)
        (lostId, lostParts, _, lostRecords) <- uploaded(f, "lost", 100)
        // Another request's PUT takes the key before the retry
        (lost, lostAttempts) <- complete(f, "lost", lostId, lostParts)(f.others.objects.put(putRequest("lost", other)))
        lostBody <- get(f, "lost").flatMap(readAll)
        upload <- f.uploadRecord("lost", lostId)
        recordsAfter <- partRecords(f, lostId, lostParts.size)
      yield
        aloneAttempts shouldBe 2
        alone.get.etag shouldBe multipartEtag(aloneBytes*)
        aloneBody.toSeq shouldBe aloneBytes.flatten
        // The early check of the second attempt refused it
        lostAttempts shouldBe 1
        lost.failed.get shouldBe a [S3Error.PreconditionFailed]
        lostBody.toSeq shouldBe other.toSeq
        upload.flatMap(_.value.live) should not be empty
        recordsAfter.flatten shouldBe lostRecords

  atest("a false condition is not answered when the re-read of the upload record fails"):
    audited: _ =>
      val conditions = List(true -> WritePrecondition.IfNoneMatch, false -> WritePrecondition.IfMatch("*"))
      setup().flatMap: f =>
        inTurn(conditions)((_, condition) => condition.toString): (over, condition) =>
          val key = condition.toString
          // Set between the reads of the upload and the condition's check, so the next read of it is the re-read
          val failing = new AtomicBoolean(false)
          val refused = new AtomicInteger(0)
          val buckets = new BucketRegistry(f.gateway.service):
            override def uploadsTree(name: String, record: BucketRecord, settled: Boolean, deadlinePerRead: Boolean) =
              if failing.get then
                refused.incrementAndGet()
                throw new ReadTimeout(radicle)
              super.uploadsTree(name, record, settled, deadlinePerRead)
          val uploads = new Uploads(f.gateway, buckets, f.objects):
            override private[uploads] def completeRead(): Future[Unit] =
              failing.set(true)
              Future.unit
          for
            _ <- if over then f.objects.put(putRequest(key, bytesOf(50, 9))) else Future.unit
            (id, parts, _, _) <- uploaded(f, key, 100)
            err <- uploads.complete(completeRequest(key, id, parts*).copy(precondition = Some(condition))).failed
          yield
            refused.get shouldBe 1
            S3Errors.toS3Error(err) shouldBe a [S3Error.ServiceUnavailable]

  /** 4 Completes of different uploads of "k", of distinct contents, under `precondition`, each past its early check
    * before any commits: one succeeds and is what the key holds; the others fail PreconditionFailed, their uploads live
    */
  private def raceCompletes(f: Fixture, precondition: WritePrecondition): Future[Assertion] =
    val arrived = new AtomicInteger(0)
    val all = Promise[Unit]()
    for
      uploads <- Future.sequence((1 to 4).map: n =>
        for
          info <- f.uploads.create(createRequest("k"))
          part <- f.uploads.uploadPart(partRequest("k", info.uploadId, 1, bytesOf(100, n)))
        yield
          info.uploadId -> part)
      _ = f.objects.inIndexWrite = () =>
        if arrived.incrementAndGet() >= 4 then
          all.trySuccess(())
        all.future
      outcomes <- Future.sequence(uploads.map: (id, part) =>
        f.uploads.complete(completeRequest("k", id, part).copy(precondition = Some(precondition)))
          .transform(Success(_)))
      records <- Future.sequence(uploads.map((id, _) => f.uploadRecord("k", id)))
      stored <- f.entry("k")
    yield
      val winners = outcomes.collect { case Success(info) => info }
      winners.size shouldBe 1
      stored.flatMap(_.value.entry).map(IndexEntries.info("k", _)) shouldBe winners.headOption
      forAll(outcomes.collect { case Failure(err) => err })(_ shouldBe a [S3Error.PreconditionFailed])
      records.map(_.exists(_.value.isLive)) shouldBe outcomes.map(_.isFailure)

  atest("4 conditional Completes of different uploads of one key: one succeeds, 3 fail PreconditionFailed"):
    audited: _ =>
      setup().flatMap(raceCompletes(_, WritePrecondition.IfNoneMatch))

  atest("4 Completes of different uploads with If-Match on one ETag: one succeeds, 3 fail PreconditionFailed"):
    audited: _ =>
      for
        f <- setup()
        old <- f.objects.put(putRequest("k", bytesOf(50, 9)))
        raced <- raceCompletes(f, WritePrecondition.IfMatch(old.etag))
      yield
        raced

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
        rootObject = rootObjectOf(stored)
        entries <- treeEntries(rootObject)
        expected <- assembledFrom(records)
        rootContents <- client.settledReader.read(rootObject).map(_.contents)
        root <- rootInfoOf(rootObject)
        table <- partTableOf(root)
        queue <- f.queued
        inFlight <- inFlightEntries(f)
        got <- f.objects.get(GetObjectRequest(Authorize.Always, Bucket, "k"))
        body <- ByteStream.readAll(got.body, 11 << 20)
      yield
        root shouldBe RootInfo(1, root.countRevision, Segment, true, root.partTable, root.layoutRevision,
          TreeSlot.First, false, None)
        entries.map(_._1) shouldBe ((0 until 10).map(_.toLong * Segment) :+ 10L * Segment)
        entries shouldBe expected
        allocations shouldBe 0
        rootContents.keySet shouldBe
          Set(RootObjects.TreeKey, RootObjects.CountKey, RootObjects.LayoutKey, RootObjects.PartTableKey)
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
        rootObject = rootObjectOf(stored)
        root <- rootInfoOf(rootObject)
        entries <- treeEntries(rootObject)
        expected <- assembledFrom(records)
      yield
        root.uniform shouldBe false
        root.segmentSize shouldBe Segment
        root.partTable should not be empty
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
        _ <- f.objects.put(PutObjectRequest(Authorize.Always, Bucket, "k", old.length, ByteStream(old),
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
      def completed(f: Fixture, key: String, matching: String => TransactionDescription => Boolean)
          : Future[(Boolean, ObjectInfo, Option[IndexValue], Vector[(Long, Seq[Byte])], Vector[(Long, Seq[Byte])])] =
        for
          (id, parts, _, records) <- uploaded(f, key, MiB5, 1000)
          reported <- nextReportedUnknown(matching(id))
          done <- f.uploads.complete(completeRequest(key, id, parts*))
          stored <- f.entry(key)
          entries <- treeEntries(rootObjectOf(stored))
          expected <- assembledFrom(records)
        yield
          (reported(), done, stored, entries, expected)
      for
        f <- setup(batch = 3)
        a <- completed(f, "a", _ => start)
        b <- completed(f, "b", _ => step)
        c <- completed(f, "c", id => isCommitOf("c", id))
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
        entries <- treeEntries(rootObjectOf(stored))
        expected <- assembledFrom(records)
        got <- f.objects.get(GetObjectRequest(Authorize.Always, Bucket, "k"))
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
    f.objects.get(GetObjectRequest(Authorize.Always, Bucket, key, _ => Right(range), partNumber = partNumber))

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

  atest("a multipart object of one segment allocates no part table; its entry serves partNumber 1 and its checksum"):
    audited: audit =>
      for
        f <- setup()
        // Creates the first nodes of the trees the next completion writes, of whichever cleanup queue it takes too
        _ <- completedWithChecksums(f, "first", 10000)
        _ <- CleanupFixtures.createQueueNodes(f.gateway)
        before = audit.built.size
        (done, parts, bytes) <- completedWithChecksums(f, "k", 10000)
        commits = audit.built.drop(before).map(_.description).filter: txd =>
          keyRequirements(txd).exists:
            case KeyValueUpdate.DoesNotExist(k) => k == IndexEntries.indexKey("k")
            case _ => false
        data <- get(f, "k", partNumber = Some(1))
        read <- readAll(data)
        past <- get(f, "k", partNumber = Some(2)).failed
      yield
        commits.map(_.allocatingObjects) shouldBe List(Set.empty)
        parts.head.checksum should not be empty
        data.info shouldBe done
        data.range shouldBe Some(ByteRange(0, bytes.head.length - 1))
        data.partChecksum shouldBe parts.head.checksum
        read.toSeq shouldBe bytes.head.toSeq
        past shouldBe a [S3Error.InvalidPart]

  atest("partNumber 1 of a multipart object of one part of several segments serves its range and checksum, from the " +
    "part table"):
    audited: _ =>
      for
        f <- setup()
        (done, parts, bytes) <- completedWithChecksums(f, "k", MiB5 + 1000)
        root <- f.entry("k").flatMap(stored => rootInfoOf(rootObjectOf(stored)))
        data <- get(f, "k", partNumber = Some(1))
        read <- readAll(data)
        past <- get(f, "k", partNumber = Some(2)).failed
      yield
        root.partTable should not be empty
        done.partsCount shouldBe Some(1)
        data.info shouldBe done
        data.range shouldBe Some(ByteRange(0, bytes.head.length - 1))
        parts.head.checksum should not be empty
        data.partChecksum shouldBe parts.head.checksum
        read.toSeq shouldBe bytes.head.toSeq
        past shouldBe a [S3Error.InvalidPart]

  atest("partNumber 1 of an empty multipart object fails InvalidRange"):
    audited: _ =>
      for
        f <- setup()
        _ <- completedWithChecksums(f, "k", 0)
        err <- get(f, "k", partNumber = Some(1)).failed
      yield
        err shouldBe a [S3Error.InvalidRange]

  atest("HEAD and a listing report the -N etag and partsCount"):
    audited: _ =>
      for
        f <- setup()
        (done, _, bytes) <- completedWithChecksums(f, "k", Unaligned*)
        head <- f.objects.head(HeadObjectRequest(Authorize.Always, Bucket, "k"))
        listed <- f.objects.list(ListObjectsRequest(Authorize.Always, Bucket))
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
        root <- f.entry("k").flatMap(stored => rootInfoOf(rootObjectOf(stored)))
        served <- Future.sequence((1 to 3).map(n => get(f, "k", partNumber = Some(n)).flatMap(d =>
          readAll(d).map(d -> _))))
        past <- get(f, "k", partNumber = Some(4)).failed
      yield
        root.uniform shouldBe true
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

  // The parts listing

  private def listParts(store: ObjectStore, key: String, afterPart: Int = 0, maxParts: Int = 1000,
                        select: ObjectInfo => Either[S3Error, Unit] = _ => Right(())): Future[ListObjectPartsResult] =
    store.listParts(ListObjectPartsRequest(Authorize.Always, Bucket, key, select, afterPart, maxParts))

  /** The parts of `uploaded`, as a listing shows them */
  private def asListed(uploaded: Vector[PartInfo]): Vector[ObjectPart] =
    uploaded.zipWithIndex.map((p, i) => ObjectPart(i + 1, p.size, p.checksum))

  /** An ObjectStore that runs `before` each read of a root object, and counts them */
  private class RootSeam(f: Fixture, before: () => Future[Any] = () => Future.unit)
      extends ObjectStore(f.gateway, f.buckets):
    val roots = new AtomicInteger
    override private[amoebas3] def rootOf(entry: IndexValue.ObjectEntry) =
      roots.incrementAndGet()
      before().flatMap(_ => super.rootOf(entry))

  atest("the listing of an object's parts has each part's size and checksum, by pages, and of its copy too"):
    audited: _ =>
      for
        f <- setup()
        (done, parts, _) <- completedWithChecksums(f, "k", MiB5, MiB5 + 1000, 1000)
        whole <- listParts(f.objects, "k")
        first <- listParts(f.objects, "k", maxParts = 2)
        rest <- listParts(f.objects, "k", afterPart = 2, maxParts = 2)
        copied <- f.objects.copy(CopyObjectRequest(Authorize.Always, Authorize.Always, Bucket, "copy",
          CopySource(Bucket, "k"), Owner, None, _ => Right(()), None))
        ofCopy <- listParts(f.objects, "copy")
      yield
        val listed = asListed(parts)
        listed.map(_.size) shouldBe Vector(MiB5.toLong, MiB5 + 1000L, 1000L)
        all(listed.map(_.checksum.isDefined)) shouldBe true
        whole shouldBe ListObjectPartsResult(done, listed, truncated = false)
        first shouldBe ListObjectPartsResult(done, listed.take(2), truncated = true)
        rest shouldBe ListObjectPartsResult(done, listed.drop(2), truncated = false)
        ofCopy shouldBe ListObjectPartsResult(copied, listed, truncated = false)

  atest("an object of one part without a root object lists that part, from its entry"):
    audited: _ =>
      for
        f <- setup()
        (done, parts, _) <- completedWithChecksums(f, "k", 10000)
        store = new RootSeam(f)
        listed <- listParts(store, "k")
        entry <- f.entry("k").map(_.get.value.entry.get)
      yield
        IndexEntries.rootObject(entry) shouldBe None
        listed shouldBe ListObjectPartsResult(done, asListed(parts), truncated = false)
        listed.parts.map(_.checksum.isDefined) shouldBe Vector(true)

  atest("a listing that select refuses, of no parts or past the last reads no root object"):
    audited: _ =>
      for
        f <- setup()
        (done, _, _) <- completedWithChecksums(f, "k", MiB5, 100)
        store = new RootSeam(f)
        refused <- listParts(store, "k", select = _ => Left(S3Error.PreconditionFailed("If-Match"))).failed
        none <- listParts(store, "k", maxParts = 0)
        past <- listParts(store, "k", afterPart = 2)
      yield
        refused shouldBe a[S3Error.PreconditionFailed]
        none shouldBe ListObjectPartsResult(done, Vector.empty, truncated = false)
        past shouldBe ListObjectPartsResult(done, Vector.empty, truncated = false)
        store.roots.get shouldBe 0

  for change <- Seq("overwritten by a PUT", "overwritten by another upload", "deleted") do
    atest(s"the parts listed are those of the info, though the key is $change before the root object is read"):
      audited: _ =>
        for
          f <- setup()
          (done, parts, _) <- completedWithChecksums(f, "k", MiB5, 100)
          store = new RootSeam(f, () =>
            change match
              case "deleted" => f.objects.delete(DeleteObjectRequest(Authorize.Always, Bucket, "k"))
              case "overwritten by a PUT" => f.objects.put(putRequest("k", bytesOf(10)))
              case _ => completedWithChecksums(f, "k", MiB5, MiB5, 7))
          listed <- listParts(store, "k")
        yield
          store.roots.get shouldBe 1
          listed shouldBe ListObjectPartsResult(done, asListed(parts), truncated = false)

  atest("a listing of a multipart object whose root object names no part table fails IllegalStateException"):
    audited: _ =>
      for
        f <- setup()
        _ <- completedWithChecksums(f, "k", MiB5, 100)
        rootObject <- f.entry("k").map(rootObjectOf)
        state <- client.settledReader.read(rootObject)
        _ <- client.transact: tx =>
          given Transaction = tx
          val revision = state.contents(RootObjects.PartTableKey).revision
          tx.update(rootObject, None, None,
            List(KeyValueUpdate.KeyRevision(RootObjects.PartTableKey, revision)),
            List(Delete(RootObjects.PartTableKey)))
          Future.unit
        err <- listParts(f.objects, "k").failed
      yield
        err shouldBe an[IllegalStateException]

  for (table, change) <- List[(String, Vector[PartInfo] => Vector[PartInfo])](
    "fewer" -> (_.init), "more" -> (parts => parts :+ parts.last)
  ) do
    atest(s"a listing of a multipart object whose part table has $table parts than its entry counts fails " +
      "IllegalStateException"):
      audited: _ =>
        for
          f <- setup()
          (_, parts, _) <- completedWithChecksums(f, "k", MiB5, 100)
          root <- f.entry("k").flatMap(stored => rootInfoOf(rootObjectOf(stored)))
          pointer = root.partTable.getOrElse(fail("no part table"))
          state <- client.read(pointer)
          _ <- client.transact: tx =>
            given Transaction = tx
            tx.overwrite(pointer, state.revision, DataBuffer(PartTables.encode(change(parts))))
            Future.unit
          first <- listParts(f.objects, "k", maxParts = 1).failed
          rest <- listParts(f.objects, "k", afterPart = 1).failed
        yield
          first shouldBe an[IllegalStateException]
          rest shouldBe an[IllegalStateException]
