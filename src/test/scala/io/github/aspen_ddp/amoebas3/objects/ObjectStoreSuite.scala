package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.{AmoebaS3Suite, RetryCounters}
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketDeletionTask, BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, Checksum as PbChecksum, CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.tree.HostEntryGone
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDescription, TransactionId}

import com.google.protobuf.ByteString
import org.scalatest.Assertion
import org.scalatest.Inspectors.forAll

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.temporal.ChronoUnit
import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.DurationInt
import scala.util.{Failure, Random, Success, Try}

class ObjectStoreSuite extends AmoebaS3Suite:
  import ObjectStore.{DeleteRecognition, PutRecognition, UncertainDelete}

  private val Bucket = "bucket-a"

  /** Every gateway the test started */
  private var gateways = List.empty[Gateway]

  override def subFixtureTeardown(): Unit =
    gateways.foreach(_.stop())
    gateways = Nil

  /** What a test works with: a fresh service, its gateway, bucket registry and object store, and one bucket */
  private case class Fixture(gateway: Gateway, buckets: BucketRegistry, store: ObjectStore):
    def record: Future[BucketRecord] = buckets.getUnchecked(Bucket).map(_.get)

    /** The index value stored at `key`, from a settled read */
    def stored(key: String): Future[Option[(IndexValue, ObjectRevision)]] =
      record.flatMap: r =>
        buckets.indexTree(Bucket, r).get(IndexEntries.indexKey(key)).map:
          _.map(vs => (IndexEntries.parse(vs.value.bytes), vs.revision))

    def entry(key: String): Future[IndexValue.ObjectEntry] =
      stored(key).map:
        case Some((IndexValue(IndexValue.Value.Entry(e), _), _)) => e
        case other => fail(s"no object entry at $key: $other")

    def keyCount: Future[Int] =
      record.flatMap: r =>
        buckets.indexTree(Bucket, r).foldLeft(0)((n, contents) => n + contents.size)

    def queued: Future[List[(Long, CleanupEntry)]] =
      gateway.cleanupQueue().foldLeft(List.empty[(Long, CleanupEntry)]): (acc, contents) =>
        acc ++ contents.toList.map: (k, vs) =>
          (ByteBuffer.wrap(k.bytes).getLong, CleanupEntry.parseFrom(vs.value.bytes))

    def freed: Future[List[(Long, Seq[DataObjectPointer])]] =
      queued.map(_.collect:
        case (due, CleanupEntry(CleanupEntry.Entry.FreeData(fd), _)) =>
          (due, fd.segments.map(b => DataObjectPointer(b.toByteArray))))

    /** Writes over the entry at `key`, which must exist */
    def rewrite(key: String, bytes: Array[Byte]): Future[Unit] =
      val indexKey = IndexEntries.indexKey(key)
      for
        r <- record
        held <- buckets.indexTree(Bucket, r).get(indexKey).map(_.get)
        _ <- client.transact: tx =>
          given Transaction = tx
          buckets.indexTree(Bucket, r, settled = false)
            .prepareUpdates(List(TKVLInsert(indexKey, Value(bytes), requiredRevision = Some(held.revision))), Nil)
      yield ()

    /** Writes `value` at `key`, as a test only may: unguarded, under DoesNotExist alone */
    def insert(key: String, value: IndexValue): Future[Unit] =
      record.flatMap: r =>
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: an insert of a key absent until now")
          buckets.indexTree(Bucket, r, settled = false)
            .prepareUpdates(List(TKVLInsert(IndexEntries.indexKey(key), Value(value.toByteArray))), Nil)

  /** Another gateway of the test's service */
  private def startGateway(): Future[Gateway] =
    Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID())).map: started =>
      gateways = started :: gateways
      started

  private def setup(): Future[Fixture] =
    for
      service <- newService()
      started <- startGateway()
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      Fixture(started, buckets, new ObjectStore(started, buckets))

  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)

  private def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xFF}%02x").mkString

  private def bytesOf(n: Int, seed: Int = 1): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  /** A body that records its reads and whether it was cancelled */
  private class RecordingStream(bytes: Array[Byte]) extends ByteStream:
    private val inner = ByteStream(bytes)
    val reads = new AtomicInteger
    @volatile var cancelled = false
    def read(): Future[Option[ByteBuffer]] =
      reads.incrementAndGet()
      inner.read()
    def cancel(): Unit =
      cancelled = true
      inner.cancel()

  /** A body served once `open` is called; `reading` completes when its first read is issued */
  private class GatedStream(bytes: Array[Byte]) extends ByteStream:
    private val inner = ByteStream(bytes)
    private val firstRead = Promise[Unit]()
    private val gate = Promise[Unit]()
    def reading: Future[Unit] = firstRead.future
    def open(): Unit = gate.success(())
    def read(): Future[Option[ByteBuffer]] =
      firstRead.trySuccess(())
      gate.future.flatMap(_ => inner.read())
    def cancel(): Unit = inner.cancel()

  private def putRequest(key: String, bytes: Array[Byte], metadata: ObjectMetadata = ObjectMetadata(),
                         body: Option[ByteStream] = None,
                         precondition: Option[WritePrecondition] = None): PutObjectRequest =
    PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, body.getOrElse(ByteStream(bytes)),
      Future.successful(BodyDigests(bytes.length, md5(bytes), None)), Owner, metadata, precondition)

  private def readAll(body: ByteStream): Future[Array[Byte]] =
    val out = new ByteArrayOutputStream()
    def loop(): Future[Array[Byte]] =
      body.read().flatMap:
        case None => Future.successful(out.toByteArray)
        case Some(buf) =>
          buf.isReadOnly shouldBe true
          val chunk = new Array[Byte](buf.remaining())
          buf.get(chunk)
          out.write(chunk)
          loop()
    loop()

  private def getBytes(f: Fixture, key: String, range: Option[ByteRange] = None,
                       partNumber: Option[Int] = None): Future[(ObjectData, Array[Byte])] =
    for
      data <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, key, _ => Right(range), partNumber = partNumber))
      bytes <- readAll(data.body)
    yield
      (data, bytes)

  private def nextCommitReportedUnknown(): Future[Unit] =
    waitForTransactionsToComplete().map(_ => net.reportCommitAsUnknown(_ => true))

  atest("objects of 0, 4096 and 4097 bytes and of the segment size round-trip; the first two are inline"):
    audited: _ =>
      for
        f <- setup()
        segmentSize <- f.record.flatMap(f.store.segmentSize)
        sizes = List(0 -> true, 4096 -> true, 4097 -> false, segmentSize -> false)
        results <- sizes.foldLeft(Future.successful(List.empty[Unit])): (prev, size) =>
          prev.flatMap: acc =>
            val (n, inline) = size
            val bytes = bytesOf(n, n)
            val key = s"object-$n"
            for
              info <- f.store.put(putRequest(key, bytes))
              (data, read) <- getBytes(f, key)
              head <- f.store.head(HeadObjectRequest(Authorize.Always, Bucket, key))
              entry <- f.entry(key)
            yield
              withClue(s"$n bytes: "):
                read shouldBe bytes
                info.etag shouldBe hex(md5(bytes))
                info.size shouldBe n
                data.info shouldBe info
                data.range shouldBe None
                head shouldBe info
                entry.data.isInline shouldBe inline
                entry.data.isSegment shouldBe !inline
              () :: acc
      yield
        segmentSize should be <= IndexEntries.MaxSegmentSize
        results.size shouldBe 4

  atest("ranges: byte 4095 of a 4096-byte object, the last byte and a middle range of a segment object"):
    audited: _ =>
      for
        f <- setup()
        segmentSize <- f.record.flatMap(f.store.segmentSize)
        small = bytesOf(4096, 1)
        large = bytesOf(segmentSize, 2)
        _ <- f.store.put(putRequest("small", small))
        _ <- f.store.put(putRequest("large", large))
        (smallData, smallByte) <- getBytes(f, "small", Some(ByteRange(4095, 4095)))
        last = segmentSize - 1L
        (lastData, lastByte) <- getBytes(f, "large", Some(ByteRange(last, last)))
        middle = ByteRange(1000, segmentSize / 2L)
        (middleData, middleBytes) <- getBytes(f, "large", Some(middle))
      yield
        smallData.range shouldBe Some(ByteRange(4095, 4095))
        smallByte shouldBe Array(small(4095))
        lastData.range shouldBe Some(ByteRange(last, last))
        lastByte shouldBe Array(large(segmentSize - 1))
        middleData.range shouldBe Some(middle)
        middleBytes shouldBe large.slice(1000, segmentSize / 2 + 1)

  atest("partNumber 1 is the whole object, 2 is InvalidPart; a range outside the object is InvalidRange"):
    audited: _ =>
      val bytes = bytesOf(10)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytes))
        (part1, read) <- getBytes(f, "k", partNumber = Some(1))
        part2 <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, "k", partNumber = Some(2))).failed
        outside <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, "k",
          _ => Right(Some(ByteRange(5, 10))))).failed
        refused <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, "k",
          _ => Left(S3Error.PreconditionFailed("If-Match")))).failed
      yield
        part1.range shouldBe None
        read shouldBe bytes
        part2 shouldBe a [S3Error.InvalidPart]
        outside shouldBe S3Error.InvalidRange("bytes=5-10", 10)
        refused shouldBe a [S3Error.PreconditionFailed]

  atest("a zero-length object with partNumber 1 is InvalidRange"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.store.put(putRequest("empty", Array.emptyByteArray))
        err <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, "empty", partNumber = Some(1))).failed
      yield
        err shouldBe a [S3Error.InvalidRange]

  atest("an overwrite replaces bytes and metadata; segment over inline and inline over segment queue free data " +
    "only for a replaced segment"):
    audited: _ =>
      val first = bytesOf(100, 1)
      val second = bytesOf(4097, 2)
      val third = bytesOf(10, 3)
      val meta1 = ObjectMetadata(contentType = Some("text/plain"), user = Vector("a" -> "1"))
      val meta2 = ObjectMetadata(contentType = Some("application/octet-stream"), user = Vector("b" -> "2"))
      val meta3 = ObjectMetadata(cacheControl = Some("no-cache"))
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", first, meta1))
        _ <- f.store.put(putRequest("k", second, meta2))
        afterSegmentOverInline <- f.freed
        (secondData, secondRead) <- getBytes(f, "k")
        segment <- f.entry("k").map(IndexEntries.segment(_).get)
        before = System.currentTimeMillis()
        _ <- f.store.put(putRequest("k", third, meta3))
        (thirdData, thirdRead) <- getBytes(f, "k")
        afterInlineOverSegment <- f.freed
        queue <- f.queued
      yield
        afterSegmentOverInline shouldBe empty
        secondRead shouldBe second
        secondData.info.metadata shouldBe meta2
        thirdRead shouldBe third
        thirdData.info.metadata shouldBe meta3
        thirdData.info.etag shouldBe hex(md5(third))
        afterInlineOverSegment.map(_._2) shouldBe List(Seq(segment))
        afterInlineOverSegment.head._1 should be >= before + f.gateway.config.dataGracePeriod.toMillis
        queue.size shouldBe 1

  atest("a PUT over a tombstone replaces it at once"):
    audited: _ =>
      val bytes = bytesOf(50)
      for
        f <- setup()
        _ <- f.insert("k", IndexEntries.tombstone(UUID.randomUUID(), System.currentTimeMillis()))
        _ <- f.store.put(putRequest("k", bytes))
        (_, read) <- getBytes(f, "k")
        queue <- f.queued
      yield
        read shouldBe bytes
        queue shouldBe empty

  atest("GET and HEAD of an absent key and of a tombstone are NoSuchKey; of a missing bucket NoSuchBucket"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.insert("gone", IndexEntries.tombstone(UUID.randomUUID(), System.currentTimeMillis()))
        getAbsent <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, "absent")).failed
        headAbsent <- f.store.head(HeadObjectRequest(Authorize.Always, Bucket, "absent")).failed
        getGone <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, "gone")).failed
        headGone <- f.store.head(HeadObjectRequest(Authorize.Always, Bucket, "gone")).failed
        getNoBucket <- f.store.get(GetObjectRequest(Authorize.Always, "no-bucket", "k")).failed
        headNoBucket <- f.store.head(HeadObjectRequest(Authorize.Always, "no-bucket", "k")).failed
        putNoBucket <- f.store.put(putRequest("k", bytesOf(5)).copy(bucket = "no-bucket")).failed
      yield
        getAbsent shouldBe S3Error.NoSuchKey("absent")
        headAbsent shouldBe S3Error.NoSuchKey("absent")
        getGone shouldBe S3Error.NoSuchKey("gone")
        headGone shouldBe S3Error.NoSuchKey("gone")
        getNoBucket shouldBe S3Error.NoSuchBucket("no-bucket")
        headNoBucket shouldBe S3Error.NoSuchBucket("no-bucket")
        putNoBucket shouldBe S3Error.NoSuchBucket("no-bucket")

  atest("GET and HEAD with a versionId are NotImplemented"):
    audited: _ =>
      for
        f <- setup()
        versioned <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, "k", versionId = Some("v1"))).failed
        versionedHead <- f.store.head(HeadObjectRequest(Authorize.Always, Bucket, "k", versionId = Some("v1"))).failed
      yield
        versioned shouldBe a [S3Error.NotImplemented]
        versionedHead shouldBe a [S3Error.NotImplemented]

  atest("a PUT whose digests fail or disagree with its length commits nothing"):
    audited: _ =>
      val original = bytesOf(20, 1)
      val replacement = bytesOf(30, 2)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", original))
        failed <- f.store.put(putRequest("k", replacement)
          .copy(digests = Future.failed(S3Error.BadDigest()))).failed
        short <- f.store.put(putRequest("k", replacement)
          .copy(digests = Future.successful(BodyDigests(29, md5(replacement), None)))).failed
        (_, read) <- getBytes(f, "k")
      yield
        failed shouldBe a [S3Error.BadDigest]
        short shouldBe a [S3Error.IncompleteBody]
        read shouldBe original

  atest("a key with non-ASCII UTF-8 round-trips"):
    audited: _ =>
      val key = "pütöbject/𝄞"
      val bytes = bytesOf(30)
      for
        f <- setup()
        info <- f.store.put(putRequest(key, bytes))
        (data, read) <- getBytes(f, key)
        stored <- f.record.flatMap(r =>
          f.buckets.indexTree(Bucket, r).get(io.github.aspen_ddp.aspen.common.objects.Key(key.getBytes(UTF_8))))
      yield
        info.key shouldBe key
        data.info.key shouldBe key
        read shouldBe bytes
        stored should not be None

  atest("two racing PUTs of one new key both succeed and one survives"):
    audited: _ =>
      val one = bytesOf(4097, 1)
      val two = bytesOf(4097, 2)
      for
        f <- setup()
        first = f.store.put(putRequest("k", one))
        second = f.store.put(putRequest("k", two))
        a <- first
        b <- second
        (_, read) <- getBytes(f, "k")
        surviving <- f.entry("k").map(IndexEntries.segment(_).get)
        freed <- f.freed
      yield
        a.etag shouldBe hex(md5(one))
        b.etag shouldBe hex(md5(two))
        Seq(one.toSeq, two.toSeq) should contain (read.toSeq)
        freed.size shouldBe 1
        freed.head._2.size shouldBe 1
        freed.head._2.head should not be surviving

  atest("a PUT into a bucket being deleted fails OperationAborted"):
    audited: _ =>
      for
        f <- setup()
        record <- f.record
        (_, revision) <- f.buckets.readState(record)
        _ <- client.transact: tx =>
          given Transaction = tx
          Buckets.prepareSetState(record, BucketDeletionTask.deleting(UUID.randomUUID()), revision)
          Future.unit
        err <- f.store.put(putRequest("k", bytesOf(5))).failed
        stored <- f.stored("k")
      yield
        err shouldBe a [S3Error.OperationAborted]
        stored shouldBe None

  atest("a PUT whose bucket was deleted while it read its body fails NoSuchBucket"):
    audited: _ =>
      val bytes = bytesOf(5000)
      val body = GatedStream(bytes)
      for
        f <- setup()
        put = f.store.put(putRequest("k", bytes, body = Some(body)))
        _ <- body.reading
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        _ = body.open()
        err <- put.failed
      yield
        err shouldBe S3Error.NoSuchBucket(Bucket)

  atest("a new-key PUT reported Unknown commits once"):
    audited: _ =>
      val writeId = UUID.randomUUID()
      val bytes = bytesOf(4097)
      for
        f <- setup()
        _ <- nextCommitReportedUnknown()
        info <- f.store.put(putRequest("k", bytes), writeId)
        entry <- f.entry("k")
        count <- f.keyCount
        queue <- f.queued
        (_, read) <- getBytes(f, "k")
      yield
        net.pendingUnknownCommits shouldBe 0
        info.etag shouldBe hex(md5(bytes))
        IndexEntries.writeId(entry) shouldBe writeId
        count shouldBe 1
        queue shouldBe empty
        read shouldBe bytes

  atest("an overwrite reported Unknown commits once"):
    audited: _ =>
      val writeId = UUID.randomUUID()
      val bytes = bytesOf(4097, 2)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(4097, 1)))
        replaced <- f.entry("k").map(IndexEntries.segment(_).get)
        _ <- nextCommitReportedUnknown()
        _ <- f.store.put(putRequest("k", bytes), writeId)
        entry <- f.entry("k")
        count <- f.keyCount
        freed <- f.freed
        (_, read) <- getBytes(f, "k")
      yield
        net.pendingUnknownCommits shouldBe 0
        IndexEntries.writeId(entry) shouldBe writeId
        count shouldBe 1
        freed.map(_._2) shouldBe List(Seq(replaced))
        read shouldBe bytes

  atest("recognisedPut: own write id Committed, the required state NotCommitted, another writer's entry Unknowable"):
    audited: _ =>
      val writeId = UUID.randomUUID()
      val other = UUID.randomUUID()
      for
        f <- setup()
        record <- f.record
        absent <- f.store.recognisedPut(Bucket, record, "k", writeId, None)
        info <- f.store.put(putRequest("k", bytesOf(10)), writeId)
        revision <- f.stored("k").map(_.get._2)
        own <- f.store.recognisedPut(Bucket, record, "k", writeId, None)
        required <- f.store.recognisedPut(Bucket, record, "k", other, Some(revision))
        otherWriter <- f.store.recognisedPut(Bucket, record, "k", other, None)
        _ <- f.insert("gone", IndexEntries.tombstone(UUID.randomUUID(), 1))
        tombstoneRevision <- f.stored("gone").map(_.get._2)
        tombstone <- f.store.recognisedPut(Bucket, record, "gone", writeId, Some(tombstoneRevision))
        tombstoneAbsent <- f.store.recognisedPut(Bucket, record, "gone", writeId, None)
      yield
        absent shouldBe PutRecognition.NotCommitted
        own shouldBe PutRecognition.Committed(info)
        required shouldBe PutRecognition.NotCommitted
        otherWriter shouldBe PutRecognition.Unknowable
        tombstone shouldBe PutRecognition.NotCommitted
        tombstoneAbsent shouldBe PutRecognition.Unknowable

  atest("a put whose retry finds another writer's entry fails InternalError"):
    audited: _ =>
      val writeId = UUID.randomUUID()
      val others = bytesOf(4097, 2)
      for
        f <- setup()
        // Between the attempt reported Unknown and its recognition, another request overwrites the key
        store = new ObjectStore(f.gateway, f.buckets):
          private var overwritten = false
          override private[objects] def recognisedPut(name: String, record: BucketRecord, key: String,
                                                      writeId: UUID, required: Option[ObjectRevision]) =
            val before =
              if overwritten then Future.unit
              else
                overwritten = true
                f.store.put(putRequest(key, others)).map(_ => ())
            before.flatMap(_ => super.recognisedPut(name, record, key, writeId, required))
        _ <- nextCommitReportedUnknown()
        err <- store.put(putRequest("k", bytesOf(4097, 1)), writeId).failed
        (_, read) <- getBytes(f, "k")
      yield
        err shouldBe a [S3Error.InternalError]
        read shouldBe others

  atest("a PUT whose index write finds its live bucket's tree gone (a stale read) tries again and succeeds"):
    audited: _ =>
      val bytes = bytesOf(4097)
      val writes = new AtomicInteger
      for
        f <- setup()
        // The first attempt's write-path read misses the record, as one straight after CreateBucket can
        store = new ObjectStore(f.gateway, f.buckets):
          override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                                    (using Transaction) =
            if writes.incrementAndGet() == 1 then Future.failed(HostEntryGone(Buckets.registryKey(name)))
            else super.indexWrite(name, record, insert)
        info <- store.put(putRequest("k", bytes))
        (_, read) <- getBytes(f, "k")
      yield
        writes.get shouldBe 2
        info.etag shouldBe hex(md5(bytes))
        read shouldBe bytes

  atest("after an unknown outcome recognised NotCommitted, a collision with another writer is retried, not recognised"):
    audited: _ =>
      val writeId = UUID.randomUUID()
      val bytes = bytesOf(4097, 1)
      val recognitions = new AtomicInteger
      val writes = new AtomicInteger
      for
        f <- setup()
        // The attempt reported Unknown is recognised as not committed; the next attempt then collides with another
        // request's write of the key between its read of the index leaf and its commit
        store = new ObjectStore(f.gateway, f.buckets):
          override private[objects] def recognisedPut(name: String, record: BucketRecord, key: String,
                                                      writeId: UUID, required: Option[ObjectRevision]) =
            if recognitions.incrementAndGet() == 1 then Future.successful(PutRecognition.NotCommitted)
            else super.recognisedPut(name, record, key, writeId, required)
          override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                                    (using Transaction) =
            super.indexWrite(name, record, insert).flatMap: held =>
              if writes.incrementAndGet() == 2 then f.store.put(putRequest("k", bytesOf(4097, 2))).map(_ => held)
              else Future.successful(held)
        _ <- nextCommitReportedUnknown()
        info <- store.put(putRequest("k", bytes), writeId)
        entry <- f.entry("k")
        (_, read) <- getBytes(f, "k")
      yield
        recognitions.get shouldBe 1
        writes.get shouldBe 3
        info.etag shouldBe hex(md5(bytes))
        IndexEntries.writeId(entry) shouldBe writeId
        read shouldBe bytes

  /** An ObjectStore counting its settled confirmations of a held key and its index writes */
  private class CountingStore(gateway: Gateway, buckets: BucketRegistry) extends ObjectStore(gateway, buckets):
    val confirms = new AtomicInteger
    val writes = new AtomicInteger
    override private[amoebas3] def confirmHeld(name: String, record: BucketRecord, key: Key) =
      confirms.incrementAndGet()
      super.confirmHeld(name, record, key)
    override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                              (using Transaction) =
      writes.incrementAndGet()
      super.indexWrite(name, record, insert)

  /** An Unknown outcome for a transaction never sent */
  private def unknown(): TransactionOutcomeUnknown =
    TransactionOutcomeUnknown(TransactionDescription(TransactionId(UUID.randomUUID()), HLCTimestamp.now, radicle, 0,
      Nil, Nil, primaryObjectIDA = Replication(3, 2), poolIDAMap = Map.empty))

  atest("a PUT of a new key does no settled read of it"):
    audited: _ =>
      val bytes = bytesOf(4097)
      for
        f <- setup()
        store = new CountingStore(f.gateway, f.buckets)
        info <- store.put(putRequest("k", bytes))
        (_, read) <- getBytes(f, "k")
      yield
        store.confirms.get shouldBe 0
        store.writes.get shouldBe 1
        info.etag shouldBe hex(md5(bytes))
        read shouldBe bytes

  atest("an overwrite confirms the held revision once per attempt"):
    audited: _ =>
      val bytes = bytesOf(10, 2)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(4097, 1)))
        replaced <- f.entry("k").map(IndexEntries.segment(_).get)
        store = new CountingStore(f.gateway, f.buckets)
        _ <- store.put(putRequest("k", bytes))
        freed <- f.freed
        (_, read) <- getBytes(f, "k")
      yield
        store.confirms.get shouldBe 1
        store.writes.get shouldBe 1
        freed.map(_._2) shouldBe List(Seq(replaced))
        read shouldBe bytes

  atest("an overwrite whose node read is stale retries and succeeds"):
    audited: _ =>
      val bytes = bytesOf(10, 3)
      val competing = new AtomicReference[Option[DataObjectPointer]](None)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(4097, 1)))
        first <- f.entry("k").map(IndexEntries.segment(_).get)
        // Between the attempt's node read and its confirmation, another request overwrites the key
        store = new CountingStore(f.gateway, f.buckets):
          override private[amoebas3] def confirmHeld(name: String, record: BucketRecord, key: Key) =
            val before =
              if confirms.get == 0 then
                for
                  _ <- f.store.put(putRequest("k", bytesOf(4097, 2)))
                  segment <- f.entry("k").map(IndexEntries.segment(_).get)
                yield
                  competing.set(Some(segment))
              else
                Future.unit
            before.flatMap(_ => super.confirmHeld(name, record, key))
        counted = RetryCounters.snapshot()
        info <- store.put(putRequest("k", bytes))
        retries = RetryCounters.delta(counted, RetryCounters.snapshot())
        freed <- f.freed
        (_, read) <- getBytes(f, "k")
      yield
        store.confirms.get should be >= 2
        // Process-wide counts: another suite running at once may add to them
        retries.getOrElse(("object.put", RetryCounters.Kind.KeyChanged), 0L) should be >= 1L
        info.etag shouldBe hex(md5(bytes))
        read shouldBe bytes
        freed.map(_._2).toSet shouldBe Set(Seq(first), Seq(competing.get.get))

  atest("recognition after an unknown outcome still answers from the confirmed revision"):
    audited: _ =>
      val writeId = UUID.randomUUID()
      val bytes = bytesOf(4097, 2)
      val prepared = new AtomicInteger
      val recognitions = new AtomicInteger
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(4097, 1)))
        replaced <- f.entry("k").map(IndexEntries.segment(_).get)
        // The overwrite's first attempt fails Unknown once staged, never sent: its retry finds the key at the
        // revision the attempt confirmed and required, so it did not commit
        store = new ObjectStore(f.gateway, f.buckets):
          override private[objects] def putPrepared(): Future[Unit] =
            if prepared.incrementAndGet() == 1 then Future.failed(unknown()) else Future.unit
          override private[objects] def recognisedPut(name: String, record: BucketRecord, key: String,
                                                      writeId: UUID, required: Option[ObjectRevision]) =
            recognitions.incrementAndGet()
            super.recognisedPut(name, record, key, writeId, required)
        info <- store.put(putRequest("k", bytes), writeId)
        entry <- f.entry("k")
        freed <- f.freed
        (_, read) <- getBytes(f, "k")
      yield
        prepared.get shouldBe 2
        recognitions.get shouldBe 1
        info.etag shouldBe hex(md5(bytes))
        IndexEntries.writeId(entry) shouldBe writeId
        freed.map(_._2) shouldBe List(Seq(replaced))
        read shouldBe bytes

  // Conditional PUTs

  atest("a conditional PUT over an entry, a tombstone and an absent key"):
    audited: _ =>
      val old = bytesOf(10, 1)
      val updated = bytesOf(20, 2)
      val etag = hex(md5(old))
      val conditions = List(WritePrecondition.IfNoneMatch, WritePrecondition.IfMatch(etag),
        WritePrecondition.IfMatch("*"), WritePrecondition.IfMatch("bad"))
      // Each condition over each state, judged by the early check, and by the commit alone
      val cases =
        for
          early <- List(true, false)
          state <- List("entry", "tombstone", "absent")
          condition <- conditions
        yield
          (early, state, condition)
      def expected(key: String, state: String, condition: WritePrecondition, outcome: Try[ObjectInfo]): Unit =
        (state, condition) match
          case ("entry", WritePrecondition.IfNoneMatch | WritePrecondition.IfMatch("bad")) =>
            outcome.failed.get shouldBe a [S3Error.PreconditionFailed]
          case ("entry", _) | (_, WritePrecondition.IfNoneMatch) =>
            outcome.get.etag shouldBe hex(md5(updated))
          case _ =>
            outcome.failed.get shouldBe S3Error.NoSuchKey(key)
      for
        f <- setup()
        commitOnly = new ObjectStore(f.gateway, f.buckets):
          override private[amoebas3] def checkEarly(name: String, record: BucketRecord, key: String,
                                                    precondition: Option[WritePrecondition]) = Future.unit
        done <- cases.zipWithIndex.foldLeft(Future.successful(0)): (prev, c) =>
          prev.flatMap: n =>
            val ((early, state, condition), i) = c
            val key = s"k-$i"
            val store = if early then f.store else commitOnly
            for
              _ <- if state == "absent" then Future.unit else f.store.put(putRequest(key, old)).map(_ => ())
              _ <-
                if state == "tombstone" then
                  f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key)).map(_ => ())
                else Future.unit
              before <- f.stored(key)
              outcome <- store.put(putRequest(key, updated, precondition = Some(condition))).transform(Success(_))
              after <- f.stored(key)
              read <- if outcome.isSuccess then getBytes(f, key).map(_._2) else Future.successful(updated)
            yield
              withClue(s"$condition over $state, early check $early: "):
                expected(key, state, condition, outcome)
                read shouldBe updated
                if outcome.isFailure then
                  after shouldBe before
              n + 1
      yield
        done shouldBe 24

  atest("a PUT refused early cancels its body unread and writes nothing"):
    audited: _ =>
      val bytes = bytesOf(4097, 2)
      val body = new RecordingStream(bytes)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(4097, 1)))
        before <- f.stored("k")
        queuedBefore <- f.queued
        err <- f.store.put(putRequest("k", bytes, body = Some(body),
          precondition = Some(WritePrecondition.IfNoneMatch))).failed
        after <- f.stored("k")
        queue <- f.queued
      yield
        err shouldBe a [S3Error.PreconditionFailed]
        body.cancelled shouldBe true
        body.reads.get shouldBe 0
        after shouldBe before
        queue shouldBe queuedBefore

  atest("a condition that turns false between the early check and the commit fails, and nothing is written"):
    audited: _ =>
      val bytes = bytesOf(4097, 2)

      /** A PUT of `key` under `condition` that runs `meanwhile` once it reads its body: its error, once checked that
        * it left the key and the queue as `meanwhile` did
        */
      def raced(f: Fixture, key: String, condition: WritePrecondition)(meanwhile: => Future[Any]): Future[Throwable] =
        val body = GatedStream(bytes)
        val put = f.store.put(putRequest(key, bytes, body = Some(body), precondition = Some(condition)))
        for
          _ <- body.reading
          _ <- meanwhile
          before <- f.stored(key)
          queuedBefore <- f.queued
          _ = body.open()
          err <- put.failed
          after <- f.stored(key)
          queue <- f.queued
        yield
          after shouldBe before
          queue shouldBe queuedBefore
          err

      val old = bytesOf(10, 1)
      val sameObject = WritePrecondition.IfMatch(hex(md5(old)))
      for
        f <- setup()
        created <- raced(f, "created", WritePrecondition.IfNoneMatch)(f.store.put(putRequest("created", old)))
        _ <- f.store.put(putRequest("deleted", old))
        deleted <- raced(f, "deleted", sameObject)(
          f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "deleted")))
        _ <- f.store.put(putRequest("replaced", old))
        replaced <- raced(f, "replaced", sameObject)(f.store.put(putRequest("replaced", bytesOf(10, 3))))
      yield
        created shouldBe a [S3Error.PreconditionFailed]
        deleted shouldBe S3Error.NoSuchKey("deleted")
        replaced shouldBe a [S3Error.PreconditionFailed]

  atest("a stale leaf read showing no key does not fail If-Match"):
    audited: _ =>
      val old = bytesOf(10, 1)
      val bytes = bytesOf(10, 2)
      val writes = new AtomicInteger
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", old))
        store = new ObjectStore(f.gateway, f.buckets):
          override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                                    (using Transaction) =
            if writes.incrementAndGet() == 1 then Future.successful(None)
            else super.indexWrite(name, record, insert)
        _ <- store.put(putRequest("k", bytes, precondition = Some(WritePrecondition.IfMatch(hex(md5(old))))))
        (_, read) <- getBytes(f, "k")
      yield
        writes.get shouldBe 2
        read shouldBe bytes

  /** A PUT of `bytes` at "k" under `condition`, not checked early, before whose first confirmation of the held key
    * `change` runs: its outcome, and how many index writes and confirmations it made
    */
  private def changedAtConfirm(f: Fixture, bytes: Array[Byte], condition: WritePrecondition)
                              (change: => Future[Any]): Future[(Try[ObjectInfo], Int, Int)] =
    val store = new CountingStore(f.gateway, f.buckets):
      override private[amoebas3] def checkEarly(name: String, record: BucketRecord, key: String,
                                                precondition: Option[WritePrecondition]) = Future.unit
      override private[amoebas3] def confirmHeld(name: String, record: BucketRecord, key: Key) =
        val before =
          if confirms.get == 0 then
            // Applied everywhere, so that the next attempt's leaf read is not stale
            change.flatMap(_ => waitForTransactionsToComplete())
          else
            Future.unit
        before.flatMap(_ => super.confirmHeld(name, record, key))
    store.put(putRequest("k", bytes, precondition = Some(condition)))
      .transform(outcome => Success((outcome, store.writes.get, store.confirms.get)))

  atest("If-None-Match: * is not judged on a leaf read whose entry was deleted before its confirmation"):
    audited: _ =>
      val bytes = bytesOf(10, 2)
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(10, 1)))
        (outcome, writes, confirms) <- changedAtConfirm(f, bytes, WritePrecondition.IfNoneMatch):
          f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "k"))
        info <- Future.fromTry(outcome)
        (_, read) <- getBytes(f, "k")
      yield
        info.etag shouldBe hex(md5(bytes))
        // One retry, over the tombstone
        writes shouldBe 2
        confirms shouldBe 2
        read shouldBe bytes

  atest("If-Match is not judged on a confirmed value the leaf read did not report: only the retry fails it"):
    audited: _ =>
      val others = bytesOf(10, 3)
      for
        f <- setup()
        old <- f.store.put(putRequest("k", bytesOf(10, 1)))
        (outcome, writes, confirms) <- changedAtConfirm(f, bytesOf(10, 2), WritePrecondition.IfMatch(old.etag)):
          f.store.put(putRequest("k", others))
        (_, read) <- getBytes(f, "k")
      yield
        outcome.failed.get shouldBe a [S3Error.PreconditionFailed]
        writes shouldBe 2
        confirms shouldBe 2
        read shouldBe others

  atest("a conditional PUT whose bucket is deleted before its early check: If-Match fails NoSuchKey, " +
    "If-None-Match: * NoSuchBucket, and nothing is written"):
    audited: _ =>
      val bytes = bytesOf(4097)

      /** A PUT under `condition` whose bucket is deleted once it read the record: its error, its body, and what it
        * added to the queue
        */
      def deletedUnder(f: Fixture, condition: WritePrecondition)
          : Future[(Throwable, RecordingStream, List[(Long, CleanupEntry)])] =
        val body = new RecordingStream(bytes)
        val queuedByDelete = new AtomicReference(List.empty[(Long, CleanupEntry)])
        val store = new ObjectStore(f.gateway, f.buckets):
          override private[amoebas3] def checkEarly(name: String, record: BucketRecord, key: String,
                                                    precondition: Option[WritePrecondition]) =
            for
              _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
              queue <- f.queued
              _ = queuedByDelete.set(queue)
              _ <- super.checkEarly(name, record, key, precondition)
            yield ()
        for
          err <- store.put(putRequest("k", bytes, body = Some(body), precondition = Some(condition))).failed
          queue <- f.queued
        yield
          (err, body, queue.filterNot(queuedByDelete.get.contains))

      for
        f <- setup()
        (matching, matchingBody, matchingAdded) <- deletedUnder(f, WritePrecondition.IfMatch("*"))
        _ <- f.buckets.create(Bucket, Owner)
        (none, _, noneAdded) <- deletedUnder(f, WritePrecondition.IfNoneMatch)
        gone <- f.buckets.getUnchecked(Bucket)
      yield
        matching shouldBe S3Error.NoSuchKey("k")
        matchingBody.cancelled shouldBe true
        matchingBody.reads.get shouldBe 0
        matchingAdded shouldBe empty
        none shouldBe S3Error.NoSuchBucket(Bucket)
        noneAdded shouldBe empty
        gone shouldBe None

  atest("a conditional PUT into a bucket marked deleting: a false condition is its answer, a true one fails " +
    "OperationAborted, and nothing is written"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(10, 1)))
        before <- f.stored("k")
        record <- f.record
        (_, revision) <- f.buckets.readState(record)
        _ <- client.transact: tx =>
          given Transaction = tx
          Buckets.prepareSetState(record, BucketDeletionTask.deleting(UUID.randomUUID()), revision)
          Future.unit
        failing <- f.store.put(putRequest("k", bytesOf(10, 2), precondition = Some(WritePrecondition.IfNoneMatch)))
          .failed
        absent <- f.store.put(putRequest("none", bytesOf(10, 2), precondition = Some(WritePrecondition.IfMatch("*"))))
          .failed
        holding <- f.store.put(putRequest("k", bytesOf(10, 2), precondition = Some(WritePrecondition.IfMatch("*"))))
          .failed
        after <- f.stored("k")
        queue <- f.queued
      yield
        failing shouldBe a [S3Error.PreconditionFailed]
        absent shouldBe S3Error.NoSuchKey("none")
        holding shouldBe a [S3Error.OperationAborted]
        after shouldBe before
        queue shouldBe empty

  atest("a winning If-None-Match: * confirms nothing at its commit"):
    audited: _ =>
      val bytes = bytesOf(4097)
      for
        f <- setup()
        store = new CountingStore(f.gateway, f.buckets)
        _ <- store.put(putRequest("k", bytes, precondition = Some(WritePrecondition.IfNoneMatch)))
        (_, read) <- getBytes(f, "k")
      yield
        store.confirms.get shouldBe 0
        store.writes.get shouldBe 1
        read shouldBe bytes

  atest("a conditional PUT reported Unknown though it committed answers success"):
    audited: _ =>
      val first = bytesOf(4097, 1)
      val second = bytesOf(4097, 2)
      for
        f <- setup()
        _ <- nextCommitReportedUnknown()
        created <- f.store.put(putRequest("k", first, precondition = Some(WritePrecondition.IfNoneMatch)))
        pendingAfterFirst = net.pendingUnknownCommits
        _ <- nextCommitReportedUnknown()
        replaced <- f.store.put(putRequest("k", second, precondition = Some(WritePrecondition.IfMatch(created.etag))))
        (_, read) <- getBytes(f, "k")
        freed <- f.freed
      yield
        pendingAfterFirst shouldBe 0
        net.pendingUnknownCommits shouldBe 0
        created.etag shouldBe hex(md5(first))
        replaced.etag shouldBe hex(md5(second))
        read shouldBe second
        freed.size shouldBe 1

  atest("a conditional PUT that fails Unknown without committing is judged again"):
    audited: _ =>
      val bytes = bytesOf(10, 1)
      val others = bytesOf(10, 2)

      /** An `If-None-Match: *` PUT of `key` whose first attempt fails Unknown, never sent, after `beforeFailure`;
        * `afterRecognition` runs between its recognition and the next attempt
        */
      def put(f: Fixture, key: String, beforeFailure: () => Future[Any] = () => Future.unit,
              afterRecognition: () => Future[Any] = () => Future.unit): Future[Try[ObjectInfo]] =
        val prepared = new AtomicInteger
        val store = new ObjectStore(f.gateway, f.buckets):
          override private[objects] def putPrepared(): Future[Unit] =
            if prepared.incrementAndGet() == 1 then beforeFailure().flatMap(_ => Future.failed(unknown()))
            else Future.unit
          override private[objects] def recognisedPut(name: String, record: BucketRecord, key: String,
                                                      writeId: UUID, required: Option[ObjectRevision]) =
            super.recognisedPut(name, record, key, writeId, required)
              .flatMap(found => afterRecognition().map(_ => found))
        store.put(putRequest(key, bytes, precondition = Some(WritePrecondition.IfNoneMatch))).transform(Success(_))

      for
        f <- setup()
        alone <- put(f, "alone")
        // The key holds another writer's entry at the recognition: this PUT may have won and been overwritten
        overtaken <- put(f, "overtaken", beforeFailure = () => f.store.put(putRequest("overtaken", others)))
        // The recognition proves the attempt did not commit; the next one finds the key held
        lost <- put(f, "lost", afterRecognition = () => f.store.put(putRequest("lost", others)))
        (_, aloneRead) <- getBytes(f, "alone")
        (_, overtakenRead) <- getBytes(f, "overtaken")
        (_, lostRead) <- getBytes(f, "lost")
      yield
        alone.get.etag shouldBe hex(md5(bytes))
        overtaken.failed.get shouldBe a [S3Error.InternalError]
        lost.failed.get shouldBe a [S3Error.PreconditionFailed]
        aloneRead shouldBe bytes
        overtakenRead shouldBe others
        lostRead shouldBe others

  /** 16 PUTs of `key` with distinct bodies under `condition`, through 4 gateways of `f`'s service, each with its own
    * bucket registry; all passed the early check before any reads its body. One succeeds, and the key holds its
    * bytes; the others fail PreconditionFailed
    */
  private def oneWinner(f: Fixture, key: String, condition: WritePrecondition): Future[Assertion] =
    val bodies = Vector.tabulate(16)(i => GatedStream(bytesOf(100, 100 + i)))
    for
      others <- Future.sequence(List.fill(3)(startGateway()))
      stores = f.store :: others.map(g => new ObjectStore(g, new BucketRegistry(g.service)))
      puts = bodies.zipWithIndex.map: (body, i) =>
        stores(i % 4).put(putRequest(key, bytesOf(100, 100 + i), body = Some(body), precondition = Some(condition)))
          .transform(Success(_))
      _ <- Future.sequence(bodies.map(_.reading))
      _ = bodies.foreach(_.open())
      outcomes <- Future.sequence(puts)
      (_, read) <- getBytes(f, key)
    yield
      val winners = outcomes.zipWithIndex.collect { case (Success(_), i) => i }
      winners.size shouldBe 1
      read shouldBe bytesOf(100, 100 + winners.head)
      forAll(outcomes.collect { case Failure(err) => err })(_ shouldBe a [S3Error.PreconditionFailed])

  atest("16 If-None-Match: * PUTs through 4 gateways: one succeeds, 15 fail PreconditionFailed"):
    audited: _ =>
      for
        f <- setup()
        result <- oneWinner(f, "k", WritePrecondition.IfNoneMatch)
      yield
        result

  atest("16 If-Match PUTs on one ETag through 4 gateways: one succeeds, 15 fail PreconditionFailed"):
    audited: _ =>
      for
        f <- setup()
        old <- f.store.put(putRequest("k", bytesOf(100, 1)))
        result <- oneWinner(f, "k", WritePrecondition.IfMatch(old.etag))
      yield
        result

  private def purges(queue: List[(Long, CleanupEntry)]): List[(Long, CleanupEntry.PurgeTombstone)] =
    queue.collect:
      case (due, CleanupEntry(CleanupEntry.Entry.PurgeTombstone(p), _)) => (due, p)

  private def tombstoneAt(f: Fixture, key: String): Future[IndexValue.Tombstone] =
    f.stored(key).map:
      case Some((IndexValue(IndexValue.Value.Tombstone(t), _), _)) => t
      case other => fail(s"no tombstone at $key: $other")

  atest("DELETE of an inline object writes a tombstone and queues its purge only"):
    audited: _ =>
      val deleteId = UUID.randomUUID()
      val key = "pütöbject/𝄞"
      for
        f <- setup()
        _ <- f.store.put(putRequest(key, bytesOf(10)))
        record <- f.record
        before = System.currentTimeMillis()
        result <- f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key), deleteId)
        tombstone <- tombstoneAt(f, key)
        queue <- f.queued
        get <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, key)).failed
      yield
        result shouldBe DeleteResult()
        IndexEntries.tombstone(deleteId, tombstone.deletedMillis).getTombstone shouldBe tombstone
        tombstone.deletedMillis should be >= before
        get shouldBe S3Error.NoSuchKey(key)
        queue.size shouldBe 1
        val (due, purge) = purges(queue).head
        purge.bucket shouldBe Bucket
        purge.creationId.toByteArray shouldBe record.creationId.toByteArray
        purge.keys shouldBe Seq(ByteString.copyFromUtf8(key))
        purge.deleteId shouldBe tombstone.deleteId
        due should be >= before + IndexEntries.TombstonePurgeDelay.toMillis

  atest("DELETE of a segment object also queues its FreeData"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(4097)))
        record <- f.record
        segment <- f.entry("k").map(IndexEntries.segment(_).get)
        before = System.currentTimeMillis()
        _ <- f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "k"))
        tombstone <- tombstoneAt(f, "k")
        queue <- f.queued
        freed <- f.freed
      yield
        queue.size shouldBe 2
        purges(queue).size shouldBe 1
        val (due, purge) = purges(queue).head
        purge.bucket shouldBe Bucket
        purge.creationId.toByteArray shouldBe record.creationId.toByteArray
        purge.keys shouldBe Seq(ByteString.copyFromUtf8("k"))
        purge.deleteId shouldBe tombstone.deleteId
        due should be >= before + IndexEntries.TombstonePurgeDelay.toMillis
        freed.map(_._2) shouldBe List(Seq(segment))
        freed.head._1 should be >= before + f.gateway.config.dataGracePeriod.toMillis

  atest("concurrent first DELETEs on a fresh gateway, its queue empty, all succeed"):
    // Each queues its tombstone's purge: the first queueing transactions race to create the queue's first node
    val keys = (0 until 32).map(i => s"k-$i").toList
    for
      f <- setup()
      _ <- keys.foldLeft(Future.unit): (acc, k) =>
        acc.flatMap(_ => f.store.put(putRequest(k, bytesOf(10))).map(_ => ()))
      before <- f.queued
      // Started a millisecond apart, so some read the queue empty just before another's first node commits
      results <- Future.traverse(keys.zipWithIndex): (k, i) =>
        client.after(i.millis).flatMap(_ => f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, k)))
      queue <- f.queued
    yield
      before shouldBe empty
      results shouldBe keys.map(_ => DeleteResult())
      queue.size shouldBe 32

  atest("DELETE of an absent key, a tombstone, or with no bucket"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.insert("gone", IndexEntries.tombstone(UUID.randomUUID(), 1))
        before <- f.stored("gone")
        absent <- f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "absent"))
        gone <- f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "gone"))
        noBucket <- f.store.delete(DeleteObjectRequest(Authorize.Always, "no-bucket", "k")).failed
        after <- f.stored("gone")
        absentAfter <- f.stored("absent")
        queue <- f.queued
      yield
        absent shouldBe DeleteResult()
        gone shouldBe DeleteResult()
        noBucket shouldBe S3Error.NoSuchBucket("no-bucket")
        after shouldBe before
        absentAfter shouldBe None
        queue shouldBe empty

  atest("a DELETE with a versionId is NotImplemented"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(10)))
        err <- f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "k", versionId = Some("v1"))).failed
        _ <- f.entry("k")
      yield
        err shouldBe a [S3Error.NotImplemented]

  private def deleteIf(key: String, condition: DeleteCondition): DeleteObjectRequest =
    DeleteObjectRequest(Authorize.Always, Bucket, key, condition = Some(condition))

  atest("a conditional delete: a match deletes, a mismatch fails PreconditionFailed and writes nothing, a " +
    "missing key or a tombstone succeeds"):
    audited: _ =>
      val bytes = bytesOf(10)
      val etag = Some(hex(md5(bytes)))
      for
        f <- setup()
        info <- f.store.put(putRequest("kept", bytes))
        // As a client reads it from Last-Modified
        time = info.lastModified.truncatedTo(ChronoUnit.SECONDS)
        matching = List(
          DeleteCondition(etag = etag),
          DeleteCondition(etag = Some("*")),
          DeleteCondition(lastModified = Some(time)),
          DeleteCondition(size = Some(10)),
          DeleteCondition(etag, Some(time), Some(10)))
        failing = List(
          DeleteCondition(etag = Some("0" * 32)),
          DeleteCondition(lastModified = Some(time.minusSeconds(1))),
          DeleteCondition(size = Some(11)),
          DeleteCondition(etag, Some(time), Some(11)))
        _ <- f.insert("gone", IndexEntries.tombstone(UUID.randomUUID(), 1))
        entries <- Future.traverse(List("kept", "gone"))(f.stored)
        refused <- Future.traverse(failing)(c => f.store.delete(deleteIf("kept", c)).failed)
        missing <- Future.traverse(for key <- List("absent", "gone"); c <- matching ++ failing yield (key, c)):
          (key, c) => f.store.delete(deleteIf(key, c))
        entriesAfter <- Future.traverse(List("kept", "gone"))(f.stored)
        absentAfter <- f.stored("absent")
        queuedAfterRefusals <- f.queued
        // The object is deleted under each condition that holds, and put back with the time those conditions name
        value = IndexValue().withEntry(entries.head.get._1.getEntry)
        deleted <- Future.traverse(matching.zipWithIndex): (c, i) =>
          for
            _ <- f.insert(s"k-$i", value)
            result <- f.store.delete(deleteIf(s"k-$i", c))
            _ <- tombstoneAt(f, s"k-$i")
          yield
            result
        queue <- f.queued
      yield
        forAll(refused)(_ shouldBe a [S3Error.PreconditionFailed])
        forAll(missing)(_ shouldBe DeleteResult())
        entriesAfter shouldBe entries
        absentAfter shouldBe None
        queuedAfterRefusals shouldBe empty
        deleted shouldBe matching.map(_ => DeleteResult())
        purges(queue).size shouldBe matching.size

  atest("a conditional delete racing an overwrite is judged on what it finds"):
    audited: _ =>
      val old = bytesOf(10, 1)
      val others = bytesOf(20, 2)

      /** A delete of `key` under `condition`, the object another request's PUT replaces between the read the condition
        * is judged on and the index write: its outcome and how many index writes it made
        */
      def raced(f: Fixture, key: String, condition: DeleteCondition): Future[(Try[DeleteResult], Int)] =
        val writes = new AtomicInteger
        val store = new ObjectStore(f.gateway, f.buckets):
          override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                                    (using Transaction) =
            val before =
              if writes.incrementAndGet() == 1 then f.store.put(putRequest(key, others)).map(_ => ())
              else Future.unit
            before.flatMap(_ => super.indexWrite(name, record, insert))
        for
          _ <- f.store.put(putRequest(key, old))
          outcome <- store.delete(deleteIf(key, condition)).transform(Success(_))
        yield
          (outcome, writes.get)

      for
        f <- setup()
        (lost, lostWrites) <- raced(f, "lost", DeleteCondition(etag = Some(hex(md5(old)))))
        (_, read) <- getBytes(f, "lost")
        queuedAfterLost <- f.queued
        (any, anyWrites) <- raced(f, "any", DeleteCondition(etag = Some("*")))
        _ <- tombstoneAt(f, "any")
      yield
        lost.failed.get shouldBe a [S3Error.PreconditionFailed]
        lostWrites shouldBe 1
        read shouldBe others
        queuedAfterLost shouldBe empty
        any shouldBe Success(DeleteResult())
        anyWrites shouldBe 2

  atest("a DELETE reported Unknown succeeds and queues once"):
    audited: _ =>
      val deleteId = UUID.randomUUID()
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(10)))
        _ <- nextCommitReportedUnknown()
        result <- f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "k"), deleteId)
        tombstone <- tombstoneAt(f, "k")
        queue <- f.queued
      yield
        net.pendingUnknownCommits shouldBe 0
        result shouldBe DeleteResult()
        IndexEntries.tombstone(deleteId, tombstone.deletedMillis).getTombstone shouldBe tombstone
        queue.size shouldBe 1
        purges(queue).size shouldBe 1

  atest("a conditional delete reported Unknown: committed answers success; its key since replaced fails " +
    "InternalError; the same without a condition succeeds"):
    audited: _ =>
      val old = bytesOf(10, 1)
      val others = bytesOf(20, 2)
      val condition = Some(DeleteCondition(etag = Some(hex(md5(old)))))

      /** A delete of `key` that commits but is reported Unknown, `beforeRecognition` run before its retry's read: its
        * outcome, once checked that it was recognised once
        */
      def unknownDelete(f: Fixture, key: String, condition: Option[DeleteCondition])
                       (beforeRecognition: => Future[Any]): Future[Try[DeleteResult]] =
        val recognitions = new AtomicInteger
        val store = new ObjectStore(f.gateway, f.buckets):
          override private[objects] def recognisedDelete(name: String, record: BucketRecord, key: String,
                                                         writeId: UUID) =
            recognitions.incrementAndGet()
            beforeRecognition.flatMap(_ => super.recognisedDelete(name, record, key, writeId))
        for
          _ <- f.store.put(putRequest(key, old))
          _ <- nextCommitReportedUnknown()
          outcome <- store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key, condition = condition))
            .transform(Success(_))
        yield
          net.pendingUnknownCommits shouldBe 0
          recognitions.get shouldBe 1
          outcome

      for
        f <- setup()
        committed <- unknownDelete(f, "committed", condition)(Future.unit)
        _ <- tombstoneAt(f, "committed")
        replaced <- unknownDelete(f, "replaced", condition)(f.store.put(putRequest("replaced", others)))
        (_, replacedRead) <- getBytes(f, "replaced")
        plain <- unknownDelete(f, "plain", None)(f.store.put(putRequest("plain", others)))
        (_, plainRead) <- getBytes(f, "plain")
      yield
        committed shouldBe Success(DeleteResult())
        replaced.failed.get shouldBe a [S3Error.InternalError]
        replacedRead shouldBe others
        plain shouldBe Success(DeleteResult())
        plainRead shouldBe others

  /** Puts `old` at `key` and deletes it under `condition`, the first `unsent` attempts failing Unknown, never sent;
    * `afterRecognition` runs between the recognition of the last of them as not committed and the next attempt
    */
  private def deleteUnsent(f: Fixture, key: String, old: Array[Byte], condition: Option[DeleteCondition],
                           unsent: Int = 1)
                          (afterRecognition: => Future[Any]): Future[Try[DeleteResult]] =
    val writes = new AtomicInteger
    val recognitions = new AtomicInteger
    val store = new ObjectStore(f.gateway, f.buckets):
      override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                                (using Transaction) =
        if writes.incrementAndGet() <= unsent then Future.failed(unknown())
        else super.indexWrite(name, record, insert)
      override private[objects] def recognisedDelete(name: String, record: BucketRecord, key: String,
                                                     writeId: UUID) =
        super.recognisedDelete(name, record, key, writeId).flatMap: found =>
          if recognitions.incrementAndGet() == unsent then
            found shouldBe a [DeleteRecognition.NotCommitted]
            afterRecognition.map(_ => found)
          else
            Future.successful(found)
    for
      _ <- f.store.put(putRequest(key, old))
      outcome <- store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key, condition = condition))
        .transform(Success(_))
    yield
      outcome

  /** What an attempt at a delete does that commits only now */
  private def commitLate(f: Fixture, key: String): Future[Unit] =
    f.rewrite(key, IndexEntries.tombstone(UUID.randomUUID(), 1).toByteArray)

  atest("a conditional delete that fails Unknown without committing is tried again, and never on another object"):
    audited: _ =>
      val old = bytesOf(10, 1)
      val others = bytesOf(20, 2)
      val condition = Some(DeleteCondition(etag = Some(hex(md5(old)))))
      for
        f <- setup()
        alone <- deleteUnsent(f, "alone", old, condition)(Future.unit)
        _ <- tombstoneAt(f, "alone")
        lost <- deleteUnsent(f, "lost", old, condition)(f.store.put(putRequest("lost", others)))
        (_, lostRead) <- getBytes(f, "lost")
      yield
        alone shouldBe Success(DeleteResult())
        lost.failed.get shouldBe a [S3Error.InternalError]
        lostRead shouldBe others

  atest("a DELETE of unknown outcome that commits only after its recognition leaves an object written since"):
    audited: _ =>
      val old = bytesOf(10, 1)
      val others = bytesOf(20, 2)

      def committedLate(f: Fixture, key: String, condition: Option[DeleteCondition]): Future[Try[DeleteResult]] =
        deleteUnsent(f, key, old, condition):
          commitLate(f, key).flatMap(_ => f.store.put(putRequest(key, others)))

      for
        f <- setup()
        plain <- committedLate(f, "plain", None)
        (_, plainRead) <- getBytes(f, "plain")
        conditional <- committedLate(f, "conditional", Some(DeleteCondition(etag = Some(hex(md5(old))))))
        (_, conditionalRead) <- getBytes(f, "conditional")
      yield
        plain shouldBe Success(DeleteResult())
        plainRead shouldBe others
        conditional.failed.get shouldBe a [S3Error.InternalError]
        conditionalRead shouldBe others

  atest("a DELETE with two attempts of unknown outcome, the first committing after the second recognition, leaves an " +
    "object written since"):
    audited: _ =>
      val old = bytesOf(10, 1)
      val others = bytesOf(20, 2)
      for
        f <- setup()
        result <- deleteUnsent(f, "k", old, None, unsent = 2):
          commitLate(f, "k").flatMap(_ => f.store.put(putRequest("k", others)))
        (_, read) <- getBytes(f, "k")
      yield
        result shouldBe Success(DeleteResult())
        read shouldBe others

  atest("a DELETE of unknown outcome whose bucket is deleted after its recognition succeeds"):
    audited: _ =>
      val old = bytesOf(10, 1)
      val others = bytesOf(20, 2)
      val condition = Some(DeleteCondition(etag = Some(hex(md5(old)))))

      def deleteBucket(f: Fixture): Future[Unit] =
        commitLate(f, "k").flatMap(_ => f.buckets.delete(Bucket, f.gateway, Authorize.Always))

      for
        f <- setup()
        recreated <- deleteUnsent(f, "k", old, condition):
          for
            _ <- deleteBucket(f)
            _ <- f.buckets.create(Bucket, Owner)
            _ <- f.store.put(putRequest("k", others))
          yield ()
        (_, read) <- getBytes(f, "k")
        gone <- deleteUnsent(f, "k", old, condition)(deleteBucket(f))
      yield
        recreated shouldBe Success(DeleteResult())
        read shouldBe others
        gone shouldBe Success(DeleteResult())

  atest("a set-aside DELETE goes by the uncertain attempt it takes over"):
    audited: _ =>
      val bytes = bytesOf(10, 1)
      val others = bytesOf(20, 2)
      val any = Some(DeleteCondition(etag = Some("*")))

      def takenOver(f: Fixture, key: String, condition: Option[DeleteCondition], record: BucketRecord,
                    writeId: UUID): Future[Try[DeleteResult]] =
        f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key, condition = condition), UUID.randomUUID(),
          new AccessCheck(Authorize.Always), Some(UncertainDelete(record, writeId))).transform(Success(_))

      for
        f <- setup()
        record <- f.record
        _ <- f.store.put(putRequest("same", bytes))
        sameId <- f.entry("same").map(IndexEntries.writeId)
        same <- takenOver(f, "same", None, record, sameId)
        _ <- tombstoneAt(f, "same")
        _ <- f.store.put(putRequest("k", bytes))
        firstId <- f.entry("k").map(IndexEntries.writeId)
        plain <- takenOver(f, "k", None, record, UUID.randomUUID())
        (_, plainRead) <- getBytes(f, "k")
        conditional <- takenOver(f, "k", any, record, UUID.randomUUID())
        (_, conditionalRead) <- getBytes(f, "k")
        _ <- f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "k"))
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        _ <- f.buckets.create(Bucket, Owner)
        _ <- f.store.put(putRequest("k", others))
        // A condition, which would fail had the new bucket's object been taken for a replacement
        recreated <- takenOver(f, "k", any, record, firstId)
        (_, recreatedRead) <- getBytes(f, "k")
      yield
        same shouldBe Success(DeleteResult())
        plain shouldBe Success(DeleteResult())
        plainRead shouldBe bytes
        conditional.failed.get shouldBe a [S3Error.InternalError]
        conditionalRead shouldBe bytes
        recreated shouldBe Success(DeleteResult())
        recreatedRead shouldBe others

  atest("a delete of a damaged entry, whose write id reads as zeros, is recognised after an unknown outcome"):
    audited: _ =>
      val garbage = Array[Byte](-1, -1)
      val others = bytesOf(20, 2)

      /** A delete of the damaged entry at `key` whose first attempt fails Unknown, never sent if `lost`, else
        * committed; `beforeRecognition` runs before its retry's read. What it recognised, and how many attempts it made
        */
      def delete(f: Fixture, key: String, lost: Boolean)(beforeRecognition: => Future[Any])
          : Future[(List[DeleteRecognition], Int)] =
        val writes = new AtomicInteger
        @volatile var recognised = List.empty[DeleteRecognition]
        val store = new ObjectStore(f.gateway, f.buckets):
          override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                                    (using Transaction) =
            if writes.incrementAndGet() == 1 && lost then Future.failed(unknown())
            else super.indexWrite(name, record, insert)
          override private[objects] def recognisedDelete(name: String, record: BucketRecord, key: String,
                                                         writeId: UUID) =
            writeId shouldBe new UUID(0, 0)
            beforeRecognition.flatMap(_ => super.recognisedDelete(name, record, key, writeId)).map: found =>
              recognised = recognised :+ found
              found
        for
          _ <- f.store.put(putRequest(key, bytesOf(10)))
          _ <- f.rewrite(key, garbage)
          _ <- if lost then Future.unit else nextCommitReportedUnknown()
          _ <- store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key))
        yield
          net.pendingUnknownCommits shouldBe 0
          (recognised, writes.get)

      for
        f <- setup()
        committed <- delete(f, "committed", lost = false)(Future.unit)
        _ <- tombstoneAt(f, "committed")
        lost <- delete(f, "lost", lost = true)(Future.unit)
        _ <- tombstoneAt(f, "lost")
        replaced <- delete(f, "replaced", lost = true)(f.store.put(putRequest("replaced", others)))
        (_, replacedRead) <- getBytes(f, "replaced")
      yield
        committed shouldBe (List(DeleteRecognition.Gone), 1)
        lost._1 should matchPattern { case List(_: DeleteRecognition.NotCommitted) => }
        lost._2 shouldBe 2
        replaced shouldBe (List(DeleteRecognition.Replaced), 1)
        replacedRead shouldBe others

  atest("a bucket holding only tombstones deletes"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(10)))
        _ <- f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "k"))
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        gone <- f.buckets.getUnchecked(Bucket)
      yield
        gone shouldBe None

  atest("deleteMany answers 50 mentions of one key with 50 successes, in order"):
    audited: _ =>
      val ids = Vector.fill(50)(ObjectIdentifier("k"))
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(10)))
        results <- f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket, ids))
        _ <- tombstoneAt(f, "k")
        queue <- f.queued
      yield
        results shouldBe ids.map(_ -> Right(DeleteResult()))
        queue.size shouldBe 1

  atest("deleteMany answers a key's failure as its Left, in order, while the other keys are deleted"):
    audited: _ =>
      val keys = Vector("a", "refused", "b", "broken", "c")
      for
        f <- setup()
        _ <- keys.foldLeft(Future.unit)((prev, key) => prev.flatMap(_ => f.store.put(putRequest(key, bytesOf(10))))
          .map(_ => ()))
        // One key fails with an S3Error, one with another failure, in every batch and when it is set aside
        store = new ObjectStore(f.gateway, f.buckets):
          override private[objects] def bulkDelete = new BulkDelete(f.gateway, f.buckets, this):
            override private[amoebas3] def prepared(keys: Seq[String]) =
              if keys.contains("broken") then Future.failed(new IllegalStateException("broken")) else Future.unit
          override private[objects] def delete(request: DeleteObjectRequest, deleteId: UUID, check: AccessCheck,
                                               uncertain: Option[UncertainDelete]) =
            if request.key == "broken" then Future.failed(new IllegalStateException("broken"))
            else super.delete(request, deleteId, check, uncertain)
        authorize = (id: ObjectIdentifier) =>
          if id.key == "refused" then (_: BucketAccess) => Left(S3Error.AccessDenied()) else Authorize.Always
        results <- store.deleteMany(DeleteObjectsRequest(authorize, Bucket, keys.map(ObjectIdentifier(_))))
        tombstones <- Future.sequence(List("a", "b", "c").map(tombstoneAt(f, _)))
        kept <- Future.sequence(List("refused", "broken").map(f.entry))
      yield
        results.map(_._1.key) shouldBe keys
        results.map(_._2) shouldBe Vector(Right(DeleteResult()), Left(S3Error.AccessDenied()), Right(DeleteResult()),
          Left(S3Error.InternalError()), Right(DeleteResult()))
        tombstones.size shouldBe 3
        kept.size shouldBe 2

  atest("deleteMany passes each identifier's condition"):
    audited: _ =>
      val bytes = bytesOf(10)
      val holds = Some(DeleteCondition(etag = Some(hex(md5(bytes))), size = Some(10)))
      val fails = Some(DeleteCondition(size = Some(11)))
      val ids = Vector(ObjectIdentifier("a", condition = holds), ObjectIdentifier("b", condition = fails),
        ObjectIdentifier("absent", condition = fails), ObjectIdentifier("c"))
      for
        f <- setup()
        _ <- Future.traverse(List("a", "b", "c"))(key => f.store.put(putRequest(key, bytes)))
        results <- f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket, ids))
        _ <- tombstoneAt(f, "a")
        _ <- f.entry("b")
        _ <- tombstoneAt(f, "c")
      yield
        results.map(_._1) shouldBe ids
        results.map(_._2.isRight) shouldBe Vector(true, false, true, true)
        results(1)._2.left.toOption.get shouldBe a [S3Error.PreconditionFailed]

  atest("deleteMany with a versionId deletes nothing"):
    audited: _ =>
      val ids = Vector(ObjectIdentifier("a"), ObjectIdentifier("b", Some("v1")))
      for
        f <- setup()
        _ <- f.store.put(putRequest("a", bytesOf(10)))
        err <- f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, Bucket, ids)).failed
        noBucket <- f.store.deleteMany(DeleteObjectsRequest(_ => Authorize.Always, "no-bucket",
          Vector(ObjectIdentifier("a")))).failed
        _ <- f.entry("a")
      yield
        err shouldBe a [S3Error.NotImplemented]
        noBucket shouldBe S3Error.NoSuchBucket("no-bucket")

  atest("a DELETE whose index write finds its live bucket's tree gone (a stale read) tries again and succeeds"):
    audited: _ =>
      val writes = new AtomicInteger
      for
        f <- setup()
        _ <- f.store.put(putRequest("k", bytesOf(10)))
        store = new ObjectStore(f.gateway, f.buckets):
          override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                                    (using Transaction) =
            if writes.incrementAndGet() == 1 then Future.failed(HostEntryGone(Buckets.registryKey(name)))
            else super.indexWrite(name, record, insert)
        result <- store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "k"))
        _ <- tombstoneAt(f, "k")
        queue <- f.queued
      yield
        writes.get shouldBe 2
        result shouldBe DeleteResult()
        queue.size shouldBe 1

  atest("a range of a single-segment object is asked of readSegment as that range, the whole as the whole"):
    audited: _ =>
      for
        f <- setup()
        segmentSize <- f.record.flatMap(f.store.segmentSize)
        bytes = bytesOf(segmentSize, 3)
        _ <- f.store.put(putRequest("large", bytes))
        reads = new java.util.concurrent.ConcurrentLinkedQueue[(Int, Int, Int)]
        store = new ObjectStore(f.gateway, f.buckets):
          override private[amoebas3] def readSegment(pointer: DataObjectPointer, offset: Int, length: Int,
                                                     segmentBytes: Int): Future[ByteBuffer] =
            reads.add((offset, length, segmentBytes))
            super.readSegment(pointer, offset, length, segmentBytes)
        data <- store.get(GetObjectRequest(Authorize.Always, Bucket, "large", _ => Right(Some(ByteRange(1000, 1999)))))
        ranged <- readAll(data.body)
        whole <- store.get(GetObjectRequest(Authorize.Always, Bucket, "large"))
        wholeBytes <- readAll(whole.body)
      yield
        ranged shouldBe bytes.slice(1000, 2000)
        wholeBytes shouldBe bytes
        reads.toArray.toList shouldBe List((1000, 1000, segmentSize), (0, segmentSize, segmentSize))

  atest("a plain object, inline, of one segment or of a tree, lists no parts"):
    audited: _ =>
      for
        f <- setup()
        segmentSize <- f.record.flatMap(f.store.segmentSize)
        listed <- List(0, 10, 4097, segmentSize + 1).foldLeft(Future.successful(List.empty[Any])): (done, n) =>
          for
            acc <- done
            info <- f.store.put(putRequest(s"object-$n", bytesOf(n)))
            page <- f.store.listParts(ListObjectPartsRequest(Authorize.Always, Bucket, s"object-$n"))
          yield
            acc :+ (page == ListObjectPartsResult(info, Vector.empty, truncated = false))
      yield
        listed shouldBe List.fill(4)(true)

  atest("a damaged entry is deleted and overwritten like an object, its data left; a read of it fails"):
    audited: _ =>
      val small = bytesOf(10)
      val segment = bytesOf(4096 + 1)
      def entryWith(change: IndexValue.ObjectEntry => IndexValue.ObjectEntry): Array[Byte] =
        IndexValue().withEntry(change(IndexValue.ObjectEntry(
          size = 1,
          md5 = ByteString.copyFrom(new Array[Byte](16)),
          writeId = ByteString.copyFrom(new Array[Byte](16)),
          data = IndexValue.ObjectEntry.Data.Inline(ByteString.copyFrom(Array[Byte](1)))))).toByteArray
      val damages = List(
        "garbage" -> Array[Byte](-1, -1),
        "nothing" -> Array.emptyByteArray,
        "no data" -> entryWith(_.copy(data = IndexValue.ObjectEntry.Data.Empty)),
        "bad pointer" -> entryWith(_.withSegment(ByteString.copyFrom(Array[Byte](1)))),
        "bad root pointer" -> entryWith(_.withRootObject(ByteString.copyFrom(Array[Byte](1)))),
        "unknown checksum" -> entryWith(_.withChecksum(PbChecksum(algorithm = "none"))))
      for
        f <- setup()
        results <- damages.foldLeft(Future.successful(List.empty[(String, Any)])): (done, damage) =>
          val (key, bytes) = damage
          for
            acc <- done
            _ <- f.store.put(putRequest(key, small))
            _ <- f.rewrite(key, bytes)
            _ <- f.store.get(GetObjectRequest(Authorize.Always, Bucket, key)).failed
            refused <- f.store.put(putRequest(key, small)
              .copy(precondition = Some(WritePrecondition.IfNoneMatch))).failed
            _ <- f.store.put(putRequest(key, small))
            inline <- getBytes(f, key).map(_._2)
            _ <- f.rewrite(key, bytes)
            _ <- f.store.put(putRequest(key, segment))
            large <- getBytes(f, key).map(_._2)
            // Leaks the segment
            _ <- f.rewrite(key, bytes)
            _ <- f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key))
            _ <- tombstoneAt(f, key)
          yield
            acc :+ (key -> (refused.isInstanceOf[S3Error.PreconditionFailed],
              inline.toSeq == small.toSeq, large.toSeq == segment.toSeq))
        freed <- f.freed
        list <- f.store.list(ListObjectsRequest(Authorize.Always, Bucket))
      yield
        results shouldBe damages.map((key, _) => key -> (true, true, true))
        freed shouldBe empty
        list.objects shouldBe empty
