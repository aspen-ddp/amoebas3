package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{BucketDeletionTask, BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue, PartRecord}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, RootObjects, SmallTreeStore, VersionId, Versions}
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.amoebas3.uploads.{UploadKeys, UploadRecords, Uploads}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.{AbortUploadRequest, Authorize, CompleteUploadRequest, CompletedPart,
  CreateUploadRequest, DeleteObjectRequest, PutObjectRequest, UploadPartRequest}
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{Root, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectPointer, Value}

import com.google.protobuf.ByteString

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.Future
import scala.jdk.CollectionConverters.*
import scala.util.Random

class FreeBucketSuite extends AmoebaS3Suite with CleanupFixtures:

  private val Bucket = "bucket-a"
  /** Segments of 1 MiB, so a part of a few MiB is a tree of several segments */
  private val MiB = 1 << 20
  /** Above the inline limit: a part or object of this size is one segment */
  private val Small = 4096 + 1
  /** A few entries to a node of a tree of segments */
  private val NodeSize = 256
  private val Grace = GatewayConfig("s3-test", UUID.randomUUID()).dataGracePeriod.toMillis
  /** Past every due time of the bucket's cleanups */
  private val Later = Grace + IndexEntries.TombstonePurgeDelay.toMillis

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry):
    val store = new SmallTreeStore(gateway, buckets, MiB, NodeSize)
    val uploads = new Uploads(gateway, buckets, store)

    /** The drainer's clock */
    @volatile var now: Long = System.currentTimeMillis()

    def drainer(handlers: Option[CleanupHandlers] = None): CleanupDrainer =
      CleanupDrainer.create(gateway, buckets, () => now, handlers)

    def record: Future[BucketRecord] = buckets.getUnchecked(Bucket).map(_.get)

    def freeBuckets: Future[List[(Long, CleanupEntry.FreeBucket)]] =
      queued(gateway).map(_.collect { case (due, CleanupEntry(CleanupEntry.Entry.FreeBucket(b), _)) => (due, b) })

  private def setup(): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID(), repackMinSavings = 100))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      Fixture(started, buckets)

  private def bytesOf(n: Int, seed: Int): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  private def md5(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("MD5").digest(bytes)

  private def put(f: Fixture, key: String, bytes: Array[Byte]): Future[Unit] =
    f.store.put(PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
      Future.successful(BodyDigests(bytes.length, md5(bytes), None)), Owner)).map(_ => ())

  private def delete(f: Fixture, key: String): Future[Unit] =
    f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key)).map(_ => ())

  /** A new upload of `key` with parts of the sizes given, part n of seed n; its id and the parts' etags */
  private def uploaded(f: Fixture, key: String, sizes: Seq[Int]): Future[(String, Vector[CompletedPart])] =
    for
      info <- f.uploads.create(CreateUploadRequest(Authorize.Always, Bucket, key, Owner))
      parts <- sizes.zipWithIndex.foldLeft(Future.successful(Vector.empty[CompletedPart])): (done, si) =>
        val (size, i) = si
        val b = bytesOf(size, i + 1)
        done.flatMap: acc =>
          f.uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, key, info.uploadId, i + 1, b.length,
            ByteStream(b), Future.successful(BodyDigests(b.length, md5(b), None))))
            .map(p => acc :+ CompletedPart(p.partNumber, p.etag))
    yield
      (info.uploadId, parts)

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

  /** The objects of the index entry of `key` */
  private def objectOf(f: Fixture, key: String): Future[List[ObjectPointer]] =
    f.record.flatMap: r =>
      f.buckets.indexTree(Bucket, r).get(IndexEntries.indexKey(key)).flatMap: held =>
        entryObjects(IndexEntries.parse(held.get.value.bytes).getEntry)

  /** Every part record's objects in the bucket's uploads tree, as `walked` found it */
  private def partsData(walked: Walked): Future[List[ObjectPointer]] =
    val parts = walked.entries.filter((k, _) => UploadKeys.isPartKey(k)).map((_, v) => UploadRecords.parsePart(v.bytes))
    Future.traverse(parts)(partObjects).map(_.flatten)

  private def allProvenDeleted(pointers: Seq[ObjectPointer]): Future[List[Boolean]] =
    Future.traverse(pointers.toList)(provenDeleted(client, _))

  /** The bucket's index and uploads trees, walked from the roots its queued FreeBucket names */
  private def trees(b: CleanupEntry.FreeBucket): Future[(Walked, Walked)] =
    for
      index <- walk(client, Root(client, b.indexRoot.toByteArray))
      uploads <- walk(client, Root(client, b.uploadsRoot.toByteArray))
    yield (index, uploads)

  atest("a deleted bucket's trees, part data, state and settings objects are freed"):
    audited: _ =>
      for
        f <- setup()
        (_, _) <- uploaded(f, "live", Seq(2 * MiB + 1, Small))
        (aborted, _) <- uploaded(f, "aborted", Seq(Small, 3 * MiB + 5))
        _ <- f.uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, "aborted", aborted))
        _ <- put(f, "one", bytesOf(Small, 10))
        _ <- put(f, "two", bytesOf(2 * MiB + 7, 11))
        _ <- delete(f, "one")
        _ <- delete(f, "two")
        record <- f.record
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        frees <- f.freeBuckets
        (index, uploads) <- trees(frees.head._2)
        data <- partsData(uploads)
        _ <- waitForTransactionsToComplete()
        _ = f.now = System.currentTimeMillis() + Later
        _ <- f.drainer().drainOnce()
        freed <- allProvenDeleted(data ++ index.nodes ++ uploads.nodes :+ Buckets.stateObject(record) :+
          Buckets.settingsObject(record))
        queue <- queued(f.gateway)
      yield
        frees.size shouldBe 1
        // Each part: the live upload's tree and segment, the aborted one's segment and tree
        data.size should be > 8
        index.entries.map((_, v) => IndexEntries.parse(v.bytes).value.isTombstone) shouldBe List(true, true)
        index.nodes should not be empty
        uploads.nodes should not be empty
        freed should contain only true
        queue shouldBe empty

  atest("a FreeBucket whose settings pointer is damaged frees the rest"):
    audited: _ =>
      for
        f <- setup()
        record <- f.record
        damaged = record.withSettingsObject(ByteString.copyFrom(Array[Byte](1, 2, 3)))
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: writes a fixed value under a key nothing else writes")
          f.gateway.service.tree(ServiceTree.Buckets, settled = false)
            .prepareUpdates(List(TKVLInsert(Buckets.registryKey(Bucket), Value(damaged.toByteArray))), Nil)
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        _ <- waitForTransactionsToComplete()
        _ = f.now = System.currentTimeMillis() + Later
        _ <- f.drainer().drainOnce()
        stateFreed <- provenDeleted(client, Buckets.stateObject(record))
        queue <- queued(f.gateway)
      yield
        stateFreed shouldBe true
        queue shouldBe empty

  atest("FreeBucket falls due dataGracePeriod after the removal"):
    for
      f <- setup()
      before = System.currentTimeMillis()
      _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
      after = System.currentTimeMillis()
      frees <- f.freeBuckets
    yield
      val delay = BucketDeletionTask.FreeBucketDelay.toMillis.max(Grace)
      delay shouldBe Grace
      frees.size shouldBe 1
      frees.head._1 should (be >= before + delay and be <= after + delay)

  atest("a completed upload's taken segments are not freed early"):
    audited: _ =>
      for
        f <- setup()
        (id, parts) <- uploaded(f, "k", Seq(5 * MiB + 1000, 2 * MiB + 3))
        record <- f.record
        partData <- Future.traverse((1 to 2).toList): n =>
          f.buckets.uploadsTree(Bucket, record).get(UploadKeys.partKey(UploadKeys.parseId(id).get, n))
            .flatMap(held => partObjects(UploadRecords.parsePart(held.get.value.bytes)))
        _ <- f.uploads.complete(CompleteUploadRequest(Authorize.Always, Bucket, "k", id, parts))
        objectData <- objectOf(f, "k")
        _ <- delete(f, "k")
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        _ <- waitForTransactionsToComplete()
        all = (partData.flatten ++ objectData).distinct
        _ = f.now = System.currentTimeMillis() + BucketDeletionTask.FreeBucketDelay.toMillis
        _ <- f.drainer().drainOnce()
        early <- allProvenDeleted(objectData)
        remainders <- queued(f.gateway).map(_.collect:
          case (_, CleanupEntry(CleanupEntry.Entry.FreeUploadRemainder(r), _)) => r)
        _ = f.now = System.currentTimeMillis() + Later
        _ <- f.drainer().drainOnce()
        freed <- allProvenDeleted(all)
        queue <- queued(f.gateway)
      yield
        // The object took the parts' segments. The parts' own trees went with their records, before the bucket did
        objectData.size should be > 8
        early should contain only false
        // Dropped: the bucket is gone
        remainders shouldBe empty
        freed should contain only true
        queue shouldBe empty

  atest("FreeBucket interrupted and run again completes"):
    audited: _ =>
      @volatile var firstPass = true
      @volatile var calls = 0
      for
        f <- setup()
        (_, _) <- uploaded(f, "live", Seq(2 * MiB + 1, Small))
        _ <- put(f, "one", bytesOf(Small, 10))
        _ <- delete(f, "one")
        record <- f.record
        _ <- f.buckets.delete(Bucket, f.gateway, Authorize.Always)
        frees <- f.freeBuckets
        (index, uploads) <- trees(frees.head._2)
        data <- partsData(uploads)
        _ <- waitForTransactionsToComplete()
        failing = new CleanupHandlers(f.gateway, f.buckets):
          override private[cleanup] def freeRecordedTree(root: Array[Byte],
                                                         onEntry: (Key, ValueState) => Future[Unit]) =
            calls += 1
            // The uploads tree is freed first; the index tree's free fails
            if firstPass && calls == 2 then Future.failed(new Exception("test: interrupted"))
            else super.freeRecordedTree(root, onEntry)
        _ = f.now = System.currentTimeMillis() + Later
        _ <- f.drainer(Some(failing)).drainOnce()
        _ = firstPass = false
        between <- f.freeBuckets
        partsFreed <- allProvenDeleted(data ++ uploads.nodes)
        stateKept <- provenDeleted(client, Buckets.stateObject(record))
        _ <- f.drainer().drainOnce()
        freed <- allProvenDeleted(data ++ index.nodes ++ uploads.nodes :+ Buckets.stateObject(record))
        queue <- queued(f.gateway)
      yield
        between.size shouldBe 1
        partsFreed should contain only true
        stateKept shouldBe false
        freed should contain only true
        queue shouldBe empty

  atest("an object entry left in a deleted bucket: its data is freed at a count of 1, and kept with its count above"):
    audited: _ =>
      for
        f <- setup()
        _ <- put(f, "own", bytesOf(2 * MiB + 7, 1))
        _ <- put(f, "shared", bytesOf(2 * MiB + 7, 2))
        _ <- waitForTransactionsToComplete()
        own <- objectOf(f, "own")
        shared <- objectOf(f, "shared")
        root = KeyValueObjectPointer(shared.head.toArray)
        _ <- setCount(client, root, 2)
        record <- f.record
        // A bucket with objects is never deleted, so its FreeBucket is made here
        free = CleanupEntry(CleanupEntry.Entry.FreeBucket(CleanupEntry.FreeBucket(
          record.indexRoot, record.uploadsRoot, record.stateObject, record.settingsObject, record.versionsRoot)))
        _ <- new CleanupHandlers(f.gateway, f.buckets).handle(free, Finish.Nested)
        ownFreed <- allProvenDeleted(own)
        sharedFreed <- allProvenDeleted(shared)
        info <- RootObjects.read(client, root, client.settledReader)
        stateFreed <- provenDeleted(client, Buckets.stateObject(record))
        settingsFreed <- provenDeleted(client, Buckets.settingsObject(record))
      yield
        own.size should be > 3
        ownFreed should contain only true
        sharedFreed should contain only false
        info.count shouldBe 2
        stateFreed shouldBe true
        settingsFreed shouldBe true

  /** Moves the entry of each of `keys` from the index to the versions tree, and adds a marker and a damaged value
    * there. Yields the bucket's record since
    */
  private def archive(f: Fixture, keys: String*): Future[BucketRecord] =
    for
      record <- f.record
      index = f.buckets.indexTree(Bucket, record)
      held <- Future.traverse(keys)(key => index.get(IndexEntries.indexKey(key)).map(key -> _.get))
      entries = held.map((key, vs) => key -> Versions.archived(IndexEntries.parse(vs.value.bytes), 1).toByteArray) ++
        List("marked" -> Versions.marker(Owner, UUID.randomUUID(), 1).toByteArray, "damaged" -> Array[Byte](-1, -1))
      _ <- client.transact: tx =>
        given Transaction = tx
        for
          _ <- f.buckets.indexTree(Bucket, record, settled = false).prepareUpdates(Nil, Nil,
            deletesAtRevision = held.toList.map((key, vs) => IndexEntries.indexKey(key) -> vs.revision))
          inserts = entries.toList.map: (key, value) =>
            TKVLInsert(VersionId.treeKey(key, VersionId(1, 2)), Value(value))
          _ <- f.buckets.versionsTree(Bucket, record, settled = false).prepareUpdates(inserts, Nil)
        yield ()
      _ <- waitForTransactionsToComplete()
      now <- f.record
    yield now

  /** `f`, and the errors the cleanup package logs meanwhile */
  private def errorsDuring[A](f: => Future[A]): Future[(A, List[String])] =
    val errors = new ConcurrentLinkedQueue[String]
    val handler = scribe.handler.LogHandler(scribe.Level.Error)(r => errors.add(r.logOutput.plainText))
    LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.cleanup", handler)(f).map((_, errors.asScala.toList))

  atest("the versions tree's nodes and the data its entries name are freed"):
    audited: _ =>
      for
        f <- setup()
        _ <- put(f, "inline", bytesOf(5, 1))
        _ <- put(f, "segment", bytesOf(Small, 2))
        _ <- put(f, "tree", bytesOf(2 * MiB + 7, 3))
        _ <- waitForTransactionsToComplete()
        segment <- objectOf(f, "segment")
        tree <- objectOf(f, "tree")
        record <- archive(f, "inline", "segment", "tree")
        versions <- walk(client, Root(client, record.versionsRoot.toByteArray))
        // A bucket with versions is never deleted, so its FreeBucket is made here
        free = CleanupEntry(CleanupEntry.Entry.FreeBucket(CleanupEntry.FreeBucket(
          record.indexRoot, record.uploadsRoot, record.stateObject, record.settingsObject, record.versionsRoot)))
        (_, errors) <- errorsDuring(new CleanupHandlers(f.gateway, f.buckets).handle(free, Finish.Nested))
        freed <- allProvenDeleted(segment ++ tree ++ versions.nodes :+ Buckets.stateObject(record))
      yield
        versions.entries should have size 5
        // The damaged one
        errors.count(_.contains("versions tree")) shouldBe 1
        versions.nodes should not be empty
        (segment.size, tree.size > 3) shouldBe (1, true)
        freed should contain only true

  atest("a damaged versions root is logged and what it led to leaked: the rest of the deleted bucket is freed"):
    audited: _ =>
      for
        f <- setup()
        _ <- put(f, "segment", bytesOf(Small, 2))
        segment <- objectOf(f, "segment")
        record <- archive(f, "segment")
        free = CleanupEntry(CleanupEntry.Entry.FreeBucket(CleanupEntry.FreeBucket(record.indexRoot,
          record.uploadsRoot, record.stateObject, record.settingsObject, ByteString.copyFrom(Array[Byte](1, 2, 3)))))
        (_, errors) <- errorsDuring(new CleanupHandlers(f.gateway, f.buckets).handle(free, Finish.Nested))
        kept <- allProvenDeleted(segment)
        freed <- allProvenDeleted(List(Buckets.stateObject(record), Buckets.settingsObject(record)))
      yield
        errors.count(_.contains("versions root")) shouldBe 1
        kept shouldBe List(false)
        freed should contain only true

  atest("a deleted bucket of before there were versions trees is freed, and nothing is logged"):
    audited: _ =>
      for
        f <- setup()
        record <- f.record
        free = CleanupEntry(CleanupEntry.Entry.FreeBucket(CleanupEntry.FreeBucket(record.indexRoot,
          record.uploadsRoot, record.stateObject, record.settingsObject)))
        (_, errors) <- errorsDuring(new CleanupHandlers(f.gateway, f.buckets).handle(free, Finish.Nested))
        freed <- allProvenDeleted(List(Buckets.stateObject(record), Buckets.settingsObject(record)))
      yield
        errors shouldBe empty
        freed should contain only true

  atest("damaged part records and index entries are passed over: the rest of the deleted bucket is freed"):
    audited: _ =>
      val damaged = Value(Array[Byte](-1, -1))
      for
        f <- setup()
        (id, _) <- uploaded(f, "live", Seq(Small, 2 * MiB + 1, Small))
        record <- f.record
        uploadsTree = f.buckets.uploadsTree(Bucket, record)
        partKey = UploadKeys.partKey(UploadKeys.parseId(id).get, 1)
        held <- uploadsTree.get(partKey).map(_.get)
        lost <- partObjects(UploadRecords.parsePart(held.value.bytes))
        _ <- client.transact: tx =>
          given Transaction = tx
          f.buckets.uploadsTree(Bucket, record, settled = false).prepareUpdates(
            List(TKVLInsert(partKey, damaged, requiredRevision = Some(held.revision))), Nil)
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: an insert of a key never deleted")
          f.buckets.indexTree(Bucket, record, settled = false).prepareUpdates(
            List(TKVLInsert(IndexEntries.indexKey("damaged"), damaged)), Nil)
        data <- Future.traverse(List(2, 3)): n =>
          uploadsTree.get(UploadKeys.partKey(UploadKeys.parseId(id).get, n))
            .flatMap(part => partObjects(UploadRecords.parsePart(part.get.value.bytes)))
        current <- f.record
        // A damaged index entry counts as an object, so this bucket's FreeBucket is made here
        free = CleanupEntry.FreeBucket(current.indexRoot, current.uploadsRoot, current.stateObject,
          current.settingsObject, current.versionsRoot)
        (index, uploads) <- trees(free)
        _ <- new CleanupHandlers(f.gateway, f.buckets)
          .handle(CleanupEntry(CleanupEntry.Entry.FreeBucket(free)), Finish.Nested)
        freed <- allProvenDeleted(data.flatten ++ index.nodes ++ uploads.nodes :+ Buckets.stateObject(record))
        kept <- allProvenDeleted(lost)
      yield
        index.nodes should not be empty
        freed should contain only true
        // What a damaged record names is not known: it is leaked
        kept shouldBe List(false)
