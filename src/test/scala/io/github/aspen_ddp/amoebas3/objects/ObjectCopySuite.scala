package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.{AmoebaS3Suite, RetryCounters}
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketDeletionTask, BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.cleanup.{CleanupDrainer, CleanupFixtures, CleanupHandlers, Finish}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.amoebas3.tree.{EntryRootManager, HostEntryGone, RootField}
import io.github.aspen_ddp.amoebas3.uploads.Uploads
import io.github.aspen_ddp.asyncs3.body.{BodyDigests, ChecksumAlgorithm}
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.{ConflictingRequirements, InvalidObject, Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{ListNode, Root, TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{KeyOrdering, KeyValueObjectPointer, ObjectPointer, ObjectRevision,
  Value}
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDescription, TransactionId}

import com.google.protobuf.ByteString
import org.scalatest.Assertion

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.Random

object ObjectCopySuite:
  private val MiB = 1 << 20
  private val Segment = MiB
  /** Above the inline limit: one segment */
  private val Small = 4096 + 1

  /** The kinds of source: how its data is held, and what it is made of (`parts` of an upload, or one put) */
  private enum Kind(val name: String, val multipart: Boolean, val sizes: Seq[Int]):
    case Empty extends Kind("an empty object", false, Seq(0))
    case Inline extends Kind("an inline object", false, Seq(10))
    case OneSegment extends Kind("a one-segment object", false, Seq(Small))
    case Rooted extends Kind("a segmented object", false, Seq(2 * MiB + 5))
    case OnePart extends Kind("a multipart object of one segment", true, Seq(Small))
    case Uniform extends Kind("a uniform multipart object", true, Seq(5 * MiB, 5 * MiB, 3))
    case NonUniform extends Kind("a non-uniform multipart object", true, Seq(5 * MiB + 1000, 5 * MiB, 3))

    def rooted: Boolean = this == Rooted || this == Uniform || this == NonUniform

/** `ObjectStore.copy`: the entries it writes, the counts it leaves, and which objects of Aspen remain once the
  * cleanup queues have drained
  */
class ObjectCopySuite extends AmoebaS3Suite with CleanupFixtures:
  import ObjectCopySuite.*

  private val A = "bucket-a"
  private val B = "bucket-b"
  private val Copier = Stranger

  private val Original = ObjectMetadata(contentType = Some("text/plain"), user = Vector("a" -> "1"))
  private val Replacement = ObjectMetadata(contentType = Some("image/png"), user = Vector("b" -> "2"))

  override def testTimeout: FiniteDuration = 5.minutes

  /** Every gateway the test started */
  private var gateways = List.empty[Gateway]

  override def subFixtureTeardown(): Unit =
    gateways.foreach(_.stop())
    gateways = Nil

  /** A store of `Segment`-byte segments whose copies run `onRead` and `onPrepared` at their seams */
  private class Store(gateway: Gateway, buckets: BucketRegistry)
      extends SmallTreeStore(gateway, buckets, Segment, 256):
    val reads = new AtomicInteger
    val prepares = new AtomicInteger
    /** Given how many times the seam was reached, this one included */
    @volatile var onRead: Int => Future[Any] = _ => Future.unit
    @volatile var onPrepared: Int => Future[Any] = _ => Future.unit
    override private[objects] def copyRead(): Future[Unit] = onRead(reads.incrementAndGet()).map(_ => ())
    override private[objects] def copyPrepared(): Future[Unit] = onPrepared(prepares.incrementAndGet()).map(_ => ())

  /** `f` at the first call only */
  private def once(f: => Future[Any]): Int => Future[Any] = n => if n == 1 then f else Future.unit

  private def bytesOf(n: Int, seed: Int = 1): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  private def partsOf(kind: Kind, seed: Int = 1): Seq[Array[Byte]] =
    kind.sizes.zipWithIndex.map((n, i) => bytesOf(n, 100 * seed + i))

  private def digestsOf(bytes: Array[Byte]): BodyDigests =
    BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes),
      Some(ChecksumAlgorithm.SHA256 -> MessageDigest.getInstance("SHA-256").digest(bytes)))

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry):
    val store = new Store(gateway, buckets)
    val uploads = new Uploads(gateway, buckets, store)

    def put(bucket: String, key: String, bytes: Array[Byte], metadata: ObjectMetadata = Original): Future[ObjectInfo] =
      store.put(PutObjectRequest(Authorize.Always, bucket, key, bytes.length, ByteStream(bytes),
        Future.successful(digestsOf(bytes)), Owner, metadata))

    /** An object of `kind` at `key` */
    def make(kind: Kind, bucket: String, key: String, seed: Int = 1): Future[ObjectInfo] =
      val parts = partsOf(kind, seed)
      if !kind.multipart then
        put(bucket, key, parts.head)
      else
        for
          created <- uploads.create(CreateUploadRequest(Authorize.Always, bucket, key, Owner, Original,
            Some(ChecksumAlgorithm.SHA256), Some(ChecksumType.Composite)))
          sent <- parts.zipWithIndex.foldLeft(Future.successful(Vector.empty[CompletedPart])):
            case (done, (bytes, i)) =>
              for
                acc <- done
                p <- uploads.uploadPart(UploadPartRequest(Authorize.Always, bucket, key, created.uploadId, i + 1,
                  bytes.length, ByteStream(bytes), Future.successful(digestsOf(bytes))))
              yield acc :+ CompletedPart(p.partNumber, p.etag, p.checksum.map(_.base64))
          info <- uploads.complete(CompleteUploadRequest(Authorize.Always, bucket, key, created.uploadId, sent))
        yield info

    def delete(bucket: String, key: String): Future[Unit] =
      store.delete(DeleteObjectRequest(Authorize.Always, bucket, key)).map(_ => ())

    def read(bucket: String, key: String, range: Option[ByteRange] = None, partNumber: Option[Int] = None)
        : Future[(ObjectData, Array[Byte])] =
      for
        data <- store.get(GetObjectRequest(Authorize.Always, bucket, key, _ => Right(range), partNumber = partNumber))
        bytes <- ByteStream.readAll(data.body, 32L * MiB)
      yield (data, bytes)

    /** Whether `key` reads whole as `bytes`, with `info` */
    def holds(bucket: String, key: String, info: ObjectInfo, bytes: Array[Byte]): Future[Assertion] =
      read(bucket, key).map: (data, got) =>
        withClue(s"$bucket/$key: "):
          data.info shouldBe info
          // Not printed: megabytes
          got.sameElements(bytes) shouldBe true

    def entry(bucket: String, key: String): Future[IndexValue.ObjectEntry] =
      store.readHeld(bucket, key, new AccessCheck(Authorize.Always)).map(_.entry)

    def root(bucket: String, key: String): Future[KeyValueObjectPointer] =
      entry(bucket, key).map(IndexEntries.rootObject(_).get)

    /** The references the root object of `key` counts; `None` without one */
    def count(bucket: String, key: String): Future[Option[Long]] =
      entry(bucket, key).map(IndexEntries.rootObject).flatMap:
        case None => Future.successful(None)
        case Some(root) => countOf(root).map(Some(_))

    /** Every object the data of `key` takes: its segment, or its root object, segments, nodes and part table */
    def objectsOf(bucket: String, key: String): Future[List[ObjectPointer]] =
      entry(bucket, key).flatMap: e =>
        IndexEntries.rootObject(e) match
          case None => Future.successful(IndexEntries.segment(e).toList)
          case Some(root) =>
            for
              _ <- waitForTransactionsToComplete()
              tree <- segmentTree(client, root)
              info <- RootObjects.read(client, root, client.settledReader)
            yield root :: tree.segments ++ tree.nodes ++ info.partTable

    def absent(bucket: String, key: String): Future[Assertion] =
      store.head(HeadObjectRequest(Authorize.Always, bucket, key)).failed.map(_ shouldBe S3Error.NoSuchKey(key))

    def markDeleting(bucket: String): Future[Unit] =
      for
        record <- buckets.getUnchecked(bucket).map(_.get)
        (_, revision) <- buckets.readState(record)
        _ <- client.transact: tx =>
          given Transaction = tx
          Buckets.prepareSetState(record, BucketDeletionTask.deleting(UUID.randomUUID()), revision)
          Future.unit
      yield ()

  private def countOf(root: KeyValueObjectPointer): Future[Long] =
    RootObjects.read(client, root, client.settledReader).map(_.count)

  private def startGateway(): Future[Gateway] =
    Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID(), repackMinSavings = 100)).map: started =>
      gateways = started :: gateways
      started

  private def setup(): Future[Fixture] =
    for
      service <- newService()
      started <- startGateway()
      buckets = new BucketRegistry(service)
      _ <- buckets.create(A, Owner)
      _ <- buckets.create(B, Owner)
    yield
      Fixture(started, buckets)

  private def request(from: (String, String), to: (String, String), metadata: Option[ObjectMetadata] = None,
                      selectSource: ObjectInfo => Either[S3Error, Unit] = _ => Right(()),
                      precondition: Option[WritePrecondition] = None): CopyObjectRequest =
    CopyObjectRequest(Authorize.Always, Authorize.Always, to._1, to._2, CopySource(from._1, from._2), Copier, metadata,
      selectSource, precondition)

  /** Passes over the queues of `of` at once, every entry due, until all are empty */
  private def drain(of: Gateway*)(using buckets: BucketRegistry): Future[Unit] =
    val start = System.currentTimeMillis() + 1.day.toMillis
    @volatile var now = start
    val drainers = of.map(CleanupDrainer.create(_, buckets, () => now))
    def round(left: Int): Future[Unit] =
      for
        _ <- waitForTransactionsToComplete()
        _ <- Future.traverse(drainers)(_.drainOnce())
        queues <- Future.traverse(of)(queued(_))
        _ <-
          if queues.forall(_.isEmpty) then
            Future.unit
          else if left == 0 then
            fail(s"the queues do not drain: $queues")
          else
            // Past any backoff of an entry whose handler collided
            now += CleanupDrainer.MaxBackoff.toMillis
            round(left - 1)
      yield ()
    round(20)

  private def drain(f: Fixture): Future[Unit] = drain(f.gateway)(using f.buckets)

  /** Whether each of `pointers` is proven deleted */
  private def freed(pointers: List[ObjectPointer]): Future[List[Boolean]] =
    Future.traverse(pointers)(provenDeleted(client, _))

  private def allFreed(what: String, pointers: List[ObjectPointer], expected: Boolean): Future[Assertion] =
    freed(pointers).map(got => withClue(s"$what: ")(got.filterNot(_ == expected) shouldBe empty))

  /** `f` for each of `items`, one after another */
  private def each[T](items: Iterable[T])(f: T => Future[Any]): Future[Unit] =
    items.foldLeft(Future.unit)((done, item) => done.flatMap(_ => f(item)).map(_ => ()))

  private def unknown(): TransactionOutcomeUnknown =
    TransactionOutcomeUnknown(TransactionDescription(TransactionId(UUID.randomUUID()), HLCTimestamp.now, radicle, 0,
      Nil, Nil, primaryObjectIDA = Replication(3, 2), poolIDAMap = Map.empty))

  private def nextCommitReportedUnknown(): Future[Unit] =
    waitForTransactionsToComplete().map(_ => net.reportCommitAsUnknown(_ => true))

  // Each kind of source

  for kind <- Kind.values do
    for (where, bucket) <- Seq("within a bucket" -> A, "to another bucket" -> B) do
      atest(s"${kind.name} copied $where: deleted in either order, the data goes with the last reference"):
        audited: audit =>
          val bytes = partsOf(kind).flatten.toArray
          def copied(f: Fixture, source: ObjectInfo): Future[(List[ObjectPointer], List[ObjectPointer])] =
            def reliedOnAbsence =
              audit.replaySafeWith("tombstones: a key is absent only after its replay window closed").size
            val before = reliedOnAbsence
            for
              info <- f.store.copy(request(A -> "src", bucket -> "copy"))
              marked = reliedOnAbsence - before
              from <- f.entry(A, "src")
              to <- f.entry(bucket, "copy")
              ofSource <- f.objectsOf(A, "src")
              ofCopy <- f.objectsOf(bucket, "copy")
              count <- f.count(A, "src")
              _ <- f.holds(bucket, "copy", info, bytes)
              _ <- f.holds(A, "src", source, bytes)
            yield
              info shouldBe source.copy(key = "copy", owner = Copier, lastModified = info.lastModified)
              info.lastModified.isBefore(source.lastModified) shouldBe false
              IndexEntries.writeId(to) should not be IndexEntries.writeId(from)
              to.partChecksum shouldBe from.partChecksum
              count shouldBe Option.when(kind.rooted)(2L)
              // The count pins a copy that shares its data; only the others rely on the absent key
              marked shouldBe (if kind.rooted then 0 else 1)
              if kind.rooted then
                ofCopy shouldBe ofSource
              else
                ofSource.intersect(ofCopy) shouldBe empty
                ofCopy.size shouldBe ofSource.size
              (ofSource, ofCopy)
          for
            f <- setup()
            source <- f.make(kind, A, "src")
            _ <- drain(f)
            // The source goes first
            (ofSource, ofCopy) <- copied(f, source)
            copy <- f.store.head(HeadObjectRequest(Authorize.Always, bucket, "copy"))
            _ <- f.delete(A, "src")
            _ <- drain(f)
            _ <- allFreed("the source's own data", ofSource.diff(ofCopy), true)
            _ <- allFreed("the copy's data", ofCopy, false)
            left <- f.count(bucket, "copy")
            _ <- f.holds(bucket, "copy", copy, bytes)
            _ <- f.delete(bucket, "copy")
            _ <- drain(f)
            _ <- allFreed("the copy's data, deleted", ofCopy, true)
            // The copy goes first
            again <- f.make(kind, A, "src")
            _ <- drain(f)
            (ofSource2, ofCopy2) <- copied(f, again)
            _ <- f.delete(bucket, "copy")
            _ <- drain(f)
            _ <- allFreed("the copy's own data", ofCopy2.diff(ofSource2), true)
            _ <- allFreed("the source's data", ofSource2, false)
            left2 <- f.count(A, "src")
            _ <- f.holds(A, "src", again, bytes)
            _ <- f.delete(A, "src")
            _ <- drain(f)
            _ <- allFreed("the source's data, deleted", ofSource2, true)
          yield
            left shouldBe Option.when(kind.rooted)(1L)
            left2 shouldBe Option.when(kind.rooted)(1L)

  for kind <- Seq(Kind.Inline, Kind.Uniform) do
    atest(s"${kind.name} whose owner is malformed is read, listed and copied, its owner shown as zeros"):
      audited: _ =>
        val bytes = partsOf(kind).flatten.toArray
        def damageOwner(f: Fixture): Future[Unit] =
          for
            record <- f.buckets.getUnchecked(A).map(_.get)
            entry <- f.entry(A, "src")
            damaged = entry.withOwner(ByteString.copyFrom(new Array[Byte](31)))
            _ <- client.transact: tx =>
              given Transaction = tx
              tx.replaySafe("test: writes a fixed value under a key nothing else writes")
              f.buckets.indexTree(A, record, settled = false).prepareUpdates(List(
                TKVLInsert(IndexEntries.indexKey("src"), Value(IndexValue().withEntry(damaged).toByteArray))), Nil)
          yield ()
        for
          f <- setup()
          made <- f.make(kind, A, "src")
          _ <- damageOwner(f)
          shown = made.copy(owner = AccountIds.Unknown)
          head <- f.store.head(HeadObjectRequest(Authorize.Always, A, "src"))
          listed <- f.store.list(ListObjectsRequest(Authorize.Always, A))
          _ <- f.holds(A, "src", shown, bytes)
          copy <- f.store.copy(request(A -> "src", B -> "copy"))
          _ <- f.holds(B, "copy", copy, bytes)
        yield
          shown.owner.toString shouldBe "0" * 64
          head shouldBe shown
          listed.objects.map(o => o.key -> o.owner) shouldBe Vector("src" -> AccountIds.Unknown)
          copy.owner shouldBe Copier

  atest("ranges and partNumber reads of copies of multipart objects, their sources gone"):
    audited: _ =>
      for
        f <- setup()
        _ <- each(Seq(Kind.OnePart, Kind.Uniform, Kind.NonUniform)): kind =>
          val parts = partsOf(kind)
          val bytes = parts.flatten.toArray
          val starts = parts.scanLeft(0)(_ + _.length)
          val middle = ByteRange(bytes.length / 2 - 1, bytes.length / 2 + 1)
          val crossing = ByteRange(math.max(starts(1) - 3L, 0), math.min(starts(1) + 1L, bytes.length - 1L))
          for
            _ <- f.make(kind, A, "src")
            info <- f.store.copy(request(A -> "src", B -> "copy"))
            _ <- f.delete(A, "src")
            _ <- drain(f)
            _ <- each(Seq(middle, crossing)): range =>
              f.read(B, "copy", range = Some(range)).map: (data, got) =>
                data.range shouldBe Some(range)
                got shouldBe bytes.slice(range.first.toInt, range.last.toInt + 1)
            _ <- each(parts.indices): i =>
              f.read(B, "copy", partNumber = Some(i + 1)).map: (data, got) =>
                withClue(s"${kind.name}, part ${i + 1}: "):
                  data.info shouldBe info
                  data.range shouldBe Some(ByteRange(starts(i), starts(i + 1) - 1))
                  data.partChecksum.map(_.base64) shouldBe
                    digestsOf(parts(i)).checksum.map((alg, digest) => alg.encode(digest))
                  got.sameElements(parts(i)) shouldBe true
            past <- f.read(B, "copy", partNumber = Some(parts.size + 1)).failed
          yield
            info.partsCount shouldBe Some(parts.size)
            past shouldBe a [S3Error.InvalidPart]
      yield
        succeed

  // Onto itself, and over other copies

  for kind <- Seq(Kind.Empty, Kind.Inline, Kind.OneSegment, Kind.OnePart, Kind.Rooted, Kind.NonUniform) do
    atest(s"${kind.name} copied onto itself keeps its data, its count, and queues nothing"):
      audited: _ =>
        val bytes = partsOf(kind).flatten.toArray
        for
          f <- setup()
          source <- f.make(kind, A, "k")
          _ <- drain(f)
          before <- f.entry(A, "k")
          objects <- f.objectsOf(A, "k")
          info <- f.store.copy(request(A -> "k", A -> "k", metadata = Some(Replacement),
            precondition = Some(WritePrecondition.IfMatch(source.etag))))
          after <- f.entry(A, "k")
          count <- f.count(A, "k")
          queue <- queued(f.gateway)
          _ <- f.holds(A, "k", info, bytes)
          _ <- f.delete(A, "k")
          _ <- drain(f)
          _ <- allFreed("the data, deleted", objects, true)
        yield
          info shouldBe source.copy(owner = Copier, metadata = Replacement, lastModified = info.lastModified)
          after.data shouldBe before.data
          after.partChecksum shouldBe before.partChecksum
          count shouldBe Option.when(kind.rooted)(1L)
          queue shouldBe empty

  for kind <- Seq(Kind.Inline, Kind.OneSegment, Kind.Rooted) do
    atest(s"${kind.name} overwritten before its copy onto itself commits: the copy starts again on the new object"):
      audited: _ =>
        val seen = ArrayBuffer.empty[ObjectInfo]
        val newer = partsOf(kind, seed = 2).flatten.toArray
        for
          f <- setup()
          first <- f.make(kind, A, "k")
          old <- f.objectsOf(A, "k")
          // Before the target's entry is staged, so its staging finds another revision than the source's
          _ = f.store.onRead = once(f.make(kind, A, "k", seed = 2))
          info <- f.store.copy(request(A -> "k", A -> "k", metadata = Some(Replacement),
            selectSource = i => { seen += i; Right(()) }))
          current <- f.objectsOf(A, "k")
          _ <- drain(f)
          _ <- allFreed("the replaced data", old, true)
          _ <- allFreed("the current data", current, false)
          count <- f.count(A, "k")
          _ <- f.holds(A, "k", info, newer)
        yield
          seen.map(_.etag).toList shouldBe List(first.etag, info.etag)
          info.etag should not be first.etag
          count shouldBe Option.when(kind.rooted)(1L)

  atest("a copy onto itself whose object is deleted meanwhile fails NoSuchKey, and the data is freed"):
    audited: _ =>
      for
        f <- setup()
        _ <- each(Seq(Kind.Inline, Kind.OneSegment, Kind.Rooted)): kind =>
          for
            _ <- f.make(kind, A, "k")
            objects <- f.objectsOf(A, "k")
            _ = f.store.reads.set(0)
            _ = f.store.onRead = once(f.delete(A, "k"))
            err <- f.store.copy(request(A -> "k", A -> "k", metadata = Some(Replacement))).failed
            _ <- f.absent(A, "k")
            _ <- drain(f)
            _ <- allFreed(kind.name, objects, true)
          yield
            err shouldBe S3Error.NoSuchKey("k")
      yield
        succeed

  atest("copies over other copies of the same data, and over their source: every count ends right"):
    audited: _ =>
      val bytes = partsOf(Kind.Rooted).flatten.toArray
      for
        f <- setup()
        _ <- f.make(Kind.Rooted, A, "src")
        objects <- f.objectsOf(A, "src")
        root <- f.root(A, "src")
        _ <- f.store.copy(request(A -> "src", A -> "one"))
        _ <- f.store.copy(request(A -> "src", B -> "two"))
        _ <- f.store.copy(request(A -> "one", B -> "two"))
        _ <- f.store.copy(request(B -> "two", A -> "src"))
        // Three entries, and the references of two replaced ones whose cleanup has not run
        before <- countOf(root)
        _ <- drain(f)
        after <- countOf(root)
        _ <- f.delete(A, "src")
        _ <- f.delete(A, "one")
        _ <- drain(f)
        last <- countOf(root)
        two <- f.store.head(HeadObjectRequest(Authorize.Always, B, "two"))
        _ <- f.holds(B, "two", two, bytes)
        _ <- f.delete(B, "two")
        _ <- drain(f)
        _ <- allFreed("the data", objects, true)
      yield
        before shouldBe 5
        after shouldBe 3
        last shouldBe 1

  atest("a copy over another object frees that object's data"):
    audited: _ =>
      for
        f <- setup()
        _ <- each(for from <- Seq(Kind.Inline, Kind.OneSegment, Kind.Rooted); over <- Seq(Kind.OneSegment,
            Kind.Rooted) yield (from, over)): (from, over) =>
          for
            _ <- f.make(from, A, "src")
            _ <- f.make(over, B, "dst", seed = 2)
            replaced <- f.objectsOf(B, "dst")
            info <- f.store.copy(request(A -> "src", B -> "dst"))
            _ <- drain(f)
            _ <- allFreed(s"${over.name} replaced", replaced, true)
            _ <- f.holds(B, "dst", info, partsOf(from).flatten.toArray)
          yield succeed
      yield
        succeed

  // Sources that change under a copy

  /** Whether the source changes once the attempt has read its entry, or once its transaction is staged */
  private enum When:
    case EntryRead, Prepared

  private def meanwhile(f: Fixture, when: When)(change: => Future[Any]): Unit = when match
    case When.EntryRead => f.store.onRead = once(change)
    case When.Prepared => f.store.onPrepared = once(change)

  for when <- When.values do
    atest(s"a shared source deleted meanwhile ($when) is NoSuchKey: no copy, and the data is freed"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.make(Kind.Rooted, A, "src")
          objects <- f.objectsOf(A, "src")
          _ = meanwhile(f, when)(f.delete(A, "src"))
          err <- f.store.copy(request(A -> "src", B -> "copy")).failed
          _ <- f.absent(B, "copy")
          _ <- drain(f)
          _ <- allFreed("the source's data", objects, true)
        yield
          err shouldBe S3Error.NoSuchKey("src")

    atest(s"a shared source overwritten meanwhile ($when): the copy is of the new object"):
      audited: _ =>
        val seen = ArrayBuffer.empty[ObjectInfo]
        val before = RetryCounters.snapshot()
        for
          f <- setup()
          old <- f.make(Kind.Rooted, A, "src")
          objects <- f.objectsOf(A, "src")
          _ = meanwhile(f, when)(f.make(Kind.Rooted, A, "src", seed = 2))
          info <- f.store.copy(request(A -> "src", A -> "copy", selectSource = i => { seen += i; Right(()) }))
          count <- f.count(A, "src")
          _ <- drain(f)
          _ <- allFreed("the old data", objects, true)
          _ <- f.holds(A, "copy", info, partsOf(Kind.Rooted, seed = 2).flatten.toArray)
        yield
          seen.map(_.etag).toList shouldBe List(old.etag, info.etag)
          info.etag should not be old.etag
          count shouldBe Some(2)
          RetryCounters.delta(before, RetryCounters.snapshot()).filter(_._1._1 == "object.copy") should not be empty

    atest(s"a shared source copied onto itself meanwhile ($when): the copy has the new metadata"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.make(Kind.Rooted, A, "src")
          other = new ObjectStore(f.gateway, f.buckets)
          _ = meanwhile(f, when)(other.copy(request(A -> "src", A -> "src", metadata = Some(Replacement))))
          info <- f.store.copy(request(A -> "src", B -> "copy"))
          count <- f.count(B, "copy")
          queue <- queued(f.gateway).map(_.filter(_._2.entry.isFreeObject))
        yield
          info.metadata shouldBe Replacement
          count shouldBe Some(2)
          queue shouldBe empty

    atest(s"a source of one segment or inline deleted meanwhile ($when) is copied as it was read"):
      audited: _ =>
        for
          f <- setup()
          _ <- each(Seq(Kind.Inline, Kind.OneSegment)): kind =>
            for
              source <- f.make(kind, A, "src")
              _ = f.store.reads.set(0)
              _ = f.store.prepares.set(0)
              _ = meanwhile(f, when)(f.delete(A, "src"))
              info <- f.store.copy(request(A -> "src", B -> kind.name))
              _ <- drain(f)
              _ <- f.holds(B, kind.name, info, partsOf(kind).flatten.toArray)
            yield
              info.etag shouldBe source.etag
        yield
          succeed

  atest("a source replaced or deleted, and its data freed, before the copy reads the data: the copy starts again"):
    audited: _ =>
      for
        f <- setup()
        _ <- each(Seq(Kind.OneSegment, Kind.Rooted)): kind =>
          for
            _ <- f.make(kind, A, "src")
            _ = f.store.reads.set(0)
            _ = f.store.onRead = once(f.make(kind, A, "src", seed = 2).flatMap(_ => drain(f)))
            info <- f.store.copy(request(A -> "src", B -> "copy"))
            _ <- f.holds(B, "copy", info, partsOf(kind, seed = 2).flatten.toArray)
            _ = f.store.reads.set(0)
            _ = f.store.onRead = once(f.delete(A, "src").flatMap(_ => drain(f)))
            err <- f.store.copy(request(A -> "src", B -> "other")).failed
          yield
            err shouldBe S3Error.NoSuchKey("src")
      yield
        succeed

  atest("an object whose data is gone though its entry is not fails the copy, rather than trying for ever"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.make(Kind.OneSegment, A, "src")
        e <- f.entry(A, "src")
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: a cleanup that should not be")
          f.gateway.prepareQueueAll(IndexEntries.dataCleanup(e).map(_ -> 0L))
        _ <- drain(f)
        err <- f.store.copy(request(A -> "src", B -> "copy")).failed
      yield
        f.store.reads.get shouldBe 1
        err shouldBe an [InvalidObject]

  atest("a source whose tree is already freed, its root object not yet, is never shared"):
    audited: _ =>
      val interrupted = new AtomicBoolean(false)
      for
        f <- setup()
        _ <- f.make(Kind.Rooted, A, "src")
        objects <- f.objectsOf(A, "src")
        failing = new CleanupHandlers(f.gateway, f.buckets):
          override def prepareFinish(finish: Finish)(using Transaction): Future[Unit] =
            finish match
              case Finish.Remove(q, _) if CleanupHandlers.parse(q.bytes).entry.isFreeObject &&
                  interrupted.compareAndSet(false, true) =>
                Future.failed(new Exception("test: interrupted"))
              case _ => super.prepareFinish(finish)
        due = System.currentTimeMillis() + 1.day.toMillis
        // Only the count key and the source's entry could stop the copy, and the count is as the copy read it
        _ = f.store.onPrepared = once:
          for
            _ <- f.store.delete(DeleteObjectRequest(Authorize.Always, A, "src"))
            drainer = CleanupDrainer.create(f.gateway, f.buckets, () => due, Some(failing))
            _ <- drainer.drainOnce()
            root <- countOf(KeyValueObjectPointer(objects.head.toArray))
            segments <- freed(objects.tail)
          yield
            root shouldBe 1
            segments should contain only true
        err <- f.store.copy(request(A -> "src", B -> "copy")).failed
        _ <- f.absent(B, "copy")
        _ <- drain(f)
        _ <- allFreed("the data", objects, true)
      yield
        interrupted.get shouldBe true
        err shouldBe S3Error.NoSuchKey("src")

  // Copies at once

  atest("several gateways copying one source at once, then dropping the copies at once: the count ends right"):
    audited: _ =>
      val bytes = partsOf(Kind.Rooted).flatten.toArray
      for
        f <- setup()
        second <- startGateway()
        third <- startGateway()
        all = List(f, Fixture(second, f.buckets), Fixture(third, f.buckets))
        given BucketRegistry = f.buckets
        source <- f.make(Kind.Rooted, A, "src")
        objects <- f.objectsOf(A, "src")
        root <- f.root(A, "src")
        _ <- drain(f)
        keys = (0 until 9).toList.map(i => (all(i % 3), if i % 2 == 0 then A else B, s"copy-$i"))
        infos <- Future.traverse(keys)((g, bucket, key) => g.store.copy(request(A -> "src", bucket -> key)))
        raised <- countOf(root)
        _ <- f.holds(B, "copy-7", infos(7), bytes)
        _ <- Future.traverse(keys.take(8))((g, bucket, key) => g.delete(bucket, key))
        _ <- drain(all.map(_.gateway)*)
        lowered <- countOf(root)
        _ <- f.holds(A, "src", source, bytes)
        // The last two at once
        _ <- Future.traverse(List((all(0), A, "src"), (all(1), A, "copy-8")))((g, bucket, key) => g.delete(bucket, key))
        _ <- drain(all.map(_.gateway)*)
        _ <- allFreed("the data", objects, true)
      yield
        raised shouldBe 10
        lowered shouldBe 2

  // Splits of the index leaf that holds the source's key

  /** The nodes of the index of `bucket` */
  private def indexNodes(f: Fixture, bucket: String): Future[Int] =
    for
      _ <- waitForTransactionsToComplete()
      record <- f.buckets.getUnchecked(bucket).map(_.get)
      walked <- walk(client, Root(client, record.indexRoot.toByteArray))
    yield walked.nodes.size

  /** A key of about S3's longest, so that few of them fill an index node */
  private def longKey(prefix: String): String = prefix + "x" * (1000 - prefix.length)

  atest("same-bucket copies that split the leaf holding the source's key are all made and counted"):
    audited: _ =>
      // On both sides of the source's key
      val keys = (0 until 24).toList.map(i => longKey(f"${if i % 2 == 0 then "a" else "z"}-$i%02d-"))
      for
        f <- setup()
        source <- f.make(Kind.Rooted, A, "src")
        before <- indexNodes(f, A)
        infos <- keys.foldLeft(Future.successful(Vector.empty[ObjectInfo])): (done, key) =>
          for
            acc <- done
            info <- f.store.copy(request(A -> "src", A -> key))
          yield acc :+ info
        after <- indexNodes(f, A)
        count <- f.count(A, "src")
        roots <- Future.traverse(keys)(f.root(A, _))
        root <- f.root(A, "src")
        bytes = partsOf(Kind.Rooted).flatten.toArray
        _ <- each(keys.zip(infos))((key, info) => f.holds(A, key, info, bytes))
        _ <- f.holds(A, "src", source, bytes)
      yield
        before shouldBe 1
        after should be > 2
        count shouldBe Some(keys.size + 1)
        roots.toSet shouldBe Set(root)

  atest("a copy that splits the leaf holding the source's key as a stale read had it tries again"):
    audited: _ =>
      val writes = new AtomicInteger
      for
        f <- setup()
        _ <- f.make(Kind.Rooted, A, "src")
        // Entries that leave no room for one more with a long key
        _ <- each(0 until 3)(i => f.put(A, s"filler-$i", bytesOf(4096, i)))
        _ <- f.put(A, "filler-3", bytesOf(2600, 3))
        before <- indexNodes(f, A)
        record <- f.buckets.getUnchecked(A).map(_.get)
        host = f.gateway.service.tree(ServiceTree.Buckets, settled = false).rootManager
        stale <- f.buckets.indexTree(A, record, settled = false).rootManager.getFreshRootNode()
        // The source's entry gets another revision
        source <- f.store.copy(request(A -> "src", A -> "src", metadata = Some(Replacement)))
        _ <- waitForTransactionsToComplete()
        store = new Store(f.gateway, f.buckets):
          override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                                    (using Transaction) =
            if writes.incrementAndGet() > 1 then
              super.indexWrite(name, record, insert)
            else
              val behind = new EntryRootManager(client, host, Buckets.registryKey(name), RootField.BucketIndex,
                  Buckets.creationId(record)):
                override lazy val forWrites = this
                override def getRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = Future.successful(stale)
                override def getFreshRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = getRootNode()
              new TieredKeyValueList(client, behind).prepareUpdatesReporting(List(insert), Nil).map(_(insert.key))
        key = longKey("copy-")
        info <- store.copy(request(A -> "src", A -> key))
        after <- indexNodes(f, A)
        count <- f.count(A, "src")
        _ <- f.holds(A, key, info, partsOf(Kind.Rooted).flatten.toArray)
      yield
        info.metadata shouldBe source.metadata
        before shouldBe 1
        // The attempt split the leaf: only then is the source's key required exactly as the stale read had it
        after shouldBe 3
        store.prepares.get shouldBe 2
        count shouldBe Some(2)

  for (what, kind, to) <- Seq(
      ("a shared object to another bucket", Kind.Rooted, B -> "copy"),
      ("a shared object onto itself", Kind.Rooted, A -> "src"),
      ("a one-segment object within its bucket", Kind.OneSegment, A -> "copy"),
      ("an inline object within its bucket", Kind.Inline, A -> "copy")) do
    atest(s"conflicting requirements in a copy of $what fail it: no stale read explains them"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.make(kind, A, "src")
          record <- f.buckets.getUnchecked(A).map(_.get)
          // Only once: a copy that tried again would succeed
          _ = f.store.onPrepared = once(Future.failed(ConflictingRequirements(Buckets.stateObject(record))))
          err <- f.store.copy(request(A -> "src", to, metadata = Some(Replacement))).failed
        yield
          err shouldBe a [ConflictingRequirements]
          f.store.prepares.get shouldBe 1

  // ACLs

  for kind <- Seq(Kind.Inline, Kind.OneSegment, Kind.Rooted, Kind.OnePart); to <- Seq("copy", "src") do
    atest(s"a copy of ${kind.name} to $to has the ACL it asks for, and without one is private"):
      audited: _ =>
        val public = ObjectAcl(CannedAcl.PublicRead, bucketOwnerFullControl = true)
        val asked = ObjectAcl(CannedAcl.AuthenticatedRead)
        for
          f <- setup()
          _ <- f.make(kind, A, "src")
          _ <- each(Seq(asked, ObjectAcl(), public, ObjectAcl())): acl =>
            for
              _ <- f.store.putAcl(PutObjectAclRequest(Authorize.Always, A, "src", CannedAcl.PublicRead))
              info <- f.store.copy(request(A -> "src", A -> to, metadata = Some(Replacement)).copy(acl = acl))
              held <- f.store.head(HeadObjectRequest(Authorize.Always, A, to))
            yield
              info.acl shouldBe acl
              held shouldBe info
        yield
          succeed

  // Tags

  private val Tags = ObjectTags.of(Seq("a" -> "1", "b" -> "")).toOption.get
  private val OtherTags = ObjectTags.of(Seq("c" -> "3")).toOption.get

  for kind <- Seq(Kind.Inline, Kind.OneSegment, Kind.Rooted, Kind.OnePart); to <- Seq("copy", "src") do
    atest(s"a copy of ${kind.name} to $to has the source's tags, or those it is given, made again too"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.make(kind, A, "src")
          _ <- each(for asked <- Seq(None, Some(OtherTags), Some(ObjectTags.Empty)); again <- Seq(false, true)
              yield (asked, again)): (asked, again) =>
            for
              _ <- f.store.putTags(PutObjectTagsRequest(Authorize.Always, A, "src", Tags))
              _ = f.store.prepares.set(0)
              _ = f.store.onPrepared = once(if again then Future.failed(unknown()) else Future.unit)
              info <- f.store.copy(request(A -> "src", A -> to, metadata = Some(Replacement)).copy(tags = asked))
              held <- f.store.head(HeadObjectRequest(Authorize.Always, A, to))
            yield
              f.store.prepares.get shouldBe (if again then 2 else 1)
              info.tags shouldBe asked.getOrElse(Tags)
              info.metadata shouldBe Replacement
              held shouldBe info
        yield
          succeed

  for kind <- Seq(Kind.Inline, Kind.OneSegment, Kind.Rooted) do
    atest(s"a copy of ${kind.name} made again, its source tagged anew meanwhile, has and answers the new tags"):
      audited: _ =>
        def tag(f: Fixture, tags: ObjectTags): Future[Unit] =
          f.store.putTags(PutObjectTagsRequest(Authorize.Always, A, "src", tags))
        val seen = ArrayBuffer.empty[ObjectTags]
        for
          f <- setup()
          _ <- f.make(kind, A, "src")
          _ <- tag(f, Tags)
          // The first attempt is never sent. The second commits, reported Unknown
          _ = f.store.onPrepared =
            case 1 => tag(f, OtherTags).flatMap(_ => Future.failed(unknown()))
            case _ => nextCommitReportedUnknown()
          info <- f.store.copy(request(A -> "src", A -> "copy", selectSource = info =>
            seen += info.tags
            Right(())))
          held <- f.store.head(HeadObjectRequest(Authorize.Always, A, "copy"))
        yield
          net.pendingUnknownCommits shouldBe 0
          f.store.prepares.get shouldBe 2
          seen.toList shouldBe List(Tags, OtherTags)
          info.tags shouldBe OtherTags
          held shouldBe info

  atest("a copy whose first attempt committed late, its second of unknown outcome too, answers the tags of the first"):
    audited: _ =>
      def tag(f: Fixture, tags: ObjectTags): Future[Unit] =
        f.store.putTags(PutObjectTagsRequest(Authorize.Always, A, "src", tags))
      for
        f <- setup()
        _ <- f.make(Kind.Inline, A, "src")
        _ <- tag(f, Tags)
        recognitions = new AtomicInteger
        store = new Store(f.gateway, f.buckets):
          override private[objects] def recognisedPut(name: String, record: BucketRecord, key: String, writeId: UUID,
                                                      required: Option[ObjectRevision])
              : Future[ObjectStore.PutRecognition] =
            if recognitions.incrementAndGet() == 1 then
              // As if the first had not committed yet. The attempts are told apart by their times
              Thread.sleep(5)
              tag(f, OtherTags).map(_ => ObjectStore.PutRecognition.NotCommitted)
            else
              super.recognisedPut(name, record, key, writeId, required)
        _ = store.onPrepared =
          case 1 => nextCommitReportedUnknown()
          case _ => Future.failed(unknown())
        info <- store.copy(request(A -> "src", A -> "copy"))
        held <- f.store.head(HeadObjectRequest(Authorize.Always, A, "copy"))
      yield
        (recognitions.get, store.prepares.get) shouldBe (2, 2)
        info.tags shouldBe Tags
        held shouldBe info

  for kind <- Seq(Kind.OneSegment, Kind.Rooted); readable <- Seq(true, false) do
    atest(s"the bucket of ${kind.name} recreated under a copy: the source is shown again once authorized again, " +
      s"${if readable then "and copied" else "and refused"}"):
      audited: _ =>
        val calls = ArrayBuffer.empty[String]
        for
          f <- setup()
          old <- f.make(kind, A, "src")
          _ = f.store.onRead = once:
            for
              _ <- f.delete(A, "src")
              // The data is freed, so that the copy reads the source's bucket again in the attempt under way
              _ <- drain(f)
              _ <- f.buckets.delete(A, f.gateway, Authorize.Always)
              _ <- f.buckets.create(A, Owner)
              _ <- f.make(kind, A, "src", seed = 2)
            yield ()
          select = (info: ObjectInfo) =>
            calls += info.etag
            Either.cond(readable || info.etag == old.etag, (), S3Error.AccessDenied())
          outcome <- f.store.copy(request(A -> "src", B -> "copy", selectSource = select)
            .copy(authorizeSource = _ => { calls += "authorized"; Right(()) })).map(Right(_)).recover(Left(_))
          source <- f.store.head(HeadObjectRequest(Authorize.Always, A, "src"))
          _ <- if readable then Future.unit else f.absent(B, "copy")
        yield
          calls.toList shouldBe List("authorized", old.etag, "authorized", source.etag)
          outcome match
            case Right(info) =>
              readable shouldBe true
              info.etag shouldBe source.etag
            case Left(err) =>
              readable shouldBe false
              err shouldBe a [S3Error.AccessDenied]

  // Unknown outcomes

  private val outcomes = Seq(Kind.Inline, Kind.OneSegment, Kind.Rooted)

  for kind <- outcomes; (where, to) <- Seq("a new key" -> "new", "another object" -> "old", "itself" -> "src") do
    atest(s"a copy of ${kind.name} onto $where reported Unknown, committed or not, is made once"):
      audited: _ =>
        val bytes = partsOf(kind).flatten.toArray
        val expected = Option.when(kind.rooted)(if to == "src" then 1L else 2L)
        def copy(f: Fixture, writeId: UUID): Future[Assertion] =
          for
            info <- new ObjectCopy(f.store, f.gateway, f.buckets)
              .run(request(A -> "src", A -> to, metadata = Some(Replacement)), writeId)
            e <- f.entry(A, to)
            count <- f.count(A, "src")
            _ <- f.holds(A, to, info, bytes)
          yield
            IndexEntries.writeId(e) shouldBe writeId
            count shouldBe expected
        for
          f <- setup()
          _ <- f.make(kind, A, "src")
          _ <- f.put(A, "old", bytesOf(Small, 7))
          _ <- nextCommitReportedUnknown()
          _ <- copy(f, UUID.randomUUID())
          pending = net.pendingUnknownCommits
          committed = f.store.prepares.get
          _ <- if to == "new" then f.delete(A, "new") else Future.unit
          _ <- if to == "old" then f.put(A, "old", bytesOf(Small, 7)) else Future.unit
          _ <- drain(f)
          _ = f.store.prepares.set(0)
          _ = f.store.onPrepared = once(Future.failed(unknown()))
          _ <- copy(f, UUID.randomUUID())
          _ <- drain(f)
          count <- f.count(A, "src")
        yield
          pending shouldBe 0
          // The first was recognised, the second made again
          committed shouldBe 1
          f.store.prepares.get shouldBe 2
          count shouldBe expected

  atest("a copy that committed, reported Unknown and then overwritten, is InternalError, its reference dropped"):
    audited: _ =>
      for
        f <- setup()
        source <- f.make(Kind.Rooted, A, "src")
        root <- f.root(A, "src")
        store = new Store(f.gateway, f.buckets):
          override private[objects] def recognisedPut(name: String, record: BucketRecord, key: String,
                                                      writeId: UUID, required: Option[ObjectRevision]) =
            f.put(name, key, bytesOf(10, 9)).flatMap(_ => super.recognisedPut(name, record, key, writeId, required))
        _ <- nextCommitReportedUnknown()
        err <- store.copy(request(A -> "src", B -> "copy")).failed
        before <- countOf(root)
        _ <- drain(f)
        after <- countOf(root)
        _ <- f.holds(A, "src", source, partsOf(Kind.Rooted).flatten.toArray)
      yield
        store.prepares.get shouldBe 1
        err shouldBe a [S3Error.InternalError]
        before shouldBe 2
        after shouldBe 1

  atest("the FreeObjects of a source and its copy, each interrupted at its end and run again, free the data once"):
    audited: _ =>
      val finishes = new AtomicInteger
      for
        f <- setup()
        _ <- f.make(Kind.NonUniform, A, "src")
        objects <- f.objectsOf(A, "src")
        _ <- f.store.copy(request(A -> "src", B -> "copy"))
        _ <- drain(f)
        failing = new CleanupHandlers(f.gateway, f.buckets):
          override def prepareFinish(finish: Finish)(using Transaction): Future[Unit] =
            super.prepareFinish(finish).flatMap: _ =>
              if finishes.incrementAndGet() == 1 then Future.failed(new Exception("test: interrupted"))
              else Future.unit
        due = System.currentTimeMillis() + 1.day.toMillis
        interrupted = () => CleanupDrainer.create(f.gateway, f.buckets, () => due, Some(failing)).drainOnce()
        _ <- f.delete(A, "src")
        root = KeyValueObjectPointer(objects.head.toArray)
        _ <- interrupted()
        _ <- drain(f)
        between <- countOf(root)
        _ <- allFreed("the copy's data", objects, false)
        _ = finishes.set(0)
        _ <- f.delete(B, "copy")
        _ <- interrupted()
        _ <- drain(f)
        _ <- allFreed("the data", objects, true)
      yield
        between shouldBe 1

  // Buckets

  for kind <- Seq(Kind.OnePart, Kind.Uniform, Kind.NonUniform) do
    atest(s"a copy of ${kind.name} outlives the source's bucket, deleted before the upload's remainder ran"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.make(kind, A, "src")
          info <- f.store.copy(request(A -> "src", B -> "copy"))
          objects <- f.objectsOf(B, "copy")
          _ <- f.delete(A, "src")
          remainders <- queued(f.gateway).map(_.count(_._2.entry.isFreeUploadRemainder))
          _ <- f.buckets.delete(A, f.gateway, Authorize.Always)
          _ <- drain(f)
          gone <- f.buckets.getUnchecked(A)
          _ <- allFreed("the copy's data", objects, false)
          count <- f.count(B, "copy")
          _ <- f.holds(B, "copy", info, partsOf(kind).flatten.toArray)
          _ <- f.delete(B, "copy")
          _ <- drain(f)
          _ <- allFreed("the copy's data, deleted", objects, true)
        yield
          remainders shouldBe 1
          gone shouldBe None
          count shouldBe Option.when(kind.rooted)(1L)

  atest("a source's bucket deleted meanwhile is NoSuchBucket of that bucket"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.make(Kind.Rooted, A, "src")
        _ = f.store.onRead = once(f.delete(A, "src").flatMap(_ => f.buckets.delete(A, f.gateway, Authorize.Always)))
        err <- f.store.copy(request(A -> "src", B -> "copy")).failed
        _ <- f.absent(B, "copy")
      yield
        err shouldBe S3Error.NoSuchBucket(A)

  atest("a target bucket missing, deleted meanwhile, or being deleted: its error, and the source's count unchanged"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.make(Kind.Rooted, A, "src")
        missing <- f.store.copy(request(A -> "src", "bucket-c" -> "copy")).failed
        _ <- f.markDeleting(B)
        deleting <- f.store.copy(request(A -> "src", B -> "copy")).failed
        _ <- f.buckets.create("bucket-d", Owner)
        // Between the guard of the target's bucket and the write of its index
        store = new Store(f.gateway, f.buckets):
          override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                                    (using Transaction) =
            f.buckets.delete(name, f.gateway, Authorize.Always).flatMap(_ => super.indexWrite(name, record, insert))
        deleted <- store.copy(request(A -> "src", "bucket-d" -> "copy")).failed
        count <- f.count(A, "src")
      yield
        missing shouldBe S3Error.NoSuchBucket("bucket-c")
        deleting shouldBe S3Error.OperationAborted()
        deleted shouldBe S3Error.NoSuchBucket("bucket-d")
        count shouldBe Some(1)

  atest("a target bucket marked deleting before the copy commits: OperationAborted, the count unchanged"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.make(Kind.Rooted, A, "src")
        _ = f.store.onPrepared = once(f.markDeleting(B))
        err <- f.store.copy(request(A -> "src", B -> "copy")).failed
        count <- f.count(A, "src")
      yield
        err shouldBe S3Error.OperationAborted()
        count shouldBe Some(1)

  atest("a target's live tree read as gone (a stale read) tries again"):
    audited: _ =>
      val writes = new AtomicInteger
      for
        f <- setup()
        _ <- f.make(Kind.Rooted, A, "src")
        store = new Store(f.gateway, f.buckets):
          override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                                    (using Transaction) =
            if writes.incrementAndGet() == 1 then Future.failed(HostEntryGone(Buckets.registryKey(name)))
            else super.indexWrite(name, record, insert)
        info <- store.copy(request(A -> "src", B -> "copy"))
        count <- f.count(A, "src")
        _ <- f.holds(B, "copy", info, partsOf(Kind.Rooted).flatten.toArray)
      yield
        writes.get shouldBe 2
        count shouldBe Some(2)

  atest("a copy onto a key just deleted replaces its tombstone, whose purge then leaves the copy"):
    audited: _ =>
      for
        f <- setup()
        _ <- each(outcomes): kind =>
          for
            _ <- f.make(kind, A, "src")
            _ <- f.put(B, "dst", bytesOf(10, 5))
            _ <- f.delete(B, "dst")
            purges <- queued(f.gateway).map(_.count(_._2.entry.isPurgeTombstone))
            info <- f.store.copy(request(A -> "src", B -> "dst", precondition = Some(WritePrecondition.IfNoneMatch)))
            _ <- drain(f)
            _ <- f.holds(B, "dst", info, partsOf(kind).flatten.toArray)
          yield
            purges shouldBe 1
      yield
        succeed

  // What is refused

  atest("the target's bucket comes first, then the source, then the target's key; a refused copy changes nothing"):
    audited: _ =>
      val refusal = S3Error.PreconditionFailed("x-amz-copy-source-if-match")
      val calls = new AtomicInteger
      for
        f <- setup()
        source <- f.make(Kind.Rooted, A, "src")
        old <- f.put(B, "dst", bytesOf(Small, 5))
        _ <- drain(f)
        noTarget <- f.store.copy(request("bucket-c" -> "src", "bucket-d" -> "dst")).failed
        noBucket <- f.store.copy(request("bucket-c" -> "src", B -> "dst",
          precondition = Some(WritePrecondition.IfNoneMatch))).failed
        noKey <- f.store.copy(request(A -> "absent", B -> "dst",
          precondition = Some(WritePrecondition.IfNoneMatch))).failed
        refused <- f.store.copy(request(A -> "src", B -> "dst",
          selectSource = i => { calls.incrementAndGet(); i shouldBe source; Left(refusal) },
          precondition = Some(WritePrecondition.IfNoneMatch))).failed
        _ <- each(Seq[(String, WritePrecondition, S3Error => Boolean)](
          ("dst", WritePrecondition.IfNoneMatch, _.isInstanceOf[S3Error.PreconditionFailed]),
          ("dst", WritePrecondition.IfMatch(source.etag), _.isInstanceOf[S3Error.PreconditionFailed]),
          ("new", WritePrecondition.IfMatch("*"), _.isInstanceOf[S3Error.NoSuchKey]))): (key, condition, expected) =>
            f.store.copy(request(A -> "src", B -> key, precondition = Some(condition))).failed.map:
              case err: S3Error => withClue(s"$key, $condition: $err ")(expected(err) shouldBe true)
              case err => fail(err)
        versioned <- f.store.copy(request(A -> "src", B -> "dst")
          .copy(source = CopySource(A, "src", Some("v1")))).failed
        count <- f.count(A, "src")
        queue <- queued(f.gateway)
        _ <- f.holds(B, "dst", old, bytesOf(Small, 5))
        _ <- f.absent(B, "new")
      yield
        noTarget shouldBe S3Error.NoSuchBucket("bucket-d")
        noBucket shouldBe S3Error.NoSuchBucket("bucket-c")
        noKey shouldBe S3Error.NoSuchKey("absent")
        refused shouldBe refusal
        calls.get shouldBe 1
        versioned shouldBe a [S3Error.NotImplemented]
        count shouldBe Some(1)
        queue shouldBe empty

  atest("a segment larger than the target bucket's segments may be is NotImplemented; onto itself it is not moved"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.make(Kind.OneSegment, A, "src")
        store = new SmallTreeStore(f.gateway, f.buckets, Small - 1, 256)
        err <- store.copy(request(A -> "src", B -> "copy")).failed
        _ <- f.absent(B, "copy")
        info <- store.copy(request(A -> "src", A -> "src", metadata = Some(Replacement)))
      yield
        err shouldBe a [S3Error.NotImplemented]
        info.metadata shouldBe Replacement
