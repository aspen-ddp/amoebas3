package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CannedAcl as StoredAcl, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.InFlightEntries
import io.github.aspen_ddp.amoebas3.tree.EntryRoom
import io.github.aspen_ddp.amoebas3.uploads.{UploadKeys, Uploads}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.tkvl.{NodeAllocator, Root}
import io.github.aspen_ddp.aspen.common.objects.Key

import com.google.protobuf.ByteString

import org.scalatest.Assertion

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.util.Random

/** Entries too large to stay in a node of a bucket's trees whatever their neighbours (`EntryRoom`), whose nodes are of
  * 16 KiB
  */
class EntryRoomSuite extends AmoebaS3Suite, EntryFixtures:
  import EntryFixtures.Segment

  private val NodeSize = 16 * 1024
  private val Most = EntryRoom.most(NodeSize, EntryRoom.IndexKeyBytes)
  private val MostUpload = EntryRoom.most(NodeSize, EntryRoom.UploadKeyBytes)

  // The most the limits allow
  private val Inline = IndexEntries.InlineLimit
  private val UserMetadata = (1 to 8).map(i => s"meta-name-$i" -> "v" * (256 - 11)).toVector
  private val Full = ObjectMetadata(user = UserMetadata)
  private val AllTags =
    ObjectTags.of((0 until 10).map(i => ("k" * 127 + i) -> "v" * 256)).fold(throw _, identity)

  private def disposed(bytes: Int, metadata: ObjectMetadata = ObjectMetadata()): ObjectMetadata =
    metadata.copy(contentDisposition = Some("d" * bytes))

  /** Keys of 1024 bytes that share their first 1000, in no order */
  private def longKeys(n: Int): Vector[String] =
    new Random(1).shuffle((0 until n).map(i => "x" * 1000 + f"$i%024d").toVector)

  private def content(size: Int): Array[Byte] = Array.tabulate(size)(_.toByte)

  private def digestsOf(bytes: Array[Byte]): Future[BodyDigests] =
    Future.successful(BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None))

  private def store(f: Fixture, key: String, size: Int, metadata: ObjectMetadata, tags: ObjectTags = ObjectTags.Empty,
                    through: Option[ObjectStore] = None, precondition: Option[WritePrecondition] = None)
      : Future[ObjectInfo] =
    val bytes = content(size)
    through.getOrElse(f.store).put(PutObjectRequest(Authorize.Always, Bucket, key, size, ByteStream(bytes),
      digestsOf(bytes), Owner, metadata, tags = tags, precondition = precondition))

  private def isTooLarge(err: Throwable, most: Int = Most): Assertion = err match
    case S3Error.InvalidRequest(message) =>
      message should fullyMatch regex
        s"The object's key, headers, metadata, tags and small content are too large together: \\d+ bytes, " +
          s"of at most $most"
    case other => fail(s"not InvalidRequest: $other")

  /** The Content-Disposition with which `write` makes an entry of exactly `most` bytes, from its refusal of a longer */
  private def fitting(most: Int)(write: Int => Future[Any]): Future[Int] =
    val tooLong = 16000
    write(tooLong).failed.map: err =>
      isTooLarge(err, most)
      val size = "(\\d+) bytes".r.findFirstMatchIn(err.getMessage).get.group(1).toInt
      tooLong - (size - most)

  /** The index's keys, tombstones included */
  private def indexKeys(f: Fixture): Future[Set[Key]] =
    for
      record <- f.buckets.getUnchecked(Bucket).map(_.get)
      keys <- f.buckets.indexTree(Bucket, record).foldLeft(Set.empty[Key])((acc, contents) => acc ++ contents.keys)
    yield keys

  private def uploadCount(f: Fixture): Future[Int] =
    for
      record <- f.buckets.getUnchecked(Bucket).map(_.get)
      count <- f.buckets.uploadsTree(Bucket, record).foldLeft(0)((n, contents) => n + contents.size)
    yield count

  /** The writes in the gateway's in-flight tree that have not ended */
  private def inFlight(f: Fixture): Future[Int] =
    f.gateway.inFlight().foldLeft(0): (n, contents) =>
      n + contents.values.count(vs => !InFlightEntries.parse(vs.value.bytes).value.isTombstone)

  /** Writes, straight into the tree, over the object at `k`: its entry with a Content-Disposition that makes it larger
    * than `Most`, though a node holds it
    */
  private def overfill(f: Fixture): Future[IndexValue.ObjectEntry] =
    for
      (entry, _) <- f.held()
      over = entry.copy(metadata = Some(IndexEntries.metadataToProto(disposed(Most))))
      _ <- f.rewrite(IndexValue().withEntry(over).toByteArray)
    yield over

  private def nodeSizes(f: Fixture): Future[Set[Int]] =
    f.buckets.getUnchecked(Bucket).map(_.get).map: record =>
      Set(record.indexRoot, record.uploadsRoot).map(r => Root(client, r.toByteArray).nodeAllocator.getMaxNodeSize(0))

  /** `record` with empty trees of `nodeSize`-byte nodes */
  private def withNodes(record: BucketRecord, nodeSize: Int): BucketRecord =
    def small(root: ByteString): ByteString =
      val decoded = Root(client, root.toByteArray)
      val nodes = new NodeAllocator(client, List(decoded.nodeAllocator.tiers.head._1 -> nodeSize))
      ByteString.copyFrom(decoded.copy(nodeAllocator = nodes).encode())
    record.copy(indexRoot = small(record.indexRoot), uploadsRoot = small(record.uploadsRoot))

  test("the most is the node less its bounds, or half of a small node"):
    Most shouldBe 12800
    MostUpload shouldBe 9671
    EntryRoom.most(2 * 3584, EntryRoom.IndexKeyBytes) shouldBe 3584
    EntryRoom.most(1000, EntryRoom.IndexKeyBytes) shouldBe 500
    EntryRoom.most(1000, EntryRoom.UploadKeyBytes) shouldBe 500

  test("an entry is checked with its key, and passes at the most, or if no larger than what it replaces"):
    val key = Key(new Array[Byte](43))
    def refused(size: Int, replaced: Option[Int]): Boolean =
      EntryRoom.check(NodeSize, EntryRoom.IndexKeyBytes, key, new Array[Byte](size),
        replaced.map(new Array[Byte](_))).isLeft
    val most = Most - 43
    refused(most, None) shouldBe false
    refused(most + 1, None) shouldBe true
    refused(most, Some(0)) shouldBe false
    refused(most + 1, Some(most)) shouldBe true
    refused(most + 1, Some(most + 1)) shouldBe false
    refused(most + 1, Some(most + 2)) shouldBe false

  atest("the largest objects the limits allow are neighbours, and are read back"):
    audited: _ =>
      val keys = longKeys(21)
      for
        f <- start()
        sizes <- nodeSizes(f)
        _ <- inTurn(keys)(store(f, _, Inline, Full, AllTags))
        infos <- Future.sequence(keys.map(f.head(_)))
        got <- Future.sequence(keys.map(k => f.store.get(GetObjectRequest(Authorize.Always, Bucket, k))))
        bodies <- Future.sequence(got.map(data => ByteStream.readAll(data.body, Inline)))
      yield
        sizes shouldBe Set(NodeSize)
        infos.map(_.key) shouldBe keys
        infos.map(_.metadata).toSet shouldBe Set(Full)
        infos.map(_.tags).toSet shouldBe Set(AllTags)
        bodies.forall(_.sameElements(content(Inline))) shouldBe true

  atest("objects and uploads whose entries are of just the most are neighbours, and one byte more is refused"):
    audited: _ =>
      val keys = longKeys(12)
      for
        f <- start()
        uploads = new Uploads(f.gateway, f.buckets, f.store)
        create = (key: String, n: Int) =>
          uploads.create(CreateUploadRequest(Authorize.Always, Bucket, key, Owner, disposed(n)))
        inEntry <- fitting(Most)(n => store(f, keys.head, 0, disposed(n)))
        inRecord <- fitting(MostUpload)(create(keys.head, _))
        _ <- inTurn(keys)(store(f, _, 0, disposed(inEntry)))
        _ <- inTurn(keys)(create(_, inRecord))
        entry <- store(f, "y" * 1024, 0, disposed(inEntry + 1)).failed
        record <- create("y" * 1024, inRecord + 1).failed
        stored <- indexKeys(f)
        count <- uploadCount(f)
      yield
        isTooLarge(entry)
        isTooLarge(record, MostUpload)
        stored shouldBe keys.map(IndexEntries.indexKey).toSet
        count shouldBe keys.size

  atest("uploads of keys of NULs, which their records' keys double, are neighbours at just the most"):
    audited: _ =>
      // Of 2061 bytes in the tree, and between them the longest there is, of 2067
      val keys = new Random(1).shuffle((0 until 10).map(i => "\u0000" * 1018 + f"$i%06d").toVector)
      val longest = "\u0000" * 1024
      for
        f <- start()
        uploads = new Uploads(f.gateway, f.buckets, f.store)
        create = (key: String, n: Int) =>
          uploads.create(CreateUploadRequest(Authorize.Always, Bucket, key, Owner, disposed(n)))
        inRecord <- fitting(MostUpload)(create(keys.head, _))
        inLongest <- fitting(MostUpload)(create(longest, _))
        _ <- inTurn(keys): key =>
          create(key, inRecord).flatMap(_ => create(longest, inLongest))
        refused <- create(longest, inLongest + 1).failed
        count <- uploadCount(f)
        listed <- uploads.listUploads(ListUploadsRequest(Authorize.Always, Bucket))
      yield
        UploadKeys.uploadKey(longest, UUID.randomUUID()).bytes.length shouldBe EntryRoom.UploadKeyBytes
        isTooLarge(refused, MostUpload)
        count shouldBe 2 * keys.size
        listed.uploads.map(_.key) shouldBe Vector.fill(keys.size)(longest) ++ keys.sorted

  atest("a PUT whose entry is too large is refused, and stores nothing"):
    audited: _ =>
      val key = longKeys(1).head
      for
        f <- start()
        // Larger than a node
        whole <- store(f, key, Inline, disposed(6000, Full), AllTags).failed
        // Smaller than one
        within <- store(f, key, 0, disposed(Most)).failed
        segment <- store(f, key, 5000, disposed(Most)).failed
        stored <- indexKeys(f)
        queue <- f.queue()
      yield
        List(whole, within, segment).foreach(isTooLarge(_))
        stored shouldBe empty
        queue shouldBe empty

  atest("a large PUT whose entry is too large is refused, and its staged data is queued to be freed"):
    audited: _ =>
      for
        f <- start()
        whole <- store(f, "k", 2 * Segment + 5, disposed(NodeSize)).failed
        within <- store(f, "k", 2 * Segment + 5, disposed(Most)).failed
        stored <- indexKeys(f)
        queue <- f.queue()
        running <- inFlight(f)
      yield
        isTooLarge(whole)
        isTooLarge(within)
        stored shouldBe empty
        queue.map(_.entry.isFreeObject) shouldBe List(true, true)
        running shouldBe 0

  atest("a refused PUT leaves the object it would have replaced, and a false condition is told first"):
    audited: _ =>
      for
        f <- holding(EntryFixtures.Kind.OneSegment)
        before <- f.held()
        refused <- store(f, "k", 0, disposed(NodeSize)).failed
        // Past the check before the body is read, the object is there when the entry is staged
        seamed = new SmallTreeStore(f.gateway, f.buckets, Segment, 256):
          override private[amoebas3] def checkEarly(name: String, record: BucketRecord, key: String,
                                                    precondition: Option[WritePrecondition]): Future[Unit] =
            Future.unit
        condition <- store(f, "k", 0, disposed(NodeSize), through = Some(seamed),
          precondition = Some(WritePrecondition.IfNoneMatch)).failed
        after <- f.held()
        queue <- f.queue()
      yield
        isTooLarge(refused)
        condition shouldBe a[S3Error.PreconditionFailed]
        after shouldBe before
        queue shouldBe empty

  for kind <- EntryFixtures.Kind.values do
    atest(s"a copy of ${kind.name} whose entry is too large is refused, and changes nothing"):
      audited: _ =>
        def copy(f: Fixture, bytes: Int): Future[ObjectInfo] =
          f.store.copy(CopyObjectRequest(Authorize.Always, Authorize.Always, Bucket, "copy", CopySource(Bucket, "k"),
            Owner, metadata = Some(disposed(bytes))))
        for
          f <- holding(kind)
          before <- f.held()
          whole <- copy(f, NodeSize).failed
          within <- copy(f, Most).failed
          after <- f.held()
          stored <- indexKeys(f)
          count <- f.count()
          queue <- f.queue()
        yield
          isTooLarge(whole)
          isTooLarge(within)
          after shouldBe before
          stored shouldBe Set(IndexEntries.indexKey("k"))
          count shouldBe Option.when(kind == EntryFixtures.Kind.Tree)(1L)
          queue shouldBe empty

  atest("CreateMultipartUpload is refused if its record is too large, and stores nothing"):
    audited: _ =>
      for
        f <- start()
        uploads = new Uploads(f.gateway, f.buckets, f.store)
        refused <- Future.sequence(List(NodeSize, Most).map: n =>
          uploads.create(CreateUploadRequest(Authorize.Always, Bucket, "k", Owner, disposed(n))).failed)
        count <- uploadCount(f)
      yield
        refused.foreach(isTooLarge(_, MostUpload))
        count shouldBe 0

  // One part of one segment, whose segment the entry names, and one of a tree, for which Complete assembles another
  for (what, size) <- List("one segment" -> 5000, "an assembled tree" -> (2 * Segment + 5)) do
    atest(s"Complete is refused if the object's entry is too large, of $what: the upload stays, and aborts"):
      audited: _ =>
        val bytes = content(size)
        val key = "k"
        // In nodes this small both trees take entries of half a node. In large ones a record that is taken leaves its
        // object's entry room
        val most = 2048
        for
          f <- start()
          _ <- change(f.service)(withNodes(_, 2 * most))
          uploads = new Uploads(f.gateway, f.buckets, f.store)
          create = (n: Int) =>
            uploads.create(CreateUploadRequest(Authorize.Always, Bucket, key, Owner, disposed(n)))
          // The object's entry has its size, MD5, write id and data as well
          n <- fitting(most)(create)
          upload <- create(n)
          part <- uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, key, upload.uploadId, 1, size,
            ByteStream(bytes), digestsOf(bytes)))
          complete = () => uploads.complete(CompleteUploadRequest(Authorize.Always, Bucket, key, upload.uploadId,
            Vector(CompletedPart(1, part.etag))))
          first <- complete().failed
          second <- complete().failed
          stored <- indexKeys(f)
          parts <- uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, key, upload.uploadId))
          running <- inFlight(f)
          freed <- f.queue()
          _ <- uploads.abort(AbortUploadRequest(Authorize.Always, Bucket, key, upload.uploadId))
          gone <- uploads.listParts(ListPartsRequest(Authorize.Always, Bucket, key, upload.uploadId)).failed
        yield
          isTooLarge(first, most)
          isTooLarge(second, most)
          stored shouldBe empty
          parts.parts shouldBe Vector(part)
          running shouldBe 0
          // Each assembly's tree, never the part's segments
          freed.map(_.entry.isFreeTree) shouldBe List.fill(if size > Segment then 2 else 0)(true)
          gone shouldBe a[S3Error.NoSuchUpload]

  atest("tags that make an entry too large are refused, and the old ones stay"):
    audited: _ =>
      val few = ObjectTags.of(Seq("a" -> "1")).fold(throw _, identity)
      for
        f <- start()
        _ <- store(f, "k", 0, disposed(Most - 1000), few)
        before <- f.held()
        refused <- f.setTags(AllTags).failed
        after <- f.held()
      yield
        isTooLarge(refused)
        after shouldBe before

  atest("an entry already over the most can shrink or keep its size, and never grow"):
    audited: _ =>
      for
        f <- start()
        _ <- store(f, "k", 10, ObjectMetadata(), AllTags)
        (entry, _) <- f.held()
        // With its tags, near what a node of one entry can hold
        over = entry.copy(metadata = Some(IndexEntries.metadataToProto(disposed(Most - 3000))))
        _ <- f.rewrite(IndexValue().withEntry(over).toByteArray)
        opened <- f.setAcl(CannedAcl.PublicRead).failed
        (unopened, _) <- f.held()
        _ <- f.setTags(ObjectTags.Empty)
        (untagged, _) <- f.held()
      yield
        // The ACL's two bytes: a private one takes none
        isTooLarge(opened)
        unopened shouldBe over
        untagged shouldBe over.copy(tags = Nil)

  atest("an entry over the most is made private, overwritten by one no larger, and deleted"):
    audited: _ =>
      for
        f <- start()
        _ <- f.put(EntryFixtures.Kind.Inline, acl = ObjectAcl(CannedAcl.PublicRead))
        over <- overfill(f)
        _ <- f.setAcl(CannedAcl.AuthenticatedRead)
        _ <- f.setAcl(CannedAcl.Private)
        (closed, _) <- f.held()
        larger <- store(f, "k", 0, disposed(Most + 100)).failed
        smaller <- store(f, "k", 0, disposed(Most - 10))
        now <- f.head()
        _ <- f.delete()
        gone <- f.head().failed
      yield
        closed shouldBe over.copy(acl = StoredAcl.ACL_PRIVATE)
        isTooLarge(larger)
        now shouldBe smaller
        gone shouldBe S3Error.NoSuchKey("k")

  atest("what a write replaces is judged as it is when the entry is staged"):
    audited: _ =>
      for
        f <- holding(EntryFixtures.Kind.Inline)
        _ <- overfill(f)
        store1 = f.seamed()
        // The larger entry, seen before the leaf is read, is gone when it is
        _ = store1.beforeIndexWrite = () => f.delete().flatMap(_ => waitForTransactionsToComplete())
        refused <- store(f, "k", 0, disposed(Most - 10), through = Some(store1)).failed
        gone <- f.head().failed
      yield
        isTooLarge(refused)
        gone shouldBe S3Error.NoSuchKey("k")

  atest("a condition and the size that both fail only once the leaf is read: the condition is told"):
    audited: _ =>
      for
        f <- holding(EntryFixtures.Kind.Inline)
        _ <- overfill(f)
        before <- f.head()
        seamed = f.seamed()
        writes = new AtomicInteger
        _ = seamed.beforeIndexWrite = () =>
          writes.incrementAndGet()
          f.put(EntryFixtures.Kind.Inline, seed = 2).flatMap(_ => waitForTransactionsToComplete())
        refused <- store(f, "k", 0, disposed(Most - 10), through = Some(seamed),
          precondition = Some(WritePrecondition.IfMatch(before.etag))).failed
        now <- f.head()
      yield
        // Both passed on the entry read first
        writes.get shouldBe 1
        refused shouldBe a[S3Error.PreconditionFailed]
        now.etag should not be before.etag
        now.size shouldBe EntryFixtures.Kind.Inline.size

  // A replacement over the most, taken as it is no larger than what it replaces, whose first attempt ends Unknown
  for (what, committed) <- List("committed is recognised" -> true, "did not commit is made again" -> false) do
    def store1(f: Fixture): Seamed =
      f.seamed(if committed then PartialFunction.empty else { case 1 => Future.failed(unknown()) })

    def reported(): Future[Unit] = if committed then nextCommitReportedUnknown() else Future.unit

    val attempts = if committed then 1 else 2

    atest(s"a PUT over the most, of unknown outcome, that $what"):
      audited: _ =>
        for
          f <- holding(EntryFixtures.Kind.Inline)
          _ <- overfill(f)
          seamed = store1(f)
          _ <- reported()
          put <- store(f, "k", 0, disposed(Most - 10), through = Some(seamed))
          now <- f.head()
          fresh <- store(f, "new", 0, disposed(Most - 10)).failed
        yield
          net.pendingUnknownCommits shouldBe 0
          seamed.prepares.get shouldBe attempts
          now shouldBe put
          now.metadata shouldBe disposed(Most - 10)
          isTooLarge(fresh)

    atest(s"a change of an entry over the most, of unknown outcome, that $what"):
      audited: _ =>
        for
          f <- start()
          _ <- f.put(EntryFixtures.Kind.Inline, acl = ObjectAcl(CannedAcl.PublicRead))
          over <- overfill(f)
          seamed = store1(f)
          _ <- reported()
          _ <- f.setAcl(CannedAcl.AuthenticatedRead, through = seamed)
          (now, _) <- f.held()
        yield
          net.pendingUnknownCommits shouldBe 0
          seamed.prepares.get shouldBe attempts
          now shouldBe over.copy(acl = StoredAcl.ACL_AUTHENTICATED_READ)
