package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketDeletionTask, BucketObjectLock, BucketRegistry,
  BucketSettings, Buckets, BucketVersioning as Versioning}
import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, BucketState, CleanupEntry, IndexValue, ObjectVersion}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketVersioning, BypassGovernance, ByteRange, CannedAcl,
  CopyObjectRequest, CopySource, DefaultRetention, DeleteCondition, DeleteObjectRequest, DeleteResult,
  GetObjectRequest, HeadObjectRequest, ListObjectPartsRequest, ListObjectPartsResult, ObjectData, ObjectInfo,
  LegalHold, ObjectLock, ObjectLockConfiguration, ObjectRetention, ObjectTags, PutObjectAclRequest,
  PutObjectTagsRequest, RetentionMode, WritePrecondition}
import io.github.aspen_ddp.aspen.{LogCapture, PinAudit}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.client.internal.transaction.TransactionBuilder.Built
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, NodeAllocator, Root, TieredKeyValueList, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}

import com.google.protobuf.{ByteString, CodedOutputStream, WireFormat}
import scalapb.UnknownFieldSet

import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.Random

object VersionFixtures:
  /** About as small as a node can be: an entry of an object takes some 140 bytes, and `EntryRoom` allows half a node */
  val SmallNode = 512

  /** `set`, which sets the versioning of the bucket `name`; from then on its index and its versions tree split their
    * nodes at `SmallNode` bytes. Meanwhile they do not, as that would refuse to set it
    */
  def onSmallNodes(service: Service, buckets: BucketRegistry, name: String)(set: => Future[Unit]): Future[Unit] =
    given ExecutionContext = service.client.clientContext
    for
      _ <- splitNodesAt(service, buckets, name, Service.TreeNodeSize, Service.VersionsNodeSize)
      _ <- set
      _ <- splitNodesAt(service, buckets, name, SmallNode, SmallNode)
    yield ()

  private def splitNodesAt(service: Service, buckets: BucketRegistry, name: String, index: Int, versions: Int)
      : Future[Unit] =
    val client = service.client
    given ExecutionContext = client.clientContext

    def resized(root: ByteString, nodeSize: Int): ByteString =
      val decoded = Root(client, root.toByteArray)
      val nodes = new NodeAllocator(client, List(decoded.nodeAllocator.tiers.head._1 -> nodeSize))
      ByteString.copyFrom(decoded.copy(nodeAllocator = nodes).encode())

    def onFailure(err: Throwable): Future[Unit] = err match
      case _: TransactionAborted | _: KeyNotAtRevision => Future.unit
      case _ => Future.failed(StopRetrying(err))

    // The split of a node of either tree may write its root into the record meanwhile
    client.retryStrategy.retryUntilSuccessful(onFailure):
      for
        (record, revision) <- buckets.getRevised(name, new AccessCheck(Authorize.Always))
        changed = record.copy(indexRoot = resized(record.indexRoot, index),
          versionsRoot = resized(record.versionsRoot, versions))
        _ <- client.transact: tx =>
          given Transaction = tx
          service.tree(ServiceTree.Buckets, settled = false).prepareUpdates(
            List(TKVLInsert(Buckets.registryKey(name), Value(changed.toByteArray), requiredRevision = Some(revision))),
            Nil)
      yield ()

/** What the suites of versioned buckets share, over `DeleteFixtures` */
trait VersionFixtures extends DeleteFixtures:

  /** The sizes of an object kept inline, in one segment, and in a root object, by what holds it */
  protected val Sizes: List[(String, Int)] = List("inline" -> 10, "segment" -> 5000, "root object" -> (Segment + 10))

  protected def bytesOf(size: Int, seed: Int): Array[Byte] =
    val bytes = new Array[Byte](size)
    new Random(seed).nextBytes(bytes)
    bytes

  /** Runs `f` over `values`, one after the other */
  protected def each[A, B](values: Seq[A])(f: A => Future[B]): Future[Vector[B]] =
    values.foldLeft(Future.successful(Vector.empty[B])): (done, value) =>
      done.flatMap(all => f(value).map(all :+ _))

  /** What `f` answers, and the errors that it logged in the package `objects` with `word` in them. Other suites may log
    * at the same time
    */
  protected def errorsWith[A](word: String)(f: => Future[A]): Future[(A, List[String])] =
    val lines = new ConcurrentLinkedQueue[String]
    val handler = scribe.handler.LogHandler(scribe.Level.Error)(r => lines.add(r.logOutput.plainText))
    LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.objects", handler)(f)
      .map((_, lines.asScala.toList.filter(_.contains(word))))

  /** Fields that are not known */
  protected val Unknown: UnknownFieldSet = UnknownFieldSet(Map(100 -> UnknownFieldSet.Field(varint = Seq(1L))))

  /** `value`, of an entry whose length is `lost` bytes too small: its last fields are then the value's, not known there
    */
  protected def shortened(value: IndexValue, lost: Int): IndexValue =
    val entry = value.getEntry.toByteArray
    val out = ByteString.newOutput()
    val coded = CodedOutputStream.newInstance(out)
    coded.writeTag(IndexValue.ENTRY_FIELD_NUMBER, WireFormat.WIRETYPE_LENGTH_DELIMITED)
    coded.writeUInt32NoTag(entry.length - lost)
    coded.writeRawBytes(entry)
    coded.flush()
    IndexEntries.parse(out.toByteString.toByteArray)

  /** Where a value can have fields that are not known, by which its lock may be lost, with a change that puts them
    * there. None leaves a lock that can be read
    */
  protected val unknowns: List[(String, IndexValue => IndexValue)] =
    val held = ObjectLock(Some(ObjectRetention(RetentionMode.Compliance, Instant.parse("2100-01-01T00:00:00Z"))),
      Some(LegalHold.On))
    def inEntry(change: IndexValue.ObjectEntry => IndexValue.ObjectEntry)(value: IndexValue): IndexValue =
      value.withEntry(change(value.getEntry))
    val checksum = codec.Checksum("CRC32", ByteString.copyFrom(new Array[Byte](4)), unknownFields = Unknown)
    List(
      "its value, all of its lock" -> (value => shortened(inEntry(EntryLocks.set(_, held))(value), 14)),
      "its value, a hold" -> (value => shortened(inEntry(EntryLocks.set(_, held.copy(retention = None)))(value), 3)),
      "its entry" -> inEntry(_.copy(unknownFields = Unknown)),
      "its version message" -> inEntry(entry =>
        entry.copy(version = entry.version.map(_.copy(unknownFields = Unknown)))),
      "its metadata" -> inEntry(_.withMetadata(codec.Metadata(unknownFields = Unknown))),
      "its user metadata" -> inEntry(_.withMetadata(codec.Metadata(user =
        Seq(codec.Metadata.UserMeta("a", "b", unknownFields = Unknown))))),
      "its checksum" -> inEntry(_.withChecksum(checksum)),
      "its part's checksum" -> inEntry(_.withPartChecksum(checksum)),
      "a tag" -> inEntry(_.withTags(Seq(codec.Tag("a", "b"), codec.Tag("c", "d", unknownFields = Unknown)))))

  /** A version as one of the two trees holds it. `current`: the index */
  case class Stored(id: VersionId, value: IndexValue, current: Boolean):
    def entry: IndexValue.ObjectEntry = value.getEntry
    def message: ObjectVersion = entry.version.get

  /** An ObjectStore that a test looks into and disturbs: what each write staged, the latest first, and calls before the
    * index is written, once a write's entry is staged, once a PUT or a copy is, before the key is read settled for a
    * write, and before a retry reads what an attempt of unknown outcome did, of a large PUT its root object. A DELETE
    * calls `atPrepared` too, and one without a version `beforeView`. So does a change of tags or an ACL. `atCopyRead`
    * is called when a copy has read its source's entry. `betweenTrees` is called when a request that names a version
    * has read the index, before it reads the versions tree, and `beforeIndexRead` before each of its reads of the
    * index. `beforeWalk` is called once the index was read, before a walk of the archived versions, and
    * `beforeArchiveWrite` before the versions tree's update is staged. `indexWalked` is called when a listing of
    * versions has read the index first, and `versionsWalked` when it has then read the versions tree, both for a page
    * and for a key by itself. Each is told how often it was called, from 1
    */
  class VersionSeams(gateway: Gateway, buckets: BucketRegistry)
      extends SmallTreeStore(gateway, buckets, Segment, 256):
    @volatile var beforeIndexWrite: Int => Future[Any] = _ => Future.unit
    @volatile var beforeView: Int => Future[Any] = _ => Future.unit
    @volatile var onStaged: (Int, Transaction) => Unit = (_, _) => ()
    @volatile var beforeStagingRead: Int => Future[Any] = _ => Future.unit
    @volatile var atPrepared: Int => Future[Any] = _ => Future.unit
    @volatile var beforeRecognition: Int => Future[Any] = _ => Future.unit
    @volatile var atCopyRead: Int => Future[Any] = _ => Future.unit
    @volatile var betweenTrees: Int => Future[Any] = _ => Future.unit
    @volatile var beforeIndexRead: Int => Future[Any] = _ => Future.unit
    @volatile var beforeWalk: Int => Future[Any] = _ => Future.unit
    @volatile var beforeArchiveWrite: Int => Future[Any] = _ => Future.unit
    @volatile var indexWalked: Int => Future[Any] = _ => Future.unit
    @volatile var versionsWalked: Int => Future[Any] = _ => Future.unit
    /** Where a listing of versions began its walks of the index and of the versions tree, the latest first */
    @volatile var indexWalkStarts, versionsWalkStarts: List[Seq[Byte]] = Nil
    /** How often a listing of versions has read the index first, and how often then the versions tree */
    val indexListings, versionsListings = new AtomicInteger
    @volatile var staged: List[VersionStore.StagedWrite] = Nil
    @volatile private var writing = Set.empty[Key]
    /** What each write of the index put there, the latest first */
    @volatile var inserted: List[List[TKVLInsert]] = Nil
    private val indexWrites, views, stagings, stagingReads, prepares, recognitions = new AtomicInteger

    private val indexReads, walks, archiveWrites, copyReads = new AtomicInteger

    /** How often a request has gone from the index to the versions tree, and how many deletes were staged */
    val rounds, deletes = new AtomicInteger

    override private[amoebas3] lazy val versions: VersionStore =
      new VersionStore(gateway, buckets, this):
        override private[amoebas3] val reads: VersionReads =
          new VersionReads(gateway, buckets, VersionSeams.this):
            override private[objects] def indexRead(): Future[Unit] =
              betweenTrees(rounds.incrementAndGet()).map(_ => ())
            override private[objects] def walkStarts(): Future[Unit] =
              beforeWalk(walks.incrementAndGet()).map(_ => ())
            override private[objects] def readIndex(name: String, record: BucketRecord, key: String)
                : Future[Option[ValueState]] =
              beforeIndexRead(indexReads.incrementAndGet()).flatMap(_ => super.readIndex(name, record, key))
        override private[objects] def archiveWrite(): Future[Unit] =
          beforeArchiveWrite(archiveWrites.incrementAndGet()).map(_ => ())

    override private[amoebas3] lazy val versionListing: VersionListing =
      new VersionListing(buckets, versions):
        override private[objects] def indexWalked(): Future[Unit] =
          VersionSeams.this.indexWalked(indexListings.incrementAndGet()).map(_ => ())
        override private[objects] def versionsWalked(): Future[Unit] =
          VersionSeams.this.versionsWalked(versionsListings.incrementAndGet()).map(_ => ())
        override private[objects] def indexWalkStarted(from: Array[Byte]): Unit =
          indexWalkStarts = from.toSeq :: indexWalkStarts
        override private[objects] def versionsWalkStarted(from: Array[Byte]): Unit =
          versionsWalkStarts = from.toSeq :: versionsWalkStarts

    /** Whether the latest call of `beforeIndexWrite` is for a write of `key` */
    def stagesNow(key: String): Boolean = writing(IndexEntries.indexKey(key))

    override private[objects] def indexWriteAll(name: String, record: BucketRecord, inserts: List[TKVLInsert])
                                               (using Transaction): Future[Map[Key, Option[ValueState]]] =
      writing = inserts.map(_.key).toSet
      inserted = inserts :: inserted
      beforeIndexWrite(indexWrites.incrementAndGet()).flatMap(_ => super.indexWriteAll(name, record, inserts))

    override private[amoebas3] def confirmHeld(name: String, record: BucketRecord, key: Key)
        : Future[Option[ValueState]] =
      beforeView(views.incrementAndGet()).flatMap(_ => super.confirmHeld(name, record, key))

    override private[amoebas3] def stageWrite(name: String, record: BucketRecord, key: String,
                                              entry: IndexValue.ObjectEntry, precondition: Option[WritePrecondition],
                                              takesOver: Boolean)
                                             (using tx: Transaction): Future[VersionStore.StagedWrite] =
      super.stageWrite(name, record, key, entry, precondition, takesOver).map: write =>
        staged = write :: staged
        onStaged(stagings.incrementAndGet(), tx)
        write

    override private[objects] def stagingCommitted(rootObject: KeyValueObjectPointer, required: ObjectRevision)
        : Future[Boolean] =
      beforeStagingRead(stagingReads.incrementAndGet()).flatMap(_ => super.stagingCommitted(rootObject, required))

    private def prepared(): Future[Unit] = atPrepared(prepares.incrementAndGet()).map(_ => ())
    override private[objects] def putPrepared(): Future[Unit] = prepared()
    override private[objects] def copyRead(): Future[Unit] = atCopyRead(copyReads.incrementAndGet()).map(_ => ())
    override private[objects] def copyPrepared(): Future[Unit] = prepared()
    override private[objects] def changePrepared(): Future[Unit] = prepared()
    override private[objects] def deletePrepared(): Future[Unit] =
      deletes.incrementAndGet()
      prepared()

    override private[objects] def recognisedPut(name: String, record: BucketRecord, key: String, writeId: UUID,
                                                required: Option[ObjectRevision])
        : Future[ObjectStore.PutRecognition] =
      beforeRecognition(recognitions.incrementAndGet())
        .flatMap(_ => super.recognisedPut(name, record, key, writeId, required))

  /** A test of a bucket whose versions keep to their rules when it is over (`Fixture.versions`), and that then, once
    * the cleanup queue is empty, holds the data of those versions, and no other that was written through its fixture
    */
  protected def tested(name: String)(body: Fixture => Future[Any]): Unit =
    atest(name):
      audited: _ =>
        for
          base <- setup()
          store = new VersionSeams(base.gateway, base.buckets)
          f = base.through(store)
          _ <- body(f)
          _ <- f.holdsItsVersionsData(store.staged.flatMap(write => dataOf(write.entry)).toSet)
        yield succeed

  /** The counts of the root objects that `versions` name */
  protected def countsOf(versions: Vector[Stored]): Future[Set[Long]] =
    val roots = versions.flatMap(v => IndexEntries.rootObject(v.entry)).distinct
    Future.traverse(roots)(RootObjects.read(client, _, client.settledReader)).map(_.map(_.count).toSet)

  /** Whether a transaction writes or requires `key` of the index: the commit of a write of it */
  protected def writes(key: String)(txd: TransactionDescription): Boolean =
    names(IndexEntries.indexKey(key), txd)

  /** Whether a transaction writes or requires `key` of the index or its archived version `id` */
  protected def removes(key: String, id: VersionId)(txd: TransactionDescription): Boolean =
    writes(key)(txd) || names(VersionId.treeKey(key, id), txd)

  private def names(key: Key, txd: TransactionDescription): Boolean =
    txd.requirements.collect { case update: KeyValueUpdate => update.requirements }.flatten.exists:
      case KeyValueUpdate.KeyRevision(k, _) => k == key
      case KeyValueUpdate.DoesNotExist(k) => k == key
      case _ => false

  extension (f: Fixture)
    /** Empties the cleanup queue. Fails unless every version then reads whole, and all else of `written` is freed */
    def holdsItsVersionsData(written: Set[ByteString]): Future[Unit] =
      for
        _ <- f.drain()
        versions <- f.versions
        entries = versions.values.flatten.flatMap(_.value.value.entry).toVector
        contents <- each(entries)(entry => f.content(entry).map(_.size.toLong))
        gone = (written -- entries.flatMap(dataOf)).toSeq
        gonePointers = gone.map(bytes => ObjectPointer(bytes.toByteArray))
        proven <- freed(gonePointers)
      yield
        contents shouldBe entries.map(_.size)
        withClue(s"of ${gonePointers.zip(proven)}: "):
          proven.forall(identity) shouldBe true
        ()

    /** Marks the bucket as one that is being deleted */
    def markDeleting(): Future[Unit] =
      f.buckets.readState(f.record).flatMap: (_, revision) =>
        client.transact: tx =>
          given Transaction = tx
          Buckets.prepareSetState(f.record, BucketDeletionTask.deleting(UUID.randomUUID()), revision)
          Future.unit

    /** Marks the bucket live again */
    def markLive(): Future[Unit] =
      f.buckets.readState(f.record).flatMap: (_, revision) =>
        client.transact: tx =>
          given Transaction = tx
          Buckets.prepareSetState(f.record, BucketState().withLive(BucketState.Live()), revision)
          Future.unit

    /** Makes the writes `inserts` of the index: a transaction that arrives late */
    def arrive(inserts: List[TKVLInsert]): Future[Unit] =
      client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: a key absent until now")
        f.buckets.indexTree(Bucket, f.record, settled = false).prepareUpdates(inserts, Nil)
      .map(_ => ())

    /** Deletes every version of every key, or of `key`, for good */
    def removeAll(key: Option[String] = None): Future[Unit] =
      f.versions.flatMap: all =>
        each(all.toSeq.filter((k, _) => key.forall(_ == k))): (k, versions) =>
          f.change(k, VersionChange.Remove(versions.map(_.id).toSet))
        .map(_ => ())

    /** What the versions of `key` are, the newest first: `null` or `id`, and the seed of their content, 0 of a marker.
      * By `seeds`, the content of each seed
      */
    def shape(key: String, seeds: Map[Seq[Byte], Int]): Future[Vector[(String, Int)]] =
      for
        versions <- f.versionsOf(key)
        contents <- each(versions): v =>
          v.value.value.entry.fold(Future.successful(0))(entry => f.content(entry).map(seeds))
      yield
        versions.map(v => if Versions.isNull(v.value) then "null" else "id").zip(contents)

    /** The bytes that the index has at `key` */
    def inIndex(key: String): Future[Array[Byte]] =
      f.buckets.indexTree(Bucket, f.record).get(IndexEntries.indexKey(key)).map(_.get.value.bytes)

    /** The bytes of the archived version `id` of `key` */
    def inArchive(key: String, id: VersionId): Future[Array[Byte]] =
      f.buckets.versionsTree(Bucket, f.record).get(VersionId.treeKey(key, id)).map(_.get.value.bytes)

    /** Writes `bytes` over the archived version `id` of `key` */
    def overwriteArchived(key: String, id: VersionId, bytes: Array[Byte]): Future[Unit] =
      val treeKey = VersionId.treeKey(key, id)
      for
        held <- f.buckets.versionsTree(Bucket, f.record).get(treeKey).map(_.get)
        _ <- client.transact: tx =>
          given Transaction = tx
          f.buckets.versionsTree(Bucket, f.record, settled = false)
            .prepareUpdates(List(TKVLInsert(treeKey, Value(bytes), requiredRevision = Some(held.revision))), Nil)
      yield ()

    /** The archived versions of all keys, by their tree's order, and their bytes */
    def archived: Future[Vector[(VersionId, Seq[Byte])]] =
      val found = Vector.newBuilder[(VersionId, Seq[Byte])]
      f.buckets.versionsTree(Bucket, f.record).foreach: (_, k, vs) =>
        found += VersionId.keyParts(k)._2 -> vs.value.bytes.toSeq
        Future.unit
      .map(_ => found.result())

    def turn(to: BucketVersioning): Future[Unit] =
      val service = f.gateway.service
      new Versioning(service, f.buckets, new BucketSettings(service, f.buckets))
        .set(Bucket, new AccessCheck(Authorize.Always), to)

    /** Turns Object Lock on, in a bucket whose versioning is Enabled, with the default retention `default` */
    def turnLocksOn(default: Option[DefaultRetention] = None): Future[Unit] =
      val service = f.gateway.service
      new BucketObjectLock(service, f.buckets, new BucketSettings(service, f.buckets))
        .set(Bucket, new AccessCheck(Authorize.Always), ObjectLockConfiguration(default))

    /** Makes `change` of the bucket's record, past every rule: to damage it */
    def changeRecord(change: BucketRecord => BucketRecord): Future[Unit] =
      val key = Buckets.registryKey(Bucket)
      val service = f.gateway.service
      for
        _ <- waitForTransactionsToComplete()
        held <- service.tree(ServiceTree.Buckets).get(key).map(_.get)
        changed = change(BucketRecord.parseFrom(held.value.bytes))
        _ <- client.transact: tx =>
          given Transaction = tx
          val insert = TKVLInsert(key, Value(changed.toByteArray), requiredRevision = Some(held.revision))
          service.tree(ServiceTree.Buckets, settled = false).prepareUpdates(List(insert), Nil)
        _ <- waitForTransactionsToComplete()
      yield ()

    /** Gives `version`, an object of `key`, the lock `lock`, past every rule */
    def lock(key: String, version: Stored, lock: ObjectLock): Future[Unit] =
      f.changeEntry(key, version)(EntryLocks.set(_, lock))

    /** Makes `change` of the entry of `version`, an object of `key`, past every rule */
    def changeEntry(key: String, version: Stored)(change: IndexValue.ObjectEntry => IndexValue.ObjectEntry)
        : Future[Unit] =
      f.changeValue(key, version)(value => value.withEntry(change(value.getEntry)))

    /** The same of its whole value */
    def changeValue(key: String, version: Stored)(change: IndexValue => IndexValue): Future[Unit] =
      val place = if version.current then Place.Index else Place.Archive(version.id)
      val (tree, treeKey) =
        if version.current then (f.buckets.indexTree(Bucket, f.record), IndexEntries.indexKey(key))
        else (f.buckets.versionsTree(Bucket, f.record), VersionId.treeKey(key, version.id))
      for
        held <- tree.get(treeKey).map(_.get)
        value = change(IndexEntries.parse(held.value.bytes))
        _ <- client.transact: tx =>
          given Transaction = tx
          f.store.versions.stageChange(Bucket, f.record, key, place, value, held.revision)
      yield ()

    /** `turn`, after which the trees are of small nodes (`VersionFixtures.onSmallNodes`) */
    def turnSmall(to: BucketVersioning): Future[Unit] =
      VersionFixtures.onSmallNodes(f.gateway.service, f.buckets, Bucket)(f.turn(to))

    def through(store: ObjectStore): Fixture = f.copy(through = Some(store))

    def get(key: String, id: Option[String] = None, part: Option[Int] = None,
            range: Option[ByteRange] = None): Future[ObjectData] =
      f.store.get(GetObjectRequest(Authorize.Always, Bucket, key, _ => Right(range), id, part))

    /** The bytes that a GET answers */
    def bytes(key: String, id: Option[String] = None, part: Option[Int] = None,
              range: Option[ByteRange] = None): Future[Seq[Byte]] =
      f.get(key, id, part, range).flatMap(data => ByteStream.readAll(data.body, 1L << 24)).map(_.toSeq)

    def head(key: String, id: Option[String] = None): Future[ObjectInfo] =
      f.store.head(HeadObjectRequest(Authorize.Always, Bucket, key, id))

    /** A DELETE, of the version `id` if given */
    def remove(key: String, id: Option[String] = None, condition: Option[DeleteCondition] = None,
               bypass: BypassGovernance = _ => false): Future[DeleteResult] =
      f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key, id, condition, bypass))

    /** Gives the version `id` of `key`, or the current one, the tags `tags`, and answers what the request does */
    def tagged(key: String, id: Option[String], tags: (String, String)*): Future[Option[String]] =
      f.store.putTags(PutObjectTagsRequest(Authorize.Always, Bucket, key, ObjectTags.stored(tags), id))

    /** The same of its ACL */
    def closed(key: String, id: Option[String], acl: CannedAcl): Future[Option[String]] =
      f.store.putAcl(PutObjectAclRequest(Authorize.Always, Bucket, key, acl, id))

    /** A page of all of its parts */
    def parts(key: String, id: Option[String] = None): Future[ListObjectPartsResult] =
      f.store.listParts(ListObjectPartsRequest(Authorize.Always, Bucket, key, versionId = id))

    /** Copies the version `id` of `from`, or the current one, to `to`, with the source's metadata and tags, and with
      * `lock`
      */
    def copyVersion(from: String, id: Option[String], to: String, bucket: String = Bucket,
                    select: ObjectInfo => Either[S3Error, Unit] = _ => Right(()),
                    lock: ObjectLock = ObjectLock.None): Future[ObjectInfo] =
      f.store.copy(CopyObjectRequest(Authorize.Always, Authorize.Always, bucket, to, CopySource(Bucket, from, id),
        AmoebaS3Suite.Owner, None, select, lock = lock))

    /** Every version of every key that is not a tombstone, the current one first, then the archived ones in the order
      * of their tree. Fails if they are not as they always must be
      */
    def versions: Future[Map[String, Vector[Stored]]] =
      val found = Vector.newBuilder[(Key, Array[Byte])]
      for
        index <- f.index
        _ <- f.buckets.versionsTree(Bucket, f.record).foreach: (_, k, vs) =>
          found += k -> vs.value.bytes
          Future.unit
      yield
        val archived = found.result().map: (k, bytes) =>
          val (key, id) = VersionId.keyParts(k)
          key -> Stored(id, f.asRead(bytes), current = false)
        val current = index.collect { case (key, value, _) if !value.value.isTombstone =>
          key -> Stored(Versions.idOf(value), value, current = true) }
        val all = (current ++ archived).groupMap(_._1)(_._2)
        for (key, versions) <- all do
          withClue(s"$key: "):
            checkKey(versions)
        all

    private def checkKey(versions: Vector[Stored]): Unit =
      versions.head.current shouldBe true
      versions.tail.foreach(_.current shouldBe false)
      versions.count(v => Versions.isNull(v.value)) should be <= 1
      versions.map(_.id) shouldBe versions.map(_.id).distinct.sorted
      versions.map(_.id.ordinal) shouldBe versions.map(_.id.ordinal).distinct
      Versions.nullVersion(versions.head.value) shouldBe versions.tail.find(v => Versions.isNull(v.value)).map(_.id)
      for version <- versions.tail do
        Versions.idOf(version.value) shouldBe version.id
        Versions.nullVersion(version.value) shouldBe None
        Versions.lastPromotion(version.value) shouldBe 0

    def versionsOf(key: String): Future[Vector[Stored]] = f.versions.map(_.getOrElse(key, Vector.empty))

    /** The content of `entry`, whichever tree holds it */
    def content(entry: IndexValue.ObjectEntry): Future[Seq[Byte]] =
      (IndexEntries.segment(entry), IndexEntries.rootObject(entry)) match
        case (Some(segment), _) => client.read(segment).map(_.data.getByteArray.toSeq)
        case (_, Some(_)) =>
          f.store.rootOf(entry).map(_.get).flatMap: (rootObject, root) =>
            ByteStream.readAll(f.store.segmentStream(rootObject, root, entry.size, 0, entry.size - 1), entry.size)
              .map(_.toSeq)
        case _ => Future.successful(entry.getInline.toByteArray.toSeq)

    /** The content of every version of `key`, the newest first */
    def contents(key: String): Future[Vector[Seq[Byte]]] =
      f.versionsOf(key).flatMap(versions => Future.traverse(versions)(v => f.content(v.entry)))

    /** The segments and root objects queued to be freed */
    def frees: Future[List[ByteString]] =
      queued(f.gateway).map(_.map(_._2.entry).collect:
        case CleanupEntry.Entry.FreeData(data) => data.segments.toList
        case CleanupEntry.Entry.FreeObject(freed) => List(freed.rootObject)
      .map(_.toList).flatten)

    /** Makes `change` of `key` in one transaction, as the planner says. `beforeCommit` runs once it is staged */
    def change(key: String, change: VersionChange, beforeCommit: () => Future[Any] = () => Future.unit)
        : Future[VersionPlan] =
      val now = System.currentTimeMillis()
      for
        record <- f.buckets.getUnchecked(Bucket).map(_.get)
        view <- f.store.versions.reads.view(Bucket, record, key, change)
        plan = f.store.versions.planOf(record, view, change, now)
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: a key without a version")
          f.store.versions.stage(Bucket, record, Vector((key, view, plan)), UUID.randomUUID(), now)
            .flatMap(f.store.prepareCleanups)
            .flatMap(_ => beforeCommit())
      yield plan

  /** The segment or root object that holds the data of `entry`, if any */
  protected def dataOf(entry: IndexValue.ObjectEntry): List[ByteString] =
    entry.data.segment.toList ++ entry.data.rootObject

  /** What a request read and wrote: settled reads of the bucket's record, of its state and of its trees, and the number
    * of objects that each of its transactions names, fewest first
    */
  case class Cost(records: Int, states: Int, index: Int, versions: Int, uploads: Int, transactions: List[Int])

  /** The transactions of requests: not those with which Aspen marks missed updates and lists new objects, which come at
    * any time
    */
  private def ofRequests(audit: PinAudit): List[Built] =
    audit.builtExceptMarks.filterNot(_.description.notes.exists(_.contains("cannot add the entry once the object is")))

  /** A registry whose first request goes by `stale`, a record of the bucket read some time ago */
  class StaleRegistry(service: Service, stale: BucketRecord) extends BucketRegistry(service):
    private val asked = new AtomicBoolean
    override def getRevised(name: String, check: AccessCheck): Future[(BucketRecord, ObjectRevision)] =
      super.getRevised(name, check).map: (record, revision) =>
        (if asked.compareAndSet(false, true) then stale else record, revision)

  /** A registry counting the settled reads of the bucket's record, and the settled trees opened, one for each read of a
    * key or walk
    */
  class CountingRegistry(service: Service) extends BucketRegistry(service):
    private val records, states, index, versions, uploads = new AtomicInteger

    override private[amoebas3] def recordRead(name: String): Unit = records.incrementAndGet()

    override def readState(record: BucketRecord): Future[(BucketState, ObjectRevision)] =
      states.incrementAndGet()
      super.readState(record)

    override def indexTree(name: String, record: BucketRecord, settled: Boolean,
                           deadlinePerRead: Boolean): TieredKeyValueList =
      if settled then index.incrementAndGet()
      super.indexTree(name, record, settled, deadlinePerRead)

    override def versionsTree(name: String, record: BucketRecord, settled: Boolean,
                              deadlinePerRead: Boolean): TieredKeyValueList =
      if settled then versions.incrementAndGet()
      super.versionsTree(name, record, settled, deadlinePerRead)

    override def uploadsTree(name: String, record: BucketRecord, settled: Boolean,
                             deadlinePerRead: Boolean): TieredKeyValueList =
      if settled then uploads.incrementAndGet()
      super.uploadsTree(name, record, settled, deadlinePerRead)

    /** What `request`, the only one running, costs, and its answer */
    def costOf[A](audit: PinAudit)(request: => Future[A]): Future[(Cost, A)] =
      for
        _ <- waitForTransactionsToComplete()
        counters = List(records, states, index, versions, uploads)
        before = counters.map(_.get)
        built = ofRequests(audit).size
        answer <- request
      yield
        val read = counters.zip(before).map(_.get - _)
        val objects = ofRequests(audit).drop(built).map(_.description.allReferencedObjectsSet.size)
        (Cost(read(0), read(1), read(2), read(3), read(4), objects.sorted), answer)
