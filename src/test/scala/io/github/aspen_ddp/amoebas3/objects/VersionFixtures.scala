package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSettings, BucketVersioning as Versioning}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, BucketState, CleanupEntry, IndexValue, ObjectVersion}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketVersioning, ByteRange, DeleteCondition, DeleteObjectRequest,
  DeleteResult, GetObjectRequest, HeadObjectRequest, ObjectData, ObjectInfo, WritePrecondition}
import io.github.aspen_ddp.aspen.PinAudit
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.internal.transaction.TransactionBuilder.Built
import io.github.aspen_ddp.aspen.client.tkvl.{TieredKeyValueList, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectRevision}

import com.google.protobuf.ByteString

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.util.Random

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

  /** A version as one of the two trees holds it. `current`: the index */
  case class Stored(id: VersionId, value: IndexValue, current: Boolean):
    def entry: IndexValue.ObjectEntry = value.getEntry
    def message: ObjectVersion = entry.version.get

  /** An ObjectStore that a test looks into and disturbs: what each write staged, the latest first, and calls before the
    * index is written, once a write's entry is staged, once a PUT or a copy is, before the key is read settled for a
    * write, and before a retry reads what an attempt of unknown outcome did, of a large PUT its root object. Each is
    * told how often it was called, from 1
    */
  class VersionSeams(gateway: Gateway, buckets: BucketRegistry)
      extends SmallTreeStore(gateway, buckets, Segment, 256):
    @volatile var beforeIndexWrite: Int => Future[Any] = _ => Future.unit
    @volatile var beforeView: Int => Future[Any] = _ => Future.unit
    @volatile var onStaged: (Int, Transaction) => Unit = (_, _) => ()
    @volatile var beforeStagingRead: Int => Future[Any] = _ => Future.unit
    @volatile var atPrepared: Int => Future[Any] = _ => Future.unit
    @volatile var beforeRecognition: Int => Future[Any] = _ => Future.unit
    @volatile var staged: List[VersionStore.StagedWrite] = Nil
    @volatile private var writing = Set.empty[Key]
    private val indexWrites, views, stagings, stagingReads, prepares, recognitions = new AtomicInteger

    /** Whether the latest call of `beforeIndexWrite` is for a write of `key` */
    def stagesNow(key: String): Boolean = writing(IndexEntries.indexKey(key))

    override private[objects] def indexWriteAll(name: String, record: BucketRecord, inserts: List[TKVLInsert])
                                               (using Transaction): Future[Map[Key, Option[ValueState]]] =
      writing = inserts.map(_.key).toSet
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
    override private[objects] def copyPrepared(): Future[Unit] = prepared()

    override private[objects] def recognisedPut(name: String, record: BucketRecord, key: String, writeId: UUID,
                                                required: Option[ObjectRevision])
        : Future[ObjectStore.PutRecognition] =
      beforeRecognition(recognitions.incrementAndGet())
        .flatMap(_ => super.recognisedPut(name, record, key, writeId, required))

  extension (f: Fixture)
    def turn(to: BucketVersioning): Future[Unit] =
      val service = f.gateway.service
      new Versioning(service, f.buckets, new BucketSettings(service, f.buckets))
        .set(Bucket, new AccessCheck(Authorize.Always), to)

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
    def remove(key: String, id: Option[String] = None, condition: Option[DeleteCondition] = None)
        : Future[DeleteResult] =
      f.store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key, id, condition))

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
          key -> Stored(id, IndexEntries.parse(bytes), current = false)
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
        view <- f.store.versions.view(Bucket, record, key, change)
        plan = VersionPlan(record.versioning, view, change, now, () => Random.nextLong())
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
