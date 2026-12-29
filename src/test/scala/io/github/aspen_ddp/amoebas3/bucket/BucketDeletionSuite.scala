package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.cleanup.{CleanupDrainer, CleanupFixtures, CleanupHandlers, Finish, Frees}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, BucketState, CleanupEntry, IndexValue, PartRecord}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, GatewayNotStarted, StampFixtures}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, RootObjects, SmallTreeStore, VersionId, Versions}
import io.github.aspen_ddp.amoebas3.uploads.{UploadKeys, UploadRecords, Uploads}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Action, S3Error}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, CompleteUploadRequest, CompletedPart, CreateUploadRequest,
  DeleteBucketRequest, DeleteObjectRequest, PutObjectRequest, UploadPartRequest}
import io.github.aspen_ddp.amoebas3.tree.HostEntryGone
import io.github.aspen_ddp.aspen.TestNetwork
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.client.tkvl.{Root, TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, KeyValueObjectPointer, ObjectPointer,
  Value}
import io.github.aspen_ddp.aspen.common.network.{ClientResponse, TransactionFinalized, TransactionResolved,
  TransactionVote, TxMessage, TxPrepare}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}
import io.github.aspen_ddp.aspen.common.util.uuid2byte
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor

import com.github.benmanes.caffeine.cache.Ticker
import com.google.protobuf.ByteString

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.{Failure, Random, Success}

class BucketDeletionSuite extends AmoebaS3Suite with CleanupFixtures:

  private def objectKey(s: String): Key = Key(s.getBytes(UTF_8))

  private val tombstone = Value(IndexValue().withTombstone(IndexValue.Tombstone(deletedMillis = 1)).toByteArray)
  private val entry = Value(IndexValue().withEntry(IndexValue.ObjectEntry()).toByteArray)

  /** No rewrites: the tests set the counts of root objects themselves */
  private def config(id: UUID = UUID.randomUUID()): GatewayConfig =
    GatewayConfig("s3-test", id, repackMinSavings = 100)

  /** A new service, a gateway of it and its bucket registry */
  private def setup(cfg: GatewayConfig = config(), ticker: Ticker = Ticker.systemTicker())
      : Future[(Gateway, BucketRegistry)] =
    for
      service <- newService()
      gateway <- Gateway.start(client, cfg, ticker = ticker)
    yield
      (gateway, new BucketRegistry(service))

  /** A clock that moves only when a test advances it */
  private class ManualTicker extends Ticker:
    private val nanos = new AtomicLong(0)
    def read(): Long = nanos.get()
    def advance(d: FiniteDuration): Unit = nanos.addAndGet(d.toNanos)

  /** The emptiness scans of `gateway` while `f` runs: each page waits for `release`, and `pages` counts them */
  private class ScanProbe(gateway: Gateway):
    val pages = new AtomicInteger(0)
    private val firstPage = Promise[Unit]()
    private val released = Promise[Unit]()

    /** Completes when the first page is reached */
    def reached: Future[Unit] = firstPage.future
    def release(): Unit = released.trySuccess(())

    def during[A](f: => Future[A]): Future[A] =
      gateway.beforeScanPage = _ =>
        pages.incrementAndGet()
        firstPage.trySuccess(())
        released.future
      Future.delegate(f).andThen(_ => gateway.beforeScanPage = _ => Future.unit)

  /** A content write guarded on the bucket: the guard, then an insert of `key` with `value` into its index tree. The
    * first into a bucket creates the tree's node, a pin; a later one inserts under DoesNotExist alone, which a test's
    * keys, never deleted, make replay safe (A3's writes carry their own pin)
    */
  private def guardedWrite(buckets: BucketRegistry, name: String, key: String, value: Value): Future[Unit] =
    guardedWrites(buckets, name, List(key), value)

  /** `guardedWrite` of every key, in one transaction */
  private def guardedWrites(buckets: BucketRegistry, name: String, keys: List[String], value: Value): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      tx.replaySafe("test: an insert of a key that is never deleted")
      for
        record <- buckets.prepareGuardLive(name, new AccessCheck(Authorize.Always))
        _ <- buckets.indexTree(name, record, settled = false)
          .prepareUpdates(keys.map(key => TKVLInsert(objectKey(key), value)), Nil)
      yield ()

  private def freeBucket(record: BucketRecord): CleanupEntry =
    CleanupEntry(CleanupEntry.Entry.FreeBucket(CleanupEntry.FreeBucket(
      indexRoot = record.indexRoot, uploadsRoot = record.uploadsRoot, stateObject = record.stateObject,
      settingsObject = record.settingsObject, versionsRoot = record.versionsRoot)))

  /** Whether `err` is how a guarded write fails when a delete wins: the guard read the mark or found no bucket, the
    * mark committed before the write (its guard collides), or the record went before the write's tree read it
    */
  private def writeLostToDelete(err: Throwable): Boolean = err match
    case _: S3Error.OperationAborted | _: S3Error.NoSuchBucket | _: TransactionAborted | _: HostEntryGone => true
    case _ => false

  /** Waits (real time, up to `limit`) until `cond` holds */
  private def eventually(what: String, limit: FiniteDuration = 30.seconds)(cond: => Future[Boolean]): Future[Unit] =
    val until = System.nanoTime() + limit.toNanos
    def loop(): Future[Unit] =
      cond.flatMap: holds =>
        if holds then Future.unit
        else if System.nanoTime() > until then Future.failed(new AssertionError(s"Never happened: $what"))
        else client.after(20.millis).flatMap(_ => loop())
    loop()

  /** `f`, or a failure naming `what` if it has not completed within `limit` (real time) */
  private def bounded[A](what: String, limit: FiniteDuration)(f: Future[A]): Future[A] =
    val timeout = client.after(limit).flatMap(_ => Future.failed(new AssertionError(s"Not done in $limit: $what")))
    Future.firstCompletedOf(List(f, timeout))

  /** Whether some task object listed by the executor object still holds a task */
  private def taskPending(executorObject: KeyValueObjectPointer): Future[Boolean] =
    client.read(executorObject).flatMap: kvos =>
      Future.sequence(kvos.contents.values.toList.map: vs =>
        client.read(KeyValueObjectPointer(vs.value.bytes)).map(_.contents.contains(SimpleTaskExecutor.TaskTypeKey)))
    .map(_.contains(true))

  atest("deleting an empty bucket removes it and queues one FreeBucket entry"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a")
      before = System.currentTimeMillis()
      _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
      after = System.currentTimeMillis()
      gone <- buckets.getUnchecked("bucket-a")
      listed <- buckets.list(Owner)
      queue <- queued(gateway)
    yield
      gone shouldBe None
      listed shouldBe empty
      queue.map(_._2) shouldBe List(freeBucket(record.get))
      // Due once a settled read in flight when the record went has passed its deadline, and the data grace period
      val delay = BucketDeletionTask.FreeBucketDelay.max(gateway.config.dataGracePeriod).toMillis
      queue.head._1 should (be >= before + delay and be <= after + delay)

  private def isLive(buckets: BucketRegistry): Future[Boolean] =
    for
      record <- buckets.getUnchecked("bucket-a")
      (state, _) <- buckets.readState(record.get)
    yield state.state.isLive

  atest("a bucket whose index holds only a delete marker refuses BucketNotEmpty and is live again"):
    val marker = Value(Versions.marker(Owner, UUID.randomUUID(), 1).toByteArray)
    audited: _ =>
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        _ <- guardedWrite(buckets, "bucket-a", "deleted", tombstone)
        _ <- guardedWrite(buckets, "bucket-a", "marked", marker)
        err <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
        live <- isLive(buckets)
      yield
        err shouldBe S3Error.BucketNotEmpty("bucket-a")
        live shouldBe true

  // Not even one that does not parse, or that is a tombstone, which nothing writes there
  for (what, value) <- List("an entry" -> entry, "a damaged entry" -> Value(Array[Byte](-1)),
      "a tombstone" -> tombstone) do
    atest(s"a bucket with $what in its versions tree alone refuses BucketNotEmpty and is live again, till it goes"):
      val key = VersionId.treeKey("object", VersionId(1, 2))
      def change(buckets: BucketRegistry)(write: TieredKeyValueList => Transaction ?=> Future[Unit]): Future[Unit] =
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: a key nothing else writes")
          for
            record <- buckets.prepareGuardLive("bucket-a", new AccessCheck(Authorize.Always))
            _ <- write(buckets.versionsTree("bucket-a", record, settled = false))
          yield ()
      audited: _ =>
        for
          (gateway, buckets) <- setup()
          _ <- buckets.create("bucket-a", Owner)
          _ <- guardedWrite(buckets, "bucket-a", "object", tombstone)
          _ <- change(buckets)(_.prepareUpdates(List(TKVLInsert(key, value)), Nil))
          err <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
          live <- isLive(buckets)
          _ <- change(buckets)(_.prepareUpdates(Nil, List(key)))
          _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
          gone <- buckets.getUnchecked("bucket-a")
        yield
          err shouldBe S3Error.BucketNotEmpty("bucket-a")
          live shouldBe true
          gone shouldBe None

  atest("a bucket holding only tombstones deletes"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", Owner)
      _ <- guardedWrite(buckets, "bucket-a", "one", tombstone)
      _ <- guardedWrite(buckets, "bucket-a", "two", tombstone)
      _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
      gone <- buckets.getUnchecked("bucket-a")
      queue <- queued(gateway)
    yield
      gone shouldBe None
      queue.size shouldBe 1

  atest("a bucket holding an entry refuses BucketNotEmpty and is live again"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", Owner)
      _ <- guardedWrite(buckets, "bucket-a", "deleted", tombstone)
      _ <- guardedWrite(buckets, "bucket-a", "object", entry)
      err <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
      record <- buckets.getUnchecked("bucket-a")
      (state, _) <- buckets.readState(record.get)
      queue <- queued(gateway)
      // Live: a guarded write commits again
      _ <- guardedWrite(buckets, "bucket-a", "another", entry)
    yield
      err shouldBe S3Error.BucketNotEmpty("bucket-a")
      record should not be None
      state.state.isLive shouldBe true
      queue shouldBe empty

  atest("a deletion that finds an object leaves the settings"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", Owner)
      _ <- guardedWrite(buckets, "bucket-a", "object", entry)
      record <- buckets.getUnchecked("bucket-a").map(_.get)
      _ <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
      settings <- client.read(Buckets.settingsObject(record))
    yield
      settings.contents.keySet shouldBe BucketSettings.initialContent.keySet

  // Not a tombstone, so not known to be deleted: a value of no kind (as a later chunk's kind reads to an earlier
  // gateway) and one that does not parse both count as an object
  private val oddValues = List(
    "of no kind" -> Value(IndexValue().toByteArray),
    "that does not parse" -> Value(Array[Byte](-1, -1, -1)))

  for (what, value) <- oddValues do
    atest(s"a bucket holding an index value $what refuses BucketNotEmpty"):
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        _ <- guardedWrite(buckets, "bucket-a", "odd", value)
        err <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
        record <- buckets.getUnchecked("bucket-a")
        (state, _) <- buckets.readState(record.get)
      yield
        err shouldBe S3Error.BucketNotEmpty("bucket-a")
        state.state.isLive shouldBe true

  /** The bucket's state written over with `bytes` */
  private def damageState(buckets: BucketRegistry, bytes: Array[Byte]): Future[Unit] =
    for
      record <- buckets.getUnchecked("bucket-a").map(_.get)
      (_, revision) <- buckets.readState(record)
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.update(Buckets.stateObject(record), None, None, List(KeyValueUpdate.KeyRevision(Buckets.StateKey, revision)),
          List(Insert(Buckets.StateKey, bytes)))
        Future.unit
    yield ()

  private val damagedStates = List(
    "does not parse" -> Array[Byte](-1, -1),
    "is empty" -> Array.emptyByteArray,
    "names a malformed request" ->
      BucketState().withDeleting(BucketState.Deleting(ByteString.copyFrom(Array[Byte](1)))).toByteArray)

  for (what, bytes) <- damagedStates do
    atest(s"a bucket whose state $what is deleted, or refused and live again while it holds an object"):
      audited: _ =>
        for
          (gateway, buckets) <- setup()
          _ <- buckets.create("bucket-a", Owner)
          _ <- guardedWrite(buckets, "bucket-a", "object", entry)
          _ <- damageState(buckets, bytes)
          refused <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
          record <- buckets.getUnchecked("bucket-a").map(_.get)
          (state, _) <- buckets.readState(record)
          // Damaged again, now after the task's mark
          _ = gateway.beforeScanPage = _ => damageState(buckets, bytes)
          again <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
          (after, _) <- buckets.readState(record)
          _ = gateway.beforeScanPage = _ => Future.unit
          _ <- removeObject(buckets)
          _ <- damageState(buckets, bytes)
          _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
          gone <- buckets.getUnchecked("bucket-a")
        yield
          refused shouldBe S3Error.BucketNotEmpty("bucket-a")
          state.state.isLive shouldBe true
          again shouldBe S3Error.BucketNotEmpty("bucket-a")
          after.state.isLive shouldBe true
          gone shouldBe None

  /** Ways a bucket loses its state, and whether a refused deletion can write it again */
  private val lostStates: List[(String, KeyValueObjectPointer => Future[Unit], Boolean)] = List(
    ("state key", obj => setKey(client, obj, Buckets.StateKey, None), true),
    ("state object", obj => Frees.free(client, List(obj)), false))

  for (what, lose, restored) <- lostStates do
    atest(s"a bucket that lost its $what is deleted, or refused while it holds an object"):
      audited: _ =>
        val later = System.currentTimeMillis() + 1.day.toMillis
        for
          (gateway, buckets) <- setup()
          _ <- buckets.create("bucket-a", Owner)
          _ <- guardedWrite(buckets, "bucket-a", "object", entry)
          obj <- buckets.getUnchecked("bucket-a").map(record => Buckets.stateObject(record.get))
          _ <- lose(obj)
          write <- guardedWrite(buckets, "bucket-a", "another", entry).failed
          refused <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
          writeAfter <- guardedWrite(buckets, "bucket-a", "object-2", tombstone).transform(Success(_))
          _ <- removeObject(buckets)
          _ <- lose(obj)
          _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
          gone <- buckets.getUnchecked("bucket-a")
          _ <- waitForTransactionsToComplete()
          _ <- CleanupDrainer.create(gateway, buckets, () => later).drainOnce()
          queue <- queued(gateway)
          freed <- provenDeleted(client, obj)
        yield
          write should not be a [S3Error.NoSuchBucket]
          refused shouldBe S3Error.BucketNotEmpty("bucket-a")
          writeAfter.isSuccess shouldBe restored
          gone shouldBe None
          queue shouldBe empty
          freed shouldBe true

    atest(s"a bucket that loses its $what once its deletion began is deleted, or refused while it holds an object"):
      audited: _ =>
        for
          (gateway, buckets) <- setup()
          _ <- buckets.create("bucket-a", Owner)
          _ <- guardedWrite(buckets, "bucket-a", "object", entry)
          obj <- buckets.getUnchecked("bucket-a").map(record => Buckets.stateObject(record.get))
          _ = gateway.beforeScanPage = _ => lose(obj)
          refused <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
          _ <- removeObject(buckets)
          _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
          gone <- buckets.getUnchecked("bucket-a")
        yield
          refused shouldBe S3Error.BucketNotEmpty("bucket-a")
          gone shouldBe None

  /** The index entry at "object" of the bucket removed */
  private def removeObject(buckets: BucketRegistry): Future[Unit] =
    for
      record <- buckets.getUnchecked("bucket-a").map(_.get)
      held <- buckets.indexTree("bucket-a", record).get(objectKey("object"))
      _ <- client.transact: tx =>
        given Transaction = tx
        buckets.indexTree("bucket-a", record, settled = false)
          .prepareUpdates(Nil, Nil, deletesAtRevision = List(objectKey("object") -> held.get.revision))
    yield ()

  atest("a deletion whose damaged mark another marked over leaves the bucket, live again, alone"):
    audited: _ =>
      val reached = Promise[Unit]()
      val release = Promise[Unit]()
      for
        (first, buckets) <- setup()
        second <- Gateway.start(client, config())
        _ <- buckets.create("bucket-a", Owner)
        _ <- guardedWrite(buckets, "bucket-a", "object", entry)
        // The first deletion waits before its scan
        _ = first.beforeScanPage = _ =>
          reached.trySuccess(())
          release.future
        overtaken = buckets.delete("bucket-a", first, Authorize.Always).transform(Success(_))
        _ <- reached.future
        _ <- damageState(buckets, Array[Byte](-1, -1))
        refused <- buckets.delete("bucket-a", second, Authorize.Always).failed
        _ <- removeObject(buckets)
        // It now finds the bucket empty
        _ = release.success(())
        outcome <- overtaken
        record <- buckets.getUnchecked("bucket-a")
        _ <- guardedWrite(buckets, "bucket-a", "another", entry)
        queue <- queued(first)
        _ = second.stop()
      yield
        refused shouldBe S3Error.BucketNotEmpty("bucket-a")
        outcome.failed.get shouldBe a [S3Error.OperationAborted]
        record should not be None
        first.recentlyDeleted("bucket-a") shouldBe false
        queue shouldBe empty

  atest("a bucket made live again while its removal is being committed is not removed, nor remembered as deleted"):
    audited: _ =>
      val reached = Promise[Unit]()
      val prepares = ArrayBuffer.empty[TxMessage]
      def removes(txd: TransactionDescription): Boolean = txd.requirements.exists:
        case u: KeyValueUpdate => u.deletesKeys && u.requirements.exists(_.key == Buckets.registryKey("bucket-a"))
        case _ => false
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        record <- buckets.getUnchecked("bucket-a").map(_.get)
        // The removal waits at the network
        _ = net.dropTxMessage =
          case m: TxPrepare if removes(m.txd) =>
            prepares.synchronized(prepares += m)
            reached.trySuccess(())
            true
          case _ => false
        deleted = buckets.delete("bucket-a", gateway, Authorize.Always).transform(Success(_))
        _ <- bounded("the removal", 30.seconds)(reached.future)
        _ <- damageState(buckets, BucketState().withLive(BucketState.Live()).toByteArray)
        _ = net.dropTxMessage = _ => false
        _ = prepares.synchronized(prepares.toList).foreach(net.deliverTransactionMessage)
        outcome <- deleted
        still <- buckets.getUnchecked("bucket-a")
        _ <- guardedWrite(buckets, "bucket-a", "object", entry)
        queue <- queued(gateway)
      yield
        outcome.failed.get shouldBe a [S3Error.OperationAborted]
        still shouldBe Some(record)
        gateway.recentlyDeleted("bucket-a") shouldBe false
        queue shouldBe empty

  atest("a deletion resumed on a bucket that another made live again leaves it alone"):
    audited: _ =>
      val cfg = config()
      val requestId = UUID.randomUUID()
      val reached = Promise[Unit]()
      val interrupt = Promise[Unit]()
      for
        (first, buckets) <- setup(cfg)
        second <- Gateway.start(client, config())
        _ <- buckets.create("bucket-a", Owner)
        _ <- guardedWrite(buckets, "bucket-a", "object", entry)
        _ = first.beforeScanPage = _ =>
          reached.trySuccess(())
          interrupt.future
        deleted = buckets.delete("bucket-a", first, Authorize.Always, requestId).transform(Success(_))
        _ <- reached.future
        _ = first.stop()
        _ = interrupt.failure(new Exception("test: the process ended"))
        _ <- deleted
        _ <- damageState(buckets, Array[Byte](-1, -1))
        _ <- buckets.delete("bucket-a", second, Authorize.Always).failed
        _ <- removeObject(buckets)
        resumed <- Gateway.start(client, cfg, resume = false)
        completes = Promise[Unit]()
        _ = resumed.beforeDeletionCompletes = _ => completes.future
        _ = resumed.executor.resumeTasks()
        _ <- eventually("the deletion is resumed")(Future.successful(resumed.deletionRunning(requestId).isDefined))
        running = resumed.deletionRunning(requestId).get
        _ = completes.success(())
        outcome <- running
        record <- buckets.getUnchecked("bucket-a")
        _ <- guardedWrite(buckets, "bucket-a", "another", entry)
        _ = second.stop()
        _ = resumed.stop()
      yield
        outcome.get shouldBe a [S3Error.OperationAborted]
        record should not be None

  atest("a mark of a task not running here answers OperationAborted"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a")
      // Another request's mark, whose task is not running
      (_, revision) <- buckets.readState(record.get)
      other = BucketState().withDeleting(BucketState.Deleting(ByteString.copyFrom(uuid2byte(UUID.randomUUID()))))
      _ <- client.transact: tx =>
        given Transaction = tx
        Buckets.prepareSetState(record.get, other, revision)
        Future.unit
      err <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
      still <- buckets.getUnchecked("bucket-a")
      (state, _) <- buckets.readState(record.get)
    yield
      err shouldBe a [S3Error.OperationAborted]
      still shouldBe record
      state shouldBe other

  atest("a mark whose task just completed answers success, the name being remembered as deleted"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a")
      // Another request's mark, whose task completed (and left the running deletions) after this request read it
      (_, revision) <- buckets.readState(record.get)
      other = BucketState().withDeleting(BucketState.Deleting(ByteString.copyFrom(uuid2byte(UUID.randomUUID()))))
      _ <- client.transact: tx =>
        given Transaction = tx
        Buckets.prepareSetState(record.get, other, revision)
        Future.unit
      _ = gateway.rememberDeleted("bucket-a")
      _ <- buckets.delete("bucket-a", gateway, Authorize.Always, UUID.randomUUID())
    yield
      succeed

  atest("deleting an unknown bucket fails NoSuchBucket"):
    for
      (gateway, buckets) <- setup()
      err <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
    yield
      err shouldBe S3Error.NoSuchBucket("bucket-a")

  for (what, remove) <- List[(String, Gateway => Future[Unit])](
      "without its id" -> StampFixtures.removeId,
      "deleted" -> (g => StampFixtures.deleteStateObject(g).flatMap(_ => waitForTransactionsToComplete()))) do
    atest(s"a DeleteBucket through a removed gateway, its state object $what, answers ServiceUnavailable and " +
        "leaves the bucket live"):
      val data = "abc".getBytes(UTF_8)
      for
        (gateway, buckets) <- setup()
        other <- Gateway.start(client, config())
        _ <- buckets.create("bucket-a", Owner)
        record <- buckets.getUnchecked("bucket-a").map(_.get)
        _ <- remove(gateway)
        // Within 5 s: it is not retried
        err <- bounded("the DeleteBucket through the removed gateway", 5.seconds):
          new AspenBackend(gateway, buckets).deleteBucket(DeleteBucketRequest(Authorize.Always, "bucket-a"))
        .failed
        (state, _) <- buckets.readState(record)
        _ <- new AspenBackend(other).putObject(PutObjectRequest(Authorize.Always, "bucket-a", "object", data.length,
          ByteStream(data),
          Future.successful(BodyDigests(data.length, MessageDigest.getInstance("MD5").digest(data), None)), Owner))
        // Not stuck: another gateway judges it as any live bucket
        notEmpty <- buckets.delete("bucket-a", other, Authorize.Always).failed
      yield
        err shouldBe a [S3Error.ServiceUnavailable]
        state.state.isLive shouldBe true
        notEmpty shouldBe S3Error.BucketNotEmpty("bucket-a")

  atest("the name can be created again after delete"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", Owner)
      first <- buckets.getUnchecked("bucket-a")
      _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
      _ <- buckets.create("bucket-a", Stranger)
      second <- buckets.getUnchecked("bucket-a")
      (state, _) <- buckets.readState(second.get)
      _ <- guardedWrite(buckets, "bucket-a", "object", entry)
    yield
      second.get.owner shouldBe AccountIds.encode(Stranger)
      Buckets.creationId(second.get) should not be Buckets.creationId(first.get)
      second.get.stateObject should not be first.get.stateObject
      state.state.isLive shouldBe true

  atest("a gateway restarted after the mark finishes the deletion exactly once"):
    val cfg = config()
    for
      service <- newService()
      buckets = new BucketRegistry(service)
      first <- Gateway.start(client, cfg)
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a")
      // The process ends: the executor stops and the gateway is gone from lookup. The mark commits and enrolls the
      // task, which finds no gateway to run in
      _ = first.stop()
      err <- buckets.delete("bucket-a", first, Authorize.Always).failed
      second <- Gateway.start(client, cfg, resume = false)
      executorObject <- client.read(second.stateObject).map(kvos =>
        KeyValueObjectPointer(kvos.contents(Gateway.ExecutorKey).value.bytes))
      pendingBefore <- taskPending(executorObject)
      recordBefore <- buckets.getUnchecked("bucket-a")
      (stateBefore, _) <- buckets.readState(record.get)
      queueBefore <- queued(second)
      _ = second.executor.resumeTasks()
      _ <- eventually("the resumed task completes")(taskPending(executorObject).map(!_))
      recordAfter <- buckets.getUnchecked("bucket-a")
      queueAfter <- queued(second)
    yield
      err shouldBe GatewayNotStarted(cfg.gatewayId)
      withClue("before resumeTasks: ")(
        (pendingBefore, recordBefore, stateBefore.state.isDeleting, queueBefore) shouldBe (true, record, true, Nil))
      recordAfter shouldBe None
      queueAfter.map(_._2) shouldBe List(freeBucket(record.get))

  atest("a guarded write racing the delete: never both succeed"):
    for
      (gateway, buckets) <- setup()
      names = (0 until 20).map(i => f"bucket-$i%02d").toList
      _ <- names.foldLeft(Future.unit)((prev, name) => prev.flatMap(_ => buckets.create(name, Owner).map(_ => ())))
      outcomes <- names.zipWithIndex.foldLeft(Future.successful(List.empty[(String, Boolean, Boolean)])):
        case (prev, (name, i)) => prev.flatMap: acc =>
          val write = guardedWrite(buckets, name, "object", entry).transform(Success(_))
          // Started together, the mark wins: the write reads more before it commits. Starting the delete 1-3 ms later
          // lets the write win: both orders are run
          val delete = client.after((i % 4).millis).flatMap: _ =>
            buckets.delete(name, gateway, Authorize.Always)
          .transform(Success(_))
          for
            w <- write
            d <- delete
            record <- buckets.getUnchecked(name)
          yield
            d match
              case Failure(err) => err shouldBe S3Error.BucketNotEmpty(name)
              case Success(_) =>
            // A write the delete beat failed on the delete's doing: its mark, or the record gone
            w match
              case Failure(err) => withClue(s"$name: ")(writeLostToDelete(err) shouldBe true)
              case Success(_) =>
            // Whichever won, the registry agrees: the bucket is gone exactly when the delete succeeded
            record.isEmpty shouldBe d.isSuccess
            (name, w.isSuccess, d.isSuccess) :: acc
      queue <- queued(gateway)
    yield
      outcomes.foreach: (name, wrote, deleted) =>
        withClue(s"$name: ")((wrote, deleted) should (be ((true, false)) or be ((false, true))))
      queue.size shouldBe outcomes.count(_._3)

  atest("every transaction is pinned"):
    audited: audit =>
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("empty", Owner)
        _ <- buckets.create("tombstones", Owner)
        _ <- buckets.create("full", Owner)
        _ <- guardedWrite(buckets, "tombstones", "deleted", tombstone)
        _ <- guardedWrite(buckets, "full", "object", entry)
        _ <- buckets.delete("empty", gateway, Authorize.Always)
        _ <- buckets.delete("tombstones", gateway, Authorize.Always)
        _ <- buckets.delete("full", gateway, Authorize.Always).failed
      yield
        audit.built should not be empty

  atest("a mark reported TransactionOutcomeUnknown still runs its task once"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a")
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(_ => true)
      _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
      after <- buckets.getUnchecked("bucket-a")
      queue <- queued(gateway)
    yield
      net.pendingUnknownCommits shouldBe 0
      after shouldBe None
      queue.map(_._2) shouldBe List(freeBucket(record.get))

  private val lostMark = "a DeleteBucket whose mark ends Unknown, its bucket then recreated by another account, " +
    "answers ServiceUnavailable, not AccessDenied"

  // The mark never reaches a store: its client gives up past the horizon, which heartbeats must then drive
  override def testHostOptionsFor(name: String): TestNetwork.HostOptions =
    if name == lostMark then
      TestNetwork.HostOptions(heartbeatPeriod = 100.millis, transactionHorizon = 2.seconds,
        driveHeartbeat = Some(50.millis))
    else
      super.testHostOptionsFor(name)

  atest(lostMark):
    val gets = new AtomicInteger(0)
    val lost = new AtomicInteger(0)
    for
      (gateway, others) <- setup()
      _ <- others.create("bucket-a", Owner)
      record <- others.getUnchecked("bucket-a").map(_.get)
      state = Buckets.stateObject(record).id
      _ <- waitForTransactionsToComplete()
      _ = net.dropTxMessage =
        case p: TxPrepare if p.txd.allReferencedObjectsSet.exists(_.id == state) =>
          lost.incrementAndGet()
          true
        case _ => false
      buckets = new BucketRegistry(gateway.service):
        // The second attempt follows the first's Unknown: the bucket is recreated before it reads the record
        override def get(name: String, check: AccessCheck): Future[BucketRecord] =
          if gets.incrementAndGet() == 2 then
            net.dropTxMessage = _ => false
            for
              _ <- others.delete(name, gateway, Authorize.Always)
              _ <- others.create(name, Stranger)
              record <- super.get(name, check)
            yield record
          else
            super.get(name, check)
      err <- buckets.delete("bucket-a", gateway,
        Authorization.authorize(Owner, S3Action.DeleteBucket, "bucket-a", None)).failed
      after <- others.getUnchecked("bucket-a").map(_.get)
    yield
      lost.get should be > 0
      gets.get shouldBe 2
      err shouldBe a [S3Error.ServiceUnavailable]
      after.owner shouldBe AccountIds.encode(Stranger)

  atest("a retry finding this request's own mark answers ServiceUnavailable and leaves the mark"):
    val requestId = UUID.randomUUID()
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", Owner)
      record <- buckets.getUnchecked("bucket-a")
      // The mark of an attempt reported Unknown whose task's follow-up read failed: committed, its task not running
      (_, revision) <- buckets.readState(record.get)
      _ <- client.transact: tx =>
        given Transaction = tx
        Buckets.prepareSetState(record.get, BucketDeletionTask.deleting(requestId), revision)
        Future.unit
      err <- buckets.delete("bucket-a", gateway, Authorize.Always, requestId).failed
      still <- buckets.getUnchecked("bucket-a")
      (state, _) <- buckets.readState(record.get)
    yield
      err shouldBe a [S3Error.ServiceUnavailable]
      still shouldBe record
      state shouldBe BucketDeletionTask.deleting(requestId)

  atest("a deletion slower than deleteBucketWait answers ServiceUnavailable and still finishes"):
    for
      (gateway, buckets) <- setup(config().copy(deleteBucketWait = 200.millis))
      _ <- buckets.create("bucket-a", Owner)
      probe = new ScanProbe(gateway)
      (err, before) <- probe.during:
        for
          err <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
          before <- buckets.getUnchecked("bucket-a")
          _ = probe.release()
          _ <- eventually("the deletion finishes")(buckets.getUnchecked("bucket-a").map(_.isEmpty))
        yield (err, before)
      queue <- queued(gateway)
    yield
      err shouldBe a [S3Error.ServiceUnavailable]
      before should not be None
      queue.size shouldBe 1

  private val outcomes = List(
    "success" -> (None: Option[Value]),
    "BucketNotEmpty" -> Some(entry))

  for (what, content) <- outcomes do
    atest(s"a retry while the deletion runs here waits on it and gets its result: $what"):
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        _ <- content.fold(Future.unit)(guardedWrite(buckets, "bucket-a", "object", _))
        probe = new ScanProbe(gateway)
        (first, retry, waited) <- probe.during:
          val first = buckets.delete("bucket-a", gateway, Authorize.Always).transform(Success(_))
          for
            _ <- probe.reached
            retry = buckets.delete("bucket-a", gateway, Authorize.Always).transform(Success(_))
            _ <- client.after(200.millis)
            waited = !retry.isCompleted
            _ = probe.release()
            f <- first
            r <- retry
          yield (f, r, waited)
        record <- buckets.getUnchecked("bucket-a")
      yield
        waited shouldBe true
        // One deletion ran: the retry joined it rather than starting its own
        probe.pages.get shouldBe 1
        content match
          case None =>
            (first, retry) shouldBe (Success(()), Success(()))
            record shouldBe None
          case Some(_) =>
            (first, retry) shouldBe (Failure(S3Error.BucketNotEmpty("bucket-a")),
              Failure(S3Error.BucketNotEmpty("bucket-a")))
            record should not be None

  atest("a second DeleteBucket after one answered success fails NoSuchBucket, as on S3"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", Owner)
      _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
      again <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
    yield
      again shouldBe S3Error.NoSuchBucket("bucket-a")

  atest("a retry of a DeleteBucket answered ServiceUnavailable answers success once its deletion finished; " +
    "after deletedBucketMemory from the deletion's end, NoSuchBucket"):
    val clock = new ManualTicker
    val cfg = config().copy(deleteBucketWait = 200.millis)
    for
      (gateway, buckets) <- setup(cfg, clock)
      _ <- buckets.create("bucket-a", Owner)
      probe = new ScanProbe(gateway)
      unavailable <- probe.during:
        for
          err <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
          // The answer is remembered from the 503; the deletion's end restarts the memory
          _ = clock.advance(cfg.deletedBucketMemory - 1.second)
          _ = probe.release()
          _ <- eventually("the deletion finishes")(buckets.getUnchecked("bucket-a").map(_.isEmpty))
        yield err
      _ = clock.advance(2.seconds)
      // The bucket is as missing for another account as any
      refused <- buckets.delete("bucket-a", gateway, _ => Left(S3Error.AccessDenied())).failed
      retried <- buckets.delete("bucket-a", gateway, Authorize.Always).transform(Success(_))
      _ = clock.advance(cfg.deletedBucketMemory)
      late <- buckets.delete("bucket-a", gateway, Authorize.Always).failed
      neverDeleted <- buckets.delete("bucket-b", gateway, Authorize.Always).failed
    yield
      unavailable shouldBe a [S3Error.ServiceUnavailable]
      refused shouldBe S3Error.NoSuchBucket("bucket-a")
      retried shouldBe Success(())
      late shouldBe S3Error.NoSuchBucket("bucket-a")
      neverDeleted shouldBe S3Error.NoSuchBucket("bucket-b")

  atest("a DeleteBucket after the record's removal, before the task completes, fails NoSuchBucket"):
    val reached = Promise[Unit]()
    val released = Promise[Unit]()
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", Owner)
      _ = gateway.beforeDeletionCompletes = _ =>
        reached.trySuccess(())
        released.future
      first = buckets.delete("bucket-a", gateway, Authorize.Always).transform(Success(_))
      _ <- reached.future
      gone <- buckets.getUnchecked("bucket-a")
      second <- buckets.delete("bucket-a", gateway, Authorize.Always).transform(Success(_))
      _ = released.success(())
      f <- first
    yield
      gone shouldBe None
      // The first request was not answered ServiceUnavailable: the second is not its retry
      second shouldBe Failure(S3Error.NoSuchBucket("bucket-a"))
      f shouldBe Success(())

  atest("a retry reading the mark before this client hears of its commit joins the deletion"):
    val requestId = UUID.randomUUID()
    // The outcome of the mark's transaction reaches the stores but not this client, until the release: its task is
    // not created, so the executor has not tracked it
    val held = ArrayBuffer.empty[ClientResponse]
    def hold(): Unit = net.dropClientResponse =
      case m @ (_: TransactionResolved | _: TransactionFinalized | _: TransactionVote) =>
        held.synchronized(held += m)
        true
      case _ => false
    def release(): Unit =
      net.dropClientResponse = _ => false
      held.synchronized:
        val responses = held.toList
        held.clear()
        responses
      .foreach(net.sendClientResponse)
    // Bounded: another transaction in DeleteBucket's enrolment would be held too, and the mark never committed
    val why = "the mark must be the only transaction while client responses are held"
    val outcome =
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        // A deletion first, so the executor reuses its task object: the mark is the only transaction held
        _ <- buckets.create("warm-up", Owner)
        _ <- buckets.delete("warm-up", gateway, Authorize.Always)
        _ <- waitForTransactionsToComplete()
        _ = hold()
        first = buckets.delete("bucket-a", gateway, Authorize.Always, requestId).transform(Success(_))
        record <- buckets.getUnchecked("bucket-a")
        _ <- eventually(s"the mark is read ($why)", 10.seconds):
          buckets.readState(record.get).map(_._1 == BucketDeletionTask.deleting(requestId))
        tracked = gateway.deletionRunning(requestId).isDefined
        retry = buckets.delete("bucket-a", gateway, Authorize.Always).transform(Success(_))
        _ <- client.after(200.millis)
        waited = !retry.isCompleted
        _ = release()
        f <- bounded(s"the first delete after the release ($why)", 10.seconds)(first)
        r <- bounded(s"the retry after the release ($why)", 10.seconds)(retry)
        after <- buckets.getUnchecked("bucket-a")
      yield
        (tracked, waited) shouldBe (true, true)
        (f, r) shouldBe (Success(()), Success(()))
        after shouldBe None
    // Released whatever happened, so a failure leaves nothing held
    outcome.andThen(_ => release())

  for (what, last, deletes) <- List(("an entry", Some(entry), false), ("no entry", None, true)) do
    atest(s"the emptiness scan crosses pages of tombstones: $what after them"):
      val count = 3 * BucketDeletionTask.ScanPage
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        keys = (0 until count).map(i => f"deleted-$i%05d").toList
        _ <- keys.grouped(250).foldLeft(Future.unit): (prev, batch) =>
          prev.flatMap(_ => guardedWrites(buckets, "bucket-a", batch, tombstone))
        _ <- last.fold(Future.unit)(guardedWrite(buckets, "bucket-a", "zz-object", _))
        probe = new ScanProbe(gateway)
        _ = probe.release()
        outcome <- probe.during(buckets.delete("bucket-a", gateway, Authorize.Always).transform(Success(_)))
        record <- buckets.getUnchecked("bucket-a")
      yield
        if deletes then
          outcome shouldBe Success(())
          record shouldBe None
        else
          outcome shouldBe Failure(S3Error.BucketNotEmpty("bucket-a"))
          record should not be None
        // Three full pages of tombstones, then the page that finds the entry or the end
        probe.pages.get shouldBe 4

  // Completed uploads whose remainder has not run when their bucket is deleted

  private val MiB = 1 << 20
  /** Above the inline limit: a part of this size is one segment */
  private val Small = 4096 + 1

  /** A completed upload whose object was then deleted, its remainder not yet handled. `taken` are the segments the
    * object took, `untaken` everything else its parts held: the unlisted parts' data, and the listed parts' trees
    */
  private case class Completed(id: UUID, taken: List[ObjectPointer], untaken: List[ObjectPointer])

  /** An upload of `key` with parts of the sizes given, completed with the parts `listed`, and its object deleted. An
    * object with a root object gets a count of 2 first, as a copy in another bucket would leave it: nothing may ever
    * free its segments
    */
  private def completedAndDeleted(gateway: Gateway, buckets: BucketRegistry, key: String, sizes: Seq[Int],
                                  listed: Set[Int]): Future[Completed] =
    val store = new SmallTreeStore(gateway, buckets, MiB, 256)
    val uploads = new Uploads(gateway, buckets, store)
    def upload(id: String, number: Int, size: Int): Future[CompletedPart] =
      val bytes = new Array[Byte](size)
      new Random(number).nextBytes(bytes)
      val md5 = MessageDigest.getInstance("MD5").digest(bytes)
      uploads.uploadPart(UploadPartRequest(Authorize.Always, "bucket-a", key, id, number, size, ByteStream(bytes),
        Future.successful(BodyDigests(size, md5, None)))).map(p => CompletedPart(p.partNumber, p.etag))
    /** A part's segments, and its other objects */
    def objectsOf(part: PartRecord): Future[(List[ObjectPointer], List[ObjectPointer])] = part.data match
      case PartRecord.Data.Segment(bytes) => Future.successful((List(DataObjectPointer(bytes.toByteArray)), Nil))
      case PartRecord.Data.Tree(bytes) =>
        val root = KeyValueObjectPointer(bytes.toByteArray)
        segmentTree(client, root).map(t => (t.segments, root :: t.nodes))
      case PartRecord.Data.Empty => Future.successful((Nil, Nil))
    for
      record <- buckets.getUnchecked("bucket-a").map(_.get)
      info <- uploads.create(CreateUploadRequest(Authorize.Always, "bucket-a", key, Owner))
      id = UploadKeys.parseId(info.uploadId).get
      parts <- sizes.zipWithIndex.foldLeft(Future.successful(Vector.empty[CompletedPart])):
        case (done, (size, i)) => done.flatMap(acc => upload(info.uploadId, i + 1, size).map(acc :+ _))
      _ <- waitForTransactionsToComplete()
      objects <- Future.traverse(parts.toList): p =>
        buckets.uploadsTree("bucket-a", record).get(UploadKeys.partKey(id, p.partNumber))
          .flatMap(held => objectsOf(UploadRecords.parsePart(held.get.value.bytes))).map(p.partNumber -> _)
      _ <- uploads.complete(CompleteUploadRequest(Authorize.Always, "bucket-a", key, info.uploadId,
        parts.filter(p => listed(p.partNumber))))
      held <- buckets.indexTree("bucket-a", record).get(IndexEntries.indexKey(key))
      root = IndexEntries.rootObject(IndexEntries.parse(held.get.value.bytes).getEntry)
      _ <- root.fold(Future.unit)(setCount(client, _, 2))
      _ <- store.delete(DeleteObjectRequest(Authorize.Always, "bucket-a", key))
      _ <- waitForTransactionsToComplete()
    yield
      val (taken, untaken) = objects.partition((n, _) => listed(n))
      Completed(id, taken.flatMap(_._2._1), taken.flatMap(_._2._2) ++ untaken.flatMap((_, o) => o._1 ++ o._2))

  /** Staged and one-segment parts, of each a listed and an unlisted one */
  private def mixedUpload(gateway: Gateway, buckets: BucketRegistry, key: String): Future[Completed] =
    completedAndDeleted(gateway, buckets, key, Seq(5 * MiB + 1000, Small, 2 * MiB + 5, Small + 1), Set(1, 4)).map: c =>
      // The first part's six segments and the fourth's; the trees of the first and third, and the segments of two
      c.taken.size shouldBe 7
      c.untaken.size should be >= 8
      c

  private def allProvenDeleted(pointers: Seq[ObjectPointer]): Future[List[Boolean]] =
    Future.traverse(pointers.toList)(provenDeleted(client, _))

  private def partKeys(gateway: Gateway): Future[List[Key]] =
    for
      queue <- queued(gateway)
      free = queue.flatMap(_._2.entry.freeBucket) match
        case List(b) => b
        case other => fail(s"not one FreeBucket: $other")
      uploads <- walk(client, Root(client, free.uploadsRoot.toByteArray))
    yield
      uploads.entries.map(_._1).filter(UploadKeys.isPartKey)

  /** The bucket is gone, its FreeBucket not run: no part record is left in its uploads tree, and `uploads`' taken
    * segments exist. Then every cleanup runs: the taken segments still exist, and the rest is freed
    */
  private def settledThenDrained(gateway: Gateway, buckets: BucketRegistry, uploads: Completed*): Future[Unit] =
    val taken = uploads.flatMap(_.taken)
    val later = System.currentTimeMillis() + 1.day.toMillis
    for
      gone <- buckets.getUnchecked("bucket-a")
      left <- partKeys(gateway)
      takenFreed <- allProvenDeleted(taken)
      _ <- waitForTransactionsToComplete()
      _ <- CleanupDrainer.create(gateway, buckets, () => later).drainOnce()
      queue <- queued(gateway)
      takenAfter <- allProvenDeleted(taken)
      untakenFreed <- allProvenDeleted(uploads.flatMap(_.untaken))
    yield
      gone shouldBe None
      left shouldBe empty
      takenFreed should contain only false
      untakenFreed should contain only true
      queue shouldBe empty
      takenAfter should contain only false

  atest("a completed upload's part records are settled before the bucket goes: the segments its object took outlive " +
    "FreeBucket"):
    audited: _ =>
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        upload <- mixedUpload(gateway, buckets, "k")
        _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
        _ <- settledThenDrained(gateway, buckets, upload)
      yield
        succeed

  atest("a completed upload of one segment is settled: its object's segment is left to the object's own free"):
    audited: _ =>
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        upload <- completedAndDeleted(gateway, buckets, "k", Seq(Small, Small + 1), Set(1))
        _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
        left <- partKeys(gateway)
        _ <- drainedNow(gateway, buckets)
        taken <- allProvenDeleted(upload.taken)
        untaken <- allProvenDeleted(upload.untaken)
      yield
        left shouldBe empty
        taken shouldBe List(false)
        untaken shouldBe List(true)

  /** Runs the cleanups due now: those of a settled upload's parts are, the object's own and FreeBucket are not */
  private def drainedNow(gateway: Gateway, buckets: BucketRegistry): Future[Unit] =
    val now = System.currentTimeMillis()
    for
      _ <- waitForTransactionsToComplete()
      _ <- CleanupDrainer.create(gateway, buckets, () => now).drainOnce()
    yield ()

  atest("the settling of completed uploads, failing part way, is run again and finishes"):
    audited: _ =>
      val calls = new AtomicInteger(0)
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        one <- mixedUpload(gateway, buckets, "k1")
        two <- mixedUpload(gateway, buckets, "k2")
        _ = gateway.beforeSettlingUpload = _ =>
          if calls.incrementAndGet() == 2 then Future.failed(new Exception("test: interrupted")) else Future.unit
        _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
        _ <- settledThenDrained(gateway, buckets, one, two)
      yield
        // Both uploads' records in each run: the settled one is met again, without parts
        calls.get shouldBe 4

  /** The value of a part record of the upload `id`, which must exist, written over by `change` of it */
  private def rewritePart(buckets: BucketRegistry, id: UUID, number: Int)(change: Value => Value): Future[Unit] =
    val key = UploadKeys.partKey(id, number)
    for
      record <- buckets.getUnchecked("bucket-a").map(_.get)
      held <- buckets.uploadsTree("bucket-a", record).get(key).map(_.get)
      _ <- client.transact: tx =>
        given Transaction = tx
        buckets.uploadsTree("bucket-a", record, settled = false).prepareUpdates(
          List(TKVLInsert(key, change(held.value), requiredRevision = Some(held.revision))), Nil)
    yield ()

  private def deletesPartOf(id: UUID)(txd: TransactionDescription): Boolean =
    txd.requirements.exists:
      case u: KeyValueUpdate => u.deletesKeys && u.requirements.exists(_.key == UploadKeys.partKey(id, 1))
      case _ => false

  atest("the settling of an upload, its transaction aborted, is finished by the task's own retry"):
    audited: _ =>
      val reached = Promise[Unit]()
      val prepares = ArrayBuffer.empty[TxMessage]
      val runs = new AtomicInteger(0)
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        upload <- mixedUpload(gateway, buckets, "k")
        _ = gateway.beforeSettlingUpload = _ => Future.successful(runs.incrementAndGet()).map(_ => ())
        // The first transaction that deletes the part records waits at the network
        _ = net.dropTxMessage =
          case m: TxPrepare if deletesPartOf(upload.id)(m.txd) =>
            prepares.synchronized(prepares += m)
            reached.trySuccess(())
            true
          case _ => false
        deleted = buckets.delete("bucket-a", gateway, Authorize.Always)
        _ <- bounded("the deletion of the part records", 30.seconds)(reached.future)
        // Queued with the records' deletion, so not at all yet
        freed <- allProvenDeleted(upload.untaken)
        // Another revision of a record, so that the transaction aborts
        _ <- rewritePart(buckets, upload.id, 1)(identity)
        _ = net.dropTxMessage = _ => false
        _ = prepares.synchronized(prepares.toList).foreach(net.deliverTransactionMessage)
        _ <- deleted
        _ <- settledThenDrained(gateway, buckets, upload)
      yield
        runs.get shouldBe 2
        prepares.map(_.transactionId).distinct.size shouldBe 1
        freed should contain only false

  atest("the settling of completed uploads is resumed by a restarted gateway"):
    audited: _ =>
      val cfg = config()
      val calls = new AtomicInteger(0)
      val reached = Promise[Unit]()
      val interrupt = Promise[Unit]()
      for
        (first, buckets) <- setup(cfg)
        _ <- buckets.create("bucket-a", Owner)
        one <- mixedUpload(first, buckets, "k1")
        two <- mixedUpload(first, buckets, "k2")
        _ = first.beforeSettlingUpload = _ =>
          if calls.incrementAndGet() == 2 then
            reached.success(())
            interrupt.future
          else
            Future.unit
        deleted = buckets.delete("bucket-a", first, Authorize.Always).transform(Success(_))
        _ <- reached.future
        _ = first.stop()
        _ = interrupt.failure(new Exception("test: the process ended"))
        _ <- deleted
        between <- buckets.getUnchecked("bucket-a")
        second <- Gateway.start(client, cfg)
        _ <- eventually("the resumed deletion finishes")(buckets.getUnchecked("bucket-a").map(_.isEmpty))
        _ <- settledThenDrained(second, buckets, one, two)
      yield
        between should not be None

  atest("a remainder that runs before the settling reaches its upload leaves it nothing to do"):
    audited: _ =>
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        upload <- mixedUpload(gateway, buckets, "k")
        handled = new AtomicInteger(0)
        now = System.currentTimeMillis()
        _ = gateway.beforeSettlingUpload = _ =>
          CleanupDrainer.create(gateway, buckets, () => now).drainOnce().map(n => handled.addAndGet(n)).map(_ => ())
        _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
        _ <- settledThenDrained(gateway, buckets, upload)
      yield
        handled.get shouldBe 1

  atest("a remainder overtaken by the settling before its last transaction fails, and is dropped when run again"):
    audited: _ =>
      val endings = new AtomicInteger(0)
      val staged = Promise[Unit]()
      val release = Promise[Unit]()
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        upload <- mixedUpload(gateway, buckets, "k")
        held = new CleanupHandlers(gateway, buckets):
          override def prepareFinish(finish: Finish)(using Transaction): Future[Unit] =
            endings.incrementAndGet()
            staged.trySuccess(())
            release.future.flatMap(_ => super.prepareFinish(finish))
        now = System.currentTimeMillis()
        draining = CleanupDrainer.create(gateway, buckets, () => now, Some(held)).drainOnce()
        _ <- staged.future
        _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
        _ = release.success(())
        removed <- draining
        remainders <- queued(gateway).map(_.count(_._2.entry.isFreeUploadRemainder))
        _ <- settledThenDrained(gateway, buckets, upload)
      yield
        // The transaction overtaken, which aborts, and that of the same pass's next try, which drops the entry
        endings.get shouldBe 2
        removed shouldBe 1
        remainders shouldBe 0

  atest("the settling crosses pages of upload records"):
    audited: _ =>
      val endId = UUID.randomUUID()
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        record <- buckets.getUnchecked("bucket-a").map(_.get)
        aborted = Value(UploadRecords.ended(endId, 1L, completed = false).toByteArray)
        keys = (0 to BucketDeletionTask.ScanPage).toList
          .map(i => UploadKeys.uploadKey(f"a-$i%05d", UploadKeys.newUploadId()))
        _ <- keys.grouped(250).foldLeft(Future.unit): (prev, batch) =>
          prev.flatMap: _ =>
            client.transact: tx =>
              given Transaction = tx
              tx.replaySafe("test: inserts of keys never deleted")
              buckets.uploadsTree("bucket-a", record, settled = false)
                .prepareUpdates(batch.map(TKVLInsert(_, aborted)), Nil)
        upload <- completedAndDeleted(gateway, buckets, "k", Seq(Small, Small + 1), Set(1))
        _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
        left <- partKeys(gateway)
        _ <- drainedNow(gateway, buckets)
        taken <- allProvenDeleted(upload.taken)
        untaken <- allProvenDeleted(upload.untaken)
      yield
        left shouldBe empty
        taken shouldBe List(false)
        untaken shouldBe List(true)

  /** Runs every cleanup of the gateway, everything due, and yields the entries left in its queue */
  private def leftAfterDraining(gateway: Gateway, buckets: BucketRegistry): Future[Int] =
    val later = System.currentTimeMillis() + 1.day.toMillis
    for
      _ <- waitForTransactionsToComplete()
      _ <- CleanupDrainer.create(gateway, buckets, () => later).drainOnce()
      queue <- queued(gateway)
    yield queue.size

  atest("a damaged record of a completed upload does not keep the bucket: every segment of its parts is kept, as the " +
    "object may have taken it"):
    audited: _ =>
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        record <- buckets.getUnchecked("bucket-a").map(_.get)
        upload <- mixedUpload(gateway, buckets, "k")
        key = UploadKeys.uploadKey("k", upload.id)
        held <- buckets.uploadsTree("bucket-a", record).get(key).map(_.get)
        _ <- client.transact: tx =>
          given Transaction = tx
          buckets.uploadsTree("bucket-a", record, settled = false).prepareUpdates(
            List(TKVLInsert(key, Value(Array[Byte](-1, -1)), requiredRevision = Some(held.revision))), Nil)
        _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
        gone <- buckets.getUnchecked("bucket-a")
        parts <- partKeys(gateway)
        left <- leftAfterDraining(gateway, buckets)
        taken <- allProvenDeleted(upload.taken)
        untaken <- allProvenDeleted(upload.untaken)
      yield
        gone shouldBe None
        parts shouldBe empty
        left shouldBe 0
        taken should contain only false
        // The parts' trees are freed, the segments of those not taken kept
        untaken should contain allOf (true, false)

  atest("a damaged part record of a completed upload does not keep the bucket: it is dropped, and the other parts are " +
    "settled"):
    audited: _ =>
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        upload <- mixedUpload(gateway, buckets, "k")
        // Part 4 is one segment, which the object took
        _ <- rewritePart(buckets, upload.id, 4)(_ => Value(Array[Byte](-1, -1)))
        _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
        _ <- settledThenDrained(gateway, buckets, upload)
      yield
        succeed

  atest("a completed upload's part whose tree is damaged does not keep the bucket: the other parts' data is freed"):
    audited: _ =>
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", Owner)
        record <- buckets.getUnchecked("bucket-a").map(_.get)
        upload <- mixedUpload(gateway, buckets, "k")
        // Part 3, which the object did not take, is a tree
        held <- buckets.uploadsTree("bucket-a", record).get(UploadKeys.partKey(upload.id, 3)).map(_.get)
        root = UploadRecords.parsePart(held.value.bytes).data match
          case PartRecord.Data.Tree(bytes) => KeyValueObjectPointer(bytes.toByteArray)
          case other => fail(s"not a tree: $other")
        host <- client.read(root)
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.update(root, None, None,
            List(KeyValueUpdate.KeyRevision(RootObjects.TreeKey, host.contents(RootObjects.TreeKey).revision)),
            List(Insert(RootObjects.TreeKey, Array[Byte](-1, -1))))
          Future.unit
        _ <- buckets.delete("bucket-a", gateway, Authorize.Always)
        gone <- buckets.getUnchecked("bucket-a")
        parts <- partKeys(gateway)
        _ <- drainedNow(gateway, buckets)
        queue <- queued(gateway)
        taken <- allProvenDeleted(upload.taken)
        untaken <- allProvenDeleted(upload.untaken)
      yield
        gone shouldBe None
        parts shouldBe empty
        taken should contain only false
        untaken should contain allOf (true, false)
        // Its own cleanup alone stays, skipped with backoff
        queue.flatMap(_._2.entry.freeObject).map(o => KeyValueObjectPointer(o.rootObject.toByteArray).id) should
          contain (root.id)
