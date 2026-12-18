package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, BucketState, CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, GatewayNotStarted}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.amoebas3.tree.HostEntryGone
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.network.{ClientResponse, TransactionFinalized, TransactionResolved,
  TransactionVote}
import io.github.aspen_ddp.aspen.common.util.uuid2byte
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor

import com.github.benmanes.caffeine.cache.Ticker
import com.google.protobuf.ByteString

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.{Failure, Success}

class BucketDeletionSuite extends AmoebaS3Suite:

  private def objectKey(s: String): Key = Key(s.getBytes(UTF_8))

  private val tombstone = Value(IndexValue().withTombstone(IndexValue.Tombstone(deletedMillis = 1)).toByteArray)
  private val entry = Value(IndexValue().withEntry(IndexValue.ObjectEntry()).toByteArray)

  private def config(id: UUID = UUID.randomUUID()): GatewayConfig = GatewayConfig("s3-test", id)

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
        record <- buckets.prepareGuardLive(name)
        _ <- buckets.indexTree(name, record, settled = false)
          .prepareUpdates(keys.map(key => TKVLInsert(objectKey(key), value)), Nil)
      yield ()

  private def queued(gateway: Gateway): Future[List[(Long, CleanupEntry)]] =
    gateway.cleanupQueue().foldLeft(List.empty[(Long, CleanupEntry)]): (acc, contents) =>
      acc ++ contents.toList.map: (k, vs) =>
        (ByteBuffer.wrap(k.bytes).getLong, CleanupEntry.parseFrom(vs.value.bytes))

  private def freeBucket(record: BucketRecord): CleanupEntry =
    CleanupEntry(CleanupEntry.Entry.FreeBucket(CleanupEntry.FreeBucket(
      indexRoot = record.indexRoot, uploadsRoot = record.uploadsRoot, stateObject = record.stateObject)))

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
      _ <- buckets.create("bucket-a", "AKEY")
      record <- buckets.get("bucket-a")
      before = System.currentTimeMillis()
      _ <- buckets.delete("bucket-a", gateway)
      after = System.currentTimeMillis()
      gone <- buckets.get("bucket-a")
      listed <- buckets.list("AKEY")
      queue <- queued(gateway)
    yield
      gone shouldBe None
      listed shouldBe empty
      queue.map(_._2) shouldBe List(freeBucket(record.get))
      // Due once a settled read in flight when the record went has passed its deadline, and the data grace period
      val delay = BucketDeletionTask.FreeBucketDelay.max(gateway.config.dataGracePeriod).toMillis
      queue.head._1 should (be >= before + delay and be <= after + delay)

  atest("a bucket holding only tombstones deletes"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", "AKEY")
      _ <- guardedWrite(buckets, "bucket-a", "one", tombstone)
      _ <- guardedWrite(buckets, "bucket-a", "two", tombstone)
      _ <- buckets.delete("bucket-a", gateway)
      gone <- buckets.get("bucket-a")
      queue <- queued(gateway)
    yield
      gone shouldBe None
      queue.size shouldBe 1

  atest("a bucket holding an entry refuses BucketNotEmpty and is live again"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", "AKEY")
      _ <- guardedWrite(buckets, "bucket-a", "deleted", tombstone)
      _ <- guardedWrite(buckets, "bucket-a", "object", entry)
      err <- buckets.delete("bucket-a", gateway).failed
      record <- buckets.get("bucket-a")
      (state, _) <- buckets.readState(record.get)
      queue <- queued(gateway)
      // Live: a guarded write commits again
      _ <- guardedWrite(buckets, "bucket-a", "another", entry)
    yield
      err shouldBe S3Error.BucketNotEmpty("bucket-a")
      record should not be None
      state.state.isLive shouldBe true
      queue shouldBe empty

  // Not a tombstone, so not known to be deleted: a value of no kind (as a later chunk's kind reads to an earlier
  // gateway) and one that does not parse both count as an object
  private val oddValues = List(
    "of no kind" -> Value(IndexValue().toByteArray),
    "that does not parse" -> Value(Array[Byte](-1, -1, -1)))

  for (what, value) <- oddValues do
    atest(s"a bucket holding an index value $what refuses BucketNotEmpty"):
      for
        (gateway, buckets) <- setup()
        _ <- buckets.create("bucket-a", "AKEY")
        _ <- guardedWrite(buckets, "bucket-a", "odd", value)
        err <- buckets.delete("bucket-a", gateway).failed
        record <- buckets.get("bucket-a")
        (state, _) <- buckets.readState(record.get)
      yield
        err shouldBe S3Error.BucketNotEmpty("bucket-a")
        state.state.isLive shouldBe true

  atest("a mark of a task not running here answers OperationAborted"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", "AKEY")
      record <- buckets.get("bucket-a")
      // Another request's mark, whose task is not running
      (_, revision) <- buckets.readState(record.get)
      other = BucketState().withDeleting(BucketState.Deleting(ByteString.copyFrom(uuid2byte(UUID.randomUUID()))))
      _ <- client.transact: tx =>
        given Transaction = tx
        Buckets.prepareSetState(record.get, other, revision)
        Future.unit
      err <- buckets.delete("bucket-a", gateway).failed
      still <- buckets.get("bucket-a")
      (state, _) <- buckets.readState(record.get)
    yield
      err shouldBe a [S3Error.OperationAborted]
      still shouldBe record
      state shouldBe other

  atest("a mark whose task just completed answers success, the name being remembered as deleted"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", "AKEY")
      record <- buckets.get("bucket-a")
      // Another request's mark, whose task completed (and left the running deletions) after this request read it
      (_, revision) <- buckets.readState(record.get)
      other = BucketState().withDeleting(BucketState.Deleting(ByteString.copyFrom(uuid2byte(UUID.randomUUID()))))
      _ <- client.transact: tx =>
        given Transaction = tx
        Buckets.prepareSetState(record.get, other, revision)
        Future.unit
      _ = gateway.rememberDeleted("bucket-a")
      _ <- buckets.delete("bucket-a", gateway, UUID.randomUUID())
    yield
      succeed

  atest("deleting an unknown bucket fails NoSuchBucket"):
    for
      (gateway, buckets) <- setup()
      err <- buckets.delete("bucket-a", gateway).failed
    yield
      err shouldBe S3Error.NoSuchBucket("bucket-a")

  atest("the name can be created again after delete"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", "AKEY")
      first <- buckets.get("bucket-a")
      _ <- buckets.delete("bucket-a", gateway)
      _ <- buckets.create("bucket-a", "BKEY")
      second <- buckets.get("bucket-a")
      (state, _) <- buckets.readState(second.get)
      _ <- guardedWrite(buckets, "bucket-a", "object", entry)
    yield
      second.get.owner shouldBe "BKEY"
      Buckets.creationId(second.get) should not be Buckets.creationId(first.get)
      second.get.stateObject should not be first.get.stateObject
      state.state.isLive shouldBe true

  atest("a gateway restarted after the mark finishes the deletion exactly once"):
    val cfg = config()
    for
      service <- newService()
      buckets = new BucketRegistry(service)
      first <- Gateway.start(client, cfg)
      _ <- buckets.create("bucket-a", "AKEY")
      record <- buckets.get("bucket-a")
      // The process ends: the executor stops and the gateway is gone from lookup. The mark commits and enrolls the
      // task, which finds no gateway to run in
      _ = first.stop()
      err <- buckets.delete("bucket-a", first).failed
      second <- Gateway.start(client, cfg, resume = false)
      executorObject <- client.read(second.stateObject).map(kvos =>
        KeyValueObjectPointer(kvos.contents(Gateway.ExecutorKey).value.bytes))
      pendingBefore <- taskPending(executorObject)
      recordBefore <- buckets.get("bucket-a")
      (stateBefore, _) <- buckets.readState(record.get)
      queueBefore <- queued(second)
      _ = second.executor.resumeTasks()
      _ <- eventually("the resumed task completes")(taskPending(executorObject).map(!_))
      recordAfter <- buckets.get("bucket-a")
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
      _ <- names.foldLeft(Future.unit)((prev, name) => prev.flatMap(_ => buckets.create(name, "AKEY").map(_ => ())))
      outcomes <- names.zipWithIndex.foldLeft(Future.successful(List.empty[(String, Boolean, Boolean)])):
        case (prev, (name, i)) => prev.flatMap: acc =>
          val write = guardedWrite(buckets, name, "object", entry).transform(Success(_))
          // Started together, the mark wins: the write reads more before it commits. Starting the delete 1-3 ms later
          // lets the write win: both orders are run
          val delete = client.after((i % 4).millis).flatMap(_ => buckets.delete(name, gateway)).transform(Success(_))
          for
            w <- write
            d <- delete
            record <- buckets.get(name)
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
        _ <- buckets.create("empty", "AKEY")
        _ <- buckets.create("tombstones", "AKEY")
        _ <- buckets.create("full", "AKEY")
        _ <- guardedWrite(buckets, "tombstones", "deleted", tombstone)
        _ <- guardedWrite(buckets, "full", "object", entry)
        _ <- buckets.delete("empty", gateway)
        _ <- buckets.delete("tombstones", gateway)
        _ <- buckets.delete("full", gateway).failed
      yield
        audit.built should not be empty

  atest("a mark reported TransactionOutcomeUnknown still runs its task once"):
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", "AKEY")
      record <- buckets.get("bucket-a")
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(_ => true)
      _ <- buckets.delete("bucket-a", gateway)
      after <- buckets.get("bucket-a")
      queue <- queued(gateway)
    yield
      net.pendingUnknownCommits shouldBe 0
      after shouldBe None
      queue.map(_._2) shouldBe List(freeBucket(record.get))

  atest("a retry finding this request's own mark answers ServiceUnavailable and leaves the mark"):
    val requestId = UUID.randomUUID()
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", "AKEY")
      record <- buckets.get("bucket-a")
      // The mark of an attempt reported Unknown whose task's follow-up read failed: committed, its task not running
      (_, revision) <- buckets.readState(record.get)
      _ <- client.transact: tx =>
        given Transaction = tx
        Buckets.prepareSetState(record.get, BucketDeletionTask.deleting(requestId), revision)
        Future.unit
      err <- buckets.delete("bucket-a", gateway, requestId).failed
      still <- buckets.get("bucket-a")
      (state, _) <- buckets.readState(record.get)
    yield
      err shouldBe a [S3Error.ServiceUnavailable]
      still shouldBe record
      state shouldBe BucketDeletionTask.deleting(requestId)

  atest("a deletion slower than deleteBucketWait answers ServiceUnavailable and still finishes"):
    for
      (gateway, buckets) <- setup(config().copy(deleteBucketWait = 200.millis))
      _ <- buckets.create("bucket-a", "AKEY")
      probe = new ScanProbe(gateway)
      (err, before) <- probe.during:
        for
          err <- buckets.delete("bucket-a", gateway).failed
          before <- buckets.get("bucket-a")
          _ = probe.release()
          _ <- eventually("the deletion finishes")(buckets.get("bucket-a").map(_.isEmpty))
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
        _ <- buckets.create("bucket-a", "AKEY")
        _ <- content.fold(Future.unit)(guardedWrite(buckets, "bucket-a", "object", _))
        probe = new ScanProbe(gateway)
        (first, retry, waited) <- probe.during:
          val first = buckets.delete("bucket-a", gateway).transform(Success(_))
          for
            _ <- probe.reached
            retry = buckets.delete("bucket-a", gateway).transform(Success(_))
            _ <- client.after(200.millis)
            waited = !retry.isCompleted
            _ = probe.release()
            f <- first
            r <- retry
          yield (f, r, waited)
        record <- buckets.get("bucket-a")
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
      _ <- buckets.create("bucket-a", "AKEY")
      _ <- buckets.delete("bucket-a", gateway)
      again <- buckets.delete("bucket-a", gateway).failed
    yield
      again shouldBe S3Error.NoSuchBucket("bucket-a")

  atest("a retry of a DeleteBucket answered ServiceUnavailable answers success once its deletion finished; " +
    "after deletedBucketMemory from the deletion's end, NoSuchBucket"):
    val clock = new ManualTicker
    val cfg = config().copy(deleteBucketWait = 200.millis)
    for
      (gateway, buckets) <- setup(cfg, clock)
      _ <- buckets.create("bucket-a", "AKEY")
      probe = new ScanProbe(gateway)
      unavailable <- probe.during:
        for
          err <- buckets.delete("bucket-a", gateway).failed
          // The answer is remembered from the 503; the deletion's end restarts the memory
          _ = clock.advance(cfg.deletedBucketMemory - 1.second)
          _ = probe.release()
          _ <- eventually("the deletion finishes")(buckets.get("bucket-a").map(_.isEmpty))
        yield err
      _ = clock.advance(2.seconds)
      retried <- buckets.delete("bucket-a", gateway).transform(Success(_))
      _ = clock.advance(cfg.deletedBucketMemory)
      late <- buckets.delete("bucket-a", gateway).failed
      neverDeleted <- buckets.delete("bucket-b", gateway).failed
    yield
      unavailable shouldBe a [S3Error.ServiceUnavailable]
      retried shouldBe Success(())
      late shouldBe S3Error.NoSuchBucket("bucket-a")
      neverDeleted shouldBe S3Error.NoSuchBucket("bucket-b")

  atest("a DeleteBucket after the record's removal, before the task completes, fails NoSuchBucket"):
    val reached = Promise[Unit]()
    val released = Promise[Unit]()
    for
      (gateway, buckets) <- setup()
      _ <- buckets.create("bucket-a", "AKEY")
      _ = gateway.beforeDeletionCompletes = _ =>
        reached.trySuccess(())
        released.future
      first = buckets.delete("bucket-a", gateway).transform(Success(_))
      _ <- reached.future
      gone <- buckets.get("bucket-a")
      second <- buckets.delete("bucket-a", gateway).transform(Success(_))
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
        _ <- buckets.create("bucket-a", "AKEY")
        // A deletion first, so the executor reuses its task object: the mark is the only transaction held
        _ <- buckets.create("warm-up", "AKEY")
        _ <- buckets.delete("warm-up", gateway)
        _ <- waitForTransactionsToComplete()
        _ = hold()
        first = buckets.delete("bucket-a", gateway, requestId).transform(Success(_))
        record <- buckets.get("bucket-a")
        _ <- eventually(s"the mark is read ($why)", 10.seconds):
          buckets.readState(record.get).map(_._1 == BucketDeletionTask.deleting(requestId))
        tracked = gateway.deletionRunning(requestId).isDefined
        retry = buckets.delete("bucket-a", gateway).transform(Success(_))
        _ <- client.after(200.millis)
        waited = !retry.isCompleted
        _ = release()
        f <- bounded(s"the first delete after the release ($why)", 10.seconds)(first)
        r <- bounded(s"the retry after the release ($why)", 10.seconds)(retry)
        after <- buckets.get("bucket-a")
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
        _ <- buckets.create("bucket-a", "AKEY")
        keys = (0 until count).map(i => f"deleted-$i%05d").toList
        _ <- keys.grouped(250).foldLeft(Future.unit): (prev, batch) =>
          prev.flatMap(_ => guardedWrites(buckets, "bucket-a", batch, tombstone))
        _ <- last.fold(Future.unit)(guardedWrite(buckets, "bucket-a", "zz-object", _))
        probe = new ScanProbe(gateway)
        _ = probe.release()
        outcome <- probe.during(buckets.delete("bucket-a", gateway).transform(Success(_)))
        record <- buckets.get("bucket-a")
      yield
        if deletes then
          outcome shouldBe Success(())
          record shouldBe None
        else
          outcome shouldBe Failure(S3Error.BucketNotEmpty("bucket-a"))
          record should not be None
        // Three full pages of tombstones, then the page that finds the entry or the end
        probe.pages.get shouldBe 4
