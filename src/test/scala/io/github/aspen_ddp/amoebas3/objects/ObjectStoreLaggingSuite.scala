package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.{LaggingStores, TestNetwork}
import io.github.aspen_ddp.aspen.client.ReadTimeout
import io.github.aspen_ddp.aspen.common.network.TxPrepare
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionDescription}

import java.io.ByteArrayOutputStream
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import java.security.MessageDigest
import java.util.UUID
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.{Success, Try}

/** What a settled read of an object sees while a writer's change is undecided */
class ObjectStoreLaggingSuite extends AmoebaS3Suite with LaggingStores:
  private val Bucket = "bucket-a"
  private val SmallSegment = 8192

  // LaggingStores's undecided changes need the client to forget what it committed
  override def testHostOptions: TestNetwork.HostOptions = super.testHostOptions.copy(clientStatusCache = true)

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  // The offset of the segment after which a write's remaining transaction, its commit, is held undecided: from
  // there the write is `undecided`'s change, which ends with the write. Its release is `holding`'s result
  private val holdFrom = new AtomicLong(-1)
  private val writeDone = Promise[Unit]()
  private val holding = Promise[Future[() => Unit]]()
  private val commits = ConcurrentHashMap.newKeySet[UUID]()

  /** From here the write is `undecided`'s change, held for its commit alone: the transaction that deletes a
    * Staging key. The finalization actions of the steps before it are decided as usual, or the commit would wait
    * on them
    */
  private def holdCommit(): Future[() => Unit] =
    val held = undecided(writeDone.future)
    val hold = net.dropTxMessage
    net.dropTxMessage = m =>
      m match
        case p: TxPrepare if deletesStagingKey(p.txd) => commits.add(p.txd.transactionId.uuid)
        case _ => ()
      commits.contains(m.transactionId.uuid) && hold(m)
    held

  private def deletesStagingKey(txd: TransactionDescription): Boolean =
    txd.requirements.exists:
      case u: KeyValueUpdate => u.deletesKeys && u.requirements.exists:
        case r: KeyValueUpdate.KeyRevision => r.key == RootObjects.StagingKey
        case _ => false
      case _ => false

  /** A store over a bucket, and a backend over the same, reading its metadata with `deadline` */
  private def setup(deadline: FiniteDuration): Future[(ObjectStore, AspenBackend)] =
    for
      created <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(withReadDeadline(created, deadline))
      _ <- buckets.create(Bucket, Owner)
      // Its finalization, held undecided with a write, would keep the write from its first prepare
      _ <- waitForTransactionsToComplete()
    yield
      (new ObjectStore(started, buckets):
        override def segmentSize(record: BucketRecord): Future[Int] = Future.successful(SmallSegment)
        override private[objects] def staged(offset: Long): Unit =
          if offset == holdFrom.get then holding.trySuccess(holdCommit())
      , new AspenBackend(started, buckets))

  private def putRequest(key: String, text: String): PutObjectRequest =
    val bytes = text.getBytes(UTF_8)
    PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
      Future.successful(BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)), Owner,
      ObjectMetadata())

  private def putRequest(key: String, bytes: Array[Byte]): PutObjectRequest =
    PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
      Future.successful(BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)), Owner,
      ObjectMetadata())

  private def readAll(body: ByteStream): Future[String] =
    val out = new ByteArrayOutputStream()
    def loop(): Future[String] =
      body.read().flatMap:
        case None => Future.successful(new String(out.toByteArray, ISO_8859_1))
        case Some(buf) =>
          val chunk = new Array[Byte](buf.remaining())
          buf.get(chunk)
          out.write(chunk)
          loop()
    loop()

  atest("a GET under an undecided overwrite waits and serves the new object"):
    audited: _ =>
      for
        (store, _) <- setup(10.seconds)
        _ <- store.put(putRequest("key", "old"))
        // The first PUT is decided everywhere before the second is held
        _ <- waitForTransactionsToComplete()
        release <- undecided(store.put(putRequest("key", "new")).map(_ => ()))
        read = store.get(GetObjectRequest(Authorize.Always, Bucket, "key", _ => Right(None)))
        // No event marks the GET waiting on the undecided write: a bounded chance to complete, well inside the
        // deadline, which it must not take
        _ <- client.after(200.millis)
        waited = !read.isCompleted
        _ = release()
        data <- read
        text <- readAll(data.body)
        _ <- waitForTransactionsToComplete()
        later <- store.get(GetObjectRequest(Authorize.Always, Bucket, "key", _ => Right(None)))
        laterText <- readAll(later.body)
      yield
        waited shouldBe true
        text shouldBe "new"
        data.info.size shouldBe 3
        laterText shouldBe "new"

  atest("a GET under an undecided commit of a large overwrite waits and serves the new object"):
    audited: _ =>
      val old = Array.tabulate[Byte](3 * SmallSegment + 5)(i => (i % 251).toByte)
      val updated = Array.tabulate[Byte](2 * SmallSegment + 9)(i => (i % 241).toByte)
      for
        (store, _) <- setup(10.seconds)
        _ <- store.put(putRequest("key", old))
        _ <- waitForTransactionsToComplete()
        // The commit is the last transaction of the overwrite: its segments before it are decided as usual
        _ = holdFrom.set(SmallSegment)
        _ <- store.put(putRequest("key", updated))
        _ = writeDone.success(())
        release <- holding.future.flatten
        read = store.get(GetObjectRequest(Authorize.Always, Bucket, "key", _ => Right(None)))
        _ <- client.after(200.millis)
        waited = !read.isCompleted
        _ = release()
        data <- read
        text <- readAll(data.body)
        _ <- waitForTransactionsToComplete()
      yield
        waited shouldBe true
        data.info.size shouldBe updated.length
        text.getBytes(ISO_8859_1).toSeq shouldBe updated.toSeq

  atest("a HEAD under an undecided PUT past the read deadline is ServiceUnavailable"):
    audited: _ =>
      for
        (store, backend) <- setup(300.millis)
        release <- undecided(store.put(putRequest("key", "held")).map(_ => ()))
        err <- store.head(HeadObjectRequest(Authorize.Always, Bucket, "key")).failed
        answered <- backend.headObject(HeadObjectRequest(Authorize.Always, Bucket, "key")).failed
        _ = release()
        _ <- waitForTransactionsToComplete()
        info <- store.head(HeadObjectRequest(Authorize.Always, Bucket, "key"))
      yield
        // The store's ReadTimeout, which the backend answers 503 ServiceUnavailable
        err shouldBe a [ReadTimeout]
        answered shouldBe a [S3Error.ServiceUnavailable]
        info.size shouldBe 4

  atest("a listing under an undecided PUT past the read deadline is ServiceUnavailable"):
    audited: _ =>
      for
        (store, backend) <- setup(300.millis)
        _ <- store.put(putRequest("a", "old"))
        _ <- waitForTransactionsToComplete()
        release <- undecided(store.put(putRequest("b", "held")).map(_ => ()))
        err <- store.list(ListObjectsRequest(Authorize.Always, Bucket)).failed
        answered <- backend.listObjects(ListObjectsRequest(Authorize.Always, Bucket)).failed
        _ = release()
        _ <- waitForTransactionsToComplete()
        listed <- store.list(ListObjectsRequest(Authorize.Always, Bucket))
      yield
        err shouldBe a [ReadTimeout]
        answered shouldBe a [S3Error.ServiceUnavailable]
        listed.objects.map(_.key) shouldBe Vector("a", "b")

  /** An `If-None-Match: *` PUT of "key" started while `write` is undecided: whether it waited for the write, and its
    * outcome
    */
  private def putUnder(store: ObjectStore, write: => Future[Unit]): Future[(Boolean, Try[ObjectInfo])] =
    for
      release <- undecided(write)
      put = store.put(putRequest("key", "conditional").copy(precondition = Some(WritePrecondition.IfNoneMatch)))
      // As for GET: a bounded chance to complete, well inside the deadline, which it must not take
      _ <- client.after(200.millis)
      waited = !put.isCompleted
      _ = release()
      outcome <- put.transform(Success(_))
      _ <- waitForTransactionsToComplete()
    yield
      (waited, outcome)

  private def textOf(store: ObjectStore, key: String): Future[String] =
    store.get(GetObjectRequest(Authorize.Always, Bucket, key, _ => Right(None))).flatMap(data => readAll(data.body))

  atest("a conditional PUT under an undecided first PUT waits, then judges it"):
    audited: _ =>
      for
        (store, _) <- setup(10.seconds)
        (waited, outcome) <- putUnder(store, store.put(putRequest("key", "first")).map(_ => ()))
        text <- textOf(store, "key")
      yield
        waited shouldBe true
        outcome.failed.get shouldBe a [S3Error.PreconditionFailed]
        text shouldBe "first"

  atest("If-None-Match: * under an undecided delete waits, then succeeds"):
    audited: _ =>
      for
        (store, _) <- setup(10.seconds)
        _ <- store.put(putRequest("key", "old"))
        _ <- waitForTransactionsToComplete()
        (waited, outcome) <- putUnder(store,
          store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "key")).map(_ => ()))
        text <- textOf(store, "key")
      yield
        waited shouldBe true
        outcome.isSuccess shouldBe true
        text shouldBe "conditional"

  /** A listing of the bucket started while `write` is undecided: whether it waited for the write, and its keys */
  private def listUnder(store: ObjectStore, write: => Future[Unit]): Future[(Boolean, Vector[String])] =
    for
      release <- undecided(write)
      read = store.list(ListObjectsRequest(Authorize.Always, Bucket))
      // As for GET: a bounded chance to complete, well inside the deadline, which it must not take
      _ <- client.after(200.millis)
      waited = !read.isCompleted
      _ = release()
      listed <- read
    yield
      (waited, listed.objects.map(_.key))

  atest("a listing under an undecided PUT of a new key waits and lists it"):
    audited: _ =>
      for
        (store, _) <- setup(10.seconds)
        _ <- store.put(putRequest("a", "old"))
        _ <- waitForTransactionsToComplete()
        (waited, keys) <- listUnder(store, store.put(putRequest("b", "new")).map(_ => ()))
      yield
        waited shouldBe true
        keys shouldBe Vector("a", "b")

  atest("a listing under an undecided DELETE waits and leaves the key out"):
    audited: _ =>
      for
        (store, _) <- setup(10.seconds)
        _ <- store.put(putRequest("a", "old"))
        _ <- store.put(putRequest("b", "old"))
        _ <- waitForTransactionsToComplete()
        (waited, keys) <- listUnder(store,
          store.delete(DeleteObjectRequest(Authorize.Always, Bucket, "b")).map(_ => ()))
      yield
        waited shouldBe true
        keys shouldBe Vector("a")
