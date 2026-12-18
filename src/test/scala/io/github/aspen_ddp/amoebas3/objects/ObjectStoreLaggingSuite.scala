package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.{LaggingStores, TestNetwork}
import io.github.aspen_ddp.aspen.client.ReadTimeout

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** What a settled read of an object sees while a writer's change is undecided */
class ObjectStoreLaggingSuite extends AmoebaS3Suite with LaggingStores:
  private val Bucket = "bucket-a"
  private val Owner = "AKEY"

  // LaggingStores's undecided changes need the client to forget what it committed
  override def testHostOptions: TestNetwork.HostOptions = super.testHostOptions.copy(clientStatusCache = true)

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  /** A store over a bucket, and a backend over the same, reading its metadata with `deadline` */
  private def setup(deadline: FiniteDuration): Future[(ObjectStore, AspenBackend)] =
    for
      created <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(withReadDeadline(created, deadline))
      _ <- buckets.create(Bucket, Owner)
    yield
      (new ObjectStore(started, buckets), new AspenBackend(started, buckets))

  private def putRequest(key: String, text: String): PutObjectRequest =
    val bytes = text.getBytes(UTF_8)
    PutObjectRequest(Bucket, key, bytes.length, ByteStream(bytes),
      Future.successful(BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)), Owner,
      ObjectMetadata())

  private def readAll(body: ByteStream): Future[String] =
    val out = new ByteArrayOutputStream()
    def loop(): Future[String] =
      body.read().flatMap:
        case None => Future.successful(new String(out.toByteArray, UTF_8))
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
        read = store.get(GetObjectRequest(Bucket, "key", _ => Right(None)))
        // No event marks the GET waiting on the undecided write: a bounded chance to complete, well inside the
        // deadline, which it must not take
        _ <- client.after(200.millis)
        waited = !read.isCompleted
        _ = release()
        data <- read
        text <- readAll(data.body)
        _ <- waitForTransactionsToComplete()
        later <- store.get(GetObjectRequest(Bucket, "key", _ => Right(None)))
        laterText <- readAll(later.body)
      yield
        waited shouldBe true
        text shouldBe "new"
        data.info.size shouldBe 3
        laterText shouldBe "new"

  atest("a HEAD under an undecided PUT past the read deadline is ServiceUnavailable"):
    audited: _ =>
      for
        (store, backend) <- setup(300.millis)
        release <- undecided(store.put(putRequest("key", "held")).map(_ => ()))
        err <- store.head(HeadObjectRequest(Bucket, "key")).failed
        answered <- backend.headObject(HeadObjectRequest(Bucket, "key")).failed
        _ = release()
        _ <- waitForTransactionsToComplete()
        info <- store.head(HeadObjectRequest(Bucket, "key"))
      yield
        // The store's ReadTimeout, which the backend answers 503 ServiceUnavailable
        err shouldBe a [ReadTimeout]
        answered shouldBe a [S3Error.ServiceUnavailable]
        info.size shouldBe 4
