package io.github.aspen_ddp.amoebas3

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.RetryCounters.Kind
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, StaleWritePath}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{ObjectStore, WriteRetries}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.{TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, KeyNotAtRevision}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDescription, TransactionId}

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future

class RetryCountersSuite extends AmoebaS3Suite:

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private def txd(): TransactionDescription =
    TransactionDescription(TransactionId(UUID.randomUUID()), HLCTimestamp.now, radicle, 0,
      Nil, Nil, primaryObjectIDA = Replication(3, 2), poolIDAMap = Map.empty)

  private def aborted() = TransactionAborted(txd())
  private def unknown() = TransactionOutcomeUnknown(txd())
  private def changed() = KeyNotAtRevision(Key(Array[Byte](1)), ObjectRevision.Null)

  test("kindOf classifies each failure"):
    RetryCounters.kindOf(aborted()) shouldBe Kind.Aborted
    RetryCounters.kindOf(unknown()) shouldBe Kind.Unknown
    RetryCounters.kindOf(changed()) shouldBe Kind.KeyChanged
    RetryCounters.kindOf(InitialNodeAlreadyExists()) shouldBe Kind.KeyChanged
    RetryCounters.kindOf(StaleWritePath()) shouldBe Kind.KeyChanged
    RetryCounters.kindOf(new RuntimeException("x")) shouldBe Kind.Other

  atest("counting counts each failure under its site and kind, then delegates"):
    val before = RetryCounters.snapshot()
    val delegated = new AtomicInteger(0)
    val handler = RetryCounters.counting("test.counting"): _ =>
      delegated.incrementAndGet()
      Future.unit
    for
      _ <- handler(aborted())
      _ <- handler(changed())
      _ <- handler(new RuntimeException("x"))
    yield
      val d = RetryCounters.delta(before, RetryCounters.snapshot())
      d(("test.counting", Kind.Aborted)) shouldBe 1
      d(("test.counting", Kind.KeyChanged)) shouldBe 1
      d(("test.counting", Kind.Other)) shouldBe 1
      delegated.get shouldBe 3

  atest("WriteRetries counts an aborted attempt under its site and still succeeds"):
    val before = RetryCounters.snapshot()
    val attempts = new AtomicInteger(0)
    WriteRetries.retried(client, "test.retried")(() => Future.successful(None)): () =>
      if attempts.incrementAndGet() == 1 then Future.failed(aborted()) else Future.successful(7)
    .map: result =>
      result shouldBe 7
      RetryCounters.delta(before, RetryCounters.snapshot())(("test.retried", Kind.Aborted)) shouldBe 1

  atest("an index PUT collision counts under object.put"):
    val before = RetryCounters.snapshot()
    def md5(bytes: Array[Byte]) = MessageDigest.getInstance("MD5").digest(bytes)
    def request(key: String, bytes: Array[Byte]) =
      PutObjectRequest(Authorize.Always, "bucket-a", key, bytes.length, ByteStream(bytes),
        Future.successful(BodyDigests(bytes.length, md5(bytes), None)), Owner, ObjectMetadata())
    def collided = RetryCounters.delta(before, RetryCounters.snapshot()).keys.exists(_._1 == "object.put")
    def round(store: ObjectStore, n: Int): Future[Unit] =
      if collided || n >= 200 then Future.unit
      else
        Future.sequence((0 until 8).map(i => store.put(request("contended", Array.fill(16)(i.toByte)))))
          .flatMap(_ => round(store, n + 1))
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create("bucket-a", Owner)
      _ <- round(new ObjectStore(started, buckets), 0)
    yield
      RetryCounters.delta(before, RetryCounters.snapshot()).keys.map(_._1) should contain ("object.put")
