package io.github.aspen_ddp.amoebas3.backend

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import org.scalatest.Assertion

import java.security.MessageDigest
import java.time.Instant
import java.util.UUID
import scala.concurrent.Future
import scala.util.{Failure, Success}

/** AspenBackend keeps no locks yet: what asks for one is refused, and stores nothing */
class ObjectLockRefusalSuite extends AmoebaS3Suite:
  private val Bucket = "bucket-a"
  private val Data = "data".getBytes("UTF-8")
  private val Locks = List(ObjectLock(hold = Some(LegalHold.On)), ObjectLock(hold = Some(LegalHold.Off)),
    ObjectLock(Some(ObjectRetention(RetentionMode.Governance, Instant.parse("2100-01-01T00:00:00Z")))))

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private def newBackend(): Future[AspenBackend] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig(service.name, UUID.randomUUID()))
    yield
      gateway = Some(started)
      new AspenBackend(started)

  private def refused[E <: S3Error : scala.reflect.ClassTag](call: Future[Any]): Future[Assertion] =
    call.transform:
      case Failure(_: E) => Success(succeed)
      case other => Success(fail(s"not refused as it should be: $other"))

  private def put(key: String, lock: ObjectLock, authorize: Authorize = Always): PutObjectRequest =
    val digests = Future.successful(BodyDigests(Data.length, MessageDigest.getInstance("MD5").digest(Data), None))
    PutObjectRequest(authorize, Bucket, key, Data.length, ByteStream(Data), digests, Owner, lock = lock)

  /** The three writes of `k` that can ask for a lock */
  private def writes(backend: AspenBackend, lock: ObjectLock, authorize: Authorize): List[() => Future[Any]] = List(
    () => backend.putObject(put("k", lock, authorize)),
    () => backend.copyObject(
      CopyObjectRequest(authorize, Always, Bucket, "k", CopySource(Bucket, "source"), Owner, lock = lock)),
    () => backend.createMultipartUpload(CreateUploadRequest(authorize, Bucket, "k", Owner, lock = lock)))

  test("A bucket with Object Lock is NotImplemented, and not made"):
    audited: _ =>
      for
        backend <- newBackend()
        _ <- refused[S3Error.NotImplemented](
          backend.createBucket(CreateBucketRequest(Bucket, Owner, objectLock = true)))
        _ <- refused[S3Error.NoSuchBucket](backend.headBucket(HeadBucketRequest(Always, Bucket)))
      yield succeed

  test("A write that asks for a lock is NotImplemented, once its check has passed, and stores nothing"):
    val denying: Authorize = _ => Left(S3Error.AccessDenied())
    audited: _ =>
      for
        backend <- newBackend()
        _ <- backend.createBucket(CreateBucketRequest(Bucket, Owner))
        _ <- backend.putObject(put("source", ObjectLock.None))
        _ <- Future.traverse(Locks.flatMap(writes(backend, _, Always)))(call => refused[S3Error.NotImplemented](call()))
        _ <- Future.traverse(writes(backend, Locks.head, denying))(call => refused[S3Error.AccessDenied](call()))
        _ <- refused[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, Bucket, "k")))
        uploads <- backend.listMultipartUploads(ListUploadsRequest(Always, Bucket))
      yield uploads.uploads shouldBe empty
