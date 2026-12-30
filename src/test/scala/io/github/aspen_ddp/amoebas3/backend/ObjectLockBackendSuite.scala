package io.github.aspen_ddp.amoebas3.backend

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Error}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import org.scalatest.Assertion

import java.security.MessageDigest
import java.time.Instant
import java.util.UUID
import scala.concurrent.Future
import scala.util.{Failure, Success}

/** What AspenBackend takes and refuses of Object Lock beside the library's conformance tests: only a bucket that has it
  * takes locks, by each request's own check, and each call on its configuration is checked on the record it goes by
  */
class ObjectLockBackendSuite extends AmoebaS3Suite:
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

  test("A bucket's configuration is read and put by the request's check, on the bucket's access"):
    audited: _ =>
      val config = ObjectLockConfiguration(Some(DefaultRetention(RetentionMode.Governance, RetentionPeriod.Days(1))))
      @volatile var shown = List.empty[BucketAccess]
      val seeing: Authorize = access =>
        shown = access :: shown
        Right(())
      for
        backend <- newBackend()
        _ <- backend.createBucket(CreateBucketRequest(Bucket, Owner, objectLock = true))
        before <- backend.getObjectLockConfiguration(GetObjectLockConfigurationRequest(seeing, Bucket))
        _ <- backend.putObjectLockConfiguration(PutObjectLockConfigurationRequest(seeing, Bucket, config))
        after <- backend.getObjectLockConfiguration(GetObjectLockConfigurationRequest(seeing, Bucket))
      yield
        (before, after) shouldBe (Some(ObjectLockConfiguration()), Some(config))
        shown.map(access => (access.owner, access.objectLock)).distinct shouldBe List((Owner, true))
        shown.size shouldBe 3

  test("A write that asks for a lock goes by its own check: in a bucket without Object Lock it stores nothing"):
    audited: _ =>
      for
        backend <- newBackend()
        _ <- backend.createBucket(CreateBucketRequest(Bucket, Owner))
        _ <- backend.putObject(put("source", ObjectLock.None))
        _ <- Future.traverse(Locks.flatMap(writes(backend, _, Authorization.takesLocks))): call =>
          refused[S3Error.InvalidRequest](call())
        _ <- refused[S3Error.NoSuchKey](backend.headObject(HeadObjectRequest(Always, Bucket, "k")))
        uploads <- backend.listMultipartUploads(ListUploadsRequest(Always, Bucket))
      yield uploads.uploads shouldBe empty

  test("In a bucket with Object Lock each write that asks for a lock is taken with it"):
    audited: _ =>
      for
        backend <- newBackend()
        _ <- backend.createBucket(CreateBucketRequest(Bucket, Owner, objectLock = true))
        _ <- backend.putObject(put("source", ObjectLock.None))
        lock = Locks.last
        made <- backend.putObject(put("k", lock, Authorization.takesLocks))
        copied <- backend.copyObject(CopyObjectRequest(Authorization.takesLocks, Always, Bucket, "copy",
          CopySource(Bucket, "source"), Owner, lock = lock))
        upload <- backend.createMultipartUpload(
          CreateUploadRequest(Authorization.takesLocks, Bucket, "k", Owner, lock = lock))
        head <- backend.headObject(HeadObjectRequest(Always, Bucket, "k"))
      yield List(made.lock, copied.lock, upload.lock, head.lock).distinct shouldBe List(lock)

  test("In a bucket with Object Lock a version's retention and legal hold are changed, and in no other"):
    audited: _ =>
      val retention = ObjectRetention(RetentionMode.Governance, Instant.parse("2100-01-01T00:00:00Z"))
      val authorize = Authorization.takesLocks
      for
        backend <- newBackend()
        _ <- backend.createBucket(CreateBucketRequest(Bucket, Owner))
        _ <- backend.putObject(put("k", ObjectLock.None))
        changes = List(
          () => backend.putObjectRetention(PutObjectRetentionRequest(authorize, Bucket, "k", retention, _ => false)),
          () => backend.putObjectLegalHold(PutObjectLegalHoldRequest(authorize, Bucket, "k", LegalHold.On)))
        _ <- Future.traverse(changes)(change => refused[S3Error.InvalidRequest](change()))
        _ <- backend.putBucketVersioning(PutBucketVersioningRequest(Always, Bucket, BucketVersioning.Enabled))
        _ <- backend.putObjectLockConfiguration(
          PutObjectLockConfigurationRequest(Always, Bucket, ObjectLockConfiguration()))
        _ <- changes(0)()
        _ <- changes(1)()
        head <- backend.headObject(HeadObjectRequest(Always, Bucket, "k"))
      yield head.lock shouldBe ObjectLock(Some(retention), Some(LegalHold.On))
