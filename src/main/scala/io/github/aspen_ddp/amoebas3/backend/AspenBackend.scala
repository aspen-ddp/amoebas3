package io.github.aspen_ddp.amoebas3.backend

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayNotStarted}
import io.github.aspen_ddp.amoebas3.objects.ObjectStore
import io.github.aspen_ddp.amoebas3.tree.HostEntryGone
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.ReadTimeout

import scala.concurrent.{ExecutionContext, Future}

object AspenBackend:
  /** The S3 error a failure of an operation is answered with. S3Errors stand; a settled read past its deadline, or a
    * deletion task whose gateway is not started in this process (it stays enrolled), is ServiceUnavailable, which
    * clients retry; a write into a bucket tree whose bucket went away meanwhile is OperationAborted (the write paths
    * answer it after re-reading the bucket's record, `BucketRegistry.whyGone`: this is the fallback). The errors of
    * service, access-key and gateway administration never come from a request: one that does is an InternalError, as
    * is anything else
    */
  def toS3Error(err: Throwable): S3Error = err match
    case e: S3Error => e
    case _: ReadTimeout => S3Error.ServiceUnavailable()
    case _: GatewayNotStarted => S3Error.ServiceUnavailable()
    case _: HostEntryGone => S3Error.OperationAborted()
    // ServiceNameTaken, NoSuchService, AccessKeyExists, NoSuchAccessKey and GatewayStateMismatch among them
    case _ => S3Error.InternalError()

/** The library's StorageBackend over a service in Aspen, served by `gateway`: its bucket operations work on the
  * service's bucket registry, and DeleteBucket runs as a task in the gateway's executor; PUT, GET, HEAD, DELETE and
  * DeleteObjects of objects go to an ObjectStore. Every other operation fails NotImplemented until the chunk that
  * brings it. Futures run on the client's context
  */
class AspenBackend private[amoebas3] (gateway: Gateway, buckets: BucketRegistry) extends StorageBackend:
  import AspenBackend.*

  def this(gateway: Gateway) = this(gateway, new BucketRegistry(gateway.service))

  private given ExecutionContext = gateway.service.client.clientContext

  private val objects = new ObjectStore(gateway, buckets)

  /** `f`, its failure mapped to the S3 error it is answered with */
  private def answer[T](f: => Future[T]): Future[T] =
    Future.delegate(f).transform(identity, toS3Error)

  private def notImplemented[T](operation: String): Future[T] =
    Future.failed(S3Error.NotImplemented(s"$operation is not implemented yet"))

  def createBucket(request: CreateBucketRequest): Future[BucketInfo] =
    answer(buckets.create(request.name, request.owner))

  def deleteBucket(request: DeleteBucketRequest): Future[Unit] =
    answer(buckets.delete(request.name, gateway))

  def headBucket(request: HeadBucketRequest): Future[BucketInfo] =
    answer:
      buckets.get(request.name).map:
        case Some(record) => Buckets.info(request.name, record)
        case None => throw S3Error.NoSuchBucket(request.name)

  def listBuckets(request: ListBucketsRequest): Future[Vector[BucketInfo]] =
    answer(buckets.list(request.owner))

  def putObject(request: PutObjectRequest): Future[ObjectInfo] = answer(objects.put(request))

  def getObject(request: GetObjectRequest): Future[ObjectData] = answer(objects.get(request))

  def headObject(request: HeadObjectRequest): Future[ObjectInfo] = answer(objects.head(request))

  def deleteObject(request: DeleteObjectRequest): Future[DeleteResult] = answer(objects.delete(request))

  def deleteObjects(request: DeleteObjectsRequest): Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]] =
    answer(objects.deleteMany(request))

  def listObjects(request: ListObjectsRequest): Future[ListObjectsResult] = notImplemented("ListObjects")

  def createMultipartUpload(request: CreateUploadRequest): Future[UploadInfo] =
    notImplemented("CreateMultipartUpload")

  def uploadPart(request: UploadPartRequest): Future[PartInfo] =
    request.body.cancel()
    notImplemented("UploadPart")

  def completeMultipartUpload(request: CompleteUploadRequest): Future[ObjectInfo] =
    notImplemented("CompleteMultipartUpload")

  def abortMultipartUpload(request: AbortUploadRequest): Future[Unit] = notImplemented("AbortMultipartUpload")

  def listParts(request: ListPartsRequest): Future[ListPartsResult] = notImplemented("ListParts")

  def listMultipartUploads(request: ListUploadsRequest): Future[ListUploadsResult] =
    notImplemented("ListMultipartUploads")
