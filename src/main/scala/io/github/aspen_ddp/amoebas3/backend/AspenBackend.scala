package io.github.aspen_ddp.amoebas3.backend

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.ObjectStore
import io.github.aspen_ddp.amoebas3.uploads.Uploads
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*

import scala.concurrent.{ExecutionContext, Future}

/** The library's StorageBackend over a service in Aspen, served by `gateway`: its bucket operations work on the
  * service's bucket registry, and DeleteBucket runs as a task in the gateway's executor; PUT, GET, HEAD, DELETE and
  * DeleteObjects of objects go to an ObjectStore; CreateMultipartUpload, UploadPart, CompleteMultipartUpload,
  * AbortMultipartUpload and ListParts to Uploads. Every other operation fails NotImplemented until the chunk that
  * brings it. Futures run on the client's context
  */
class AspenBackend private[amoebas3] (gateway: Gateway, buckets: BucketRegistry) extends StorageBackend:
  import io.github.aspen_ddp.amoebas3.S3Errors.toS3Error

  def this(gateway: Gateway) = this(gateway, new BucketRegistry(gateway.service))

  private given ExecutionContext = gateway.service.client.clientContext

  private val objects = new ObjectStore(gateway, buckets)

  private val uploads = new Uploads(gateway, buckets, objects)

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

  def listObjects(request: ListObjectsRequest): Future[ListObjectsResult] = answer(objects.list(request))

  def createMultipartUpload(request: CreateUploadRequest): Future[UploadInfo] = answer(uploads.create(request))

  def uploadPart(request: UploadPartRequest): Future[PartInfo] = answer(uploads.uploadPart(request))

  def completeMultipartUpload(request: CompleteUploadRequest): Future[ObjectInfo] =
    answer(uploads.complete(request))

  def abortMultipartUpload(request: AbortUploadRequest): Future[Unit] = answer(uploads.abort(request))

  def listParts(request: ListPartsRequest): Future[ListPartsResult] = answer(uploads.listParts(request))

  def listMultipartUploads(request: ListUploadsRequest): Future[ListUploadsResult] =
    notImplemented("ListMultipartUploads")
