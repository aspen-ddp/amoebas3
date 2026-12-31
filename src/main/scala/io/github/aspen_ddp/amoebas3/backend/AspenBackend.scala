package io.github.aspen_ddp.amoebas3.backend

import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketObjectLock, BucketPublicAccess, BucketRegistry,
  BucketSetting, BucketSettings, Buckets, BucketVersioning as Versioning, CorsRecords}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.ObjectStore
import io.github.aspen_ddp.amoebas3.uploads.Uploads
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*

import com.google.protobuf.InvalidProtocolBufferException

import scala.concurrent.{ExecutionContext, Future}

/** The library's StorageBackend over a service in Aspen, served by `gateway`: its bucket operations work on the
  * service's bucket registry, and DeleteBucket runs as a task in the gateway's executor; a bucket's CORS rules are kept
  * by BucketSettings, and read anew for every request that needs them; its policy, public access block, Object
  * Ownership and ACL by BucketPublicAccess; its lifecycle rules by LifecycleRules, the ObjectStore's, which tells by
  * them when an object expires; whether it keeps versions by BucketVersioning, and its Object Lock settings by
  * BucketObjectLock; PUT, CopyObject, PutObjectAcl, the changes of tags, retention and legal hold, GET, HEAD, DELETE
  * and DeleteObjects of objects, and of their versions, go to an ObjectStore; CreateMultipartUpload, UploadPart,
  * CompleteMultipartUpload, AbortMultipartUpload, ListParts and ListMultipartUploads to Uploads. UploadPartCopy is the
  * library's own, over `getObject` and `uploadPart`: a part copied is staged, committed and freed as one uploaded, and
  * a source whose data is freed under a copy (one longer than `dataGracePeriod`) fails it. Futures run on the client's
  * context.
  *
  * Every request that names a bucket, but CreateBucket, is checked (`AccessCheck`) on the settled read of the bucket's
  * record it starts with, before anything else of the bucket is read or its body is. The other exception is the lookup
  * of a bucket's CORS rules for a preflight or a request with an `Origin` header, which the library makes with a check
  * that refuses nothing, as a browser has no account
  */
class AspenBackend private[amoebas3] (gateway: Gateway, buckets: BucketRegistry,
                                      private[amoebas3] val objects: ObjectStore, settings: BucketSettings)
    extends StorageBackend:
  import io.github.aspen_ddp.amoebas3.S3Errors.toS3Error

  private[amoebas3] def this(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore) =
    this(gateway, buckets, objects, new BucketSettings(gateway.service, buckets))

  private[amoebas3] def this(gateway: Gateway, buckets: BucketRegistry) =
    this(gateway, buckets, new ObjectStore(gateway, buckets))

  def this(gateway: Gateway) = this(gateway, new BucketRegistry(gateway.service))

  private given ExecutionContext = gateway.service.client.clientContext

  private val uploads = new Uploads(gateway, buckets, objects)

  private val lifecycle = objects.lifecycle

  private val publicAccess = new BucketPublicAccess(gateway.service, buckets, settings)

  private val versioning = new Versioning(gateway.service, buckets, settings)

  private val objectLock = new BucketObjectLock(gateway.service, buckets, settings)

  /** `f`, its failure mapped to the S3 error it is answered with */
  private def answer[T](f: => Future[T]): Future[T] =
    Future.delegate(f).transform(identity, toS3Error)

  def createBucket(request: CreateBucketRequest): Future[BucketInfo] =
    answer(buckets.create(request.name, request.owner, request.ownership, request.objectLock))

  def deleteBucket(request: DeleteBucketRequest): Future[Unit] =
    answer(buckets.delete(request.name, gateway, request.authorize))

  def headBucket(request: HeadBucketRequest): Future[BucketInfo] =
    answer:
      buckets.get(request.name, new AccessCheck(request.authorize)).map(Buckets.info(request.name, _))

  def listBuckets(request: ListBucketsRequest): Future[Vector[BucketInfo]] =
    answer(buckets.list(request.owner))

  /** Rules that do not parse fail it, logged, until a put or a delete writes over them */
  override def getBucketCors(request: GetBucketCorsRequest)
                            (using ExecutionContext): Future[Option[CorsConfiguration]] =
    answer:
      settings.read(request.bucket, new AccessCheck(request.authorize), BucketSetting.Cors).map: bytes =>
        try CorsRecords.decode(bytes)
        catch case err: InvalidProtocolBufferException =>
          scribe.error(s"The setting ${BucketSetting.Cors} of bucket ${request.bucket} is damaged: $err")
          throw err

  override def putBucketCors(request: PutBucketCorsRequest): Future[Unit] =
    answer:
      settings.write(request.bucket, new AccessCheck(request.authorize), BucketSetting.Cors,
        CorsRecords.encode(request.configuration))

  override def deleteBucketCors(request: DeleteBucketCorsRequest): Future[Unit] =
    answer:
      settings.write(request.bucket, new AccessCheck(request.authorize), BucketSetting.Cors, Array.emptyByteArray)

  /** Rules that are damaged or lost fail it, logged, until a put or a delete writes over them */
  override def getBucketLifecycle(request: GetBucketLifecycleRequest)
                                 (using ExecutionContext): Future[Option[LifecycleConfiguration]] =
    answer(lifecycle.get(request.bucket, new AccessCheck(request.authorize)))

  override def putBucketLifecycle(request: PutBucketLifecycleRequest): Future[Unit] =
    answer(lifecycle.set(request.bucket, new AccessCheck(request.authorize), Some(request.configuration)))

  override def deleteBucketLifecycle(request: DeleteBucketLifecycleRequest): Future[Unit] =
    answer(lifecycle.set(request.bucket, new AccessCheck(request.authorize), None))

  override def getBucketVersioning(request: GetBucketVersioningRequest)
                                  (using ExecutionContext): Future[Option[BucketVersioning]] =
    answer(versioning.get(request.bucket, new AccessCheck(request.authorize)))

  /** A bucket made before amoebas3 kept versions refuses it, InvalidRequest */
  override def putBucketVersioning(request: PutBucketVersioningRequest): Future[Unit] =
    answer(versioning.set(request.bucket, new AccessCheck(request.authorize), request.versioning))

  /** A default retention that is damaged fails it, logged, until a put writes over it */
  override def getObjectLockConfiguration(request: GetObjectLockConfigurationRequest)
                                         (using ExecutionContext): Future[Option[ObjectLockConfiguration]] =
    answer(objectLock.get(request.bucket, new AccessCheck(request.authorize)))

  override def putObjectLockConfiguration(request: PutObjectLockConfigurationRequest): Future[Unit] =
    answer(objectLock.set(request.bucket, new AccessCheck(request.authorize), request.configuration))

  /** A text that is damaged or lost fails it, logged, until a put or a delete writes over it */
  override def getBucketPolicy(request: GetBucketPolicyRequest)(using ExecutionContext): Future[Option[String]] =
    answer(publicAccess.policy(request.bucket, new AccessCheck(request.authorize)))

  override def putBucketPolicy(request: PutBucketPolicyRequest): Future[Unit] =
    answer(publicAccess.setPolicy(request.bucket, new AccessCheck(request.authorize), Some(request.policy)))

  override def deleteBucketPolicy(request: DeleteBucketPolicyRequest): Future[Unit] =
    answer(publicAccess.setPolicy(request.bucket, new AccessCheck(request.authorize), None))

  override def getPublicAccessBlock(request: GetPublicAccessBlockRequest)
                                   (using ExecutionContext): Future[Option[PublicAccessBlock]] =
    answer(publicAccess.block(request.bucket, new AccessCheck(request.authorize)))

  override def putPublicAccessBlock(request: PutPublicAccessBlockRequest): Future[Unit] =
    answer(publicAccess.setBlock(request.bucket, new AccessCheck(request.authorize), Some(request.block)))

  override def deletePublicAccessBlock(request: DeletePublicAccessBlockRequest): Future[Unit] =
    answer(publicAccess.setBlock(request.bucket, new AccessCheck(request.authorize), None))

  override def getBucketOwnership(request: GetBucketOwnershipRequest)
                                 (using ExecutionContext): Future[Option[ObjectOwnership]] =
    answer(publicAccess.ownership(request.bucket, new AccessCheck(request.authorize)))

  override def putBucketOwnership(request: PutBucketOwnershipRequest): Future[Unit] =
    answer(publicAccess.setOwnership(request.bucket, new AccessCheck(request.authorize), Some(request.ownership)))

  override def deleteBucketOwnership(request: DeleteBucketOwnershipRequest): Future[Unit] =
    answer(publicAccess.setOwnership(request.bucket, new AccessCheck(request.authorize), None))

  override def putBucketAcl(request: PutBucketAclRequest): Future[Unit] =
    answer(publicAccess.setAcl(request.bucket, new AccessCheck(request.authorize), request.acl))

  def putObject(request: PutObjectRequest): Future[ObjectInfo] = answer(objects.put(request))

  override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] = answer(objects.copy(request))

  override def putObjectAcl(request: PutObjectAclRequest): Future[Option[String]] = answer(objects.putAcl(request))

  override def putObjectTags(request: PutObjectTagsRequest): Future[Option[String]] = answer(objects.putTags(request))

  override def putObjectRetention(request: PutObjectRetentionRequest): Future[Option[String]] =
    answer(objects.putRetention(request))

  override def putObjectLegalHold(request: PutObjectLegalHoldRequest): Future[Option[String]] =
    answer(objects.putLegalHold(request))

  def getObject(request: GetObjectRequest): Future[ObjectData] = answer(objects.get(request))

  def headObject(request: HeadObjectRequest): Future[ObjectInfo] = answer(objects.head(request))

  override def listObjectParts(request: ListObjectPartsRequest): Future[ListObjectPartsResult] =
    answer(objects.listParts(request))

  def deleteObject(request: DeleteObjectRequest): Future[DeleteResult] = answer(objects.delete(request))

  def deleteObjects(request: DeleteObjectsRequest): Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]] =
    answer(objects.deleteMany(request))

  def listObjects(request: ListObjectsRequest): Future[ListObjectsResult] = answer(objects.list(request))

  override def listObjectVersions(request: ListObjectVersionsRequest): Future[ListObjectVersionsResult] =
    answer(objects.listVersions(request))

  def createMultipartUpload(request: CreateUploadRequest): Future[UploadInfo] = answer(uploads.create(request))

  def uploadPart(request: UploadPartRequest): Future[PartInfo] = answer(uploads.uploadPart(request))

  def completeMultipartUpload(request: CompleteUploadRequest): Future[ObjectInfo] =
    answer(uploads.complete(request))

  def abortMultipartUpload(request: AbortUploadRequest): Future[Unit] = answer(uploads.abort(request))

  def listParts(request: ListPartsRequest): Future[ListPartsResult] = answer(uploads.listParts(request))

  def listMultipartUploads(request: ListUploadsRequest): Future[ListUploadsResult] =
    answer(uploads.listUploads(request))
