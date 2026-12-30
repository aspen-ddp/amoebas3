package io.github.aspen_ddp.amoebas3.backend

import io.github.aspen_ddp.amoebas3.S3Errors.toS3Error
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSettings, BucketVersioning as Versioning}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.{ObjectStore, VersionFixtures}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import org.scalatest.Assertion

import scala.concurrent.{ExecutionContext, Future}

object VersionsConformanceSuite:
  /** The library's tests of versions that need no lifecycle runs, which do not know versions yet */
  private val Run = Set(
    "three PUTs when Enabled are three versions; DELETE puts a marker over them, and removing brings back",
    "an object of before versioning is null, stays when overwritten, and is deleted by null",
    "when Suspended a PUT and a DELETE replace the null version, and keep those with an id",
    "a null version under others is replaced by a write when Suspended",
    "a Complete when Enabled keeps the version it replaces",
    "a Complete when Suspended keeps a version with an id, and replaces the null version",
    "a copy when Suspended keeps a version with an id, and replaces the null version",
    "a DELETE when Suspended over a version with an id removes the archived null version",
    "a delete marker read by its id has one time, not before that of the PUT it followed",
    "IfNoneMatch passes over a marker, and IfMatch over one is NoSuchKey",
    "a DeleteCondition on a named version is judged on that version, and a missing version is success",
    "a listing passes over keys whose current version is a marker, and shows no version ids",
    "a bucket with only a marker, or only old versions under one, is not empty",
    "5 PUTs and 5 removals of one key at once: every id acknowledged and not removed is readable",
    "versions are listed by key and then newest first, and pages of any size give each once",
    "a key whose current version is a delete marker is listed, the marker the latest",
    "a listed delete marker is the bucket owner's and has its own time, a version its writer's",
    "keys that begin alike list in the order of their UTF-8 bytes, each with its own versions",
    "a page ending on a null version or marker goes on after it, and after all of them if it is gone",
    "a version-id-marker whose version is gone goes on at the next older one",
    "a listing of versions groups and skips by prefix and delimiter, a group of many versions once",
    "a version-id marker lists the group of its key again, which a key marker alone skips",
    "a bucket whose versioning was never set lists its objects as null versions, each the latest",
    "a listing of versions takes no version-id-marker that is no id",
    "a bucket whose versioning was never set shows no version ids, and its objects are the null version",
    "tags and ACL of an old version change it alone, and those of a marker are not there",
    "an old multipart version has its parts, and so has a copy of it",
    "a copy takes the version named, is a version itself, and restores an object onto itself",
    "a part is copied of the version named",
    "a DELETE of a missing key makes a marker, two make two; with a condition it makes none",
    "a conditional DELETE over a current delete marker fails and adds no marker when Enabled",
    "a conditional DELETE over a current delete marker fails and adds no marker when Suspended",
    "a missing version is NoSuchVersion, and what is no id is InvalidArgument",
    "deleteObjects removes all versions of a key in one call",
    "deleteObjects of a version and a missing one, and of one version twice",
    "deleteObjects of a plain key and one of its versions, in both orders",
    "deleteObjects judges a condition on the version it names",
    "deleteObjects of plain keys and ids when Suspended")

  /** Those left out, by the task of the plan (2026-12-29-object-versioning) that brings the last call they need, and is
    * to move them to `Run`
    */
  private val Later = Map(
    13 -> Set(
      "a lifecycle run destroys no version that has an id",
      "a run puts a marker over an expired versioned object, and keeps the version",
      "what a run expires is noncurrent, and then a marker alone, only for later runs",
      "noncurrent expiry keeps the current version and the newest NewerNoncurrentVersions of the others",
      "noncurrent expiry without NewerNoncurrentVersions removes every noncurrent version, markers too",
      "noncurrent expiry goes by each version's tags and size, and counts as newer those it does not match",
      "noncurrent expiry counts the newer versions as they were before the run removed any",
      "a current marker goes in the same run as the last version under it",
      "Days, Date and ExpiredObjectDeleteMarker remove a marker alone, and leave one over a version",
      "when Suspended a run replaces the null version with a null marker, and keeps those with an id"))

  /** An AspenBackend whose buckets can keep versions, and whose calls take one */
  class VersionedBackend(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore)
      extends AspenBackend(gateway, buckets, objects):
    private given ExecutionContext = gateway.service.client.clientContext
    private val versioning =
      new Versioning(gateway.service, buckets, new BucketSettings(gateway.service, buckets))

    private def answer[T](f: => Future[T]): Future[T] = Future.delegate(f).transform(identity, toS3Error)

    override def putBucketVersioning(request: PutBucketVersioningRequest): Future[Unit] =
      answer(versioning.set(request.bucket, new AccessCheck(request.authorize), request.versioning))

    override def getObject(request: GetObjectRequest): Future[ObjectData] = answer(objects.get(request))
    override def headObject(request: HeadObjectRequest): Future[ObjectInfo] = answer(objects.head(request))
    override def deleteObject(request: DeleteObjectRequest): Future[DeleteResult] = answer(objects.delete(request))
    override def deleteObjects(request: DeleteObjectsRequest)
        : Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]] = answer(objects.deleteMany(request))
    override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] = answer(objects.copy(request))
    override def putObjectAcl(request: PutObjectAclRequest): Future[Option[String]] = answer(objects.putAcl(request))
    override def putObjectTags(request: PutObjectTagsRequest): Future[Option[String]] =
      answer(objects.putTags(request))
    override def listObjectParts(request: ListObjectPartsRequest): Future[ListObjectPartsResult] =
      answer(objects.listParts(request))

/** The same on trees whose nodes split at `VersionFixtures.SmallNode` bytes once a bucket's versioning is set: a few
  * versions span several
  */
class SmallNodesVersionsConformanceSuite extends VersionsConformanceSuite:
  override protected def newBackend(gateway: Gateway): StorageBackend =
    val buckets = new BucketRegistry(gateway.service)
    new VersionsConformanceSuite.VersionedBackend(gateway, buckets, new ObjectStore(gateway, buckets)):
      override def putBucketVersioning(request: PutBucketVersioningRequest): Future[Unit] =
        VersionFixtures.onSmallNodes(gateway.service, buckets, request.bucket)(super.putBucketVersioning(request))

/** The library's tests of versions, as far as they can run (`Run`), against an AspenBackend that lets clients use
  * them, which AspenBackend itself does not do yet
  */
class VersionsConformanceSuite extends AspenConformanceSuite:
  import VersionsConformanceSuite.*

  /** The names of all of the library's tests. Lazy, as they are registered before this class is initialized */
  private lazy val offered = scala.collection.mutable.Set.empty[String]

  override protected def keepsVersions: Boolean = true

  override protected def newBackend(gateway: Gateway): StorageBackend =
    val buckets = new BucketRegistry(gateway.service)
    new VersionedBackend(gateway, buckets, new ObjectStore(gateway, buckets))

  override protected def conformance(name: String)(body: => Future[Assertion]): Unit =
    offered += name
    if Run(name) then super.conformance(name)(body)

  test("every test named is one of the library's, and runs or is left to one task"):
    val named = Run.toList ::: Later.values.flatten.toList
    named.toSet.diff(offered.toSet) shouldBe empty
    named.distinct shouldBe named
