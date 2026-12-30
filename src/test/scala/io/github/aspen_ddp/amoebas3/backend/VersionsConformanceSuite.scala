package io.github.aspen_ddp.amoebas3.backend

import io.github.aspen_ddp.amoebas3.S3Errors.toS3Error
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSettings, BucketVersioning as Versioning}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.ObjectStore
import io.github.aspen_ddp.asyncs3.storage.*
import org.scalatest.Assertion

import scala.concurrent.{ExecutionContext, Future}

object VersionsConformanceSuite:
  /** The library's tests of versions that need nothing but PUT, copy, Complete, listing, GET, HEAD and DELETE. The
    * others need calls that do not take a version yet: listing versions, tags, ACLs, parts, copies of a version,
    * DeleteObjects and lifecycle runs
    */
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
    "5 PUTs and 5 removals of one key at once: every id acknowledged and not removed is readable")

  /** An AspenBackend whose buckets can keep versions, and whose GET, HEAD and DELETE take one */
  private class VersionedBackend(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore)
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

/** The library's tests of versions, as far as they can run (`Run`), against an AspenBackend that lets clients use
  * them, which AspenBackend itself does not do yet
  */
class VersionsConformanceSuite extends AspenConformanceSuite:
  import VersionsConformanceSuite.*

  override protected def keepsVersions: Boolean = true

  override protected def newBackend(gateway: Gateway): StorageBackend =
    val buckets = new BucketRegistry(gateway.service)
    new VersionedBackend(gateway, buckets, new ObjectStore(gateway, buckets))

  override protected def conformance(name: String)(body: => Future[Assertion]): Unit =
    if Run(name) then super.conformance(name)(body)

  test("every test named is one of the library's"):
    testNames.intersect(Run) shouldBe Run
