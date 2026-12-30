package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.uploads.Uploads
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.*

import java.security.MessageDigest
import scala.concurrent.Future

/** PUT, Complete and copy as versions have changed them */
class VersionedWritesSuite extends VersionFixtures:

  /** An upload of `key` in one part of `bytes`, ready to complete */
  private def uploaded(uploads: Uploads, key: String, bytes: Array[Byte]): Future[CompleteUploadRequest] =
    for
      created <- uploads.create(CreateUploadRequest(Authorize.Always, Bucket, key, Owner))
      digests = BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)
      part <- uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, key, created.uploadId, 1, bytes.length,
        ByteStream(bytes), Future.successful(digests)))
    yield
      CompleteUploadRequest(Authorize.Always, Bucket, key, created.uploadId,
        Vector(CompletedPart(part.partNumber, part.etag)))

  // The sizes of an object kept inline, in one segment, and in a root object
  private val Inline = 10
  private val OneSegment = 5000
  private val Large = Segment + 10

  atest("in a bucket whose versioning was never set, writes read and write what they did before there were versions"):
    audited: audit =>
      for
        base <- setup()
        buckets = new CountingRegistry(base.gateway.service)
        // One node each for the trees of segments: no splits, whose transactions follow at any time
        store = new SmallTreeStore(base.gateway, buckets, Segment, 16 * 1024)
        uploads = new Uploads(base.gateway, buckets, store)
        f = Fixture(base.gateway, buckets, base.record, Some(store))
        // The first node of every tree
        _ <- createQueueNodes(f.gateway)
        _ <- f.putAll(List("inline", "inline2"), Inline)
        _ <- f.putAll(List("segment", "segment2"), OneSegment)
        _ <- f.putAll(List("large", "large2"), Large)
        small <- uploaded(uploads, "new-complete", new Array[Byte](OneSegment))
        assembled <- uploaded(uploads, "segment2", new Array[Byte](Large))
        costs <- List[(String, () => Future[Any])](
          "PUT inline" -> (() => f.put("new-inline", new Array[Byte](Inline))),
          "PUT segment" -> (() => f.put("new-segment", new Array[Byte](OneSegment))),
          "PUT large" -> (() => f.put("new-large", new Array[Byte](Large))),
          "overwrite inline" -> (() => f.put("inline", new Array[Byte](Inline))),
          "overwrite segment" -> (() => f.put("segment", new Array[Byte](OneSegment))),
          "overwrite large" -> (() => f.put("large", new Array[Byte](Large))),
          "copy" -> (() => f.copy("inline2", "new-copy")),
          "copy onto itself" -> (() => f.copyOntoItself("large2")),
          "Complete" -> (() => uploads.complete(small)),
          "Complete assembled, overwriting" -> (() => uploads.complete(assembled)))
        .foldLeft(Future.successful(Vector.empty[(String, Cost)])):
          case (done, (what, request)) =>
            for
              all <- done
              (cost, _) <- buckets.costOf(audit)(request())
            yield all :+ (what -> cost)
        entries <- f.items
      yield
        // Counted before there were versions
        costs shouldBe Vector(
          "PUT inline" -> Cost(records = 2, states = 1, index = 0, versions = 0, uploads = 0, List(2)),
          "PUT segment" -> Cost(2, 1, 0, 0, 0, List(3)),
          "PUT large" -> Cost(2, 1, 0, 0, 0, List(4, 7)),
          "overwrite inline" -> Cost(2, 1, 1, 0, 0, List(2)),
          "overwrite segment" -> Cost(2, 1, 1, 0, 0, List(4)),
          "overwrite large" -> Cost(2, 1, 1, 0, 0, List(4, 7)),
          "copy" -> Cost(2, 1, 1, 0, 0, List(2)),
          "copy onto itself" -> Cost(2, 1, 2, 0, 0, List(2)),
          "Complete" -> Cost(2, 1, 0, 0, 2, List(4)),
          "Complete assembled, overwriting" -> Cost(2, 1, 1, 0, 2, List(3, 7)))
        entries.flatMap(_.entry.version) shouldBe empty
