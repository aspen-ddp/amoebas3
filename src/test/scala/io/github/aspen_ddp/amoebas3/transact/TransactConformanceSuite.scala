package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.S3Errors.toS3Error
import io.github.aspen_ddp.amoebas3.backend.{AspenBackend, AspenConformance}
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.transact.Combined.{StepRefused, StepResult}
import io.github.aspen_ddp.asyncs3.http.{BodyTooLarge, ByteStream}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.testkit.StorageBackendConformance
import io.github.aspen_ddp.aspen.client.Transaction

import scala.concurrent.Future
import scala.util.control.NoStackTrace

/** All the library's conformance tests against a backend whose PutObject, CopyObject and DeleteObject are each a
  * transaction of one step, as `S3Session.run` makes them: the same rules as HTTP's own code. All else, and a body
  * larger than a segment, goes to AspenBackend
  */
class TransactConformanceSuite extends AspenConformance with StorageBackendConformance:

  override protected def newBackend(gateway: Gateway): StorageBackend =
    new SteppingBackend(gateway, new BucketRegistry(gateway.service))

  /** Ends a transaction that is only to be judged */
  private object Judged extends Exception with NoStackTrace

  /** The steps are of the requests themselves, with their own checks */
  private final class SteppingBackend(gateway: Gateway, buckets: BucketRegistry) extends AspenBackend(gateway, buckets):
    private val combined = new Combined(gateway, buckets, objects)
    private val reruns = new Reruns(gateway.service.client)

    /** One transaction of `step`, run again as `S3Session.run` is. With `judgeOnly` it is aborted once all is staged */
    private def stepped(step: Step, judgeOnly: Boolean = false): Future[StepResult] =
      reruns.transact: tx =>
        given Transaction = tx
        combined.prepare(Vector(step)).map: prepared =>
          prepared.alone()
          if judgeOnly then
            throw Judged
          prepared.results.head
      .recoverWith:
        case StepRefused(_, err) => Future.failed(err)
        case Judged => Future.failed(Judged)
        case err => Future.failed(toS3Error(err))

    /** The object that `step` writes in `bucket`, with its expiration */
    private def written(bucket: String, step: Step): Future[ObjectInfo] =
      for
        result <- stepped(step)
        record <- buckets.getUnchecked(bucket)
        info <- result match
          case StepResult.Written(info) => objects.lifecycle.withExpiration(bucket, record.get, info)
          case other => Future.failed(new IllegalStateException(s"A write is answered as $other"))
      yield
        info

    /** A session has no body to read: its content is there before anything is judged. Here the body of a request that
      * is refused must be cancelled unread, so the step is judged first, on a content of zeros, and then made
      */
    override def putObject(request: PutObjectRequest): Future[ObjectInfo] =
      for
        record <- buckets.getUnchecked(request.bucket)
        size <- record.fold(Future.successful(Int.MaxValue))(objects.segmentSize)
        info <- if request.length > size then super.putObject(request) else put(request)
      yield
        info

    private def put(request: PutObjectRequest): Future[ObjectInfo] =
      for
        _ <- stepped(Step.Put(0, request, new Array[Byte](request.length.toInt)), judgeOnly = true).recover:
          case Judged => ()
          case refused =>
            request.body.cancel()
            throw refused
        bytes <- ByteStream.readAll(request.body, request.length).recover:
          case _: BodyTooLarge => throw S3Error.IncompleteBody()
        digests <- request.digests
        _ = if digests.length != request.length || bytes.length != request.length then throw S3Error.IncompleteBody()
        info <- written(request.bucket, Step.Put(0, request, bytes, _ => digests))
      yield
        info

    override def copyObject(request: CopyObjectRequest): Future[ObjectInfo] =
      // What the read of the source fails with, the library's core hides
      val open = new Step.Reading:
        def apply[T](read: => Future[T]): Future[T] = read
      written(request.bucket, Step.Copy(0, request, open))

    override def deleteObject(request: DeleteObjectRequest): Future[DeleteResult] =
      stepped(Step.Delete(0, request)).map:
        case StepResult.Deleted(result) => result
        case other => throw new IllegalStateException(s"A delete is answered as $other")
