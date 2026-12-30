package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.Authorize

import com.google.protobuf.ByteString

import scala.concurrent.{ExecutionContext, Future}

/** One request's check of the buckets it uses, `authorize`, made on each bucket record the request reads. It remembers
  * the incarnation (creation id) it last passed and does not judge that one again, so a request that passed finishes
  * whatever becomes of its grant, while a bucket recreated under the name is judged anew. Made once per request, and
  * for one bucket name
  */
final class AccessCheck private (private val judges: List[AccessCheck.Judge]):
  def this(authorize: Authorize) = this(List(new AccessCheck.Judge(authorize)))

  /** Throws the refusal, if the request may not use the bucket `name` that `record` describes */
  def apply(name: String, record: BucketRecord): Unit = judges.foreach(_.judge(name, record))

  /** The check that applies this one, then `other`. What it passes, each of the two remembers */
  def and(other: AccessCheck): AccessCheck = new AccessCheck(judges ::: other.judges)

object AccessCheck:
  private final class Judge(authorize: Authorize):
    @volatile private var passed: Option[ByteString] = None

    def judge(name: String, record: BucketRecord): Unit =
      if !passed.contains(record.creationId) then
        authorize(Buckets.access(name, record)).left.foreach(refusal => throw refusal)
        passed = Some(record.creationId)

  /** `result` of a request, but a refusal is ServiceUnavailable if an earlier attempt of the request may have
    * committed: what the request did is then not known, and AccessDenied would say that it did nothing.
    * Only AccessDenied is mapped: a PUT that names a lock, whose bucket was recreated without Object Lock after an
    * attempt of unknown outcome, ends with InvalidRequest, though that attempt may have committed in the old bucket
    */
  def unlessUncertain[T](mayHaveCommitted: => Boolean)(result: Future[T])(using ExecutionContext): Future[T] =
    result.recoverWith:
      case _: S3Error.AccessDenied if mayHaveCommitted => Future.failed(S3Error.ServiceUnavailable())
