package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.objects.BulkDelete
import io.github.aspen_ddp.amoebas3.transact
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.{AskedAcl, CopySourceRead, JudgedRead, RequestRules, S3Error}
import io.github.aspen_ddp.asyncs3.storage.{CopyObjectRequest, CopySource, DeleteObjectRequest, ObjectAcl, ObjectLock,
  ObjectTags, PutObjectRequest}

import java.time.Instant
import java.time.temporal.ChronoUnit
import scala.concurrent.{ExecutionContext, Future}

/** A change of one `prepare`, the one of its `index`, as the request that HTTP would make of it: a `Move` is two, a
  * `Copy` and then a `Delete` of its source. What can be judged without a read was
  */
private[amoebas3] enum Step:
  def index: Int

  /** `bytes` is the content, and `digest` computes its digests: neither the body of `request` is read, nor its digests,
    * which are not computed
    */
  case Put(index: Int, request: PutObjectRequest, bytes: Array[Byte],
           digest: Array[Byte] => BodyDigests = BodyDigests.of)
  /** `reading` answers what the read of the source fails with */
  case Copy(index: Int, request: CopyObjectRequest, reading: Step.Reading)
  case Delete(index: Int, request: DeleteObjectRequest)
  /** `read` judges whether the object may be read, and what of it is shown */
  case Require(index: Int, bucket: String, key: String, read: JudgedRead, requirement: Requirement)

private[amoebas3] object Step:
  /** The most changes that one transaction makes */
  val MaxChanges: Int = BulkDelete.MaxBatch

  /** Makes the read of a copy's source, and hides what its caller may not know: `CopySourceRead.reading` */
  trait Reading:
    def apply[T](read: => Future[T]): Future[T]

  /** The steps of `changes`, made by `account` at `now`. Without a read. Left: the index and error of the first change
    * that is refused; index 0 if there are none
    */
  def of(changes: Seq[Change], account: AccountId, now: Instant): Either[(Int, S3Error), Vector[Step]] =
    if changes.isEmpty then
      Left((0, S3Error.InvalidRequest("There are no changes")))
    else if changes.size > MaxChanges then
      Left((MaxChanges, S3Error.InvalidRequest(s"A transaction makes at most $MaxChanges changes")))
    else
      changes.zipWithIndex.foldLeft[Either[(Int, S3Error), (Vector[Step], Set[(String, String)])]](
          Right((Vector.empty, Set.empty))):
        case (Left(refused), _) => Left(refused)
        case (Right((steps, written)), (change, index)) =>
          val step =
            for
              made <- stepsOf(change, index, account, now)
              _ <- made.map(checkSource(_, written)).collectFirst { case Left(refused) => refused }.toLeft(())
              writes = made.flatMap(Contribution.written)
              _ <- Either.cond(!writes.exists(written), (),
                S3Error.InvalidRequest("Two changes of one transaction write the same key"))
              _ <- Either.cond(writes.distinct == writes, (), S3Error.InvalidRequest("A move onto itself"))
            yield
              (steps ++ made, written ++ writes)
          step.left.map((index, _))
      .map(_._1)

  /** A copy takes its source as it was before the transaction, so it must come before what writes that, a change of the
    * keys `written`: InvalidRequest. One that names a version says which it means
    */
  private def checkSource(step: Step, written: Set[(String, String)]): Either[S3Error, Unit] = step match
    case Step.Copy(_, request, _) if request.source.versionId.isEmpty =>
      Either.cond(!written((request.source.bucket, request.source.key)), (), S3Error.InvalidRequest(
        "The source of a copy is written by a change before it: make the copy first, or name a version"))
    case _ => Right(())

  private def stepsOf(change: Change, index: Int, account: AccountId, now: Instant): Either[S3Error, Vector[Step]] =
    change match
      case move: transact.Move =>
        import move.*
        for
          copy <- one(transact.Copy(from, to, None, condition, metadata, tags, acl, lock), index, account, now)
          delete <- one(transact.Delete(from._1, from._2), index, account, now)
        yield
          Vector(copy, delete)
      case other: (transact.Put | transact.Copy | transact.Delete | transact.Require) =>
        one(other, index, account, now).map(Vector(_))

  /** Judges what HTTP does before it calls the backend, in its order */
  private def one(change: transact.Put | transact.Copy | transact.Delete | transact.Require, index: Int,
                  account: AccountId, now: Instant): Either[S3Error, Step] =
    change match
      case put: transact.Put =>
        val asked = put.acl.map(AskedAcl.Served(_))
        val lock = inMillis(put.lock)
        for
          _ <- RequestRules.checkKey(put.key)
          // They may be `ObjectTags.stored`, which nobody judged
          tags <- ObjectTags.of(put.tags.entries)
          _ <- RequestRules.checkLock(lock, now)
          metadata <- RequestRules.metadata(put.metadata)
        yield
          val authorize = RequestRules.ofPut(account, put.bucket, put.key, put.condition, asked, tags, lock)
          val request = PutObjectRequest(authorize, put.bucket, put.key, put.bytes.length, ByteStream.empty,
            Future.failed(new UnsupportedOperationException("The digests of a Put are computed later")), account,
            metadata, put.condition, put.acl.getOrElse(ObjectAcl()), tags, lock)
          Step.Put(index, request, put.bytes)
      case copy: transact.Copy =>
        val (bucket, key) = copy.to
        val source = CopySource(copy.from._1, copy.from._2, copy.versionId)
        val asked = copy.acl.map(AskedAcl.Served(_))
        val lock = inMillis(copy.lock)
        for
          _ <- RequestRules.checkKey(key)
          tags <- judged(copy.tags)(asked => ObjectTags.of(asked.entries))
          _ <- RequestRules.checkLock(lock, now)
          metadata <- judged(copy.metadata)(RequestRules.metadata)
          _ <- RequestRules.checkKey(source.key)
          _ <- RequestRules.checkOntoItself(source, bucket, key, metadata)
        yield
          val read = new CopySourceRead(account, source, tags)
          val authorize = RequestRules.ofPut(account, bucket, key, copy.condition, asked,
            tags.getOrElse(ObjectTags.Empty), lock)
          val request = CopyObjectRequest(authorize, read.authorize, bucket, key, source, account, metadata,
            read.select(_), copy.condition, copy.acl.getOrElse(ObjectAcl()), tags, lock)
          Step.Copy(index, request, hiding(read))
      case delete: transact.Delete =>
        RequestRules.checkKey(delete.key).map: _ =>
          val authorize = RequestRules.ofDelete(account, delete.bucket, delete.key, delete.versionId, delete.condition)
          Step.Delete(index, DeleteObjectRequest(authorize, delete.bucket, delete.key, delete.versionId,
            delete.condition, RequestRules.bypass(account, delete.bypassGovernance)))
      case require: transact.Require =>
        RequestRules.checkKey(require.key).map: _ =>
          Step.Require(index, require.bucket, require.key, new JudgedRead(account, require.key, Nil),
            require.requirement)

  /** `value`, if there is one, as `judge` makes it */
  private def judged[T](value: Option[T])(judge: T => Either[S3Error, T]): Either[S3Error, Option[T]] =
    value.fold(Right(None))(judge(_).map(Some(_)))

  private def hiding(source: CopySourceRead): Reading = new Reading:
    // It only looks at failures
    def apply[T](read: => Future[T]): Future[T] = source.reading(read)(using ExecutionContext.parasitic)

  /** `lock` with its date in whole milliseconds, as it is kept */
  private def inMillis(lock: ObjectLock): ObjectLock =
    lock.copy(retention = lock.retention.map(r => r.copy(until = r.until.truncatedTo(ChronoUnit.MILLIS))))
