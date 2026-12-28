package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.S3Errors
import io.github.aspen_ddp.amoebas3.bucket.AccessCheck
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.objects.ObjectStore.UncertainDelete
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{DeleteObjectRequest, DeleteObjectsRequest, DeleteResult, ObjectIdentifier,
  ObjectInfo}
import io.github.aspen_ddp.aspen.common.objects.ByteArrayKeyOrdering

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.annotation.tailrec
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

private[objects] object BatchDelete:
  private type Answer = Either[S3Error, DeleteResult]

  private val Deleted: Answer = Right(DeleteResult())

  /** One identifier of `request`, with its check, which it keeps for its whole life, and its answer once it has one */
  private final class Mention(request: DeleteObjectsRequest, val id: ObjectIdentifier):
    private val authorize = request.authorize(id)
    private val check = new AccessCheck(authorize)
    @volatile private var answered: Option[Answer] = None

    def undecided: Boolean = answered.isEmpty

    /** Its answer, which is final: only an undecided mention may be given one */
    def answer(result: Answer): Unit = answered = Some(result)

    def result: (ObjectIdentifier, Answer) =
      id -> answered.getOrElse(throw new IllegalStateException(s"A delete of ${id.key} was left without an answer"))

    /** Why it may not use the bucket that `record` describes, if so */
    def refusal(record: BucketRecord): Option[S3Error] =
      Try(check(request.bucket, record)).failed.toOption.map(S3Errors.toS3Error)

    /** The failure of its condition on the object `info`, if it is false */
    def unmet(info: ObjectInfo): Option[S3Error] = id.condition.flatMap(_.check(info).left.toOption)

    /** Deletes its key by the single delete, going on from `uncertain`, and answers it: with what this yields. Never
      * fails
      */
    def deleteAlone(objects: ObjectStore, uncertain: Option[UncertainDelete])
                   (using ExecutionContext): Future[Answer] =
      Future.delegate:
        objects.delete(DeleteObjectRequest(authorize, request.bucket, id.key, condition = id.condition),
          UUID.randomUUID(), check, uncertain)
      .transform: outcome =>
        val result = outcome.toEither.left.map(S3Errors.toS3Error)
        answer(result)
        Success(result)

/** One DeleteObjects, whose keys `bulk` deletes in batches of up to `BulkDelete.MaxBatch` a transaction, in index order
  * and one batch after another. `record`: a settled read of the bucket's record that checks nothing, as each mention
  * of a key has a check of its own.
  *
  * Each mention is answered as a single delete under its condition would be. The mentions of one key are judged on one
  * entry, in the order of the request: a refusal or a false condition is final, the first that passes deletes the
  * object, and those after it find nothing. These two kinds stay undecided until it is known what became of the key.
  *
  * A key that a batch sets aside, as it was changed under it, could not be read, or fails alone, does not hold up the
  * others: once all batches are done, `objects`' single delete finishes it, for its undecided mentions in order, going
  * on from the attempt at it whose outcome is unknown, if there is one. A refusal or a false condition is the answer of
  * its mention alone. The first other outcome decides those after it, which delete nothing, as an object there now was
  * written since: after a success each is only checked, on the bucket's record read once more, and after a failure they
  * get the same error, as what became of the key is not known
  */
private[objects] class BatchDelete(bulk: BulkDelete, objects: ObjectStore, record: String => Future[BucketRecord])
                                  (using ExecutionContext):
  import BatchDelete.*
  import BulkDelete.{Decision, Fate, Previous}

  /** Deletes what `request`, which names no version, asks for, and answers one result per identifier, in order. Never
    * fails because of a key or a batch: that is the answer of the keys concerned
    */
  def delete(request: DeleteObjectsRequest): Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]] =
    val mentions = request.objects.map(new Mention(request, _))
    val policy = new Judging(request.bucket, mentions.groupBy(_.id.key))
    val keys = mentions.map(_.id.key).distinct.sortBy(IndexEntries.indexKey)(using ByteArrayKeyOrdering)
    keys.grouped(BulkDelete.MaxBatch).foldLeft(Future.unit): (done, batch) =>
      // A failure was the answer of the keys it left unsettled. The next batch reads the bucket's record anew
      done.flatMap(_ => bulk.deleteKeys(request.bucket, batch, policy)).recover:
        case _: S3Error => ()
        case err =>
          scribe.warn(s"A batch of ${batch.size} keys of bucket ${request.bucket}, from ${batch.head} on, failed: " +
            "those of its keys not settled before are answered with an error", err)
    .flatMap(_ => policy.finishAside())
    .map(_ => mentions.map(_.result))

  /** Judges the keys of a request on `bucket`, each by its mentions, and answers these */
  private final class Judging(bucket: String, mentions: Map[String, Vector[Mention]]) extends BulkDelete.Policy:
    /** The keys set aside, each with the first attempt at it whose outcome is unknown */
    private val aside = new ConcurrentLinkedQueue[(String, Option[UncertainDelete])]

    private def undecided(key: String): Vector[Mention] = mentions(key).filter(_.undecided)

    private def answerAll(key: String, answer: Answer): Unit = undecided(key).foreach(_.answer(answer))

    def site: String = "object.deleteMany"

    def record(): Future[BucketRecord] = BatchDelete.this.record(bucket)

    def parse(key: String, bytes: Array[Byte]): IndexValue = IndexEntries.parseOrDamaged(key, bytes)

    override def readLanes: Int = ObjectStore.DeleteConcurrency

    override def setsAside: Boolean = true

    /** Answers the mentions of `key` that `entry` decides. Leaves the key only if that is all of them */
    def judge(record: BucketRecord, key: String, entry: Option[IndexValue.ObjectEntry],
              previous: Option[Previous]): Decision =
      val uncertain = previous.filter(_.uncertain)
      // The bucket of an attempt that may have committed is gone, and the object with it
      val bucketGone = uncertain.exists(_.record.creationId != record.creationId)
      if !bucketGone then
        for
          mention <- undecided(key)
          refusal <- mention.refusal(record)
        do mention.answer(Left(if uncertain.isDefined then S3Error.ServiceUnavailable() else refusal))
      entry match
        case Some(found) if !bucketGone && !previous.exists(_.proven) =>
          if uncertain.exists(_.writeId != IndexEntries.writeId(found)) then
            // Another object. Whether the one that the condition held on was deleted is not known
            undecided(key).foreach: mention =>
              mention.answer(if mention.id.condition.isEmpty then Deleted else Left(S3Error.InternalError()))
            Decision.Leave
          else if !anyPasses(undecided(key).toList, IndexEntries.info(key, found)) then
            Decision.Leave
          else if previous.exists(!_.unchanged) then
            Decision.SetAside
          else
            Decision.Delete
        case _ =>
          answerAll(key, Deleted)
          Decision.Leave

    /** Whether one of `left` may delete the object `info`. Those before the first that may are answered */
    @tailrec private def anyPasses(left: List[Mention], info: ObjectInfo): Boolean = left match
      case Nil => false
      case mention :: later =>
        mention.unmet(info) match
          case None => true
          case Some(err) =>
            mention.answer(Left(err))
            anyPasses(later, info)

    def settled(key: String, fate: Fate): Unit = fate match
      case Fate.Deleted => answerAll(key, Deleted)
      case Fate.SetAside(uncertain) => aside.add((key, uncertain))
      // The object went with its bucket
      case Fate.Failed(_: S3Error.NoSuchBucket, true) => answerAll(key, Deleted)
      case Fate.Failed(err, _) => answerAll(key, Left(S3Errors.toS3Error(err)))
      // `judge` answered every mention of a key it left, and no key is given up on under `setsAside`
      case Fate.Spared | Fate.GivenUp => ()

    /** Finishes the keys set aside, `ObjectStore.DeleteConcurrency` at once. Never fails */
    def finishAside(): Future[Unit] =
      def worker(): Future[Unit] = Option(aside.poll()) match
        case None => Future.unit
        case Some((key, uncertain)) =>
          finish(undecided(key).toList, uncertain).flatMap(_ => worker())
      Future.sequence(Vector.fill(math.min(ObjectStore.DeleteConcurrency, aside.size))(worker())).map(_ => ())

    /** Answers `left`, the undecided mentions of a key set aside. Never fails */
    private def finish(left: List[Mention], uncertain: Option[UncertainDelete]): Future[Unit] = left match
      case Nil => Future.unit
      case mention :: later =>
        mention.deleteAlone(objects, uncertain).flatMap:
          case Left(_: S3Error.AccessDenied | _: S3Error.PreconditionFailed) => finish(later, uncertain)
          case Right(_) if later.nonEmpty => checkOnly(later, uncertain.isDefined)
          case outcome =>
            later.foreach(_.answer(outcome))
            Future.unit

    /** Answers `left`, whose key was deleted: each succeeds unless it is refused, which is ServiceUnavailable if an
      * attempt that it was in may have committed (`uncertain`). Never fails
      */
    private def checkOnly(left: List[Mention], uncertain: Boolean): Future[Unit] =
      Future.delegate(record()).transform: read =>
        left.foreach: mention =>
          mention.answer(read match
            case Success(record) =>
              mention.refusal(record).fold(Deleted): refusal =>
                Left(if uncertain then S3Error.ServiceUnavailable() else refusal)
            case Failure(_: S3Error.NoSuchBucket) => Deleted
            case Failure(err) => Left(S3Errors.toS3Error(err)))
        Success(())
