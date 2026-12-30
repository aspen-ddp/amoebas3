package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.S3Errors
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, Buckets, BucketVersioning}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.objects.ObjectStore.UncertainDelete
import io.github.aspen_ddp.amoebas3.objects.VersionStore.{Named, Removal}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{DeleteObjectRequest, DeleteObjectsRequest, DeleteResult, ObjectIdentifier,
  ObjectInfo, ObjectLockRules}
import io.github.aspen_ddp.aspen.common.objects.ByteArrayKeyOrdering

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.annotation.tailrec
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

private[objects] object BatchDelete:
  private type Answer = Either[S3Error, DeleteResult]

  private val Deleted: Answer = Right(DeleteResult())

  /** The identifier of `request` at `place`, with its check, which it keeps for its whole life, and its answer once it
    * has one
    */
  private final class Mention(request: DeleteObjectsRequest, val id: ObjectIdentifier, val place: Int):
    private val authorize = request.authorize(id)
    private val check = new AccessCheck(authorize)
    @volatile private var answered: Option[Answer] = None

    /** The version it names, if it names one, or InvalidArgument for what is no id */
    private val version: Option[Either[S3Error, Named]] = id.versionId.map(Named.read)

    val named: Option[Named] = version.flatMap(_.toOption)

    val invalid: Option[S3Error] = version.flatMap(_.left.toOption)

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

    /** The same on the version `held`: a delete marker, named by its id, is removed whatever the condition */
    def unmetOn(held: Held): Option[S3Error] =
      held.value.value.entry.flatMap(entry => unmet(IndexEntries.info(id.key, entry)))

    /** Deletes its key, or the version it names, by the single delete, going on from `uncertain`, and answers it: with
      * what this yields. Never fails
      */
    def deleteAlone(objects: ObjectStore, uncertain: Option[UncertainDelete])
                   (using ExecutionContext): Future[Answer] =
      Future.delegate:
        val single = DeleteObjectRequest(authorize, request.bucket, id.key, id.versionId, id.condition,
          request.bypassGovernance)
        objects.delete(single, UUID.randomUUID(), check, uncertain)
      .transform: outcome =>
        val result = outcome.toEither.left.map(S3Errors.toS3Error)
        answer(result)
        Success(result)

  /** What one batch is to do at one key: `mentions`, all of them without a version, or each with one. Those of one
    * version are all in one batch, and those of all versions of the key too, if they are no more than a batch takes
    */
  private final case class KeyMentions(key: String, mentions: Vector[Mention]):
    /** The mentions of each version named, in the order of the request */
    val versions: Vector[(Named, Vector[Mention])] =
      mentions.flatMap(_.named).distinct.map(named => named -> mentions.filter(_.named.contains(named)))

    def isPlain: Boolean = versions.isEmpty

    /** What it takes of a batch's room */
    def size: Int = math.max(1, versions.size)

  /** The oldest first, and so the current one with the last of them. The null version may be any, which is not known
    * before the key is read: it comes last
    */
  private val oldestFirst: Ordering[Named] = Ordering.fromLessThan:
    case (Named.Id(a), Named.Id(b)) => Ordering[VersionId].gt(a, b)
    case (Named.Id(_), Named.Null) => true
    case _ => false

/** One DeleteObjects, whose keys `bulk` deletes in batches of up to `BulkDelete.MaxBatch` a transaction, in index order
  * and one batch after another. `record`: a settled read of the bucket's record that checks nothing, as each mention
  * of a key has a check of its own.
  *
  * Each mention is answered as a single delete under its condition would be. The mentions of one key without a version
  * are judged on one entry, in the order of the request: a refusal or a false condition is final. In a bucket that
  * never had versioning the first that passes deletes the object, and those after it find nothing. These two kinds stay
  * undecided until it is known what became of the key. In one that keeps versions the first that passes puts a delete
  * marker there, and those after it each do that again, or fail over the marker: such a key is set aside.
  *
  * The versions named of one key are removed together, up to a batch's worth in one transaction, the oldest first, so
  * that the current version, if it is named, goes last, and one version at most is brought back. But `null` comes after
  * all ids, wherever its version is. A key of up to a batch's worth of versions is done in one batch, and what is set
  * aside of it in the order of the request. Only a key of more goes over several, in the order above, not the
  * request's. `null` may then go in a later batch than the ids: when it is archived, and all newer versions went before
  * it, it is current until then, and stays so if that batch fails, which its mention is answered. If it is current
  * itself, one version is brought back as it goes.
  *
  * The mentions of one version are judged in order on it, and those after the first that passes find nothing. A version
  * that is locked stays, and does not hold up the others: each of its mentions whose condition holds is refused. Two
  * names of one version, `null` and an id, which only damage can give it, set the key aside: once the first removed it
  * the other may name the version under it. A key named both with and without a version is set aside at once.
  *
  * A key that a batch sets aside, as it was changed under it, could not be read, or fails alone, does not hold up the
  * others: once all batches are done, `objects`' single delete finishes it, for its undecided mentions in order, going
  * on from the attempts at it whose outcome is unknown, if there are any (`finish`). So are the versions named in a
  * batch that fails as the bucket is being deleted, which takes no marker: without one they can go. But if an attempt
  * at them has an unknown outcome they are answered OperationAborted
  */
private[objects] class BatchDelete(bulk: BulkDelete, objects: ObjectStore, record: String => Future[BucketRecord])
                                  (using ExecutionContext):
  import BatchDelete.*
  import BulkDelete.{Attempt, Decision, Fate, Previous}

  /** Deletes what `request` asks for in the bucket that `first`, read for it, describes, and answers one result per
    * identifier, in order. Never fails because of a key or a batch: that is the answer of the keys concerned
    */
  def delete(request: DeleteObjectsRequest, first: BucketRecord)
      : Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]] =
    val mentions = request.objects.zipWithIndex.map(new Mention(request, _, _))
    for
      mention <- mentions
      invalid <- mention.invalid
    do mention.answer(Left(mention.refusal(first).getOrElse(invalid)))
    val byKey = mentions.filter(_.undecided).groupBy(_.id.key).toVector
      .sortBy((key, _) => IndexEntries.indexKey(key))(using ByteArrayKeyOrdering)
    val (mixed, uniform) = byKey.partition((_, some) => some.exists(_.named.isEmpty) && some.exists(_.named.isDefined))
    val aside = new Aside(request.bucket)
    mixed.foreach((_, some) => aside.add(some, None))
    batches(uniform).foldLeft(Future.unit): (done, batch) =>
      // A failure was the answer of the keys it left unsettled. The next batch reads the bucket's record anew
      done.flatMap(_ => bulk.deleteKeys(request.bucket, batch.map(_.key), new Judging(request, batch, aside)))
        .recover:
          case _: S3Error => ()
          case err =>
            scribe.warn(s"A batch of ${batch.size} keys of bucket ${request.bucket}, from ${batch.head.key} on, " +
              "failed: those of its keys not settled before are answered with an error", err)
    .flatMap(_ => aside.finishAll())
    .map(_ => mentions.map(_.result))

  /** `keys`, with their mentions, in batches of up to `BulkDelete.MaxBatch` versions. A key of no more versions than
    * that is not divided, though the batch before it be not full then: its mentions may have to be finished in the
    * order of the request. One of more fills up the batch before it and goes on in the next ones
    */
  private def batches(keys: Vector[(String, Vector[Mention])]): Vector[Vector[KeyMentions]] =
    val pieces = keys.flatMap: (key, mentions) =>
      val whole = KeyMentions(key, mentions)
      if whole.size <= BulkDelete.MaxBatch then Vector(whole)
      else whole.versions.sortBy(_._1)(using oldestFirst).map((_, some) => KeyMentions(key, some))
    pieces.foldLeft(List.empty[Vector[KeyMentions]]):
      case (last :: full, piece) if last.map(_.size).sum + piece.size <= BulkDelete.MaxBatch =>
        (last :+ piece) :: full
      case (all, piece) => Vector(piece) :: all
    .reverse.toVector.map: batch =>
      // The pieces of one key together, in the order of the request again
      batch.map(_.key).distinct.map: key =>
        KeyMentions(key, batch.filter(_.key == key).flatMap(_.mentions).sortBy(_.place))

  /** Judges the keys of one batch of `request`, each by its mentions, and answers these */
  private final class Judging(request: DeleteObjectsRequest, batch: Vector[KeyMentions], aside: Aside)
      extends BulkDelete.Policy:
    private val bucket = request.bucket
    private val units = batch.map(unit => unit.key -> unit).toMap

    private def undecided(key: String): Vector[Mention] = units(key).mentions.filter(_.undecided)

    private def answerAll(key: String, answer: Answer): Unit = undecided(key).foreach(_.answer(answer))

    /** The versions that the undecided mentions of `key` name, with these */
    private def named(key: String): Vector[(Named, Vector[Mention])] =
      units(key).versions.map((version, some) => version -> some.filter(_.undecided)).filter(_._2.nonEmpty)

    def site: String = "object.deleteMany"

    def record(): Future[BucketRecord] = BatchDelete.this.record(bucket)

    override def readLanes: Int = ObjectStore.DeleteConcurrency

    override def setsAside: Boolean = true

    override def bypass(record: BucketRecord): Boolean = request.bypassGovernance(Buckets.access(bucket, record))

    def wanted(key: String, current: Option[Held]): VersionChange =
      if units(key).isPlain then BulkDelete.DeleteCurrent
      else VersionChange.Remove(named(key).flatMap((version, _) => VersionStore.removedAs(current, version)).toSet)

    /** Answers the mentions of `key` that `view` decides. Leaves the key only if that is all of them, or if an attempt
      * is known to have made its change, by which `committed` answers them
      */
    def judge(record: BucketRecord, key: String, view: KeyView, previous: Option[Previous]): Decision =
      val uncertain = previous.filter(_.uncertain)
      // The bucket of an attempt that may have committed is gone, and what it deleted with it
      val bucketGone = uncertain.exists(_.record.creationId != record.creationId)
      if !bucketGone then
        for
          mention <- undecided(key)
          refusal <- mention.refusal(record)
        do mention.answer(Left(if uncertain.isDefined then S3Error.ServiceUnavailable() else refusal))
      if bucketGone then
        answerAll(key, Deleted)
        Decision.Leave
      else if previous.exists(_.proven) then
        Decision.Leave
      else if !units(key).isPlain then
        judgeVersions(key, view, uncertain.flatMap(_.unknown))
      else if BucketVersioning.of(record).isVersioningNever then
        judgeObject(key, view, previous)
      else
        judgeCurrent(key, view, previous)

    /** The mentions of `key` without a version, in a bucket that never had versioning */
    private def judgeObject(key: String, view: KeyView, previous: Option[Previous]): Decision =
      view.current.flatMap(_.value.value.entry) match
        case Some(found) =>
          if previous.exists(p => p.uncertain && p.writeId != IndexEntries.writeId(found)) then
            // Another object. Whether the one that the condition held on was deleted is not known
            undecided(key).foreach: mention =>
              mention.answer(if mention.id.condition.isEmpty then Deleted else Left(S3Error.InternalError()))
            Decision.Leave
          else
            decide(anyPasses(undecided(key).toList)(_.unmet(IndexEntries.info(key, found))), previous)
        case None =>
          answerAll(key, Deleted)
          Decision.Leave

    /** The same in a bucket that keeps versions */
    private def judgeCurrent(key: String, view: KeyView, previous: Option[Previous]): Decision =
      if previous.exists(p => p.uncertain && !p.unchanged) then
        // Whether its marker is there, or was, is for the single delete to find out
        Decision.SetAside
      else
        // A key without a version gets no marker from a mention with a condition
        if view.current.isEmpty then
          undecided(key).takeWhile(_.id.condition.isDefined).foreach(_.answer(Deleted))
        val passes = anyPasses(undecided(key).toList): mention =>
          view.current.flatMap: held =>
            if held.value.value.isMarker then mention.id.condition.map(_.overDeleteMarker) else mention.unmetOn(held)
        // Those after the first that passes come upon its marker
        if passes && undecided(key).size > 1 then Decision.SetAside else decide(passes, previous)

    private def decide(passes: Boolean, previous: Option[Previous]): Decision =
      if !passes then Decision.Leave
      else if previous.exists(!_.unchanged) then Decision.SetAside
      else Decision.Do(BulkDelete.DeleteCurrent)

    /** Whether one of `left` may delete what it names. Those before the first that may are answered */
    @tailrec private def anyPasses(left: List[Mention])(unmet: Mention => Option[S3Error]): Boolean = left match
      case Nil => false
      case mention :: later =>
        unmet(mention) match
          case None => true
          case Some(err) =>
            mention.answer(Left(err))
            anyPasses(later)(unmet)

    /** The mentions of versions of `key`. `uncertain`: the attempts at them whose outcome is unknown. From the first of
      * these on, a version is told by what that attempt found, as `VersionRemovals.remove` has it
      */
    private def judgeVersions(key: String, view: KeyView, uncertain: Option[UncertainDelete]): Decision =
      val isUnknown = view.current.exists(_.isUnknown)
      val found =
        for
          (version, some) <- named(key)
          earlier = uncertain.flatMap(_.removalOf(version))
          removal <- VersionStore.removalOf(view, version) match
            case None =>
              // The current value may be the version asked for, which nobody can tell
              if isUnknown then some.foreach(_.answer(Left(S3Error.InternalError())))
              else answerRemoved(some, earlier)
              None
            case Some(removal) =>
              // Another version than that of the attempt: no condition is judged on it
              val isOther = earlier.exists((_, was) => !removal.isOf(was))
              Option.when(isOther || anyPasses(some.toList)(_.unmetOn(removal.held)))((removal, isOther))
        yield removal
      if found.isEmpty then
        Decision.Leave
      else if found.exists((_, isOther) => isOther) then
        Decision.SetAside
      else if found.map((removal, _) => removal.id).distinct.size < found.size then
        // Two names of one version. So no attempt is ever made under both, and `finish` need not tell them apart in one
        Decision.SetAside
      else if isUnknown && undecided(key).count(_.named.contains(Named.Null)) > 1 then
        // The second null names the null version under the damaged value that the first removes
        Decision.SetAside
      else
        Decision.Do(VersionChange.Remove(found.map((removal, _) => removal.id).toSet))

    /** Answers `some`, the undecided mentions of one version that is gone: removed by the first of them, if an attempt
      * found it as `removal`, in the bucket as that record describes it. Those after it find nothing
      */
    private def answerRemoved(some: Vector[Mention], removal: Option[(BucketRecord, Removal)]): Unit =
      some.zipWithIndex.foreach: (mention, i) =>
        mention.answer(removal match
          case Some((record, removed)) if i == 0 => Right(removed.answer(mention.id.versionId.get, record))
          case _ => Deleted)

    /** Answers the mentions of the versions `ids`. After an attempt of unknown outcome a version may have been locked
      * only once that attempt found it free, and be removed by it yet
      */
    override def kept(key: String, view: KeyView, ids: Set[VersionId], previous: Option[Previous]): Unit =
      val refusal = if previous.exists(_.uncertain) then S3Error.ServiceUnavailable() else ObjectLockRules.refusal
      for
        (version, some) <- named(key)
        removal <- VersionStore.removalOf(view, version)
        if ids(removal.id)
        mention <- some
      do mention.answer(Left(mention.unmetOn(removal.held).getOrElse(refusal)))

    override def committed(key: String, attempt: Attempt): Unit =
      if units(key).isPlain then
        answerAll(key, attempt.plan.index match
          case Some(VersionPlan.NewIndex.Put(marker)) => Right(DeleteResult(Some(Versions.shownId(marker)), true))
          case _ => Deleted)
      else
        val made = attempt.uncertain(None)
        for
          (version, some) <- named(key)
          removal <- made.removalOf(version)
        do answerRemoved(some, Some(removal))

    def settled(key: String, fate: Fate): Unit = fate match
      case Fate.SetAside(uncertain) => aside.add(undecided(key), uncertain)
      // What was deleted went with its bucket
      case Fate.Failed(_: S3Error.NoSuchBucket, true) => answerAll(key, Deleted)
      // The bucket is being deleted, which refuses a marker of the batch, but no removal
      case Fate.Failed(_: S3Error.OperationAborted, false) if !units(key).isPlain => aside.add(undecided(key), None)
      case Fate.Failed(err, _) => answerAll(key, Left(S3Errors.toS3Error(err)))
      // `committed` answered every mention of a key deleted, `judge` every one of a key it left, and no key is given up
      // on under `setsAside`. If one was missed after all, nothing is said to be deleted
      case Fate.Deleted | Fate.Spared | Fate.GivenUp =>
        if undecided(key).nonEmpty then
          scribe.error(s"A delete of $key in bucket $bucket ended as $fate without an answer")
          answerAll(key, Left(S3Error.InternalError()))

  /** The mentions of keys of `bucket` that were set aside */
  private final class Aside(bucket: String):
    private val waiting = new ConcurrentLinkedQueue[(Vector[Mention], Option[UncertainDelete])]

    /** `mentions`, of one key, with the attempts at it whose outcome is unknown */
    def add(mentions: Vector[Mention], uncertain: Option[UncertainDelete]): Unit =
      if mentions.nonEmpty then waiting.add((mentions, uncertain))

    /** Finishes them, `ObjectStore.DeleteConcurrency` keys at once. Never fails */
    def finishAll(): Future[Unit] =
      val all = Iterator.continually(waiting.poll()).takeWhile(_ != null).toVector
      // Those of one key, set aside by several batches, one after another
      val keys = new ConcurrentLinkedQueue[Vector[(Vector[Mention], Option[UncertainDelete])]]
      all.map(_._1.head.id.key).distinct.foreach(key => keys.add(all.filter(_._1.head.id.key == key)))
      def worker(): Future[Unit] = Option(keys.poll()) match
        case None => Future.unit
        case Some(parts) =>
          parts.foldLeft(Future.unit): (done, part) =>
            done.flatMap(_ => finish(part._1.toList, part._2, Set.empty))
          .flatMap(_ => worker())
      Future.sequence(Vector.fill(math.min(ObjectStore.DeleteConcurrency, keys.size))(worker())).map(_ => ())

    /** Answers `left`, undecided mentions of one key, each by a single delete of its own, in order. A refusal or a
      * false condition is the answer of its mention alone. Any other failure is that of those after it too, as what
      * became of the key is not known: of all, or only of those of the same version if it named one.
      *
      * What comes after a success depends. In a bucket that never had versioning, an object there now was written
      * since: those after a delete without a version delete nothing, and are only checked (`afterObject`). So are those
      * of a version that is gone, one of `gone`: no other gets its id. The null version has none, and is deleted again.
      *
      * `uncertain` are the attempts at the key whose outcome is unknown: the first mention that is not refused goes on
      * from them, of each version if they are named. Never fails
      */
    private def finish(left: List[Mention], uncertain: Option[UncertainDelete], gone: Set[Named]): Future[Unit] =
      left match
        case Nil => Future.unit
        case mention :: later =>
          mention.named match
            case Some(version @ Named.Id(_)) if gone(version) =>
              checkOnly(List(mention), uncertain = false).flatMap(_ => finish(later, uncertain, gone))
            case version =>
              mention.deleteAlone(objects, uncertain.filterNot(_ => version.exists(gone))).flatMap: outcome =>
                (version, outcome) match
                  case (_, Left(_: S3Error.AccessDenied | _: S3Error.PreconditionFailed)) =>
                    finish(later, uncertain, gone)
                  case (Some(removed), Right(_)) => finish(later, uncertain, gone + removed)
                  case (Some(_), Left(_)) =>
                    val (same, others) = later.partition(_.named == version)
                    same.foreach(_.answer(outcome))
                    finish(others, uncertain, gone)
                  // Its marker is there, and an attempt before it can commit no more
                  case (None, Right(result)) if result.versionId.isDefined => finish(later, None, gone)
                  case (None, Right(_)) => if later.isEmpty then Future.unit else afterObject(later, uncertain, gone)
                  case (None, Left(_)) =>
                    later.foreach(_.answer(outcome))
                    Future.unit

    /** Goes on with `left` once a delete without a version left no marker. If the bucket keeps versions, there was
      * nothing to delete for it, or it deleted an object from before that was set
      */
    private def afterObject(left: List[Mention], uncertain: Option[UncertainDelete], gone: Set[Named]): Future[Unit] =
      Future.delegate(record()).transformWith:
        case Success(record) if !BucketVersioning.of(record).isVersioningNever &&
              uncertain.forall(_.record.creationId == record.creationId) =>
          finish(left, None, gone)
        case read =>
          check(left, read, uncertain.isDefined)
          Future.unit

    private def record(): Future[BucketRecord] = BatchDelete.this.record(bucket)

    private def checkOnly(left: List[Mention], uncertain: Boolean): Future[Unit] =
      Future.delegate(record()).transform: read =>
        check(left, read, uncertain)
        Success(())

    /** Answers `left`, of which nothing is left to delete: each succeeds unless the bucket's record, as `read`, refuses
      * it, which is ServiceUnavailable if an attempt that it was in may have committed (`uncertain`)
      */
    private def check(left: List[Mention], read: Try[BucketRecord], uncertain: Boolean): Unit =
      left.foreach: mention =>
        mention.answer(read match
          case Success(record) =>
            mention.refusal(record).fold(Deleted): refusal =>
              Left(if uncertain then S3Error.ServiceUnavailable() else refusal)
          case Failure(_: S3Error.NoSuchBucket) => Deleted
          case Failure(err) => Left(S3Errors.toS3Error(err)))
