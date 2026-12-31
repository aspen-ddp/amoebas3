package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.bucket.Buckets
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.objects.{EntryLocks, IndexEntries, KeyView, ObjectStore, VersionChange,
  VersionPlan, Versions}
import io.github.aspen_ddp.amoebas3.objects.VersionStore.Named
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, DeleteObjectRequest, DeleteResult, ObjectInfo, VersionIds,
  WritePrecondition}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.KeyNotAtRevision
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** What one step brings to its transaction, besides the segments that it allocated itself: the `plans` of the keys it
  * writes, guards of what it was judged by, in the index (`indexGuards`) and in the versions tree (`archiveGuards`) of
  * a bucket, and its `result`. A guard of an index key that a plan of the transaction writes is not needed
  */
private[transact] final case class Contribution(plans: Vector[Contribution.KeyPlan] = Vector.empty,
                                                indexGuards: Vector[Contribution.Guard] = Vector.empty,
                                                archiveGuards: Vector[Contribution.Guard] = Vector.empty,
                                                result: Combined.StepResult)

private[transact] object Contribution:
  /** What `plan`, made from `seen`, does to the versions of `key` */
  final case class KeyPlan(bucket: String, key: String, seen: KeyView, plan: VersionPlan)

  /** `key`, of a tree of `bucket`, stays at the revision `at`, or absent (None) */
  final case class Guard(bucket: String, key: Key, at: Option[ObjectRevision])

  /** What a step needs of its bucket until the commit */
  enum Hold:
    /** Nothing: what the step read there is guarded by itself */
    case Unheld
    /** That it is live, and the one that was read. That a key is absent says nothing of a bucket made anew under the
      * name, though the guard of the old one's tree holds until that is freed
      */
    case Live
    /** To write there: `Live`, and the versioning that was read */
    case Written

  /** `key` of `bucket`, which a step reads or writes. `authorize` is its check of the bucket, `hold` what it needs of
    * it. A bucket is held only if need be: a DeleteBucket marks even one that it then finds not empty for a moment, in
    * which it is not live
    */
  final case class Use(bucket: String, key: String, authorize: Authorize, hold: Hold)

  /** What all steps of a transaction are judged by: the `records` of their buckets, by name, and what one settled read
    * of the index found at each of their keys, by bucket and key (`held`). `now` is the time of what is written, and
    * `deleteId` the write id of every tombstone and delete marker
    */
  final case class Ground(records: Map[String, BucketRecord], held: Map[(String, String), Option[ValueState]],
                          now: Long, deleteId: UUID)

  /** The keys that `step` uses, whose buckets are to be checked and which are to be read before `Contributions.of` */
  def uses(step: Step): Vector[Use] = step match
    case Step.Put(_, request, _) => Vector(Use(request.bucket, request.key, request.authorize, Hold.Written))
    case Step.Delete(_, request) => Vector(Use(request.bucket, request.key, request.authorize, Hold.Written))
    case Step.Require(_, bucket, key, read, requirement) =>
      val hold = if requirement == Requirement.Absent then Hold.Live else Hold.Unheld
      Vector(Use(bucket, key, read.authorize, hold))

/** Judges and plans the steps of `prepare`, each by the code that judges the HTTP request of its kind. This is the one
  * place that knows the kinds
  */
private[transact] final class Contributions(store: ObjectStore)(using ExecutionContext):
  import Combined.StepResult
  import Contribution.{Ground, Guard, KeyPlan}

  private val versions = store.versions

  /** What `step` contributes, judged by `ground`. It stages nothing but the allocation of a segment. Fails with the
    * S3Error that refuses the step, and as `VersionStore.planned`
    */
  def of(step: Step, ground: Ground)(using Transaction): Future[Contribution] = Future.delegate:
    step match
      case put: Step.Put => write(put, ground)
      case Step.Delete(_, request) =>
        request.versionId match
          case Some(id) => removal(request, id, ground)
          case None => deletion(request, ground)
      case require: Step.Require => requirement(require, ground)

  /** The guard of what `ground` has at `key` in the index of `bucket` */
  private def guardOf(bucket: String, key: String, ground: Ground): Vector[Guard] =
    Vector(Guard(bucket, IndexEntries.indexKey(key), ground.held((bucket, key)).map(_.revision)))

  private def write(step: Step.Put, ground: Ground)(using Transaction): Future[Contribution] =
    import step.request.{bucket, key}
    val request = step.request
    val record = ground.records(bucket)
    for
      most <- store.segmentSize(record)
      _ = if step.bytes.length > most then throw S3Error.EntityTooLarge(step.bytes.length, most)
      // Only now: many contents take a while to hash
      digests = BodyDigests.of(step.bytes)
      data <- store.content(record, step.bytes)
      entry = EntryLocks.onWrite(IndexEntries.objectEntry(key, request.length, digests, request.owner,
        request.metadata, request.acl, request.tags, UUID.randomUUID(), ground.now, data), request.lock, record)
      seen <- versions.reads.viewOver(bucket, record, key, VersionChange.Write(entry), ground.held((bucket, key)))
      planned <- versions.planWrite(bucket, record, key, seen, entry, request.precondition, takesOver = false)
    yield
      Contribution(plans = Vector(KeyPlan(bucket, key, seen, planned.plan)),
        result = StepResult.Written(planned.info))

  /** A delete that names no version. One that finds nothing to delete guards that */
  private def deletion(request: DeleteObjectRequest, ground: Ground): Future[Contribution] =
    import request.{bucket, key}
    val record = ground.records(bucket)
    val change = VersionChange.Delete(Buckets.owner(bucket, record), ground.deleteId)
    for
      seen <- versions.reads.viewOver(bucket, record, key, change, ground.held((bucket, key)))
      planned <- versions.removals.planDelete(bucket, record, key, seen, request.condition, ground.deleteId, ground.now)
    yield
      planned match
        case Some(delete) =>
          Contribution(plans = Vector(KeyPlan(bucket, key, delete.seen, delete.plan)),
            result = StepResult.Deleted(delete.result))
        case None =>
          Contribution(indexGuards = guardOf(bucket, key, ground), result = StepResult.Deleted(DeleteResult()))

  /** The permanent delete of the version that `versionId` names. That there is none is guarded by the index key alone:
    * whatever archives a version, or changes which one is the null version, writes that key
    */
  private def removal(request: DeleteObjectRequest, versionId: String, ground: Ground): Future[Contribution] =
    import request.{bucket, key}
    val record = ground.records(bucket)
    val before = ground.held((bucket, key)).map(_.revision)
    for
      named <- Named.parse(versionId)
      found <- versions.removals.locate(bucket, record, key, named, ground.now): held =>
        // It reads the index itself, and again if the version moved. All that is said of a key goes by one state
        val now = held.map(_.revision)
        if now != before then
          throw KeyNotAtRevision(IndexEntries.indexKey(key), before.orElse(now).get)
      contribution <- found match
        case None =>
          Future.successful(Contribution(indexGuards = guardOf(bucket, key, ground),
            result = StepResult.Deleted(DeleteResult())))
        case Some(removal) =>
          versions.removals.planRemoval(bucket, record, key, removal, versionId, request.condition,
              request.bypassGovernance, ground.now).map: delete =>
            Contribution(plans = Vector(KeyPlan(bucket, key, delete.seen, delete.plan)),
              result = StepResult.Deleted(delete.result))
    yield
      contribution

  /** Judges `step` on the current version. Whether the account may read the object, or be told that there is none,
    * comes before all else that is said of it. A value that does not parse is a failure, neither an object nor none
    */
  private def requirement(step: Step.Require, ground: Ground): Future[Contribution] =
    import step.{bucket, key, read}

    def judge(info: ObjectInfo): Either[S3Error, Unit] = step.requirement match
      case Requirement.Exists => Right(())
      case Requirement.Absent => WritePrecondition.IfNoneMatch.check(key, Some(info))
      case Requirement.Matches(etag) => WritePrecondition.IfMatch(etag).check(key, Some(info))
      case Requirement.Version(id) =>
        Either.cond(info.versionId.getOrElse(VersionIds.Null) == id, (), S3Error.PreconditionFailed("Version"))

    def over(entry: IndexValue.ObjectEntry): Future[Option[ObjectInfo]] =
      EntryLocks.logDamage(entry, s"object $key of bucket $bucket")
      val info = IndexEntries.info(key, entry, ground.records(bucket))
      read.found(info).flatMap(_ => judge(info)) match
        case Left(refused) => Future.failed(refused)
        case Right(()) => Future.successful(Some(read.shown(info)))

    def overNone(marker: Option[String]): Future[Option[ObjectInfo]] =
      read.hiding(Future.failed(S3Error.NoSuchKey(key, marker = marker))).recover:
        case _: S3Error.NoSuchKey if step.requirement == Requirement.Absent => None

    val current = ground.held((bucket, key)).map(vs => IndexEntries.parse(vs.value.bytes))
    current.flatMap(_.value.entry).fold(overNone(current.filter(_.value.isMarker).map(Versions.shownId)))(over)
      .map(found => Contribution(indexGuards = guardOf(bucket, key, ground), result = StepResult.Found(found)))
