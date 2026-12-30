package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.{BucketDeletionTask, BucketRegistry, BucketSetting, BucketSettings,
  Buckets, BucketVersioning}
import io.github.aspen_ddp.amoebas3.cleanup.CleanupDrainer
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue, LifecycleRun}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.{BulkDelete, Held, IndexEntries, KeyView, ObjectStore, VersionChange,
  VersionId, VersionPlan, Versions}
import io.github.aspen_ddp.amoebas3.uploads.{UploadKeys, Uploads}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{LifecycleConfiguration, ObjectExpiration}
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, KeyValueObjectState, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.common.transaction.SharedKeyGuard
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, TaskEnrollment,
  TaskExecutor, TaskStopped, TaskSuperseded}

import com.google.protobuf.ByteString

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID
import scala.annotation.tailrec
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Deadline, DurationInt, FiniteDuration}
import scala.util.{Failure, Success, Try}

/** A run of a bucket's lifecycle rules, enrolled in its gateway's task executor by the claim (`LifecycleRuns.claim`):
  * it deletes the objects, old versions and delete markers that have expired and aborts the uploads that are to be
  * given up. No `SteppedDurableTask`, as the number of its steps is not fixed. Its state, each part under a key of its
  * own: the gateway's id, the bucket's name and creation id, the run's id, the id of the rules it goes by, the day it
  * began, and its position, which alone changes.
  *
  * Hosts load the type with the rest of `StaticTypeRegistry` but never run it
  */
private[amoebas3] object LifecycleTask extends DurableTaskFactory:
  val typeUUID: UUID = UUID.fromString("6d0c1f52-93f1-4a53-8f0e-2b7f0c9a4e17")

  // The task's state keys, below DurableTask.ReservedFromKeyId
  private val GatewayKey = Key(1)
  private val BucketKey = Key(2)
  private val CreationKey = Key(3)
  private val RunKey = Key(4)
  private val RulesKey = Key(5)
  /** A `Position` */
  private[lifecycle] val PositionKey = Key(6)
  /** The day of the claim, 8 bytes: what the run key says once the run is done, however many days it took */
  private val DayKey = Key(7)

  /** How often a run that pauses looks whether it may go on */
  private val PausePoll: FiniteDuration = 1.second

  /** How many failures give an upload up, as many as for an object (`BulkDelete`) */
  private val UploadAttempts = 5

  /** The walks, in their order, by the number a position holds: a delete marker is judged once the versions under it
    * were
    */
  private val VersionsWalk = 0
  private val IndexWalk = 1
  private val UploadsWalk = 2

  /** Where a run is: everything up to `after` in the walk `walk` is done, and the walks before it. Its encoding: the
    * walk in one byte, then the bytes of the key, if any
    */
  private final case class Position(walk: Int, after: Option[Key]):
    def encode: Array[Byte] = walk.toByte +: after.fold(Array.emptyByteArray)(_.bytes)

  private object Position:
    val Start: Position = Position(VersionsWalk, None)

    def decode(bytes: Array[Byte]): Position =
      Position(bytes(0).toInt, Option.when(bytes.length > 1)(Key(bytes.drop(1))))

  /** The bucket and its settings object as one round read them, and the rules in force, which are the task's */
  private final case class Round(record: BucketRecord, settings: KeyValueObjectState, rules: LifecycleConfiguration):
    /** The revision of the rules' key, which every deletion guards */
    def rulesRevision: ObjectRevision = settings.contents(BucketSetting.Lifecycle.key).revision

    def keepsVersions: Boolean = !BucketVersioning.of(record).isVersioningNever

  /** Something to delete in one call, after which everything up to `last` is done. Answers whether it was not stopped
    */
  private final case class Work(last: Key, run: () => Future[Boolean])

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    val gatewayId = byte2uuid(state(GatewayKey).value.bytes)
    Gateway.lookup(gatewayId) match
      case Some(gateway) =>
        val task = new LifecycleTask(pointer, gateway, state)
        gateway.trackLifecycleRun(byte2uuid(state(RunKey).value.bytes), task.released)
        task
      case None => new BucketDeletionTask.NotStarted(pointer, gatewayId)

  /** Enrolls the run `runId` of the bucket `bucket`, which `record` describes, by the rules `rulesId`, begun on
    * `day`, in `gateway`'s executor. The inner future completes with the task
    */
  def prepare(gateway: Gateway, bucket: String, record: BucketRecord, runId: UUID, rulesId: ByteString,
              day: Long)(using Transaction): Future[Future[Option[AnyRef]]] =
    gateway.executor.prepareTask(LifecycleTask, List(
      GatewayKey -> uuid2byte(gateway.id),
      BucketKey -> bucket.getBytes(UTF_8),
      CreationKey -> record.creationId.toByteArray,
      RunKey -> uuid2byte(runId),
      RulesKey -> rulesId.toByteArray,
      PositionKey -> Position.Start.encode,
      DayKey -> ByteBuffer.allocate(8).putLong(day).array()))

/** The run in rounds, one after another. Each first pauses while the gateway's cleanup is behind, its position saved.
  * Then it reads the bucket's record and settings (settled):
  *  - the bucket is gone, or another incarnation, or its run key no longer names this run: the task ends, and writes
  *    nothing
  *  - the rules are not those it goes by, or none, or damaged: the run is over
  *  - else it reads a page of the walk at hand, deletes what has expired in it, and saves its position; after the last
  *    page of the last walk the run is over
  *
  * The walks: the versions tree, for versions that are no longer current; the index, for objects and delete markers;
  * and the uploads. In a bucket that keeps versions the expiry of an object is a DELETE without a version id: it puts a
  * delete marker there. A marker goes only once no version is left under it. In a bucket that never had versioning the
  * versions tree is not read, and objects are deleted for good. If the record of one that keeps versions does not lead
  * to that tree any more, the run leaves all that needs it, logged, and does the rest. An old version that is locked,
  * as the gateway's `lockClock` tells and not the run's, stays until a run after its lock ends.
  *
  * A run that is over writes `Done` under the run key, which ends the task.
  *
  * Every deletion requires the entry as it was judged, and guards the rules' key at the revision they were read at:
  * once a change of the rules has committed, no deletion by the old ones can. So two processes may run the task at
  * once, and lost progress does no harm. Between the calls that delete, the record and the settings are read again; the
  * round ends if anything changed, if the gateway stops or if the cleanup is behind.
  *
  * Setting the bucket's versioning writes the rules' key anew, too. A round reads the record once more after the
  * settings object, so it knows of any versioning set before the revision it guards: none that takes the bucket for one
  * without versions deletes anything once versioning was set.
  *
  * A round that fails, as when a read does, is made again after a backoff as the drainer's (`CleanupDrainer`). Once
  * rounds have failed for `giveUpAfter` with no progress between, the run is given up, logged, and is over: the next
  * day's begins anew
  */
private[amoebas3] class LifecycleTask private (val taskPointer: DurableTaskPointer, gateway: Gateway,
                                               state: Map[Key, KeyValueObjectState.ValueState]) extends DurableTask:
  import LifecycleTask.*

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  private val bucket = new String(state(BucketKey).value.bytes, UTF_8)
  private val creationId = ByteString.copyFrom(state(CreationKey).value.bytes)
  private val runId = ByteString.copyFrom(state(RunKey).value.bytes)
  private val rulesId = ByteString.copyFrom(state(RulesKey).value.bytes)
  private val day = ByteBuffer.wrap(state(DayKey).value.bytes).getLong

  private val enrollment = TaskEnrollment(client, taskPointer, state)
  private val buckets = new BucketRegistry(gateway.service)
  private val settings = new BucketSettings(gateway.service, buckets)
  private val objects = new ObjectStore(gateway, buckets)
  private val uploads = new Uploads(gateway, buckets, objects)
  private val bulk = new BulkDelete(gateway, buckets, objects):
    override private[amoebas3] def prepared(keys: Seq[String]): Future[Unit] = gateway.beforeLifecycleCommit(keys)

  private val promise = Promise[Option[AnyRef]]()
  private val release = Promise[Unit]()

  def completed: Future[Option[AnyRef]] = promise.future

  /** Completes once the run no longer counts as one of the gateway's: with the task, or before, if it
    * cannot write that it is over
    */
  private def released: Future[Unit] = release.future

  // The task's progress. One round runs at a time, and one step of it, so nothing guards these

  @volatile private var position = Position.decode(state(PositionKey).value.bytes)

  /** The position the task object holds, as far as is known, with its key's revision, and since when */
  @volatile private var saved = (position, state(PositionKey).revision)
  @volatile private var savedAt = Deadline.now

  /** When the first of the failed rounds since the last progress failed, and how long the next one waits */
  @volatile private var failingSince: Option[Deadline] = None
  @volatile private var backoff = CleanupDrainer.FirstBackoff
  @volatile private var givenUp = false
  @volatile private var paused = false

  // For the summary: what this process did, entries read again counted again
  @volatile private var passed = 0L
  @volatile private var deleted = 0L
  @volatile private var spared = 0L
  @volatile private var failed = 0L
  @volatile private var aborted = 0L
  @volatile private var markersPut = 0L
  @volatile private var markersRemoved = 0L
  @volatile private var versionsRemoved = 0L
  /** Whether it was logged that the versions tree cannot be read */
  @volatile private var toldOfVersions = false

  private def limits = gateway.lifecycleLimits

  /** The run, for logs */
  private val what = s"The lifecycle run of bucket $bucket in gateway ${gateway.id}"

  override def start(): Unit =
    rounds().onComplete: outcome =>
      outcome.failed.foreach:
        case _: TaskStopped => summarize("stops here, with its gateway")
        case _: TaskSuperseded => summarize("ends here, as another process finished it")
        case err => scribe.error(s"$what ends here, unfinished", err)
      release.trySuccess(())
      promise.complete(outcome.map(_ => None))

  private def rounds(): Future[Unit] =
    Future.delegate(round()).transformWith:
      case Success(true) => rounds()
      case Success(false) => Future.unit
      case Failure(err: (TaskStopped | TaskSuperseded)) => Future.failed(err)
      case Failure(err) => afterFailure(err).flatMap(_ => rounds())

  private def requireRunning(): Unit =
    if isStopped then
      throw new TaskStopped

  private def isBehind: Boolean = gateway.cleanupLag() > limits.maxLag

  /** One round. Answers whether another follows */
  private def round(): Future[Boolean] =
    requireRunning()
    if isBehind && !givenUp then
      pause()
    else
      current().flatMap:
        case Left(why) =>
          summarize(s"ended, as $why")
          Future.successful(false)
        case Right((record, held)) =>
          rulesIn(record, held).map(Round(record, held, _)) match
            case Some(round) if !givenUp && findWalk(round) => page(round)
            case found =>
              finish().map: _ =>
                summarize(
                  if givenUp then "was given up"
                  else if found.isEmpty then "is over, as the rules it went by are no longer in force"
                  else "is over")
                false

  /** Waits a little, once the position is saved */
  private def pause(): Future[Boolean] =
    if !paused then
      paused = true
      scribe.info(s"$what pauses: the gateway's cleanup is behind")
    // Rounds that failed before the pause must not count with those after it
    failingSince = None
    for
      _ <- save()
      _ <- client.after(PausePoll)
    yield
      if !isBehind then
        paused = false
      true

  /** The bucket's record and its settings object, from settled reads, while the bucket is the one the run was claimed
    * for and its run key names this run; else why there is nothing left to run. Without its settings object, whose
    * pointer may be damaged, the bucket has no run key either.
    *
    * The record is read before the settings object, to find that, and again after it, and the second is the answer: it
    * has whatever versioning was set before the rules' key got the revision read
    */
  private def current(): Future[Either[String, (BucketRecord, KeyValueObjectState)]] =
    recordOfThis().flatMap:
      case Left(why) => Future.successful(Left(why))
      case Right(record) if Try(Buckets.settingsObject(record)).isFailure =>
        Future.successful(Left("the pointer of the bucket's settings is damaged"))
      case Right(record) =>
        for
          _ <- gateway.betweenLifecycleReads(1)
          read <- settings.readObject(bucket, record, BucketSetting.Lifecycle).map: held =>
            Either.cond(isThisRun(held), held, "the bucket's run key no longer names it")
          .recover:
            case err: InvalidObject if err.provesDeletion => Left("the bucket's settings object is deleted")
          _ <- gateway.betweenLifecycleReads(2)
          latest <- if read.isRight then recordOfThis() else Future.successful(Right(record))
        yield
          for
            held <- read
            now <- latest
          yield (now, held)

  /** The bucket's record, from a settled read, if it is the bucket the run was claimed for; else why it is not */
  private def recordOfThis(): Future[Either[String, BucketRecord]] =
    buckets.getUnchecked(bucket).map:
      case None => Left("the bucket is gone")
      case Some(record) if record.creationId != creationId => Left("the bucket is gone, and another has its name")
      case Some(record) => Right(record)

  private def isThisRun(held: KeyValueObjectState): Boolean =
    LifecycleRuns.read(held).flatMap(_.state.running).exists(_.runId == runId)

  /** The rules in force, if they are those this run goes by */
  private def rulesIn(record: BucketRecord, held: KeyValueObjectState): Option[LifecycleConfiguration] =
    // Damaged ones are logged
    Try(LifecycleRecords.read(bucket, held)).toOption.flatten
      .filter(stored => stored.rulesId == rulesId && record.lifecycleId == rulesId).map(_.configuration)

  /** The prefixes under which the walk at hand has something to do by the rules of `round` */
  private def prefixesOf(round: Round): Vector[String] =
    val rules = round.rules
    position.walk match
      case VersionsWalk if round.keepsVersions && !lacksVersions(round) => rules.noncurrentPrefixes
      case VersionsWalk => Vector.empty
      case IndexWalk if round.keepsVersions => LifecycleWalk.merged(rules.expiringPrefixes ++ rules.markerPrefixes)
      case IndexWalk => rules.expiringPrefixes
      case _ => rules.abortingPrefixes

  /** Whether the bucket's versions tree cannot be reached, which is logged once. Nothing then goes, or is archived,
    * whose judgement or change needs that tree
    */
  private def lacksVersions(round: Round): Boolean =
    val lacks = buckets.lacksVersions(round.record)
    if lacks && !toldOfVersions then
      toldOfVersions = true
      scribe.error(s"$what leaves every old version, every delete marker, and every object its expiry would make " +
        "an old version: the root of the bucket's versions tree is damaged")
    lacks

  /** Moves the position past the walks that have nothing to do. That is not saved, as it costs nothing to do again.
    * Answers whether a walk is left
    */
  @tailrec private def findWalk(round: Round): Boolean =
    if position.walk > UploadsWalk then
      false
    else if prefixesOf(round).nonEmpty then
      true
    else
      position = Position(position.walk + 1, None)
      findWalk(round)

  /** A page of the walk at hand: what of it has expired is deleted, and the position saved */
  private def page(round: Round): Future[Boolean] =
    val prefixes = prefixesOf(round)
    for
      _ <- gateway.beforeLifecyclePage(position.after)
      (work, next, seen) <- position.walk match
        case VersionsWalk => versionsPage(round, prefixes)
        case IndexWalk if round.keepsVersions => currentPage(round, prefixes)
        case IndexWalk => indexPage(round, prefixes)
        case _ => uploadsPage(round, prefixes)
      _ = passed += seen
      finished <- doAll(round, work)
      _ <-
        if finished then
          advance(next)
          save()
        else
          Future.unit
    yield true

  /** A page's work, the position once it is done, and how many entries it passed over */
  private type Planned = (List[Work], Position, Int)

  /** Of the versions tree: what has expired, and is not locked, is removed for good */
  private def versionsPage(round: Round, prefixes: Vector[String]): Future[Planned] =
    val tree = buckets.versionsTree(bucket, round.record, deadlinePerRead = true)
    LifecycleWalk.versions(tree, prefixes, position.after, limits.page, round.rules.mostNewerVersions).map: page =>
      val expired = page.items.filter(item => isExpired(round.rules, item) && !isLocked(round, item))
      val work = expired.grouped(BulkDelete.MaxBatch).toList.map: batch =>
        Work(VersionId.treeKey(batch.last.key, batch.last.id), () => removeAll(round, batch))
      (work, after(page), page.passed)

  /** Of the index of a bucket that keeps versions: an object that has expired gets a delete marker over it, and a
    * marker that has goes, if nothing is under it. Markers over versions are left out, and counted nowhere: they may
    * be many, expired in every run, and `expireAll` reads under each by itself. So are, if the versions tree cannot be
    * reached, the objects that would be archived
    */
  private def currentPage(round: Round, prefixes: Vector[String]): Future[Planned] =
    val tree = buckets.indexTree(bucket, round.record, deadlinePerRead = true)
    for
      page <- LifecycleWalk.current(tree, prefixes, position.after, limits.page)
      expired = page.items.filter(item => isExpired(round.rules, item.key, item.value))
      kept <- overVersions(round, expired.filter(_.value.value.isMarker).map(_.key))
    yield
      val state = BucketVersioning.of(round.record)
      def isLeft(item: LifecycleWalk.Current): Boolean =
        if item.value.value.isMarker then kept(item.key)
        else !VersionPlan.replaces(state, item.value) && lacksVersions(round)
      val changes = expired.filterNot(isLeft).map: item =>
        BulkDelete.KeyChange(item.key,
          if item.value.value.isMarker then VersionChange.Remove(Set(Versions.idOf(item.value)))
          else BulkDelete.DeleteCurrent)
      val work = changes.grouped(BulkDelete.MaxBatch).toList.map: batch =>
        Work(IndexEntries.indexKey(batch.last.key), () => expireAll(round, batch))
      (work, after(page), page.passed)

  /** Those of `markers`, keys whose current version is a delete marker, that have versions under them, from one look.
    * One that is not among them may have some by the time it is to go, which `expireAll` finds. All of them if the
    * versions tree cannot be reached, as nobody can tell
    */
  private def overVersions(round: Round, markers: Vector[String]): Future[Set[String]] =
    if markers.isEmpty then
      Future.successful(Set.empty)
    else if lacksVersions(round) then
      Future.successful(markers.toSet)
    else
      LifecycleWalk.withVersions(buckets.versionsTree(bucket, round.record, deadlinePerRead = true), markers)

  /** Of the index of a bucket that never had versioning: an object that has expired is deleted */
  private def indexPage(round: Round, prefixes: Vector[String]): Future[Planned] =
    val tree = buckets.indexTree(bucket, round.record, deadlinePerRead = true)
    LifecycleWalk.index(tree, prefixes, position.after, limits.page).map: page =>
      val expired = page.items.filter(item => isExpired(round.rules, item.key, item.entry))
      val work = expired.grouped(BulkDelete.MaxBatch).toList.map: batch =>
        Work(IndexEntries.indexKey(batch.last.key), () => deleteAll(round, batch))
      (work, after(page), page.passed)

  private def uploadsPage(round: Round, prefixes: Vector[String]): Future[Planned] =
    val tree = buckets.uploadsTree(bucket, round.record, deadlinePerRead = true)
    LifecycleWalk.uploads(tree, prefixes, position.after, limits.page).map: page =>
      val expired = page.items.filter: (key, live, _) =>
        hasCome(round.rules.abortOf(UploadKeys.uploadKeyParts(key)._1, Instant.ofEpochMilli(live.initiatedMillis),
          gateway.config.lifecycleDay))
      (expired.toList.map((key, _, revision) => Work(key, () => abort(round, key, revision))), after(page), page.passed)

  private def after(page: LifecycleWalk.Page[?]): Position =
    if page.done then Position(position.walk + 1, None) else Position(position.walk, page.last)

  /** Whether the object `entry` at `key`, a sound entry, has expired by `rules`. One without a time never does */
  private def isExpired(rules: LifecycleConfiguration, key: String, entry: IndexValue.ObjectEntry): Boolean =
    entry.lastModifiedMillis > 0 &&
      hasCome(rules.expirationOf(key, entry.size, IndexEntries.tagsFromProto(entry.tags),
        Instant.ofEpochMilli(entry.lastModifiedMillis), gateway.config.lifecycleDay))

  /** The same of the current version `value`, of a bucket that keeps versions: an object, or a delete marker, of which
    * this does not say whether it is alone
    */
  private def isExpired(rules: LifecycleConfiguration, key: String, value: IndexValue): Boolean =
    value.value.entry.exists(isExpired(rules, key, _)) || value.value.marker.exists: marker =>
      marker.createdMillis > 0 && hasCome(
        rules.markerExpirationOf(key, Instant.ofEpochMilli(marker.createdMillis), gateway.config.lifecycleDay))

  /** The same of an archived version. Its age counts from when it stopped being current, not from its own time */
  private def isExpired(rules: LifecycleConfiguration, version: LifecycleWalk.Noncurrent): Boolean =
    val since = Versions.noncurrentMillis(version.value)
    val content = version.value.value.entry.map(entry => (entry.size, IndexEntries.tagsFromProto(entry.tags)))
    since > 0 && hasCome(rules.noncurrentExpirationOf(version.key, content, Instant.ofEpochMilli(since), version.newer,
      gateway.config.lifecycleDay))

  /** Whether the archived version `item` is locked. The page then leaves it, as the engine would keep it once it had
    * read its key again, and it counts nowhere in the summary. It still counts among the newer ones of its key. What of
    * it cannot be read is logged
    */
  private def isLocked(round: Round, item: LifecycleWalk.Noncurrent): Boolean =
    // Nothing is pinned by this view, so its revision does not count
    val view = KeyView(None, None, Map(item.id -> Held(item.value, ObjectRevision.Null)), None)
    val locked = objects.versions.keptOf(round.record, view, Set(item.id), bypass = false)
    objects.versions.logUnreadable(bucket, item.key, view, locked)
    locked.nonEmpty

  private def hasCome(expiration: Option[ObjectExpiration]): Boolean =
    expiration.exists(_.at.toEpochMilli <= gateway.lifecycleClock())

  /** Does `work` in order, the position moved after each and saved now and then. Answers false once the round must end,
    * the position being where the work stopped
    */
  private def doAll(round: Round, work: List[Work]): Future[Boolean] = work match
    case Nil => Future.successful(true)
    case next :: others =>
      for
        may <- mayGoOn(round)
        done <- if may then next.run() else Future.successful(false)
        // Another process may have moved the position, and the page is then no longer the one at hand
        ours <-
          if done then
            advance(Position(position.walk, Some(next.last)))
            if (Deadline.now - savedAt) >= limits.saveEvery then save() else Future.successful(true)
          else
            Future.successful(false)
        finished <- if ours then doAll(round, others) else Future.successful(false)
      yield finished

  /** Whether a further transaction may be made by what `round` read: from settled reads, whose failure this fails with
    */
  private def mayGoOn(round: Round): Future[Boolean] =
    if isStopped || isBehind then
      Future.successful(false)
    else
      current().map: now =>
        // The versioning need not be compared: it is not set without writing the rules' key anew, which every
        // transaction guards
        !isStopped && now.exists: (record, held) =>
          record.lifecycleId == rulesId &&
            held.contents.get(BucketSetting.Lifecycle.key).exists(_.revision == round.rulesRevision)

  /** Holds the rules as `round` read them until the transaction commits */
  private def guardRules(round: Round)(using tx: Transaction): Unit =
    tx.guardKeys(round.settings.pointer, None,
      List(SharedKeyGuard.Item.Present(BucketSetting.Lifecycle.key, round.rulesRevision)))

  /** Deletes `items`, of a bucket that never had versioning. What it gives up on is logged there, and passed over.
    * Answers whether it was not stopped
    */
  private def deleteAll(round: Round, items: Vector[BulkDelete.Item]): Future[Boolean] =
    bulk.delete(bucket, round.record, items)(isExpired(round.rules, _, _), guardRules(round), () => mayGoOn(round)).map:
      result =>
        deleted += result.deleted
        spared += result.spared
        failed += result.failed.size
        !result.stopped

  /** Removes `items`, archived versions, for good, all of one key in one change: as `deleteAll`. Each key is read again
    * first. If one of its versions is current again by then, or no longer what was judged, all of them stay until the
    * next run. How many are newer is not looked at again: a newer one deleted since might as well have gone after these
    */
  private def removeAll(round: Round, items: Vector[LifecycleWalk.Noncurrent]): Future[Boolean] =
    val judged = items.map(item => (item.key, item.id) -> item).toMap
    val changes = items.map(_.key).distinct.map: key =>
      BulkDelete.KeyChange(key, VersionChange.Remove(items.filter(_.key == key).map(_.id).toSet))

    // One that was current in between counts from when it was archived again, and what was newer then is gone
    def isAsJudged(item: LifecycleWalk.Noncurrent, held: Held): Boolean =
      held.damaged.isEmpty && Versions.noncurrentMillis(held.value) == Versions.noncurrentMillis(item.value) &&
        isExpired(round.rules, item.copy(value = held.value))

    def wanted(change: BulkDelete.KeyChange, view: KeyView): Boolean =
      def itemOf(id: VersionId) = judged.get((change.key, id))
      view.current.forall(held => itemOf(Versions.idOf(held.value)).isEmpty) &&
        view.archived.forall((id, held) => itemOf(id).forall(isAsJudged(_, held)))

    changeAll(round, changes)(wanted).map: result =>
      versionsRemoved += result.removed
      !result.stopped

  /** Makes `changes`, each the expiry of the current version of a key: as `deleteAll`. Each key is read again first,
    * and its current version judged as it is then.
    *
    * A delete marker goes only if that read finds no archived version. None can come between that and the commit: a
    * version is archived only by a write that also puts another current version into the index, and the transaction
    * requires the index key at the revision that was read before the versions tree was
    */
  private def expireAll(round: Round, changes: Vector[BulkDelete.KeyChange]): Future[Boolean] =
    def wanted(change: BulkDelete.KeyChange, view: KeyView): Boolean =
      view.current.exists: held =>
        held.damaged.isEmpty && isExpired(round.rules, change.key, held.value) && (change.change match
          case VersionChange.Remove(ids) =>
            held.value.value.isMarker && ids(Versions.idOf(held.value)) && view.archived.isEmpty && view.next.isEmpty
          // A marker gets no other over it
          case _ => held.value.value.isEntry)

    changeAll(round, changes)(wanted).map: result =>
      // Each change that removes anything removes one marker
      markersRemoved += result.removed
      markersPut += result.deleted - result.removed
      !result.stopped

  private def changeAll(round: Round, changes: Vector[BulkDelete.KeyChange])
                       (wanted: (BulkDelete.KeyChange, KeyView) => Boolean): Future[BulkDelete.Result] =
    bulk.change(bucket, round.record, changes)(wanted, guardRules(round), () => mayGoOn(round)).map: result =>
      spared += result.spared
      failed += result.failed.size
      result

  /** Aborts the upload whose record is at `key`, unless that is no longer at `revision`. One that fails too often is
    * logged and passed over, but not one whose record cannot be read: that fails the round. Answers whether it was not
    * stopped
    */
  private def abort(round: Round, key: Key, revision: ObjectRevision): Future[Boolean] =
    @volatile var failures = 0
    // The answer, once a failure ends the attempts
    @volatile var ended: Option[Boolean] = None

    def onFailure(err: Throwable): Future[Unit] = err match
      case gone: S3Error => Future.failed(StopRetrying(gone))
      case _ =>
        failures += 1
        mayGoOn(round).transform:
          case Failure(e) => Failure(StopRetrying(e))
          case Success(false) =>
            ended = Some(false)
            Success(())
          case Success(true) =>
            if failures >= UploadAttempts then
              val (objectKey, id) = UploadKeys.uploadKeyParts(key)
              scribe.error(s"Upload $id of $objectKey in bucket $bucket could not be aborted in " +
                s"$failures attempts", err)
              failed += 1
              ended = Some(true)
            Success(())

    client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("lifecycle.abort")(onFailure)):
      ended match
        case Some(answer) => Future.successful(answer)
        case None =>
          uploads.abortAt(bucket, round.record, key, revision)(guardRules(round)).map: done =>
            if done then aborted += 1 else spared += 1
            true

  /** Moves the position, which is progress: what failed before is over */
  private def advance(to: Position): Unit =
    position = to
    failingSince = None
    backoff = CleanupDrainer.FirstBackoff

  /** Saves the position, unless the task object holds it, in a transaction that requires the position's key at the
    * revision last known, its pin. If that fails the task object is read (settled). It may hold another position, as
    * the other process that runs this task saved it: this one goes on from there, and answers false. One that holds no
    * longer this task ends it, TaskSuperseded. One unchanged is no matter: the next save tries again
    */
  private def save(): Future[Boolean] =
    requireRunning()
    val to = position
    val (from, revision) = saved
    if to == from then
      Future.successful(true)
    else
      client.transact: tx =>
        tx.update(taskPointer.kvPointer, None, None, List(KeyRevision(PositionKey, revision)),
          List(Insert(PositionKey, to.encode)))
        Future.successful(tx.revision)
      .transformWith:
        case Success(now) =>
          saved = (to, now)
          savedAt = Deadline.now
          Future.successful(true)
        case Failure(err) =>
          RetryCounters.count("lifecycle.save", err)
          readSaved().map: held =>
            if held._2 != revision then
              saved = held
              savedAt = Deadline.now
              position = held._1
            position == to

  /** The position in the task object and its key's revision, from a settled read. TaskSuperseded if it holds no longer
    * this task
    */
  private def readSaved(): Future[(Position, ObjectRevision)] =
    client.settledReaderBy(gateway.service.readDeadline.fromNow).read(taskPointer.kvPointer).transform:
      case Success(kvos) if enrollment.isCurrent(kvos) =>
        Try(kvos.contents(PositionKey)).map(vs => (Position.decode(vs.value.bytes), vs.revision))
      case Success(_) => Failure(new TaskSuperseded)
      case Failure(err: InvalidObject) if err.provesDeletion => Failure(new TaskSuperseded)
      case Failure(err) => Failure(err)

  /** Writes `Done` under the run key, at the revision a settled read finds it at, its pin, while it names this run. It
    * no longer does once an attempt of unknown outcome committed, or the other process that runs this task was first.
    * Attempts that abort are made again without limit, as the bucket would have no other run, but after `giveUpAfter`
    * the run no longer counts as one of the gateway's
    */
  private def finish(): Future[Unit] =
    client.after(limits.giveUpAfter).foreach: _ =>
      if release.trySuccess(()) then
        scribe.warn(s"$what could not write that it is over for ${limits.giveUpAfter}. It goes on trying, but no " +
          "longer counts as one of the gateway's")
    client.retryStrategy.retryUntilSuccessful(
        RetryCounters.counting("lifecycle.finish")(StopRetrying.unlessCollision)):
      requireRunning()
      current().flatMap:
        case Left(_) => Future.unit
        case Right((_, held)) =>
          requireRunning()
          client.transact: tx =>
            given Transaction = tx
            BucketSettings.prepareSet(held, BucketSettings.RunKey,
              LifecycleRun().withDone(LifecycleRun.Done(day, rulesId)).toByteArray)
            gateway.beforeLifecycleEnd()

  /** Waits before the next round, or gives the run up. Once given up, all that is left is to write so. A run that
    * cannot, as its settings object is lost, no longer counts as one of the gateway's, but goes on trying: the bucket
    * would have no other run while its run key names this one
    */
  private def afterFailure(err: Throwable): Future[Unit] =
    val since = failingSince.getOrElse(Deadline.now)
    failingSince = Some(since)
    val left = limits.giveUpAfter - (Deadline.now - since)
    if givenUp then
      release.trySuccess(())
      waitAfter(err, CleanupDrainer.MaxBackoff)
    else if left <= 0.seconds then
      scribe.error(s"$what is given up after failing for ${limits.giveUpAfter}: what it has not reached waits for " +
        "the next one", err)
      givenUp = true
      backoff = CleanupDrainer.FirstBackoff
      Future.unit
    else
      waitAfter(err, left)

  private def waitAfter(err: Throwable, atMost: FiniteDuration): Future[Unit] =
    val delay = backoff.min(atMost)
    backoff = (backoff * 2).min(CleanupDrainer.MaxBackoff)
    scribe.warn(s"$what goes on in ${delay.toMillis} ms: $err", err)
    client.after(delay)

  private def summarize(how: String): Unit =
    scribe.info(s"$what $how. Since it was last started: $passed entries passed over, " +
      s"$deleted objects deleted, $markersPut delete markers put, $markersRemoved lone markers and " +
      s"$versionsRemoved old versions removed, $spared entries spared, $failed failed, $aborted uploads aborted")
