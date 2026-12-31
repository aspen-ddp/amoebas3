package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSetting, BucketSettings, StaleWritePath}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, ObjectStore, RootObjects, VersionId, VersionPlan}
import io.github.aspen_ddp.amoebas3.tree.{HostEntryGone, RootField}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, DeleteResult, ObjectInfo}
import io.github.aspen_ddp.aspen.client.{AbortAfterCommit, ConflictingRequirements, Transaction, TransactionAborted,
  TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, KeyNotAbsent, KeyNotAtRevision,
  RootAlreadyModified, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists, ObjectRevision, Value}

import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.{Failure, Success}

private[amoebas3] object Combined:
  /** The `results` of the steps, in order, and whether they write anything (`wrote`): if not, the transaction has no
    * pin of theirs, nor a mark that it needs none
    */
  final case class Prepared(results: Vector[StepResult], wrote: Boolean):
    /** Says that the transaction holds nothing but these steps: if they write nothing, neither does a replay */
    def alone()(using tx: Transaction): Unit =
      if !wrote then
        tx.replaySafe("guards alone: a replay writes nothing")

  enum StepResult:
    case Written(info: ObjectInfo)
    case Deleted(result: DeleteResult)
    case Found(info: Option[ObjectInfo])

  /** `error` refuses the step `index` */
  final case class StepRefused(index: Int, error: S3Error) extends Exception(error.getMessage, error)

  /** `f`, an error of it that is a refusal, and not a failure of the service, being the one of the step `index`.
    * NotImplemented is one: of a copy whose target has too small segments
    */
  private def refusing[T](index: => Int)(f: => Future[T])(using ExecutionContext): Future[T] =
    Future.delegate(f).recoverWith:
      case err: S3Error if err.status < 500 || err.isInstanceOf[S3Error.NotImplemented] =>
        Future.failed(StepRefused(index, err))

  /** What `f` makes of each of `values`, all at once. Fails once all are done, with the failure of the first that has
    * one: nothing is then under way in the transaction any more, and which failure it is does not depend on timing
    */
  private def together[A, B](values: Vector[A])(f: A => Future[B])(using ExecutionContext): Future[Vector[B]] =
    Future.traverse(values)(value => Future.delegate(f(value)).transform(Success(_))).map(_.map(_.get))

/** Makes several S3 changes a part of one transaction of an application's: checks their buckets, reads each of their
  * keys once, has each step judged on that (`Contributions`), and stages all of it, each object of Aspen once. It
  * looks at no step's kind, but at what each uses and contributes. `limit` is how long after its begin the transaction
  * may be committed.
  *
  * A new kind of change is added
  *  - to `Change`, with its message in `ChangeRefused`, and to `ChangeResult` if it answers something new
  *  - to `Step`, and to `Step.stepsOf` and `one`, which make steps of it, and to `Step.checkSource` if it reads what
  *    another change may write
  *  - to `Contribution.uses`: the buckets and keys that it reads or writes, its checks and what it needs of the
  *    buckets. `Contribution.written` follows from that
  *  - to `Contributions.of`: how it is judged, and what it contributes
  *  - to `StepResult` and `S3Session.resultOf` if it has a result of a new kind, and to `S3Session.resultsOf` if it is
  *    more than one step
  *
  * The rest is here only if it writes to a tree that none does yet, which `Contribution` must then have a place for:
  * `createFirstNodes`, as it may be the tree's first entry, and `stageBucket`
  */
private[amoebas3] class Combined(gateway: Gateway, buckets: BucketRegistry, store: ObjectStore,
                                 limit: FiniteDuration = 1.minute):
  import Combined.*
  import Contribution.{Ground, Guard, Hold, KeyPlan, Use}

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  private val settings = new BucketSettings(gateway.service, buckets)

  private val contributions = new Contributions(store)

  /** Called once all is staged. A seam: tests change here what was judged, or commit too early */
  protected def prepared(): Future[Unit] = Future.unit

  /** Stages `steps` in the caller's transaction, which nothing else may have been claimed for, and which must be
    * committed within `limit`. Any failure has aborted it: StepRefused, S3Conflict, or another
    */
  def prepare(steps: Vector[Step])(using Transaction): Future[Prepared] =
    prepare(() => Future.successful(steps), StepRefused(_, _))

  /** `prepare` of what `steps` makes, which is called once the transaction is claimed. A refused step fails with what
    * `refusal` makes of its index and error
    */
  def prepare(steps: () => Future[Vector[Step]], refusal: (Int, S3Error) => Throwable)
             (using tx: Transaction): Future[Prepared] =
    watched:
      Future.delegate:
        claim()
        for
          made <- steps()
          done <- stage(made)
          _ <- prepared()
        yield
          // Aborted meanwhile, as by the timer
          tx.result.value.foreach(_.failed.foreach(reason => throw reason))
          done
      .recoverWith:
        case StepRefused(index, err) => Future.failed(refusal(index, err))
        case err if isConflict(err) => Future.failed(S3Conflict(err))

  /** The failures on which an HTTP request is tried again, which none of its rules caused */
  private def isConflict(err: Throwable): Boolean = err match
    case _: KeyNotAtRevision | _: KeyNotAbsent | _: KeyAlreadyExists | _: InitialNodeAlreadyExists |
        _: StaleWritePath | _: VersionPlan.StaleRecord | _: ConflictingRequirements => true
    // Two first nodes, though `createFirstNodes` left one at most: a read did not find one that it had made
    case _: RootAlreadyModified => true
    case _ => false

  /** `preparing`, whose failure aborts the transaction before it is answered. If the transaction commits before it is
    * done, or was being committed as it failed, a part of the changes may be stored, or the application's own without
    * them. Aspen cannot prevent that, so it is logged, once
    */
  private def watched[T](preparing: => Future[T])(using tx: Transaction): Future[T] =
    val isOver, isLogged = new AtomicBoolean

    def committed(): Unit =
      if !isOver.get && isLogged.compareAndSet(false, true) then
        scribe.error(s"Transaction ${tx.id.uuid} was committed without waiting for the prepare of its S3 changes, or " +
          "after that failed: some of them may be stored without the others")

    tx.result.foreach(_ => committed())
    preparing.transform: outcome =>
      if tx.result.value.exists(_.isSuccess) then
        committed()
      try
        outcome.failed.foreach(tx.abort)
        isOver.set(true)
      catch
        // Being committed: `committed` is still to be called
        case _: AbortAfterCommit => ()
      outcome

  /** Claims the transaction, and has a timer abort it after `limit` unless its commit began. The timer forgets it, and
    * all that it holds, as it ends
    */
  private def claim()(using tx: Transaction): Unit =
    if !gateway.claimTransaction(tx) then
      throw new IllegalStateException("The S3 changes of a transaction must be prepared together, by one prepare")
    tx.result.value match
      case Some(Failure(reason)) => throw reason
      case Some(Success(_)) => throw new IllegalStateException("The transaction was committed before its prepare")
      case None => ()
    val cancel = gateway.timeout(limit):
      try tx.abort(CommitTooLate(limit))
      catch case _: AbortAfterCommit => () // The commit began in time
    tx.result.onComplete(_ => cancel())

  /** All of `prepare` that reads and stages. The order matters:
    *  - a bucket's settings object is read before the record that everything goes by, so that no change of its
    *    versioning or Object Lock settings is missed (`guarded`)
    *  - each key is read once, by which all steps are judged. The update of it, or a guard, requires what was read
    *  - nothing is staged in a tree before every step was judged, but for the segments of puts and copies,
    *    which a transaction that is aborted does not allocate
    *  - the count of each root object that copies share is changed once, by all of them. What the transaction frees of
    *    it is a cleanup, which lowers the count later
    *  - the cleanups come last, all in one update of one queue
    */
  private def stage(steps: Vector[Step])(using tx: Transaction): Future[Prepared] =
    val now = System.currentTimeMillis()
    val uses = steps.flatMap(step => Contribution.uses(step).map(step.index -> _))
    // The buckets, each with the index of the first step that uses it
    val names = uses.map((index, use) => use.bucket -> index).distinctBy(_._1)
    val keys = uses.map((_, use) => (use.bucket, use.key)).distinct
    for
      records <- together(names): (name, _) =>
        guarded(name, uses.filter(_._2.bucket == name)).map(name -> _)
      recordOf = records.toMap
      held <- together(keys): (bucket, key) =>
        store.confirmHeld(bucket, recordOf(bucket), IndexEntries.indexKey(key)).map((bucket, key) -> _)
      ground = Ground(recordOf, held.toMap, now, UUID.randomUUID(), new Contribution.Roots(store))
      made <- together(steps)(step => refusing(step.index)(contributions.of(step, ground)))
      plans = made.flatMap(_.plans)
      _ <- createFirstNodes(plans, recordOf)
      _ = made.flatMap(_.references).groupBy(_.pointer.id).values.foreach: same =>
        RootObjects.prepareChangeCount(same.head.pointer, same.head.info, same.size)
      cleanups <- together(names): (name, first) =>
        refusing(first)(stageBucket(name, recordOf(name), made, ground))
      _ <- if cleanups.exists(_.nonEmpty) then gateway.prepareQueueAll(cleanups.flatten.toList) else Future.unit
    yield
      if plans.exists(change => change.plan.index.isDefined && change.seen.indexRevision.isEmpty) then
        tx.replaySafe("tombstones: a key is absent only after its replay window closed")
      Prepared(made.map(_.result), wrote = plans.nonEmpty)

  /** The record of the bucket `name`, by which all of `uses`, each with its step's index, are judged, once their
    * checks passed it. One that is written is guarded live, and the key of its lifecycle rules as it was before that
    * record was read: a change of its versioning, or of its Object Lock settings, writes that key anew, so none of
    * these can have changed as the transaction commits. One that is only held is guarded live. Every record read is
    * judged, though the one before it, of the same bucket, was passed
    */
  private def guarded(name: String, uses: Vector[(Int, Use)])(using Transaction): Future[BucketRecord] =
    @volatile var refused = uses.head._1
    val authorize: Authorize = access =>
      refused = uses.head._1
      uses.iterator.map((index, use) => index -> use.authorize(access)).collectFirst:
        case (index, Left(refusal)) =>
          refused = index
          Left(refusal)
      .getOrElse(Right(()))

    refusing(refused):
      if uses.exists(_._2.hold == Hold.Written) then
        for
          before <- buckets.get(name, new AccessCheck(authorize))
          rules <- settings.readObject(name, before, BucketSetting.Lifecycle)
          record <- buckets.prepareGuardLive(name, new AccessCheck(authorize))
        yield
          if record.creationId != before.creationId then
            throw StaleWritePath()
          BucketSettings.prepareGuardLifecycle(rules)
          record
      else if uses.exists(_._2.hold == Hold.Live) then
        buckets.prepareGuardLive(name, new AccessCheck(authorize))
      else
        buckets.get(name, new AccessCheck(authorize))

  /** Gives the trees whose first entry `plans` write a node each, empty, but for one of them. The roots of the buckets'
    * trees are in the entries of the bucket registry, often in one node of it, which a transaction updates once at
    * most: only one tree's first node can be created in it. So the others get theirs before, each by a transaction of
    * its own, called once no step is refused any more. A tree with an empty node is as one without a node
    */
  private def createFirstNodes(plans: Vector[KeyPlan], records: Map[String, BucketRecord]): Future[Unit] =
    def isEmpty(name: String, field: RootField): Boolean =
      field.read(Value(records(name).toByteArray), client).exists(_._2.orootObject.isEmpty)

    val indexes = plans.filter(_.plan.index.isDefined).map(_.bucket).distinct
      .filter(isEmpty(_, RootField.BucketIndex))
      .map(name => () => buckets.indexTree(name, records(name), settled = false))
    val archives = plans.filter(_.plan.archive.isDefined).map(_.bucket).distinct
      .filter(isEmpty(_, RootField.BucketVersions))
      .map(name => () => buckets.versionsTree(name, records(name), settled = false))

    (indexes ++ archives).drop(1).foldLeft(Future.unit): (done, tree) =>
      done.flatMap(_ => createFirstNode(tree()))

  private def createFirstNode(tree: TieredKeyValueList): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      tree.rootManager.createInitialNode(Map.empty)
    .recover:
      case _: InitialNodeAlreadyExists => ()
    // For the cache that the write paths of the tree share, which may have it without a node
    .flatMap(_ => tree.rootManager.getFreshRootNode().map(_ => ()))
    .recoverWith:
      case err @ (_: TransactionAborted | _: TransactionOutcomeUnknown | _: HostEntryGone) =>
        Future.failed(S3Conflict(err))

  /** Stages what `made`, the contributions of all steps, have for the bucket `name`: one update of each of its trees,
    * and one guard of each. Answers the cleanups to queue, due as if the transaction was made at the last moment that
    * it can be
    */
  private def stageBucket(name: String, record: BucketRecord, made: Vector[Contribution], ground: Ground)
                         (using Transaction): Future[List[(CleanupEntry, Long)]] =
    val plans = made.flatMap(_.plans).filter(_.bucket == name)
    // What the plans require of the keys that they write or remove
    val written = plans.filter(_.plan.index.isDefined)
      .map(change => IndexEntries.indexKey(change.key) -> change.seen.indexRevision).toMap
    val archived = plans.flatMap: change =>
      (change.plan.archive.map(_._1 -> None) ++ change.plan.remove.map((id, revision) => id -> Some(revision)))
        .map((id, required) => VersionId.treeKey(change.key, id) -> required)
    .toMap

    // Of a key that was read more than once, as a version named by its id may be, all must have found the same
    def guard(guards: Vector[Guard], required: Map[Key, Option[ObjectRevision]])
             (tree: => TieredKeyValueList): Future[Unit] =
      val asked = guards.filter(_.bucket == name).distinct
      val expected = asked.map(g => g.key -> g.at).toMap ++ required
      asked.find(g => expected(g.key) != g.at).foreach: g =>
        throw KeyNotAtRevision(g.key, g.at.orElse(expected(g.key)).get)
      val needed = asked.filterNot(g => required.contains(g.key)).toList
      if needed.isEmpty then
        Future.unit
      else
        tree.prepareGuardKeys(needed.collect { case Guard(_, key, Some(at)) => key -> at },
          needed.collect { case Guard(_, key, None) => key })

    buckets.answeringGone(name, record):
      for
        cleanups <- store.versions.stage(name, record, plans.map(change => (change.key, change.seen, change.plan)),
          ground.deleteId, ground.now, dueFrom = Some(ground.now + limit.toMillis))
        _ <- guard(made.flatMap(_.indexGuards), written)(buckets.indexTree(name, record, settled = false))
        _ <- guard(made.flatMap(_.archiveGuards), archived)(buckets.versionsTree(name, record, settled = false))
      yield
        cleanups
