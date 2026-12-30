package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.cleanup.CleanupHandlers
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, BucketState, CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayNotStarted}
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.amoebas3.tree.RootField
import io.github.aspen_ddp.amoebas3.uploads.UploadRecords
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, Transaction}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{KeyValueListNode, Root}
import io.github.aspen_ddp.aspen.common.network.Codec
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, SteppedDurableTask,
  TaskExecutor}

import com.google.protobuf.ByteString

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.{Success, Try}

/** DeleteBucket's second half, enrolled in the gateway's task executor by the transaction that marks the bucket
  * deleting (`BucketRegistry.delete`). Its state: the gateway's id, the bucket's name and creation id, and the id of
  * the request that marked it. Settings such as the read deadline come from the gateway, found through
  * `Gateway.lookup`.
  *
  * Three steps, each committed with the task's step key under its `KeyRevision` (the pin):
  *  1. inspect: a settled read of the record. Absent or of another creation id, the deletion already finished.
  *     Otherwise a settled scan of the index tree for an entry that is not a tombstone, a delete marker included, and
  *     of the versions tree for any at all. With Object Lock on, a root of either that does not decode counts as an
  *     entry found. The mark came first, so every content write either committed before it, and
  *     the scan sees it, or fails on the state key (the bucket guard)
  *  1. settle uploads: no entry found -> for every completed upload whose tombstone is left, its part records
  *     deleted and the free of what its object did not take queued (`CleanupHandlers.queueParts`), as the upload's
  *     `FreeUploadRemainder` frees it, which may not have run and may run meanwhile. An object's tree names its parts'
  *     own segments, and a copy in another bucket shares the tree, so FreeBucket, which frees every part record's
  *     segments, must find none of a completed upload. The mark came first, so no Complete can commit any more. This
  *     step's own transaction writes only the step key. A failure, as when a remainder deletes the same records, runs
  *     the step again. A record that does not parse never keeps the bucket: a damaged upload record counts as a
  *     completed one whose object took every part, and a damaged part record is deleted, what it named leaked. Nor
  *     does data that cannot be freed: this step reads none of it
  *  1. finish (nothing, if the bucket no longer carries this task's mark, which every step that decides checks: see
  *     `mayProceed`): an entry found -> the state key back to live, under its `KeyRevision`, and the result
  *     BucketNotEmpty; none -> the registry key deleted at the revision read (settled) and a FreeBucket entry, naming
  *     the record's trees, state object and settings object as that revision holds them, queued in the gateway's
  *     cleanup queue, due `freeBucketDelay` from now
  *
  * Hosts load the type with the rest of `StaticTypeRegistry` but never run it: only a gateway's executor enrolls it
  */
object BucketDeletionTask extends DurableTaskFactory:
  val typeUUID: UUID = UUID.fromString("bda18159-2b84-4901-9934-c2d3fea930f3")

  /** How long after the record's removal its FreeBucket entry falls due. A drainer frees the bucket's state and
    * settings objects and trees, and `BucketRegistry.prepareGuardLive` reads the record, then the state object: a
    * settled read in flight when the record went (its deadline is 10 s) may still read them. Freeing waits past any
    * such read, so a drainer that honours due times is safe by construction. The entry falls due after
    * `freeBucketDelay`, which is at least this
    */
  val FreeBucketDelay: FiniteDuration = 60.seconds

  /** How long after the record's removal `gateway`'s FreeBucket entry falls due: `FreeBucketDelay`, or the data grace
    * period if longer. The segments completed uploads' objects took do not depend on it: the deletion settled those
    * uploads, so FreeBucket meets no part record of them, and each object's own free, a grace period after its delete,
    * frees its data. The grace period is for an object entry left in the index (there should be none), whose data
    * FreeBucket then frees no earlier than a DELETE would
    */
  def freeBucketDelay(gateway: Gateway): FiniteDuration = FreeBucketDelay.max(gateway.config.dataGracePeriod)

  /** How many keys one page of the emptiness scan of the index, or of the walk over the upload records, reads, each
    * page through a freshly built settled tree
    */
  val ScanPage = 1000

  // The task's state keys
  private val GatewayKey = "gateway"
  private val NameKey = "name"
  private val CreationKey = "creation"
  private val RequestKey = "request"
  /** What `inspect` found: one of the outcomes below */
  private val OutcomeKey = "outcome"

  private val Gone = "gone"
  private val Empty = "empty"
  private val NotEmpty = "not-empty"
  /** The bucket no longer carries this task's mark: it is live again, or another request's to delete */
  private val Overtaken = "overtaken"

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    val (_, initial) = Codec.decodeSteppedDurableTaskState(state(SteppedDurableTask.StepStateKey).value.bytes)
    val gatewayId = byte2uuid(initial(GatewayKey))
    Gateway.lookup(gatewayId) match
      case Some(gateway) =>
        val task = new BucketDeletionTask(pointer, gateway, new String(initial(NameKey), UTF_8))
        gateway.trackDeletion(byte2uuid(initial(RequestKey)), task.completed)
        task
      case None => new NotStarted(pointer, gatewayId)

  /** Enrolls the deletion of the bucket `name`, whose record is `record`, marked by the request `requestId`, in
    * `gateway`'s executor. The inner future completes with the task: BucketNotEmpty as its result if it refused
    */
  def prepare(gateway: Gateway, name: String, record: BucketRecord, requestId: UUID)
             (using Transaction): Future[Future[Option[AnyRef]]] =
    val (key, value) = SteppedDurableTask.getInitialContent(Map(
      GatewayKey -> uuid2byte(gateway.id),
      NameKey -> name.getBytes(UTF_8),
      CreationKey -> record.creationId.toByteArray,
      RequestKey -> uuid2byte(requestId)))
    gateway.executor.prepareTask(BucketDeletionTask, List(key -> value.bytes))

  /** The state that marks a bucket deleting by `requestId` */
  def deleting(requestId: UUID): BucketState =
    BucketState().withDeleting(BucketState.Deleting(ByteString.copyFrom(uuid2byte(requestId))))

  /** A task of a gateway not started in this process: it runs nothing and stays enrolled for the gateway's next start,
    * which resumes it. Reached by a restart within one process (tests); a process starts its gateway before resuming
    * the gateway's tasks. For tasks of every type
    */
  private[amoebas3] class NotStarted(val taskPointer: DurableTaskPointer, gatewayId: UUID) extends DurableTask:
    val completed: Future[Option[AnyRef]] = Future.failed(GatewayNotStarted(gatewayId))

/** A task of `gateway`, which tracks it while it runs and remembers the bucket `bucketName` as deleted: when the finish
  * step prepares the record's removal (see `remove`), and again on completion when the task removed it or found it
  * gone (a resumed task, or a step re-run after an unknown outcome). Its completion comes after that, so a request
  * that waited for it finds the name remembered
  */
class BucketDeletionTask private (taskPointer: DurableTaskPointer, gateway: Gateway, bucketName: String)
  extends SteppedDurableTask(taskPointer, gateway.service.client):

  import BucketDeletionTask.*

  private val buckets = new BucketRegistry(gateway.service)
  private val handlers = new CleanupHandlers(gateway, buckets)

  // No result: the outcome was Empty or Gone
  override val completed: Future[Option[AnyRef]] =
    super.completed
      .transformWith(outcome => gateway.beforeDeletionCompletes(bucketName).transform(_ => outcome))
      .andThen:
        case Success(None) => gateway.rememberDeleted(bucketName)

  private type State = Map[String, Array[Byte]]

  private def name(state: State): String = new String(state(NameKey), UTF_8)

  /** The record of the bucket this task deletes, read settled with its revision, if it is still in the registry */
  private def ownRecord(state: State): Future[Option[(BucketRecord, ObjectRevision)]] =
    gateway.service.tree(ServiceTree.Buckets).get(Buckets.registryKey(name(state))).map:
      _.map(vs => (BucketRecord.parseFrom(vs.value.bytes), vs.revision))
        .filter((record, _) => record.creationId.toByteArray.sameElements(state(CreationKey)))

  /** Only a tombstone is known not to be an object: a value of no kind, or one that does not parse, counts as one */
  private def isTombstone(vs: ValueState): Boolean =
    Try(IndexValue.parseFrom(vs.value.bytes)).toOption.exists(_.value.isTombstone)

  /** Whether this task may go on deleting a bucket whose state is `bucketState`: it holds the task's mark, or is
    * damaged or lost. A mark that was damaged may have been marked over by another request, whose task may have made
    * the bucket live again, and in use, since: then this task must leave it alone
    */
  private def mayProceed(state: State, bucketState: BucketState): Boolean =
    bucketState == deleting(byte2uuid(state(RequestKey))) || Buckets.isDamaged(bucketState)

  private def inspect(tx: Transaction, state: State, stepRevision: ObjectRevision): Future[State] =
    ownRecord(state).flatMap:
      case None => Future.successful(Gone)
      case Some((record, _)) =>
        buckets.readStateAt(record).flatMap: (bucketState, _) =>
          if !mayProceed(state, bucketState) then Future.successful(Overtaken)
          else holdsVersion(name(state), record).map(found => if found then NotEmpty else Empty)
    .map(outcome => state + (OutcomeKey -> outcome.getBytes(UTF_8)))

  /** Whether the bucket holds an object or any other version. If the index holds none the versions tree does not
    * either, unless there was damage: the versions under a key without a current one are not listed, but can be read
    * and deleted by their ids, and an administrator may bring them back, so they must not go. The versions tree is read
    * only if the record, read after the mark, says that it has a node, so a bucket that never kept versions costs no
    * read. A root that does not decode, of either tree, reads as an empty tree and does not keep the bucket: what it
    * led to after all is leaked, not freed. But with Object Lock on it does (`hidesLocked`)
    */
  private def holdsVersion(name: String, record: BucketRecord): Future[Boolean] =
    val client = gateway.service.client
    val versioned = Try(Root(client, record.versionsRoot.toByteArray)).toOption.exists(_.orootObject.isDefined)
    if hidesLocked(record) then
      scribe.error(s"Bucket $name has Object Lock, and the root of its index or versions tree is damaged: it is not " +
        "deleted, as it may hold locked versions (bucket-delete-damaged removes it)")
      Future.successful(true)
    else
      holdsObject(name, record).flatMap: found =>
        if found || !versioned then
          Future.successful(found)
        else
          @volatile var archived = false
          def visit(node: KeyValueListNode, key: Key, vs: ValueState): Future[Unit] =
            archived = true
            Future.unit
          buckets.versionsTree(name, record, deadlinePerRead = true).foreach(visit, () => archived).map(_ => archived)

  /** Whether the bucket has Object Lock and the root of its index or versions tree does not decode: nobody can tell
    * then which locked versions it holds. Costs no read
    */
  private def hidesLocked(record: BucketRecord): Boolean =
    BucketLocks.isOn(record) && (buckets.lacksVersions(record) ||
      RootField.BucketIndex.read(Value(record.toByteArray), gateway.service.client).isEmpty)

  /** Whether the bucket's index holds an entry that is not a tombstone, from a scan in pages of `ScanPage` keys. Each
    * page reads through a tree built for it, as a settled tree's read deadline starts when it is built, so no one
    * deadline covers the whole index. A page starts at the last key of the one before, which it skips. Each page waits
    * for the gateway's `beforeScanPage` (a test seam)
    */
  private def holdsObject(name: String, record: BucketRecord): Future[Boolean] =
    def page(after: Option[Key]): Future[Boolean] =
      @volatile var found = false
      @volatile var seen = 0
      @volatile var last = after
      def visit(node: KeyValueListNode, key: Key, vs: ValueState): Future[Unit] =
        if !after.contains(key) then
          seen += 1
          last = Some(key)
          if !isTombstone(vs) then
            found = true
        Future.unit
      val stop = () => found || seen >= ScanPage
      gateway.beforeScanPage(name).flatMap: _ =>
        val index = buckets.indexTree(name, record)
        after match
          case None => index.foreach(visit, stop)
          case Some(key) => index.foreachFrom(key, visit, stop)
      .flatMap: _ =>
        if found then Future.successful(true)
        else if seen < ScanPage then Future.successful(false)
        else page(last)
    page(None)

  private def settleUploads(tx: Transaction, state: State, stepRevision: ObjectRevision): Future[State] =
    val done = new String(state(OutcomeKey), UTF_8) match
      case Empty =>
        ownRecord(state).flatMap:
          case None => Future.unit
          case Some((record, _)) => settleCompleted(name(state), record, None)
      case _ => Future.unit
    done.map(_ => state)

  /** Settles the completed uploads whose records come after `after`, a page of `ScanPage` upload records at a time, in
    * transactions of their own (`CleanupHandlers.queueParts`). Each upload waits for the gateway's
    * `beforeSettlingUpload` (a test seam)
    */
  private def settleCompleted(name: String, record: BucketRecord, after: Option[Key]): Future[Unit] =
    def settledTree() = buckets.uploadsTree(name, record, deadlinePerRead = true)
    UploadRecords.completedUploads(settledTree(), after, ScanPage).flatMap: (completed, last) =>
      val settled = completed.foldLeft(Future.unit):
        case (done, (id, taken)) =>
          for
            _ <- done
            _ <- gateway.beforeSettlingUpload(name)
            _ <- handlers.queueParts(buckets.uploadsTree(name, record, settled = false), id, taken,
              walk = settledTree())
          yield ()
      settled.flatMap: _ =>
        last.fold(Future.unit)(key => settleCompleted(name, record, Some(key)))

  private def finish(tx: Transaction, state: State, stepRevision: ObjectRevision): Future[State] =
    given Transaction = tx
    new String(state(OutcomeKey), UTF_8) match
      case NotEmpty => restoreLive(state).map(_ => state)
      case Empty =>
        remove(state).map: mayRemove =>
          if mayRemove then state else state + (OutcomeKey -> Overtaken.getBytes(UTF_8))
      case _ => Future.successful(state)

  /** The state key back to live, if it still holds this task's mark, or holds a damaged state. A bucket without a
    * state object stays without: content writes fail, but it can still be emptied and deleted
    */
  private def restoreLive(state: State)(using Transaction): Future[Unit] =
    ownRecord(state).flatMap:
      case None => Future.unit
      case Some((record, _)) =>
        buckets.readStateAt(record).map: (bucketState, at) =>
          if mayProceed(state, bucketState) then
            Buckets.prepareSetStateAt(record, BucketState().withLive(BucketState.Live()), at)

  /** The registry key deleted at the revision read, and the bucket's trees, state object and settings object queued
    * for freeing. The state is guarded as read, so the bucket goes only while it is still this task's to delete
    * (`mayProceed`); otherwise this stages nothing and answers false. The record's revision would not tell: a bucket
    * made live again, and written to, may keep its record as it was.
    *
    * The name is remembered as deleted here, before the commit: a retry that finds no record then answers success
    * however soon after the commit it reads, before this client hears of the commit or the task completes. Early is
    * safe for a request that finds no record: while this task's mark is on the bucket nothing
    * else removes its record, so the record is gone only once this transaction (or an earlier attempt of this step
    * reported TransactionOutcomeUnknown) committed. A transaction that does not commit leaves the record, and the step
    * runs again until one does, or finds the bucket no longer its to delete and forgets the name. In between, a request
    * that finds the record with another's mark may be answered success early
    */
  private def remove(state: State)(using Transaction): Future[Boolean] =
    ownRecord(state).flatMap:
      case None => Future.successful(true)
      case Some((record, revision)) =>
        buckets.readStateAt(record).flatMap: (bucketState, at) =>
          if mayProceed(state, bucketState) then
            Buckets.prepareGuardStateAt(record, at)
            prepareRemoval(state, record, revision).map(_ => true)
          else
            // An attempt of this step that aborted may have remembered it
            gateway.forgetDeleted(bucketName)
            Future.successful(false)

  /** Stages `remove`'s writes */
  private def prepareRemoval(state: State, record: BucketRecord, revision: ObjectRevision)
                            (using Transaction): Future[Unit] =
    val free = CleanupEntry.FreeBucket(record.indexRoot, record.uploadsRoot, record.stateObject,
      record.settingsObject, record.versionsRoot)
    for
      _ <- gateway.service.tree(ServiceTree.Buckets, settled = false).prepareUpdates(Nil, Nil,
        deletesAtRevision = List(Buckets.registryKey(name(state)) -> revision))
      _ <- gateway.prepareQueue(CleanupEntry(CleanupEntry.Entry.FreeBucket(free)),
        System.currentTimeMillis() + freeBucketDelay(gateway).toMillis)
    yield
      gateway.rememberDeleted(bucketName)

  override def resultFromState(state: State): Option[AnyRef] =
    state.get(OutcomeKey).map(new String(_, UTF_8)) match
      case Some(NotEmpty) => Some(S3Error.BucketNotEmpty(name(state)))
      case Some(Overtaken) => Some(S3Error.OperationAborted())
      case _ => None

  val steps: Array[(Transaction, State, ObjectRevision) => Future[State]] = Array(inspect, settleUploads, finish)
