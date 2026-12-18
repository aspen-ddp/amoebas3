package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, BucketState, CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayNotStarted}
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, Transaction}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.KeyValueListNode
import io.github.aspen_ddp.aspen.common.network.Codec
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, SteppedDurableTask,
  TaskExecutor}

import com.google.protobuf.ByteString

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.Try

/** DeleteBucket's second half, enrolled in the gateway's task executor by the transaction that marks the bucket
  * deleting (`BucketRegistry.delete`). Its state: the gateway's id, the bucket's name and creation id, and the id of
  * the request that marked it. Settings such as the read deadline come from the gateway, found through
  * `Gateway.lookup`.
  *
  * Two steps, each committed with the task's step key under its `KeyRevision` (the pin):
  *  1. inspect: a settled read of the record. Absent or of another creation id, the deletion already finished.
  *     Otherwise a settled scan of the index tree for an entry that is not a tombstone. The mark came first, so every
  *     content write either committed before it, and the scan sees it, or fails on the state key (the bucket guard)
  *  1. finish: an entry found -> the state key back to live, under its `KeyRevision`, and the result BucketNotEmpty;
  *     none -> the registry key deleted at the revision read (settled) and a FreeBucket entry, naming the record's
  *     trees and state object as that revision holds them, queued in the gateway's cleanup queue, due
  *     `FreeBucketDelay` from now
  *
  * Hosts load the type with the rest of `StaticTypeRegistry` but never run it: only a gateway's executor enrolls it
  */
object BucketDeletionTask extends DurableTaskFactory:
  val typeUUID: UUID = UUID.fromString("bda18159-2b84-4901-9934-c2d3fea930f3")

  /** How long after the record's removal its FreeBucket entry falls due. A drainer frees the bucket's state object and
    * trees, and `BucketRegistry.prepareGuardLive` reads the record, then the state object: a settled read in flight
    * when the record went (its deadline is 10 s) may still read them. Freeing waits past any such read, so a drainer
    * that honours due times is safe by construction
    */
  val FreeBucketDelay: FiniteDuration = 60.seconds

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

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    val (_, initial) = Codec.decodeSteppedDurableTaskState(state(SteppedDurableTask.StepStateKey).value.bytes)
    val gatewayId = byte2uuid(initial(GatewayKey))
    Gateway.lookup(gatewayId) match
      case Some(gateway) => new BucketDeletionTask(pointer, gateway)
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
    * the gateway's tasks
    */
  private class NotStarted(val taskPointer: DurableTaskPointer, gatewayId: UUID) extends DurableTask:
    val completed: Future[Option[AnyRef]] = Future.failed(GatewayNotStarted(gatewayId))

class BucketDeletionTask private (taskPointer: DurableTaskPointer, gateway: Gateway)
  extends SteppedDurableTask(taskPointer, gateway.service.client):

  import BucketDeletionTask.*

  // Lazy: SteppedDurableTask's constructor starts the first step, which may run before this class's body
  private lazy val buckets = new BucketRegistry(gateway.service)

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

  private def inspect(tx: Transaction, state: State, stepRevision: ObjectRevision): Future[State] =
    ownRecord(state).flatMap:
      case None => Future.successful(Gone)
      case Some((record, _)) =>
        @volatile var found = false
        def visit(node: KeyValueListNode, key: Key, vs: ValueState): Future[Unit] =
          if !isTombstone(vs) then
            found = true
          Future.unit
        // Built here: a settled tree's read deadline starts when it is built
        buckets.indexTree(name(state), record).foreach(visit, stopWhen = () => found)
          .map(_ => if found then NotEmpty else Empty)
    .map(outcome => state + (OutcomeKey -> outcome.getBytes(UTF_8)))

  private def finish(tx: Transaction, state: State, stepRevision: ObjectRevision): Future[State] =
    given Transaction = tx
    val done = new String(state(OutcomeKey), UTF_8) match
      case NotEmpty => restoreLive(state)
      case Empty => remove(state)
      case _ => Future.unit
    done.map(_ => state)

  /** The state key back to live, if it still holds this task's mark */
  private def restoreLive(state: State)(using Transaction): Future[Unit] =
    ownRecord(state).flatMap:
      case None => Future.unit
      case Some((record, _)) =>
        buckets.readState(record).map: (bucketState, revision) =>
          if bucketState == deleting(byte2uuid(state(RequestKey))) then
            Buckets.prepareSetState(record, BucketState().withLive(BucketState.Live()), revision)

  /** The registry key deleted at the revision read, and the bucket's trees and state object queued for freeing */
  private def remove(state: State)(using Transaction): Future[Unit] =
    ownRecord(state).flatMap:
      case None => Future.unit
      case Some((record, revision)) =>
        val free = CleanupEntry.FreeBucket(record.indexRoot, record.uploadsRoot, record.stateObject)
        for
          _ <- gateway.service.tree(ServiceTree.Buckets, settled = false).prepareUpdates(Nil, Nil,
            deletesAtRevision = List(Buckets.registryKey(name(state)) -> revision))
          _ <- gateway.prepareQueue(CleanupEntry(CleanupEntry.Entry.FreeBucket(free)),
            System.currentTimeMillis() + FreeBucketDelay.toMillis)
        yield ()

  override def resultFromState(state: State): Option[AnyRef] =
    state.get(OutcomeKey).map(new String(_, UTF_8)) match
      case Some(NotEmpty) => Some(S3Error.BucketNotEmpty(name(state)))
      case _ => None

  val steps: Array[(Transaction, State, ObjectRevision) => Future[State]] = Array(inspect, finish)
