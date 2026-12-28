package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.cleanup.{Frees, TreeFrees}
import io.github.aspen_ddp.amoebas3.codec.GatewayStamp
import io.github.aspen_ddp.amoebas3.repack.WaitingList
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.amoebas3.tree.PerReadSettledReader
import io.github.aspen_ddp.aspen.client.{FatalReadError, KeyValueObjectState, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, KeyNotAtRevision, Root, TierCache,
  TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Delete, Key, KeyValueObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{DurationInt, DurationLong, FiniteDuration}
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** What a gateway has left to do: the entries of its cleanup queue, of its in-flight tree (tombstones included) and of
  * its waiting list, and the tasks its executor object holds
  */
final case class GatewayWork(queued: Long, inFlight: Long, waiting: Long, tasks: Long):
  def isEmpty: Boolean = queued == 0 && inFlight == 0 && waiting == 0 && tasks == 0

/** Gateway `id` has `work` left, so it is not removed */
case class GatewayHasWork(id: UUID, work: GatewayWork)
  extends Exception(s"Gateway $id is not removed, as it has work left: ${work.queued} cleanup queue entries, " +
    s"${work.inFlight} in-flight entries, ${work.waiting} waiting rewrites and ${work.tasks} tasks. A running " +
    "gateway of the service will finish them, within about three data grace periods after a multipart upload (45 " +
    "minutes by default); start one if none runs. Then remove it again")

/** The service has no gateway of this name or id */
case class NoSuchGateway(nameOrId: String) extends Exception(s"No gateway $nameOrId")

/** The removal of gateway `id` lost the gateway's stamp, so the gateway is not removed */
case class GatewayReturned(id: UUID)
  extends Exception(s"Gateway $id is not removed: it returned, or another process began to look after it, or this " +
    "one could not write its stamp in time")

/** Gateway `id` cannot be removed, as what it consists of cannot be read */
case class GatewayDamaged(id: UUID, why: String) extends Exception(s"Gateway $id cannot be removed: $why")

/** The removal of gateway `id` failed with `cause` after a commit of unknown outcome: the gateway may have been
  * removed, or may still be
  */
case class GatewayRemovalUncertain(id: UUID, cause: Throwable)
  extends Exception(s"Gateway $id may have been removed, or may still be: check with gateway-list, and if it is " +
    s"there, remove it again. The storage system did not say whether the removal took effect, and then: $cause", cause)

object GatewayRemoval:
  /** What the removal read of the gateway's state object, at `pointer`, and of its entry in the registry */
  private final case class Loaded(pointer: KeyValueObjectPointer, registryRevision: ObjectRevision,
                                  contents: KeyValueObjectState, stamp: Option[(GatewayStamp, ObjectRevision)],
                                  state: Gateway.State):
    def stampRevision: Option[ObjectRevision] = stamp.map(_._2)

    def underCaretaker: Boolean = stamp.exists(s => Liveness.caretakerOf(s._1).isDefined)

  /** All of a gateway: `Loaded`, its work, the executor object's revision, its task objects, and the encoded roots of
    * its three trees
    */
  private final case class Inspected(loaded: Loaded, work: GatewayWork, executorRevision: ObjectRevision,
                                     tasks: List[KeyValueObjectPointer], roots: List[Array[Byte]])

/** Retires the gateway `id` of `service` for good, if it is not running and has no work left:
  *
  * 1. It counts the gateway's work, and refuses if there is any
  * 2. It takes the gateway's stamp as a caretaker does, naming a random id: a caretaker's stamp at once, any other
  *    after a watch of two of the longer of `stampInterval` and the interval the stamp records. It keeps stamping for
  *    the settle period, by whose end every other process that ran the gateway's work has stopped, and does none itself
  * 3. One transaction, which requires that the stamp is still this process's and that no task was enrolled since the
  *    count made just before, removes the gateway from the registry and its name from the name registry, and empties
  *    its state object
  * 4. It frees the gateway's objects. That comes after, as a transaction cannot both require keys of an object and
  *    change the object's refcount. A crash in between leaks them
  *
  * Until 3 commits nothing but the stamp was changed, whatever fails, and what was started in this process is stopped.
  * A caretaker then takes the gateway up again, and so may another removal. An entry that a process frozen for longer
  * than the settle period adds to a queue between the last count and the commit is lost: that leaks space or leaves a
  * tombstone, and never frees data in use.
  *
  * `startGateway` starts the gateway in this process; it must neither register it nor resume its tasks
  */
final class GatewayRemoval private[amoebas3] (service: Service,
                                              id: UUID,
                                              stampInterval: FiniteDuration,
                                              startGateway: GatewayConfig => Future[Gateway]):
  import GatewayRemoval.*

  def this(service: Service, id: UUID, stampInterval: FiniteDuration = 5.seconds) =
    this(service, id, stampInterval, Caretaker.startExisting(service.client, _))

  private val client = service.client

  private given ExecutionContext = client.clientContext

  /** What the stamps of this removal name as the gateway's caretaker: no gateway */
  private val caretaker = UUID.randomUUID()

  /** A test seam: each attempt of the final transaction waits for it, after its count */
  @volatile private[amoebas3] var beforeCommit: () => Future[Unit] = () => Future.unit

  /** A test seam: called once the final transaction committed; a failure of it is the attempt's */
  @volatile private[amoebas3] var afterCommit: () => Future[Unit] = () => Future.unit

  /** A test seam: each count of the gateway's work waits for it; a failure of it is a failed read */
  @volatile private[amoebas3] var beforeInspect: () => Future[Unit] = () => Future.unit

  /** A test seam: called before each tree is freed, and before the objects are; a failure of it is a failure to free
    * that tree, or the objects
    */
  @volatile private[amoebas3] var beforeFree: () => Future[Unit] = () => Future.unit

  /** How long `run` waits for the gateway's objects to be freed. Tests shorten it */
  @volatile private[amoebas3] var freeLimit: FiniteDuration = 2.minutes

  @volatile private var left = false

  /** Whether `run`, which succeeded, could not free every object of the gateway, or not in `freeLimit`: some small
    * ones may be left behind
    */
  def mayHaveLeft: Boolean = left

  /** Removes the gateway. Succeeds also if another removal finishes it meanwhile, and if its objects cannot be freed
    * once it is removed (`mayHaveLeft`). Fails with GatewayRemovalUncertain if the gateway may have been removed, or
    * may still be: a commit had an unknown outcome, and what followed did not settle it. Any other failure means that
    * the gateway is not removed:
    *  - NoSuchGateway if it is not registered
    *  - GatewayHasWork if work is left, or was added while this ran
    *  - GatewayRunning if its own process stamped it during the watch
    *  - GatewayReturned if this process lost the stamp after it took it
    *  - GatewayDamaged if an object of it is lost or does not parse
    *
    * A collision, or an unknown outcome, of the final transaction is tried again without limit. So is the first stamp:
    * while the state object cannot be read or written then, this waits
    */
  def run(): Future[Unit] =
    registered().flatMap:
      case None => Future.failed(NoSuchGateway(id.toString))
      case Some((stateObject, _)) =>
        inspect(stateObject).flatMap:
          case None => Future.unit
          case Some(found) if !found.work.isEmpty => Future.failed(GatewayHasWork(id, found.work))
          case Some(_) =>
            holdStamp(stateObject).flatMap:
              case None => Future.unit
              case Some(processId) => unregister(stateObject, processId).flatMap(_.fold(Future.unit)(free))

  /** The gateway's state object and the revision of its registry entry, by a settled read */
  private def registered(): Future[Option[(KeyValueObjectPointer, ObjectRevision)]] =
    Gateway.registration(service, id)

  /** The revision of the registry entry of the gateway whose state object is `stateObject`; None if it was removed */
  private def registryRevision(stateObject: KeyValueObjectPointer): Future[Option[ObjectRevision]] =
    registered().map(_.collect { case (pointer, revision) if pointer.id == stateObject.id => revision })

  /** None if the gateway was removed, which explains the failure `err` of something that needs it; else `err`, or
    * GatewayDamaged for a lost object
    */
  private def noneIfRemoved(stateObject: KeyValueObjectPointer, err: Throwable): Future[Option[Nothing]] =
    registryRevision(stateObject).flatMap:
      case None => Future.successful(None)
      case Some(_) =>
        Future.failed:
          err match
            case lost: FatalReadError => GatewayDamaged(id, s"an object of it is lost or cannot be read: $lost")
            case _ => err

  /** `read`, which reads the gateway whose state object is `stateObject`; None if the gateway was removed: it is not
    * registered, or was registered anew since. A read that fails looks for that first, as the removal of a gateway,
    * this one's own of unknown outcome included, may commit under it
    */
  private def unlessRemoved[T](stateObject: KeyValueObjectPointer)(read: ObjectRevision => Future[T])
      : Future[Option[T]] =
    registryRevision(stateObject).flatMap:
      case None => Future.successful(None)
      case Some(revision) =>
        Future.delegate(read(revision)).map(Some(_)).recoverWith:
          case NonFatal(err) => noneIfRemoved(stateObject, err)

  /** The state object, by a settled read */
  private def load(stateObject: KeyValueObjectPointer, registryRevision: ObjectRevision): Future[Loaded] =
    settledReader.read(stateObject).map: contents =>
      decoded("its state object"):
        val stamp = contents.contents.get(Gateway.StampKey)
          .map(vs => (GatewayStamp.parseFrom(vs.value.bytes), vs.revision))
        Loaded(stateObject, registryRevision, contents, stamp, Gateway.stateIn(id, contents))

  /** What the gateway consists of and has left to do, by settled reads and walks; None if it was removed */
  private def inspect(stateObject: KeyValueObjectPointer): Future[Option[Inspected]] =
    unlessRemoved(stateObject): registryRevision =>
      for
        _ <- beforeInspect()
        loaded <- load(stateObject, registryRevision)
        waitingList <- settledReader.read(loaded.state.waitingList)
        roots = List(rootIn(loaded.contents, Gateway.cleanupQueueKey(0)), rootIn(loaded.contents, Gateway.InFlightKey),
          rootIn(waitingList, WaitingList.RootKey))
        queued <- length(stateTree(stateObject, Gateway.cleanupQueueKey(0)))
        inFlight <- length(stateTree(stateObject, Gateway.InFlightKey))
        waiting <- length(WaitingList.tree(client, loaded.state.waitingList, Some(settledReader)))
        executor <- settledReader.read(loaded.state.executorObject)
        tasks = decoded("its executor object"):
          executor.contents.values.map(vs => KeyValueObjectPointer(vs.value.bytes)).toList
        taskStates <- Future.traverse(tasks)(settledReader.read(_))
      yield
        val pending = taskStates.count(_.contents.contains(SimpleTaskExecutor.TaskTypeKey))
        Inspected(loaded, GatewayWork(queued, inFlight, waiting, pending), executor.revision, tasks, roots)

  /** Each read through it waits up to the service's read deadline */
  private val settledReader = new PerReadSettledReader(client, service.readDeadline)

  private def stateTree(stateObject: KeyValueObjectPointer, key: Key): TieredKeyValueList =
    new TieredKeyValueList(client,
      new KVObjectRootManager(client, key, stateObject, TierCache.default(), Some(settledReader)))

  private def length(tree: TieredKeyValueList): Future[Long] =
    tree.foldLeft(0L)((count, contents) => count + contents.size)

  /** The encoded root that `holder` keeps under `key`, which must parse */
  private def rootIn(holder: KeyValueObjectState, key: Key): Array[Byte] =
    decoded("the root of a tree of it"):
      val bytes = holder.contents(key).value.bytes
      Root(client, bytes)
      bytes

  /** `f`, which decodes `what`; GatewayDamaged if it fails */
  private def decoded[T](what: String)(f: => T): T =
    try f
    catch case NonFatal(err) =>
      scribe.warn(s"Gateway $id: $what does not parse", err)
      throw GatewayDamaged(id, s"$what is damaged")

  /** Takes the gateway's stamp, once nothing else shows that its own process runs, and holds it for the settle period,
    * with the gateway started in this process for that time only. Answers the process id its stamps carry; None if the
    * gateway was removed. A stamp written by another process before the first of this one is judged anew
    */
  private def holdStamp(stateObject: KeyValueObjectPointer): Future[Option[UUID]] =
    stampToReplace(stateObject).flatMap:
      case None => Future.successful(None)
      case Some(over) =>
        val config = GatewayConfig(service.name, id, readDeadline = service.readDeadline, stampInterval = stampInterval)
        Future.delegate(startGateway(config)).map(Some(_)).recoverWith:
          case NonFatal(err) => noneIfRemoved(stateObject, err)
        .flatMap:
          case None => Future.successful(None)
          case Some(gateway) =>
            settle(gateway, over).map(Some(_)).recoverWith:
              case _: GatewayRemoved => Future.successful(None)
              case _: StampMoved => holdStamp(stateObject)

  /** The revision of the stamp to write over (none: there is no stamp): a caretaker's as found, any other once it stood
    * still during the watch. None if the gateway was removed. Fails GatewayRunning if the gateway's own process wrote
    * it during the watch
    */
  private def stampToReplace(stateObject: KeyValueObjectPointer): Future[Option[Option[ObjectRevision]]] =
    def look(): Future[Option[Loaded]] = unlessRemoved(stateObject)(load(stateObject, _))
    look().flatMap:
      case Some(found) if !found.underCaretaker =>
        val interval = found.stamp.fold(stampInterval)(s => stampInterval.max(s._1.intervalMillis.millis))
        client.after(interval * 2).flatMap(_ => look()).map: later =>
          later.map: now =>
            if now.stampRevision != found.stampRevision && !now.underCaretaker then
              throw GatewayRunning(id)
            now.stampRevision
      case found => Future.successful(found.map(_.stampRevision))

  /** Stamps `gateway` over the stamp at `over` for the settle period, then stops it, whatever the outcome. Answers the
    * process id of the stamps. Fails as `Liveness.start` does for a caretaker, or GatewayReturned if the stamp is lost
    * or the gateway stopped: `Liveness` then never says that it settled
    */
  private def settle(gateway: Gateway, over: Option[ObjectRevision]): Future[UUID] =
    val settled = Promise[Unit]()
    def lost(): Unit = settled.tryFailure(GatewayReturned(id))
    gateway.onStop(() => lost())
    Future.delegate:
      val liveness = new Liveness(gateway, StampRole.Caretaker(caretaker, over), why =>
        scribe.info(s"The removal of gateway $id lost its stamp: $why")
        lost())
      liveness.start(() => settled.trySuccess(())).failed.foreach(settled.tryFailure)
      settled.future.map(_ => liveness.processId)
    .transform: outcome =>
      gateway.stop()
      outcome

  /** Removes the gateway from both registries and empties its state object, in one transaction. Answers what the
    * gateway consisted of, to be freed; None if it was found removed, and not by this call.
    *
    * Each attempt inspects the gateway anew. It fails GatewayReturned unless the stamp is of the process `processId`,
    * whose last stamp may still commit after it stopped stamping and move the stamp's revision, and GatewayHasWork if
    * there is work. The transaction then requires, and all of it is what the attempt found:
    *  - every key of the state object at its revision, and deletes them. The stamp is one of them, so no other process
    *    has stamped, and these deletes are pins. The roots of the queue and the in-flight tree are too
    *  - the registry entry, which it deletes, and the name's, at their revisions
    *  - the executor object's revision, so no task object was added to it, and no task in any of its task objects
    *
    * An attempt that finds the gateway removed after one of unknown outcome was preceded by this call's own commit. One
    * that fails after it fails GatewayRemovalUncertain, as the uncertain one may have committed or still may, unless
    * what it found is the opposite of what that one required: another process's stamp, or a task
    */
  private def unregister(stateObject: KeyValueObjectPointer, processId: UUID): Future[Option[Inspected]] =
    val retry = StopRetrying.collisionRetry()
    @volatile var attempted: Option[Inspected] = None
    val onFailure: Throwable => Future[Unit] =
      // The name's entry changed between its read and the plan of its delete: an aborted attempt
      case _: KeyNotAtRevision => Future.unit
      case err => retry.onFailure(err)
    client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("gateway.remove")(onFailure)):
      inspect(stateObject).flatMap:
        case None => Future.successful(if retry.mayHaveCommitted then attempted else None)
        case Some(found) if !found.loaded.stamp.exists(s => Liveness.processOf(s._1).contains(processId)) =>
          Future.failed(GatewayReturned(id))
        case Some(found) if !found.work.isEmpty => Future.failed(GatewayHasWork(id, found.work))
        case Some(found) =>
          for
            _ <- beforeCommit()
            name <- GatewayNames.list(service).map(_.collectFirst { case (name, `id`) => name })
            _ = attempted = Some(found)
            _ <- client.transact(tx => prepareUnregister(found, name)(using tx))
            _ <- afterCommit()
          yield Some(found)
    .recoverWith:
      case NonFatal(err) =>
        val excludesCommit = err match
          case _: GatewayReturned => true
          case GatewayHasWork(_, work) => work.tasks > 0
          case _ => false
        Future.failed:
          if retry.mayHaveCommitted && !excludesCommit then
            GatewayRemovalUncertain(id, err)
          else
            err

  private def prepareUnregister(found: Inspected, name: Option[String])(using tx: Transaction): Future[Unit] =
    val held = found.loaded.contents.contents
    tx.update(found.loaded.pointer, None, None,
      held.map((key, vs) => KeyValueUpdate.KeyRevision(key, vs.revision)).toList, held.keys.map(Delete(_)).toList)
    tx.sharedLockRevision(found.loaded.state.executorObject, found.executorRevision)
    found.tasks.foreach: task =>
      tx.guardKeys(task, None, List(SharedKeyGuard.Item.Absent(SimpleTaskExecutor.TaskTypeKey)))
    for
      _ <- service.tree(ServiceTree.Gateways, settled = false)
        .prepareUpdates(Nil, Nil, deletesAtRevision = List(Gateway.registryKey(id) -> found.loaded.registryRevision))
      _ <- name.fold(Future.unit)(client.prepareUnregisterId(GatewayNames.namespace(service.id), _, id))
    yield ()

  /** Frees every object of the removed gateway: the nodes of its trees, which are empty, then the objects its state
    * object named and itself. Never fails: what cannot be freed is logged, and left (`mayHaveLeft`). So is what is not
    * freed within `freeLimit`, as the deletion of a tree reads a node again for as long as it cannot be read; the frees
    * then go on for as long as the process does
    */
  private def free(removed: Inspected): Future[Unit] =
    val state = removed.loaded.state
    val objects = removed.loaded.pointer :: state.waitingList :: state.executorObject :: removed.tasks

    def attempt(f: => Future[Unit]): Future[Unit] =
      Future.delegate(beforeFree()).flatMap(_ => f).recover:
        case NonFatal(err) =>
          left = true
          scribe.warn(s"Gateway $id is removed, but objects of it could not be freed: $err", err)

    val freed = removed.roots.foldLeft(Future.unit): (done, root) =>
      done.flatMap: _ =>
        attempt(TreeFrees.freeRecordedTree(client, root, service.readDeadline, (_, _) => Future.unit))
    .flatMap(_ => attempt(Frees.free(client, objects)))

    val overdue = client.after(freeLimit).map: _ =>
      if !freed.isCompleted then
        left = true
        scribe.warn(s"Gateway $id is removed, but its objects were not all freed within $freeLimit")
    Future.firstCompletedOf(List(freed, overdue))
