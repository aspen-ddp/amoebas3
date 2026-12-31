package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.codec.CleanupEntry
import io.github.aspen_ddp.amoebas3.repack.WaitingList
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.amoebas3.tree.{FirstNodeRace, PerReadSettledReader}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.BucketAccess
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, ObjectAllocator, ObjectReader, StopRetrying,
  Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, PutRequirement, Root, TKVLInsert, TierCache,
  TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyAlreadyExists, KeyValueObjectPointer,
  ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.SharedKeyGuard
import io.github.aspen_ddp.aspen.common.util.{DaemonThreads, byte2uuid, uuid2byte}
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor

import com.github.benmanes.caffeine.cache.Ticker
import com.github.blemale.scaffeine.Scaffeine

import java.nio.ByteBuffer
import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, RejectedExecutionException, ScheduledThreadPoolExecutor,
  ThreadLocalRandom, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, FiniteDuration}

/** The gateway registry maps a gateway's id to a state object that belongs to another gateway */
case class GatewayStateMismatch(id: UUID, stateObject: KeyValueObjectPointer)
  extends Exception(s"Gateway $id is registered with the state object ${stateObject.id} of another gateway")

/** The gateway's state object lacks the keys every state object holds */
case class GatewayStateMalformed(id: UUID, stateObject: KeyValueObjectPointer)
  extends Exception(s"The state object ${stateObject.id} of gateway $id lacks its id, executor or waiting list")

/** The gateway is already started: in this process, or by another process registering it at the same time. Two
  * processes must never run one gateway: their executors would run on one executor object
  */
case class GatewayAlreadyStarted(id: UUID) extends Exception(s"Gateway $id is already started")

/** A task of the gateway `id` found it not started in this process. The task stays enrolled, for the gateway's next
  * start to resume
  */
case class GatewayNotStarted(id: UUID) extends Exception(s"Gateway $id is not started in this process")

/** One gateway of a service as `Gateway.describe` reports it: its registered name, if any, its id, the age of its
  * liveness stamp by the caller's clock (none: it never stamped), its caretaker, the number of entries in its cleanup
  * queues and the number of objects in its waiting list, whose data waits to be rewritten. The caretaker is the gateway
  * that the stamp says looks after this one, by its registered name, or by its id if it has none; None for a stamp of
  * the gateway's own process, and for no stamp
  */
case class GatewaySummary(name: Option[String], id: UUID, stampAgeMillis: Option[Long], caretaker: Option[String],
                          queueLength: Long, waitingRewrites: Long)

object Gateway:
  // The state object's fixed keys
  private[gateway] val IdKey = Key(1)
  private[amoebas3] val ExecutorKey = Key(2)
  private[gateway] val InFlightKey = Key(4)
  /** The gateway's liveness stamp, a `GatewayStamp` (`Liveness`) */
  private[amoebas3] val StampKey = Key(5)
  /** The pointer of the object holding the gateway's waiting list (`WaitingList`) */
  private val WaitingListKey = Key(6)

  /** How many cleanup queues a gateway has. Fixed: with a lower number later, the entries of the queues above it would
    * be handled by nobody
    */
  private[amoebas3] val CleanupQueues: Int = 16

  /** The key of the root of the cleanup queue `queue`, from 0 */
  private[amoebas3] def cleanupQueueKey(queue: Int): Key = Key(100 + queue)

  /** What a state object names: the executor object and the waiting list's object */
  private[gateway] final case class State(stateObject: KeyValueObjectPointer, executorObject: KeyValueObjectPointer,
                                          waitingList: KeyValueObjectPointer)

  /** The gateways started in this process, by id: task factories find their gateway here */
  private val started = TrieMap.empty[UUID, Gateway]

  /** The ids of the gateways started or starting in this process */
  private val claimed = TrieMap.empty[UUID, Unit]

  /** The due time, in milliseconds, of the cleanup queue's `key`: its first 8 bytes. A key of fewer is
    * IllegalStateException
    */
  private[amoebas3] def dueOf(key: Key): Long =
    if key.bytes.length < 8 then
      throw new IllegalStateException(s"A cleanup queue key has ${key.bytes.length} bytes, fewer than 8")
    ByteBuffer.wrap(key.bytes).getLong

  /** A new key of a cleanup queue or a waiting list, due at `dueMillis`: the due time, 8 bytes big-endian, then a
    * random UUID
    */
  private[amoebas3] def newKeyDue(dueMillis: Long): Key =
    Key(ByteBuffer.allocate(24).putLong(dueMillis).put(uuid2byte(UUID.randomUUID())).array())

  /** How many entries `tree` holds, which is walked whole. By `foreach`, which goes on past a node that a drain removes
    * under it, where `foldLeft` fails
    */
  private[gateway] def entriesIn(tree: TieredKeyValueList)(using ExecutionContext): Future[Long] =
    val count = new AtomicLong(0)
    tree.foreach: (_, _, _) =>
      count.incrementAndGet()
      Future.unit
    .map(_ => count.get)

  /** How many entries the cleanup queues of the gateway hold whose state object is `stateObject`, read through `reader`
    */
  private[gateway] def queuedEntries(client: AspenClient, stateObject: KeyValueObjectPointer, reader: ObjectReader)
                                    (using ExecutionContext): Future[Long] =
    Future.traverse((0 until CleanupQueues).toList): queue =>
      entriesIn(new TieredKeyValueList(client,
        new KVObjectRootManager(client, cleanupQueueKey(queue), stateObject, TierCache.default(), Some(reader))))
    .map(_.sum)

  /** The gateway started in this process with this id */
  def lookup(id: UUID): Option[Gateway] = started.get(id)

  /** Starts the gateway `config` names: loads its service, registers the gateway in it on its first start or loads
    * its state on a later one, opens its task executor, and records it for `lookup`. Only then, and only with
    * `resume`, does the executor resume its pending tasks, whose factories find the gateway through `lookup`. With
    * `resume` false the caller calls `executor.resumeTasks()` when it chooses. Fails GatewayAlreadyStarted if the
    * gateway is started or starting in this process, or another process registers it meanwhile. `ticker` is the clock
    * of the gateway's memory of the buckets it deleted.
    *
    * With `config.gatewayName`, a first start registers the name to the gateway's id in the transaction that registers
    * the gateway, failing GatewayNameTaken if another process registered the name meanwhile; a later start (the load
    * path) does not touch the name, nor check that it is registered to this id. An invalid name fails
    * InvalidGatewayName before any read.
    *
    * With `register` false, for a gateway that must exist (one looked after for another process), an id the registry
    * does not hold fails GatewayRemoved and nothing is written
    */
  def start(client: AspenClient,
            config: GatewayConfig,
            resume: Boolean = true,
            ticker: Ticker = Ticker.systemTicker(),
            register: Boolean = true): Future[Gateway] =
    given ExecutionContext = client.clientContext
    val id = config.gatewayId
    val invalidName = config.gatewayName.flatMap: n =>
      GatewayNames.validate(n).left.toOption.map(why => InvalidGatewayName(n, why))
    if invalidName.isDefined then
      Future.failed(invalidName.get)
    else if claimed.putIfAbsent(id, ()).isDefined then
      Future.failed(GatewayAlreadyStarted(id))
    else
      val starting =
        for
          service <- Service.load(client, config.serviceName, config.readDeadline)
          allocator <- service.indexAllocator
          state <- registerOrLoad(service, allocator, id, config.gatewayName, register)
          executor <- SimpleTaskExecutor(client, allocator, state.executorObject, resume = false)
        yield
          val gateway = new Gateway(service, config, state.stateObject, state.waitingList, executor, ticker)
          started.put(id, gateway)
          if resume then
            executor.resumeTasks()
          gateway
      // Released before the failure reaches the caller, who may start the gateway again at once
      starting.transform: outcome =>
        if outcome.isFailure then
          claimed.remove(id)
        outcome

  /** Every gateway in the registry of `service`, in id order, with its name from `GatewayNames.list`, the age of its
    * stamp by `clock` (never negative), the caretaker the stamp names, by its name in that same list or else its id,
    * the lengths of its cleanup queues in all and of its waiting list, which are walked whole. Read only: no gateway is
    * started, and none need be running in this process
    */
  def describe(service: Service, clock: () => Long): Future[List[GatewaySummary]] =
    given ExecutionContext = service.client.clientContext
    val client = service.client
    val reader = new PerReadSettledReader(client, service.readDeadline)

    def summarize(names: Map[UUID, String])(id: UUID, stateObject: KeyValueObjectPointer): Future[GatewaySummary] =
      for
        stamp <- Liveness.read(service, stateObject)
        state <- load(service, id, stateObject)
        queued <- queuedEntries(client, stateObject, reader)
        waiting <- entriesIn(WaitingList.tree(client, state.waitingList, Some(reader)))
      yield
        val age = stamp.map(s => math.max(0L, clock() - s._1.writtenMillis))
        val caretaker = stamp.flatMap(s => Liveness.caretakerOf(s._1)).map(by => names.getOrElse(by, by.toString))
        GatewaySummary(names.get(id), id, age, caretaker, queued, waiting)

    for
      names <- GatewayNames.list(service).map(_.map((name, id) => id -> name).toMap)
      registered <- registeredGateways(service)
      summaries <- Future.traverse(registered)((id, state) => summarize(names)(id, state))
    yield
      summaries

  /** The registry's (gateway id, state object), in id order */
  private[amoebas3] def registeredGateways(service: Service): Future[List[(UUID, KeyValueObjectPointer)]] =
    given ExecutionContext = service.client.clientContext
    val found = new ConcurrentLinkedQueue[(UUID, KeyValueObjectPointer)]()
    service.tree(ServiceTree.Gateways, deadlinePerRead = true).foreach: (_, key, vs) =>
      found.add((byte2uuid(key.bytes), KeyValueObjectPointer(vs.value.bytes)))
      Future.unit
    .map(_ => found.toArray(Array.empty[(UUID, KeyValueObjectPointer)]).toList)

  /** The gateway's state object and what it names. If the registry does not hold the gateway, it is registered first
    * with `mayRegister`, and without it this fails GatewayRemoved, having written nothing. Each attempt looks the id up
    * with a settled read, so a retry after TransactionOutcomeUnknown finds a registration that committed, and loads it
    * as its own: the registry holding the id with a state object naming it
    */
  private def registerOrLoad(service: Service,
                             allocator: ObjectAllocator,
                             id: UUID,
                             name: Option[String],
                             mayRegister: Boolean): Future[State] =
    given ExecutionContext = service.client.clientContext
    val onFailure = RetryCounters.counting("gateway.register")(FirstNodeRace.retried(StopRetrying.unlessCollision))
    service.client.retryStrategy.retryUntilSuccessful(onFailure):
      service.tree(ServiceTree.Gateways).get(registryKey(id)).flatMap:
        case Some(vs) => load(service, id, KeyValueObjectPointer(vs.value.bytes))
        case None =>
          if mayRegister then
            register(service, allocator, id, name)
          else
            Future.failed(GatewayRemoved(id))

  private[gateway] def registryKey(id: UUID): Key = Key(uuid2byte(id))

  /** The state object of the gateway `id` and the revision of its registry entry, by a settled read; None if `service`
    * has no such gateway
    */
  private[amoebas3] def registration(service: Service, id: UUID)
      : Future[Option[(KeyValueObjectPointer, ObjectRevision)]] =
    given ExecutionContext = service.client.clientContext
    service.tree(ServiceTree.Gateways).get(registryKey(id)).map: found =>
      found.map(vs => (KeyValueObjectPointer(vs.value.bytes), vs.revision))

  /** Reads the registered state object (settled), which must name the gateway, its executor object and its waiting
    * list, and hold the root of every cleanup queue
    */
  private def load(service: Service,
                   id: UUID,
                   stateObject: KeyValueObjectPointer): Future[State] =
    given ExecutionContext = service.client.clientContext
    service.client.settledReaderBy(service.readDeadline.fromNow).read(stateObject).map(stateIn(id, _))

  /** What `kvos`, the state object of the gateway `id` as read, names. Throws GatewayStateMismatch if it is another
    * gateway's, and GatewayStateMalformed if it lacks a key
    */
  private[gateway] def stateIn(id: UUID, kvos: KeyValueObjectState): State =
    val stateObject = kvos.pointer
    (kvos.contents.get(IdKey), kvos.contents.get(ExecutorKey), kvos.contents.get(WaitingListKey)) match
      case (Some(owner), Some(executor), Some(waitingList)) =>
        if byte2uuid(owner.value.bytes) != id then
          throw GatewayStateMismatch(id, stateObject)
        if !(0 until CleanupQueues).forall(queue => kvos.contents.contains(cleanupQueueKey(queue))) then
          throw GatewayStateMalformed(id, stateObject)
        State(stateObject, KeyValueObjectPointer(executor.value.bytes),
          KeyValueObjectPointer(waitingList.value.bytes))
      case _ => throw GatewayStateMalformed(id, stateObject)

  /** Registers the gateway in one transaction: allocates its executor object (empty), the object of its waiting list
    * (an empty tree) and its state object, holding its id, the pointers of those two and the roots of its empty
    * cleanup queues and in-flight tree, and inserts id -> state object into the gateway registry. With `name`, also
    * registers name -> id in the service's namespace of gateway names (`GatewayNames.namespace`); a name found taken
    * fails GatewayNameTaken: the caller's lookup of it found it free, so another process registered it meanwhile.
    *
    * Pinned by that insert, which requires the revision of the registry node it goes into (`prepareSetPinned`). An
    * insert finding the id taken fails GatewayAlreadyStarted: the settled read before it found the id free, so another
    * process registered it meanwhile (a retry after this call's own TransactionOutcomeUnknown finds the registration
    * in that read, and loads it). The executor is opened only after the commit: `SimpleTaskExecutor` reads its
    * object, which does not exist before
    */
  private def register(service: Service,
                       allocator: ObjectAllocator,
                       id: UUID,
                       name: Option[String]): Future[State] =
    val client = service.client
    given ExecutionContext = client.clientContext
    client.transact: tx =>
      given Transaction = tx

      val nodes = Service.treeNodeAllocator(client, allocator)

      def emptyTree(key: Key): Future[(Key, Value)] =
        Root.create(client, ByteArrayKeyOrdering, nodes).map(root => key -> Value(root.encode()))

      def registerName(n: String): Future[Unit] =
        Future.delegate(client.prepareRegisterId(GatewayNames.namespace(service.id), n, id)).recover:
          case _: KeyAlreadyExists => throw GatewayNameTaken(n)

      for
        _ <- name.fold(Future.unit)(registerName)
        executorObject <- allocator.allocateKeyValueObject(Map())
        queues <- Future.traverse((0 until CleanupQueues).toList)(queue => emptyTree(cleanupQueueKey(queue)))
        inFlight <- emptyTree(InFlightKey)
        waiting <- emptyTree(WaitingList.RootKey)
        waitingList <- allocator.allocateKeyValueObject(Map(waiting))
        stateObject <- allocator.allocateKeyValueObject(Map(
          IdKey -> Value(uuid2byte(id)),
          ExecutorKey -> Value(executorObject.toArray),
          WaitingListKey -> Value(waitingList.toArray),
          inFlight) ++ queues)
        _ <- service.tree(ServiceTree.Gateways, settled = false)
          .prepareSetPinned(registryKey(id), Value(stateObject.toArray), PutRequirement.MustNotExist)
          .recover:
            case _: KeyAlreadyExists => throw GatewayAlreadyStarted(id)
      yield
        State(stateObject, executorObject, waitingList)

/** A started gateway of a service: its state object, which holds its cleanup queues and in-flight tree, the object of
  * its waiting list, which the state object names, and the task executor on the executor object it names. In process
  * only, it tracks the bucket deletions it runs and remembers the buckets they removed, for `deletedBucketMemory`.
  *
  * Each call of `cleanupQueue`, `inFlight` and `waiting` builds the tree: a settled tree's read deadline starts
  * when it is built
  */
final class Gateway private[gateway] (val service: Service,
                                      val config: GatewayConfig,
                                      val stateObject: KeyValueObjectPointer,
                                      val waitingList: KeyValueObjectPointer,
                                      val executor: SimpleTaskExecutor,
                                      ticker: Ticker):
  import Gateway.*

  val id: UUID = config.gatewayId

  private given ExecutionContext = service.client.clientContext

  /** The completions of the bucket deletions running here, by the id of the request that marked the bucket */
  private val deletions = TrieMap.empty[UUID, Future[Option[AnyRef]]]

  /** The write ids of the staged writes running here (`trackingWrite`) */
  private val live = TrieMap.empty[UUID, Unit]

  /** The ends of the lifecycle runs under way here, by the run's id */
  private val runs = TrieMap.empty[UUID, Future[Any]]

  /** The ids of the transactions that were claimed and have not ended (`claimTransaction`) */
  private val transactions = TrieMap.empty[UUID, Unit]

  /** The names of the buckets this gateway's deletions removed */
  private val deleted = Scaffeine().ticker(ticker).expireAfterWrite(config.deletedBucketMemory).build[String, Unit]()

  /** The names of the buckets whose DeleteBucket this gateway answered ServiceUnavailable while their deletion ran on:
    * the only requests whose retry, finding no bucket, is owed success. With the access of the bucket, which the retry
    * is checked against
    */
  private val unanswered =
    Scaffeine().ticker(ticker).expireAfterWrite(config.deletedBucketMemory).build[String, BucketAccess]()

  /** A test seam: called with a bucket's name before each page of the emptiness scan of this gateway's deletion of
    * it, which waits for the future it returns
    */
  @volatile private[amoebas3] var beforeScanPage: String => Future[Unit] = _ => Future.unit

  /** A test seam: called with a bucket's name before this gateway's deletion of it settles each completed upload, which
    * waits for the future it returns, and fails its step if that fails
    */
  @volatile private[amoebas3] var beforeSettlingUpload: String => Future[Unit] = _ => Future.unit

  /** A test seam: called with a bucket's name once this gateway's deletion of it has run its last step, which
    * completes when the future it returns does
    */
  @volatile private[amoebas3] var beforeDeletionCompletes: String => Future[Unit] = _ => Future.unit

  /** The clock that lifecycle runs judge by, in milliseconds since the epoch: a seam for tests */
  @volatile private[amoebas3] var lifecycleClock: () => Long = () => System.currentTimeMillis()

  /** The clock by which it is judged whether a version is locked, in milliseconds since the epoch: a seam for tests */
  @volatile private[amoebas3] var lockClock: () => Long = () => System.currentTimeMillis()

  /** The limits of this gateway's lifecycle runs: a seam for tests */
  @volatile private[amoebas3] var lifecycleLimits: LifecycleLimits = LifecycleLimits()

  /** How long the oldest due cleanup entry has been due that is neither running nor backed off; set by the drainer */
  @volatile private[amoebas3] var cleanupLag: () => FiniteDuration = () => Duration.Zero

  /** Called each time a run no longer counts in `lifecycleRunning`; set by the scheduler of this gateway's runs */
  @volatile private[amoebas3] var lifecycleRunEnded: () => Unit = () => ()

  /** A test seam: called before each page of a lifecycle run of this gateway, with the last key passed over in the walk
    * at hand. The run waits for the future it returns, whose failure counts as that of the page's read
    */
  @volatile private[amoebas3] var beforeLifecyclePage: Option[Key] => Future[Unit] = _ => Future.unit

  /** A test seam: called each time a lifecycle run of this gateway reads its bucket anew, with 1 once it has the
    * bucket's record, and with 2 once it has the settings object too, before it reads the record again. The run waits
    * for the future it returns, whose failure counts as that of a read
    */
  @volatile private[amoebas3] var betweenLifecycleReads: Int => Future[Unit] = _ => Future.unit

  /** A test seam: called with the keys of each batch of objects that a lifecycle run of this gateway has staged for
    * deletion, whose commit waits for the future it returns, and fails if that does
    */
  @volatile private[amoebas3] var beforeLifecycleCommit: Seq[String] => Future[Unit] = _ => Future.unit

  /** A test seam: called before each attempt to write that a lifecycle run of this gateway is over, whose commit waits
    * for the future it returns, and fails if that does
    */
  @volatile private[amoebas3] var beforeLifecycleEnd: () => Future[Unit] = () => Future.unit

  /** The stamp key at the revision this process last wrote (`Liveness`), which the in-flight sweep's retirements
    * require; None until this process's first stamp commits
    */
  @volatile private[amoebas3] var stampGuard: Option[SharedKeyGuard.Item] = None

  /** What `stop` runs, in the order registered (`onStop`) */
  private val stopActions = new ConcurrentLinkedQueue[() => Unit]()

  @volatile private var stopped = false

  /** The timer of `within` and `timeout`. Its thread exits when no timeout is pending */
  private val timer =
    val t = new ScheduledThreadPoolExecutor(1, DaemonThreads.factory(s"gateway-$id-timer"))
    t.setRemoveOnCancelPolicy(true)
    t.setKeepAliveTime(1, TimeUnit.SECONDS)
    t.allowCoreThreadTimeOut(true)
    t

  /** Ends the gateway in this process as a crash would: its executor stops the tasks it runs, which stay enrolled, and
    * `lookup` no longer finds it, so a task enrolled after this does not run here. Its timer stops: a `within` pending
    * then waits for its future alone, and what a `timeout` pending then was to run never runs. For tests, which restart
    * a gateway within one process: two executors must never run on one executor object. There is no clean shutdown
    */
  private[amoebas3] def stop(): Unit =
    stopped = true
    executor.shutdown()
    timer.shutdownNow()
    // Whoever takes an action from the queue runs it: an `onStop` racing this runs its action once
    Iterator.continually(stopActions.poll()).takeWhile(_ != null).foreach(runStopAction)
    started.remove(id, this)
    claimed.remove(id)

  /** Whether `stop` was called */
  private[amoebas3] def isStopped: Boolean = stopped

  /** Has `stop` run `f`, as it ends the gateway in this process (what runs beside the gateway, such as its cleanup
    * drainer, stops with it). On a stopped gateway, runs `f` at once
    */
  private[amoebas3] def onStop(f: () => Unit): Unit =
    stopActions.add(f)
    if stopped && stopActions.remove(f) then
      runStopAction(f)

  private def runStopAction(f: () => Unit): Unit =
    try f()
    catch case err: Exception => scribe.error(s"A stop action of gateway $id failed: $err", err)

  /** Records a bucket deletion running here, marked by the request `requestId`, until `completion` completes: by the
    * request, before its mark commits, and by the task when the executor creates it. A later call replaces the entry
    */
  private[amoebas3] def trackDeletion(requestId: UUID, completion: Future[Option[AnyRef]]): Unit =
    deletions.put(requestId, completion)
    completion.onComplete(_ => deletions.remove(requestId, completion))

  /** Counts the lifecycle run `runId` in `lifecycleRunning` until `ended` completes: by its claim, before that commits,
    * and by its task when the executor creates it. A later call replaces the entry
    */
  private[amoebas3] def trackLifecycleRun(runId: UUID, ended: Future[Any]): Unit =
    runs.put(runId, ended)
    ended.onComplete: _ =>
      if runs.remove(runId, ended) then
        lifecycleRunEnded()

  /** How many lifecycle runs of this gateway are under way in this process, resumed ones included */
  def lifecycleRunning: Int = runs.size

  /** Guards, in the caller's transaction, that this gateway is still registered: its state object holds its id key, at
    * the revision a settled read finds now. The gateway's removal deletes the key, so the transaction cannot commit
    * after it. For a write that leaves work to this gateway without touching its state object. Fails GatewayRemoved,
    * having staged nothing, if the key is absent or the object proven deleted; a read that fails otherwise, as it
    * failed. The guard is no pin: the caller's transaction must hold one
    */
  private[amoebas3] def prepareGuardRegistered()(using tx: Transaction): Future[Unit] =
    Liveness.readIdRevision(service, stateObject).map:
      case Some(revision) => tx.guardKeys(stateObject, None, List(SharedKeyGuard.Item.Present(IdKey, revision)))
      case None => throw GatewayRemoved(id)

  /** The completion of the bucket deletion marked by `requestId`, if it is running here */
  private[amoebas3] def deletionRunning(requestId: UUID): Option[Future[Option[AnyRef]]] = deletions.get(requestId)

  /** `f`, a staged write (a large PUT, a staged part, an assembly) whose in-flight entry is at `writeId`, run with
    * `writeId` in `liveWrites`: added before `f` is called, so before its start transaction, and removed once the
    * future `f` returns completes, whatever the outcome. `f` must complete only once the write has no transaction
    * left to issue or resolve, its failure transaction included: the in-flight sweep retires the entries of the
    * writes not in `liveWrites`
    */
  private[amoebas3] def trackingWrite[T](writeId: UUID)(f: => Future[T]): Future[T] =
    live.put(writeId, ())
    val written = Future.delegate(f)
    written.onComplete(_ => live.remove(writeId))
    written

  /** The write ids of the staged writes running here (`trackingWrite`). One gateway runs in one process, so an
    * in-flight entry whose write id is not here belongs to no running request
    */
  private[amoebas3] def liveWrites: collection.Set[UUID] = live.keySet

  /** Claims `tx` for the S3 changes of one caller: false if it was claimed before, as a transaction updates a cleanup
    * queue, and a tree, once at most. The claim is kept until `tx` ends, committed or not
    */
  private[amoebas3] def claimTransaction(tx: Transaction): Boolean =
    val id = tx.id.uuid
    val isFirst = transactions.putIfAbsent(id, ()).isEmpty
    if isFirst then
      tx.result.onComplete(_ => transactions.remove(id))
    isFirst

  /** How many transactions are claimed (for tests) */
  private[amoebas3] def transactionsClaimed: Int = transactions.size

  /** Remembers that a deletion of this gateway removed the bucket `name`. A DeleteBucket of it answered
    * ServiceUnavailable is remembered from the deletion's end, not from that answer
    */
  private[amoebas3] def rememberDeleted(name: String): Unit =
    deleted.put(name, ())
    unanswered.getIfPresent(name).foreach(unanswered.put(name, _))

  /** Forgets `rememberDeleted(name)`: the deletion did not remove the bucket after all */
  private[amoebas3] def forgetDeleted(name: String): Unit = deleted.invalidate(name)

  /** Remembers that a DeleteBucket of `name`, a bucket of `access`, was answered ServiceUnavailable while its deletion
    * ran on
    */
  private[amoebas3] def rememberUnanswered(name: String, access: BucketAccess): Unit = unanswered.put(name, access)

  /** The access of the bucket `name`, if a DeleteBucket finding none may be the retry of one answered
    * ServiceUnavailable whose deletion, of this gateway, removed it within `deletedBucketMemory`: only then, and if
    * allowed there, is it answered success. Any other finds NoSuchBucket, as on S3, a retry after a lost success
    * included
    */
  private[amoebas3] def owedDeletion(name: String): Option[BucketAccess] =
    unanswered.getIfPresent(name).filter(_ => recentlyDeleted(name))

  /** Whether a deletion of this gateway removed the bucket `name` within `deletedBucketMemory` */
  private[amoebas3] def recentlyDeleted(name: String): Boolean = deleted.getIfPresent(name).isDefined

  /** `f`, or ServiceUnavailable if it has not completed within `limit`. `f` keeps running. On a stopped gateway, `f`
    * itself
    */
  private[amoebas3] def within[T](f: Future[T], limit: FiniteDuration): Future[T] =
    if f.isCompleted then f
    else
      val bounded = Promise[T]()
      try
        val timeout = timer.schedule((() => bounded.tryFailure(S3Error.ServiceUnavailable())): Runnable,
          limit.toNanos, TimeUnit.NANOSECONDS)
        f.onComplete: outcome =>
          timeout.cancel(false)
          bounded.tryComplete(outcome)
        bounded.future
      catch case _: RejectedExecutionException => f

  /** Runs `f` on the timer's thread after `limit`, unless the function answered is called first, which also drops it
    * from the timer. `f` must not block; its failure is logged. Fails IllegalStateException on a stopped gateway
    */
  private[amoebas3] def timeout(limit: FiniteDuration)(f: => Unit): () => Unit =
    val run: Runnable = () =>
      try f
      catch case err: Exception => scribe.error(s"A timeout of gateway $id failed: $err", err)
    try
      val pending = timer.schedule(run, limit.toNanos, TimeUnit.NANOSECONDS)
      () => pending.cancel(false)
    catch case _: RejectedExecutionException => throw new IllegalStateException(s"Gateway $id is stopped")

  /** How many timeouts of `within` and `timeout` the timer holds (for tests) */
  private[amoebas3] def pendingTimeouts: Int = timer.getQueue.size

  /** The cleanup queue `queue`, from 0 until `CleanupQueues`: (due time in milliseconds, 8 bytes big-endian; a random
    * UUID, 16 bytes) -> CleanupEntry. The entries of different queues have no order between them. With
    * `deadlinePerRead`, a settled tree reads through a `PerReadSettledReader` (for the drainer's walk)
    */
  def cleanupQueue(queue: Int, settled: Boolean = true, deadlinePerRead: Boolean = false): TieredKeyValueList =
    tree(cleanupQueueKey(queue), settled, deadlinePerRead)

  /** The staging entries of the requests in progress on this gateway. Their format is A4's. With
    * `deadlinePerRead`, a settled tree reads through a `PerReadSettledReader` (for walks)
    */
  def inFlight(settled: Boolean = true, deadlinePerRead: Boolean = false): TieredKeyValueList =
    tree(InFlightKey, settled, deadlinePerRead)

  /** The waiting list: the objects whose data waits to be rewritten, keyed as the cleanup queues are -> RepackEntry. In
    * an object of its own (`WaitingList`). With `deadlinePerRead`, a settled tree reads through a
    * `PerReadSettledReader` (for walks)
    */
  def waiting(settled: Boolean = true, deadlinePerRead: Boolean = false): TieredKeyValueList =
    WaitingList.tree(service.client, waitingList, reader(settled, deadlinePerRead))

  /** Queues `entry`, due at `dueMillis`, under a new random key. The insert's `DoesNotExist` is no pin: the caller's
    * transaction must hold one
    */
  def prepareQueue(entry: CleanupEntry, dueMillis: Long)(using Transaction): Future[Unit] =
    prepareQueueAll(List(entry -> dueMillis))

  /** The number of the transaction that queues next, which picks its queue. It starts at random, so that gateways
    * restarted often do not favour the first queues
    */
  private val turn = new AtomicInteger(ThreadLocalRandom.current().nextInt())

  /** Queues every entry with its due time, each under a new random key, in one of the cleanup queues, which the calls
    * take in turn: so writes at the same time seldom meet at one object. One `prepareUpdates`, as a transaction
    * updates an object once: a transaction calls this once at most. The inserts' `DoesNotExist` is no pin: the
    * caller's transaction must hold one
    */
  def prepareQueueAll(entries: List[(CleanupEntry, Long)])(using Transaction): Future[Unit] =
    val queue = Math.floorMod(turn.getAndIncrement(), Gateway.CleanupQueues)
    cleanupQueue(queue, settled = false).prepareUpdates(queueInserts(entries), Nil)

  /** The inserts of `prepareQueueAll`, for a caller whose own `prepareUpdates` of the queue has more to change */
  private[amoebas3] def queueInserts(entries: List[(CleanupEntry, Long)]): List[TKVLInsert] =
    entries.map: (entry, dueMillis) =>
      TKVLInsert(newKeyDue(dueMillis), Value(entry.toByteArray), requireDoesNotExist = true)

  /** A tree whose root `KVObjectRootManager` keeps under `key` of the state object, read through `reader` */
  private def tree(key: Key, settled: Boolean, deadlinePerRead: Boolean): TieredKeyValueList =
    val client = service.client
    new TieredKeyValueList(client,
      new KVObjectRootManager(client, key, stateObject, TierCache.default(), reader(settled, deadlinePerRead)))

  /** What a tree of the gateway reads with; `None`: the client. A settled one reads through
    * `settledReaderBy(readDeadline.fromNow)`, or with `deadlinePerRead` a `PerReadSettledReader`, each read waiting
    * up to `readDeadline`; write paths take `settled = false`, as their requirements catch a stale read
    */
  private def reader(settled: Boolean, deadlinePerRead: Boolean): Option[ObjectReader] =
    val client = service.client
    if !settled then None
    else if deadlinePerRead then Some(new PerReadSettledReader(client, service.readDeadline))
    else Some(client.settledReaderBy(service.readDeadline.fromNow))
