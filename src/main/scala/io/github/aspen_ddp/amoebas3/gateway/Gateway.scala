package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.codec.CleanupEntry
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, PutRequirement, Root, TKVLInsert, TierCache,
  TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyAlreadyExists, KeyValueObjectPointer,
  Value}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor

import java.nio.ByteBuffer
import java.util.UUID
import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future}

/** The gateway registry maps a gateway's id to a state object that belongs to another gateway */
case class GatewayStateMismatch(id: UUID, stateObject: KeyValueObjectPointer)
  extends Exception(s"Gateway $id is registered with the state object ${stateObject.id} of another gateway")

/** The gateway's state object lacks the keys every state object holds */
case class GatewayStateMalformed(id: UUID, stateObject: KeyValueObjectPointer)
  extends Exception(s"The state object ${stateObject.id} of gateway $id lacks its id or executor")

/** The gateway is already started: in this process, or by another process registering it at the same time. Two
  * processes must never run one gateway: their executors would run on one executor object
  */
case class GatewayAlreadyStarted(id: UUID) extends Exception(s"Gateway $id is already started")

/** A task of the gateway `id` found it not started in this process. The task stays enrolled, for the gateway's next
  * start to resume
  */
case class GatewayNotStarted(id: UUID) extends Exception(s"Gateway $id is not started in this process")

object Gateway:
  // The state object's fixed keys
  private[gateway] val IdKey = Key(1)
  private[amoebas3] val ExecutorKey = Key(2)
  private val CleanupQueueKey = Key(3)
  private val InFlightKey = Key(4)

  /** The gateways started in this process, by id: task factories find their gateway here */
  private val started = TrieMap.empty[UUID, Gateway]

  /** The ids of the gateways started or starting in this process */
  private val claimed = TrieMap.empty[UUID, Unit]

  /** The gateway started in this process with this id */
  def lookup(id: UUID): Option[Gateway] = started.get(id)

  /** Starts the gateway `config` names: loads its service, registers the gateway in it on its first start or loads
    * its state on a later one, opens its task executor, and records it for `lookup`. Only then, and only with
    * `resume`, does the executor resume its pending tasks, whose factories find the gateway through `lookup`. With
    * `resume` false the caller calls `executor.resumeTasks()` when it chooses. Fails GatewayAlreadyStarted if the
    * gateway is started or starting in this process, or another process registers it meanwhile
    */
  def start(client: AspenClient, config: GatewayConfig, resume: Boolean = true): Future[Gateway] =
    given ExecutionContext = client.clientContext
    val id = config.gatewayId
    if claimed.putIfAbsent(id, ()).isDefined then
      Future.failed(GatewayAlreadyStarted(id))
    else
      val starting =
        for
          service <- Service.load(client, config.serviceName, config.readDeadline)
          allocator <- service.indexAllocator
          (stateObject, executorObject) <- registerOrLoad(service, allocator, id)
          executor <- SimpleTaskExecutor(client, allocator, executorObject, resume = false)
        yield
          val gateway = new Gateway(service, config, stateObject, executor)
          started.put(id, gateway)
          if resume then
            executor.resumeTasks()
          gateway
      // Released before the failure reaches the caller, who may start the gateway again at once
      starting.transform: outcome =>
        if outcome.isFailure then
          claimed.remove(id)
        outcome

  /** The gateway's state object and executor object, registering the gateway first if the registry does not hold
    * it. Each attempt looks the id up with a settled read, so a retry after TransactionOutcomeUnknown finds a
    * registration that committed, and loads it as its own: the registry holding the id with a state object naming it
    */
  private def registerOrLoad(service: Service,
                             allocator: ObjectAllocator,
                             id: UUID): Future[(KeyValueObjectPointer, KeyValueObjectPointer)] =
    given ExecutionContext = service.client.clientContext
    service.client.retryStrategy.retryUntilSuccessful(StopRetrying.unlessCollision):
      service.tree(ServiceTree.Gateways).get(registryKey(id)).flatMap:
        case Some(vs) => load(service, id, KeyValueObjectPointer(vs.value.bytes))
        case None => register(service, allocator, id)

  private def registryKey(id: UUID): Key = Key(uuid2byte(id))

  /** Reads the registered state object (settled), which must name the gateway and its executor object */
  private def load(service: Service,
                   id: UUID,
                   stateObject: KeyValueObjectPointer): Future[(KeyValueObjectPointer, KeyValueObjectPointer)] =
    given ExecutionContext = service.client.clientContext
    service.client.settledReaderBy(service.readDeadline.fromNow).read(stateObject).map: kvos =>
      (kvos.contents.get(IdKey), kvos.contents.get(ExecutorKey)) match
        case (Some(owner), Some(executor)) =>
          if byte2uuid(owner.value.bytes) != id then
            throw GatewayStateMismatch(id, stateObject)
          (stateObject, KeyValueObjectPointer(executor.value.bytes))
        case _ => throw GatewayStateMalformed(id, stateObject)

  /** Registers the gateway in one transaction: allocates its executor object (empty) and its state object, holding
    * its id, the executor object's pointer and the roots of its empty cleanup queue and in-flight tree, and inserts
    * id -> state object into the gateway registry.
    *
    * Pinned by that insert, which requires the revision of the registry node it goes into (`prepareSetPinned`). An
    * insert finding the id taken fails GatewayAlreadyStarted: the settled read before it found the id free, so another
    * process registered it meanwhile (a retry after this call's own TransactionOutcomeUnknown finds the registration
    * in that read, and loads it). The executor is opened only after the commit: `SimpleTaskExecutor` reads its
    * object, which does not exist before
    */
  private def register(service: Service,
                       allocator: ObjectAllocator,
                       id: UUID): Future[(KeyValueObjectPointer, KeyValueObjectPointer)] =
    val client = service.client
    given ExecutionContext = client.clientContext
    client.transact: tx =>
      given Transaction = tx

      val nodes = Service.treeNodeAllocator(client, allocator)

      def emptyTree(key: Key): Future[(Key, Value)] =
        Root.create(client, ByteArrayKeyOrdering, nodes).map(root => key -> Value(root.encode()))

      for
        executorObject <- allocator.allocateKeyValueObject(Map())
        queue <- emptyTree(CleanupQueueKey)
        inFlight <- emptyTree(InFlightKey)
        stateObject <- allocator.allocateKeyValueObject(Map(
          IdKey -> Value(uuid2byte(id)),
          ExecutorKey -> Value(executorObject.toArray),
          queue,
          inFlight))
        _ <- service.tree(ServiceTree.Gateways, settled = false)
          .prepareSetPinned(registryKey(id), Value(stateObject.toArray), PutRequirement.MustNotExist)
          .recover:
            case _: KeyAlreadyExists => throw GatewayAlreadyStarted(id)
      yield
        (stateObject, executorObject)

/** A started gateway of a service: its state object, which holds its cleanup queue and in-flight tree, and the task
  * executor on the executor object it names.
  *
  * Each call of `cleanupQueue` and `inFlight` builds the tree: a settled tree's read deadline starts when it is built
  */
final class Gateway private[gateway] (val service: Service,
                                      val config: GatewayConfig,
                                      val stateObject: KeyValueObjectPointer,
                                      val executor: SimpleTaskExecutor):
  import Gateway.*

  val id: UUID = config.gatewayId

  /** Ends the gateway in this process as a crash would: its executor stops the tasks it runs, which stay enrolled, and
    * `lookup` no longer finds it, so a task enrolled after this does not run here. For tests, which restart a gateway
    * within one process: two executors must never run on one executor object. There is no clean shutdown
    */
  private[amoebas3] def stop(): Unit =
    executor.shutdown()
    started.remove(id, this)
    claimed.remove(id)

  /** The cleanup queue: (due time in milliseconds, 8 bytes big-endian; a random UUID, 16 bytes) -> CleanupEntry */
  def cleanupQueue(settled: Boolean = true): TieredKeyValueList = tree(CleanupQueueKey, settled)

  /** The staging entries of the requests in progress on this gateway. Their format is A4's */
  def inFlight(settled: Boolean = true): TieredKeyValueList = tree(InFlightKey, settled)

  /** Queues `entry`, due at `dueMillis`, under a new random key. The insert's `DoesNotExist` is no pin: the caller's
    * transaction must hold one
    */
  def prepareQueue(entry: CleanupEntry, dueMillis: Long)(using Transaction): Future[Unit] =
    prepareQueueAll(List(entry -> dueMillis))

  /** Queues every entry with its due time, each under a new random key, in one `prepareUpdates`: a transaction
    * updates the queue object once. The inserts' `DoesNotExist` is no pin: the caller's transaction must hold one
    */
  def prepareQueueAll(entries: List[(CleanupEntry, Long)])(using Transaction): Future[Unit] =
    val inserts = entries.map: (entry, dueMillis) =>
      val key = ByteBuffer.allocate(24).putLong(dueMillis).put(uuid2byte(UUID.randomUUID())).array()
      TKVLInsert(Key(key), Value(entry.toByteArray), requireDoesNotExist = true)
    cleanupQueue(settled = false).prepareUpdates(inserts, Nil)

  /** A tree whose root `KVObjectRootManager` keeps under `key` of the state object. A settled one reads through
    * `settledReaderBy(readDeadline.fromNow)`; write paths take `settled = false`, as their requirements catch a stale
    * read
    */
  private def tree(key: Key, settled: Boolean): TieredKeyValueList =
    val client = service.client
    val readWith =
      if settled then Some(client.settledReaderBy(service.readDeadline.fromNow))
      else None
    new TieredKeyValueList(client, new KVObjectRootManager(client, key, stateObject, TierCache.default(), readWith))
