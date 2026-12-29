package io.github.aspen_ddp.amoebas3.service

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.tree.PerReadSettledReader
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, ObjectAllocatorId, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, NodeAllocator, Root, TierCache, TieredKeyValueList,
  TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyAlreadyExists, KeyValueObjectPointer,
  Value}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** The trees kept in a service's root object, each under its fixed key there by Aspen's `KVObjectRootManager`. Every
  * one is ordered by `ByteArrayKeyOrdering`, and its nodes come from the service's index allocator
  */
enum ServiceTree(val key: Key):
  /** Bucket name -> BucketRecord */
  case Buckets extends ServiceTree(Key(10))
  /** Access key id -> AccessKeyRecord */
  case AccessKeys extends ServiceTree(Key(11))
  /** Gateway UUID (16 bytes) -> the gateway's state object */
  case Gateways extends ServiceTree(Key(12))
  /** Byte 1 and an account id -> AccountRecord; byte 2 and an account's name (UTF-8) -> its id */
  case Accounts extends ServiceTree(Key(13))

object Service:
  /** The namespace of Aspen's name registry that service names are registered in */
  val RegistryNamespace = "amoebas3"

  /** How long settled metadata reads wait before failing ReadTimeout */
  val DefaultReadDeadline: FiniteDuration = 10.seconds

  /** The preferred node size of the service's trees, lowered to what the index allocator allows */
  val TreeNodeSize: Int = 16 * 1024

  /** The node size of a bucket's versions tree, whose keys can be twice as long as the index's: whatever fits the index
    * must fit there too (`EntryRoom`, `BucketVersioning`)
    */
  val VersionsNodeSize: Int = 32 * 1024

  // The service root's own fixed keys; the trees' are ServiceTree's
  private val IdKey = Key(1)
  private val NameKey = Key(2)
  private val IndexAllocatorKey = Key(3)
  private val DataAllocatorKey = Key(4)

  /** Creates a service named `name` in one transaction: its root object, from `indexAllocator`, holding its id, name,
    * allocator ids and four empty trees, and the registration of its name and root. Fails ServiceNameTaken if a
    * service already has the name.
    *
    * Pinned by the name's registration, which requires the revision of the registry node it inserts into. A retry
    * after TransactionOutcomeUnknown accepts the name registered to this call's id as its own commit.
    */
  def create(client: AspenClient,
             name: String,
             indexAllocator: ObjectAllocator,
             dataAllocator: ObjectAllocator): Future[Service] =
    given ExecutionContext = client.clientContext

    val id = UUID.randomUUID()

    def attempt(): Future[KeyValueObjectPointer] = client.transact: tx =>
      given Transaction = tx

      val nodes = treeNodeAllocator(client, indexAllocator)

      def emptyTree(t: ServiceTree): Future[(Key, Value)] =
        Root.create(client, ByteArrayKeyOrdering, nodes).map(root => t.key -> Value(root.encode()))

      for
        _ <- Future.delegate(client.prepareRegisterId(RegistryNamespace, name, id)).recover:
          case _: KeyAlreadyExists => throw ServiceNameTaken(name)
        trees <- Future.sequence(ServiceTree.values.toList.map(emptyTree))
        content = Map(
          IdKey -> Value(uuid2byte(id)),
          NameKey -> Value(name.getBytes(UTF_8)),
          IndexAllocatorKey -> Value(indexAllocator.allocatorId.toArray),
          DataAllocatorKey -> Value(dataAllocator.allocatorId.toArray)) ++ trees
        root <- indexAllocator.allocateKeyValueObject(content)
        _ <- client.prepareRegisterObject(id, root)
      yield
        root

    val retry = StopRetrying.collisionRetry()
    client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("service.create")(retry.onFailure)):
      if retry.mayHaveCommitted then
        recognisedCreate(client, name, id).flatMap:
          case true => client.getRegisteredKeyValueObject(id)
          case false => attempt()
      else
        attempt()
    .map: root =>
      new Service(client, id, name, root, indexAllocator.allocatorId, dataAllocator.allocatorId, DefaultReadDeadline)

  /** Whether `name` is registered to `id`: the post-state of a create that chose `id`. The registry confirms a miss
    * with a settled read
    */
  private[service] def recognisedCreate(client: AspenClient, name: String, id: UUID): Future[Boolean] =
    given ExecutionContext = client.clientContext
    client.getRegisteredId(RegistryNamespace, name).map(_ == id).recover:
      case _: NoSuchElementException => false

  /** Loads the service registered under `name`, failing NoSuchService if there is none, and ServiceOutdated if
    * it lacks one of the trees `create` makes. `readDeadline` bounds each settled read of its metadata
    */
  def load(client: AspenClient, name: String, readDeadline: FiniteDuration = DefaultReadDeadline): Future[Service] =
    given ExecutionContext = client.clientContext
    for
      id <- client.getRegisteredId(RegistryNamespace, name).recover:
        case _: NoSuchElementException => throw NoSuchService(name)
      root <- client.getRegisteredKeyValueObject(id)
      kvos <- client.settledReaderBy(readDeadline.fromNow).read(root)
    yield
      if !ServiceTree.values.forall(t => kvos.contents.contains(t.key)) then
        throw ServiceOutdated(name)
      def bytes(key: Key): Array[Byte] = kvos.contents(key).value.bytes
      new Service(client, byte2uuid(bytes(IdKey)), new String(bytes(NameKey), UTF_8), root,
        ObjectAllocatorId(bytes(IndexAllocatorKey)), ObjectAllocatorId(bytes(DataAllocatorKey)), readDeadline)

  /** The node allocator of a tree kept by amoebas3: nodes from `allocator`, of `preferredSize` or the most it allows
    */
  private[amoebas3] def treeNodeAllocator(client: AspenClient, allocator: ObjectAllocator,
                                          preferredSize: Int = TreeNodeSize): NodeAllocator =
    val nodeSize = NodeAllocator.fittingNodeSize(preferredSize,
      NodeAllocator.nodeSizeLimit(allocator, TreeKind.KeyValueObjects))
    new NodeAllocator(client, List(allocator.allocatorId -> nodeSize))

/** A named amoebas3 service: its root object and the trees in it */
final class Service(val client: AspenClient,
                    val id: UUID,
                    val name: String,
                    val root: KeyValueObjectPointer,
                    val indexAllocatorId: ObjectAllocatorId,
                    val dataAllocatorId: ObjectAllocatorId,
                    val readDeadline: FiniteDuration):

  /** The allocator of the service's trees and of new buckets' metadata */
  def indexAllocator: Future[ObjectAllocator] = client.getAllocator(indexAllocatorId)

  /** One of the service's trees. A settled tree reads through `settledReaderBy(readDeadline.fromNow)`, the deadline
    * starting now, for reads whose result no later transaction checks; with `deadlinePerRead`, through a
    * `PerReadSettledReader`, each read waiting up to `readDeadline` (for walks, which read many nodes). Write paths
    * take `settled = false`: their requirements catch a stale read
    */
  def tree(t: ServiceTree, settled: Boolean = true, deadlinePerRead: Boolean = false): TieredKeyValueList =
    val readWith =
      if !settled then None
      else if deadlinePerRead then Some(new PerReadSettledReader(client, readDeadline))
      else Some(client.settledReaderBy(readDeadline.fromNow))
    new TieredKeyValueList(client, new KVObjectRootManager(client, t.key, root, TierCache.default(), readWith))
