package io.github.aspen_ddp.amoebas3.tree

import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, ObjectReader, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{ListNode, NoCache, NodeEncoding, Root, RootId, RootManager,
  RootManagerTypeId, RootState, TierCache}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyOrdering, ObjectPointer, ObjectRevision, Value}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** A tree whose root is `root`, recorded elsewhere and held here as read: the tree of a bucket whose registry entry,
  * which kept its root, is gone. Only for the tree's destruction (`TieredKeyValueList.deleteTree`, through
  * `cleanup.TreeFrees`).
  *
  * The root is never read from anywhere, and nothing is cached. The root node is read with `reader`, and so is every
  * node `deleteTree` reads, each with the reader of the node it was reached from. A root node proven deleted
  * (`InvalidObject.provesDeletion`) reads as an empty tree (`RootManager.readRootState`: the "host" always still names
  * it), so a deletion run again after one that finished does nothing. Writes stage nothing: `prepareRootUpdate` stages
  * nothing, so the last transaction of `deleteTree`, its root update, is empty and its commit succeeds at once (an
  * empty transaction commits without being sent). The writes that would add content (`createInitialNode`, and the
  * inherited `prepareRequireEmpty` and `prepareGuardEmpty`) fail, aborting the transaction and staging nothing: the
  * tree is being destroyed, and a write that staged nothing would commit without its effect.
  *
  * Never persisted, so not registered as a type: `encode` throws `UnsupportedOperationException`, and a split or join
  * finalization action (which encodes its root manager) can never be added for it, as nothing writes the tree through
  * it.
  */
final class RecordedRootManager(client: AspenClient, root: Root, reader: ObjectReader) extends RootManager:

  import RecordedRootManager.*

  given ExecutionContext = client.clientContext

  val cache: TierCache = NoCache

  def typeId: RootManagerTypeId = RootManagerTypeId(typeUUID)

  private def readState(): Future[RootState] =
    RootManager.readRootState(
      readHost = () => Future.successful((root, RecordedRevision)),
      readNode = (r, rootObject) => NodeEncoding(r.kind).read(reader, rootObject, Key.AbsoluteMinimum, r.ordering,
        s"Root node of a recorded tree root ${rootObject.id}"))

  def getRoot(): Future[Root] = Future.successful(root)

  def readStoredRoot(): Future[Root] = Future.successful(root)

  def getRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] =
    readState().map(rs => (rs.root.tier, rs.root.ordering, rs.node))

  def getFreshRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = getRootNode()

  def getAllocatorForTier(tier: Int): Future[ObjectAllocator] = root.nodeAllocator.getAllocatorForTier(tier, root.kind)

  def getMaxNodeSize(tier: Int): Future[Int] = Future.successful(root.nodeAllocator.getMaxNodeSize(tier))

  def prepareRootUpdate(from: RootId, newTier: Int, onewRoot: Option[ObjectPointer])(using tx: Transaction)
      : Future[Unit] =
    Future.unit

  def createInitialNode(contents: Map[Key, Value])(using tx: Transaction): Future[Unit] =
    tx.abortAndThrow(new UnsupportedOperationException("A recorded tree root is only for the tree's deletion"))

  def encode(): Array[Byte] =
    throw new UnsupportedOperationException("A RecordedRootManager is never persisted")

object RecordedRootManager:
  /** Identifies the manager in errors (`RequireEmptyUnsupported`); never registered, as nothing encodes it */
  val typeUUID: UUID = UUID.fromString("7b0c1f53-3d6e-4f0e-9a51-2c8de4a7b6f1")

  /** The revision the recorded root reads with. Nothing writes at it */
  private val RecordedRevision = new ObjectRevision(new UUID(0, 0))
