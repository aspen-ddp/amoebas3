package io.github.aspen_ddp.amoebas3.tree

import io.github.aspen_ddp.aspen.client.{AspenClient, ConflictingRequirements, MultipleDataUpdatesToObject,
  ObjectAllocator, ObjectReader, Transaction}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, ListNode, NoCache, NodeAllocator,
  NodeEncoding, Root, RootAlreadyModified, RootChanged, RootId, RootManager,
  RootManagerFactory, RootManagerTypeId, RootState,
  SplitFinalizationAction, TierCache, TieredKeyValueList, TKVLInsert, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyOrdering, ObjectPointer, ObjectRevision,
  Value}

import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** A tree whose root is one field (`field`) of the value stored under `hostKey` in the host tree, a KV TKVL kept by
  * `host`. The value belongs to the entry `ownerId` names (a bucket's creation id): a missing host entry, one that
  * `field` cannot read (a tombstone) or one of another owner means the tree is gone, and it reads as an empty tree.
  * That is the only outcome on which Aspen's split, join and tail removal finalization actions finish without effect,
  * so a tree whose entry was deleted or reused never leaves an action retrying, nor lets one touch the new owner's
  * tree.
  *
  * `readWith` reads the root node, and so every node of a read walk from it (the client when None); the host tree's
  * reads are `host`'s own. Writes read with the client, the host through `host.forWrites` (`forWrites`). Not encoded:
  * a decoded root manager reads with its client, and its host manager is decoded with NoCache.
  *
  * A root update rewrites the host entry under its `KeyRevision` (an `AtRevision` put through the host tree), so it
  * collides only with writes of that entry, and pins its transaction.
  */
class EntryRootManager(client: AspenClient,
                       val host: RootManager,
                       val hostKey: Key,
                       val field: RootField,
                       val ownerId: UUID,
                       val cache: TierCache = TierCache.default(),
                       readWith: Option[ObjectReader] = None) extends RootManager:

  import EntryRootManager.*

  given ExecutionContext = client.clientContext

  private val reader: ObjectReader = readWith.getOrElse(client)

  private val hostTree = new TieredKeyValueList(client, host)

  /** The host tree for write paths: its reads (the host entry's included) with the client */
  private def writeHostTree = new TieredKeyValueList(client, host.forWrites)

  /** What the tree reads as when it is gone: tier 0, no root node, and a node allocator that allocates nothing */
  private val goneRoot = Root(0, ByteArrayKeyOrdering, None, new GoneNodeAllocator(client, hostKey))

  def typeId: RootManagerTypeId = RootManagerTypeId(typeUUID)

  override lazy val forWrites: RootManager =
    if readWith.isEmpty && (host.forWrites eq host) then
      this
    else
      new EntryRootManager(client, host.forWrites, hostKey, field, ownerId, TierCache.invalidateOnly(cache))

  /** The host entry and this tree's root in it, or None if the tree is gone */
  private def owned(ovs: Option[ValueState]): Option[(ValueState, Root)] =
    ovs.flatMap: vs =>
      field.read(vs.value, client).collect:
        case (owner, root) if owner == ownerId => (vs, root)

  /** The root as the host entry holds it and the entry's revision; a gone tree's goneRoot. The decode runs on the
    * completing thread, adding no scheduling step to the root read
    */
  private def readHostRoot(): Future[(Root, ObjectRevision)] =
    hostTree.get(hostKey).map(hostRoot)(using ExecutionContext.parasitic)

  private def hostRoot(ovs: Option[ValueState]): (Root, ObjectRevision) =
    owned(ovs) match
      case Some((vs, root)) => (root, vs.revision)
      case None => (goneRoot, GoneRevision)

  private def getRData(fresh: Boolean = false): Future[RootState] =
    RootManager.cachedRead(cache, fresh)(readRData())

  /** A gone tree is never cached: its entry may be written (a bucket created) after this read */
  private def readRData(): Future[RootState] =
    RootManager.readRootState(
      readHost = () => readHostRoot(),
      readNode = (root, rootObject) => NodeEncoding(root.kind).read(reader, rootObject, Key.AbsoluteMinimum,
        root.ordering, s"Root node of the tree in field ${field.id} of host key $hostKey")
    ).map: rs =>
      if rs.root.nodeAllocator.isInstanceOf[GoneNodeAllocator] then rs.copy(cacheable = false) else rs

  def getRoot(): Future[Root] = getRData().map(_.root)

  def readStoredRoot(): Future[Root] = readHostRoot().map(_._1)

  def getRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] =
    getRData().map(rd => (rd.root.tier, rd.root.ordering, rd.node))

  def getFreshRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] =
    getRData(fresh = true).map(rd => (rd.root.tier, rd.root.ordering, rd.node))

  def getAllocatorForTier(tier: Int): Future[ObjectAllocator] =
    getRData().flatMap(rd => rd.root.nodeAllocator.getAllocatorForTier(tier, rd.root.kind))

  def getMaxNodeSize(tier: Int): Future[Int] =
    getRData().map(rd => rd.root.nodeAllocator.getMaxNodeSize(tier))

  /** The host entry, read fresh with the client, and this tree's root in it; None when the tree is gone */
  private def readForWrite(): Future[Option[(ValueState, Root)]] =
    writeHostTree.get(hostKey).map(owned)

  /** Stages `root` into the host entry `vs` under its revision as read */
  private def stageRoot(vs: ValueState, root: Root)(using tx: Transaction): Future[Unit] =
    val updated = field.write(vs.value, root)
    writeHostTree.prepareUpdates(List(TKVLInsert(hostKey, updated, requiredRevision = Some(vs.revision))), Nil)

  /** The root as stored in the host entry, read fresh, must be the one `from` the caller decided from (its
    * tier and root object id): any other fails RootChanged, aborting and staging
    * nothing; otherwise the new root is staged against that same read's revision.
    *
    * A gone tree fails HostEntryGone, aborting the transaction: staging nothing would leave a split finalization
    * action's new-root transaction holding only its allocation, which fails UnpinnedTransaction, an error the retry
    * strategy never retries. Nor may a join finalization action's root reduction commit without it: that
    * transaction deletes the old root nodes, which the record would still name. An ordinary failure is retried, and the
    * retry reads the tree as empty and finishes
    */
  def prepareRootUpdate(from: RootId, newTier: Int, onewRoot: Option[ObjectPointer])(using tx: Transaction)
      : Future[Unit] =
    readForWrite().flatMap:
      case None => tx.abortAndThrow(HostEntryGone(hostKey))
      case Some((vs, root)) =>
        if !from.matches(root.tier, root.orootObject) then
          tx.abortAndThrow(RootChanged(from, RootId(root.tier, root.orootObject)))
        stageRoot(vs, root.copy(tier = newTier, orootObject = onewRoot))

  /** As KVObjectRootManager's: a fresh read finding a root node fails InitialNodeAlreadyExists, aborting and staging
    * nothing; the nodes are allocated, then the host entry is rewritten at its revision as read, which holds the tree
    * empty until commit. A transaction already updating the host entry's node fails RootAlreadyModified, aborting. A
    * gone tree fails HostEntryGone, aborting: the gone read is an ordinary one, which can miss a committed write of the
    * entry not yet applied (a bucket just created), and staging nothing would add no requirement to catch that, so the
    * caller's transaction could commit without its puts. Callers map the failure after a settled re-read of the entry
    */
  def createInitialNode(contents: Map[Key, Value])(using tx: Transaction): Future[Unit] =
    def onSplit(newMinimum: Key, newNode: ObjectPointer): Future[Unit] =
      SplitFinalizationAction.addToTransaction(this, 1, newMinimum, newNode, tx)
      Future.unit

    readForWrite().flatMap:
      case None => tx.abortAndThrow(HostEntryGone(hostKey))
      case Some((vs, root)) =>
        if root.orootObject.isDefined then
          tx.abortAndThrow(InitialNodeAlreadyExists())
        for
          alloc <- root.nodeAllocator.getAllocatorForTier(0, root.kind)
          rptr <- NodeEncoding(root.kind).allocateChain(alloc, root.ordering, contents,
            root.nodeAllocator.getMaxNodeSize(0), onSplit)
          _ <- stageRoot(vs, root.copy(tier = 0, orootObject = Some(rptr))).recover:
            case err: MultipleDataUpdatesToObject => tx.abortAndThrow(RootAlreadyModified(err.objectPointer))
            case err: ConflictingRequirements => tx.abortAndThrow(RootAlreadyModified(err.objectPointer))
        yield ()

  /** A guard of the host entry at its revision as read fresh: the first node's creation, like every root change,
    * rewrites it. So does any other change of that entry (a bucket's grants), which then aborts the transaction too.
    * It folds into the transaction's own creation of the first node. A gone tree fails HostEntryGone, aborting, for
    * the reason `createInitialNode` gives
    */
  override def prepareGuardEmpty()(using tx: Transaction): Future[Boolean] =
    readForWrite().flatMap:
      case None => tx.abortAndThrow(HostEntryGone(hostKey))
      case Some((vs, root)) =>
        if root.orootObject.isDefined then
          Future.successful(false)
        else
          writeHostTree.prepareGuardKeys(List(hostKey -> vs.revision), Nil).map(_ => true)

  /** The host manager's type UUID and its encoding, the host key, the field id and the owner id: lengths and the
    * field id as 4-byte big-endian integers
    */
  def encode(): Array[Byte] =
    val hostData = host.encode()
    val arr = new Array[Byte](16 + 4 + hostData.length + 4 + hostKey.bytes.length + 4 + 16)
    val bb = ByteBuffer.wrap(arr)
    bb.order(ByteOrder.BIG_ENDIAN)
    putUUID(bb, host.typeId.uuid)
    bb.putInt(hostData.length)
    bb.put(hostData)
    bb.putInt(hostKey.bytes.length)
    bb.put(hostKey.bytes)
    bb.putInt(field.id)
    putUUID(bb, ownerId)
    arr

object EntryRootManager extends RootManagerFactory:

  val typeUUID: UUID = UUID.fromString("f4c3164c-0e9a-418a-835c-3139992c14e9")

  /** The revision a gone tree reads with. Nothing writes at it: write paths read the host entry fresh */
  private val GoneRevision = new ObjectRevision(new UUID(0, 0))

  private def putUUID(bb: ByteBuffer, uuid: UUID): Unit =
    bb.putLong(uuid.getMostSignificantBits)
    bb.putLong(uuid.getLeastSignificantBits)

  private def getUUID(bb: ByteBuffer): UUID = new UUID(bb.getLong(), bb.getLong())

  /** Decodes `encode`'s output, the host manager through the client's type registry. With NoCache, as the
    * finalization actions that decode root managers need
    */
  def createRootManager(client: AspenClient, data: Array[Byte]): EntryRootManager =
    val bb = ByteBuffer.wrap(data)
    bb.order(ByteOrder.BIG_ENDIAN)
    val hostType = getUUID(bb)
    val hostData = new Array[Byte](bb.getInt())
    bb.get(hostData)
    val keyBytes = new Array[Byte](bb.getInt())
    bb.get(keyBytes)
    val fieldId = bb.getInt()
    val owner = getUUID(bb)
    val factory = client.typeRegistry.getType[RootManagerFactory](hostType).getOrElse:
      throw new IllegalArgumentException(s"Unknown root manager type $hostType of an EntryRootManager's host tree")
    val field = RootField.fromId(fieldId).getOrElse:
      throw new IllegalArgumentException(s"Unknown root field $fieldId")
    new EntryRootManager(client, factory.createRootManager(client, hostData), Key(keyBytes), field, owner, NoCache)

/** The tree's host entry is gone, so it has no nodes to allocate */
final class HostEntryGone(hostKey: Key)
  extends IllegalStateException(s"The host entry $hostKey of an EntryRootManager's tree is gone")

/** A gone tree's node allocator: allocates nothing, and has no node size */
private final class GoneNodeAllocator(client: AspenClient, hostKey: Key) extends NodeAllocator(client, Nil):
  override def maxNodeSize(tier: Int): Int = throw HostEntryGone(hostKey)
  override def getMaxNodeSize(tier: Int): Int = throw HostEntryGone(hostKey)
  override def validate(kind: TreeKind): Future[Unit] =
    Future.failed(HostEntryGone(hostKey))
  override def getAllocatorForTier(tier: Int, kind: TreeKind): Future[ObjectAllocator] =
    Future.failed(HostEntryGone(hostKey))
