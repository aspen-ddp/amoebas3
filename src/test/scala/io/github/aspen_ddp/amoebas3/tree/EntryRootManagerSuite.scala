package io.github.aspen_ddp.amoebas3.tree

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, NodeAllocator, LruTierCache, NoCache, Root,
  RootChanged, RootId, TierCache, TieredKeyValueList, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyValueObjectPointer, ObjectId, Value}
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.google.protobuf.ByteString

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** EntryRootManager over a bucket-shaped fixture: a BucketRecord under a key of the service's bucket registry, whose
  * index tree has small nodes so that splits come quickly. Its finalization actions run on the test network's hosts,
  * which load amoebas3's types (AmoebaS3Suite)
  */
class EntryRootManagerSuite extends AmoebaS3Suite:

  /** The index tree's node size: small, so a few thousand keys make several tiers */
  private val NodeSize = 512

  private val hostKey = Key("bucket".getBytes(UTF_8))

  private def key(i: Int): Key = Key(f"key-$i%05d".getBytes(UTF_8))
  private def value(i: Int): Value = Value(f"value-$i%05d".getBytes(UTF_8))

  /** Fails if `f` has not completed within `d`: a finalization action retrying forever never lets the test network
    * settle
    */
  private def within[A](d: FiniteDuration)(f: Future[A]): Future[A] =
    val p = Promise[A]()
    val timer = new java.util.Timer(true)
    timer.schedule(new java.util.TimerTask:
      def run(): Unit = p.tryFailure(new AssertionError(s"not complete within $d")), d.toMillis)
    f.onComplete: r =>
      timer.cancel()
      p.tryComplete(r)
    p.future

  private def settle(): Future[Unit] = within(120.seconds)(waitForTransactionsToComplete())

  private def registry(service: Service): TieredKeyValueList = service.tree(ServiceTree.Buckets, settled = false)

  /** A record of `owner` whose index and uploads trees are empty, with NodeSize nodes from the service's allocator */
  private def record(service: Service, owner: UUID): Future[BucketRecord] =
    service.indexAllocator.map: alloc =>
      val root = ByteString.copyFrom(
        Root(0, ByteArrayKeyOrdering, None, new NodeAllocator(client, List(alloc.allocatorId -> NodeSize))).encode())
      BucketRecord(owner = AccountIds.encode(Owner), creationId = ByteString.copyFrom(uuid2byte(owner)),
        indexRoot = root, uploadsRoot = root, versionsRoot = root)

  /** Stores `value` under hostKey: a test write, replay safe since it leaves the same value however often it runs */
  private def putHost(service: Service, value: Array[Byte]): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      tx.replaySafe("test: rewrites the host entry with a fixed value")
      registry(service).prepareUpdates(List(TKVLInsert(hostKey, Value(value))), Nil)

  private def deleteHost(service: Service): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      registry(service).prepareUpdates(Nil, List(hostKey))

  /** A service holding a fresh record under hostKey, and its owner id */
  private def bucket(): Future[(Service, UUID)] =
    val owner = UUID.randomUUID()
    for
      service <- newService()
      rec <- record(service, owner)
      _ <- putHost(service, rec.toByteArray)
    yield
      (service, owner)

  private def manager(service: Service, owner: UUID): EntryRootManager =
    new EntryRootManager(client, registry(service).rootManager, hostKey, RootField.BucketIndex, owner, NoCache)

  private def indexTree(service: Service, owner: UUID): TieredKeyValueList =
    new TieredKeyValueList(client, manager(service, owner))

  /** Inserts keys `from until to`, `batch` keys per transaction. New keys only: replay safe */
  private def insert(tree: TieredKeyValueList, from: Int, to: Int, batch: Int = 50): Future[Unit] =
    (from until to).grouped(batch).foldLeft(Future.unit): (prev, group) =>
      prev.flatMap: _ =>
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: inserts of keys no other write touches")
          tree.prepareUpdates(group.map(i => TKVLInsert(key(i), value(i))).toList, Nil)

  private def delete(tree: TieredKeyValueList, from: Int, to: Int, batch: Int = 50): Future[Unit] =
    (from until to).grouped(batch).foldLeft(Future.unit): (prev, group) =>
      prev.flatMap: _ =>
        client.transact: tx =>
          given Transaction = tx
          tree.prepareUpdates(Nil, group.map(key).toList)

  /** The index root as the record holds it now */
  private def storedRoot(service: Service): Future[Option[(UUID, Root)]] =
    registry(service).get(hostKey).map(_.flatMap(vs => RootField.BucketIndex.read(vs.value, client)))

  private def expectEmpty(rm: EntryRootManager): Future[Unit] =
    for
      (tier, _, onode) <- rm.getFreshRootNode()
      (cachedTier, _, cachedNode) <- rm.getRootNode()
      found <- new TieredKeyValueList(client, rm).get(key(1))
    yield
      (tier, onode, cachedTier, cachedNode, found) shouldBe (0, None, 0, None, None)

  /** On a gone host, a root update and the initial node's creation fail HostEntryGone, and a write through the tree
    * fails with it and commits nothing: the host entry is as it was and the tree still reads as empty
    */
  private def expectNoWrites(service: Service, rm: EntryRootManager): Future[Unit] =
    val update = client.newTransaction()
    val create = client.newTransaction()
    for
      hostBefore <- registry(service).get(hostKey)
      updateFailed <- rm.prepareRootUpdate(RootId(0, None), 1, None)(using update).failed
      createFailed <- rm.createInitialNode(Map(key(1) -> value(1)))(using create).failed
      writeFailed <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: an insert of a key no other write touches")
        new TieredKeyValueList(client, rm).prepareUpdates(List(TKVLInsert(key(1), value(1))), Nil)
      .failed
      hostAfter <- registry(service).get(hostKey)
      _ <- expectEmpty(rm)
    yield
      updateFailed shouldBe a [HostEntryGone]
      createFailed shouldBe a [HostEntryGone]
      writeFailed shouldBe a [HostEntryGone]
      hostAfter.map(_.revision) shouldBe hostBefore.map(_.revision)

  atest("inserts split the hosted tree several tiers deep and the record's root follows"):
    for
      (service, owner) <- bucket()
      _ <- insert(indexTree(service, owner), 0, 2000)
      _ <- settle()
      stored <- storedRoot(service)
      fresh = indexTree(service, owner)
      found <- (0 until 2000).foldLeft(Future.successful(0)): (prev, i) =>
        prev.flatMap: n =>
          fresh.get(key(i)).map(o => if o.exists(_.value.bytes.sameElements(value(i).bytes)) then n + 1 else n)
      walked <- fresh.foldLeft(0)((n, contents) => n + contents.size)
    yield
      stored.map(_._1) shouldBe Some(owner)
      assert(stored.get._2.tier >= 2)
      (found, walked) shouldBe (2000, 2000)

  atest("deletes join a tier-1 tree back to tier 0"):
    // 40 keys fit one tier-1 root
    for
      (service, owner) <- bucket()
      _ <- insert(indexTree(service, owner), 0, 40, batch = 10)
      _ <- settle()
      before <- storedRoot(service)
      _ = assert(before.get._2.tier == 1)
      _ <- delete(indexTree(service, owner), 5, 40, batch = 10)
      _ <- settle()
      after <- storedRoot(service)
      fresh = indexTree(service, owner)
      kept <- Future.sequence((0 until 5).map(i => fresh.get(key(i)).map(_.map(_.value.bytes.toList))))
      gone <- Future.sequence((5 until 40).map(i => fresh.get(key(i))))
      walked <- fresh.foldLeft(0)((n, contents) => n + contents.size)
    yield
      after.map(s => (s._1, s._2.tier)) shouldBe Some((owner, 0))
      kept shouldBe (0 until 5).map(i => Some(value(i).bytes.toList))
      gone.flatten shouldBe empty
      walked shouldBe 5

  atest("deletes join a tier-2 tree back to tier 0"):
    // 60 keys, ten to a transaction, take the tree to tier 2
    for
      (service, owner) <- bucket()
      _ <- insert(indexTree(service, owner), 0, 60, batch = 10)
      _ <- settle()
      before <- storedRoot(service)
      _ = assert(before.get._2.tier == 2, s"before tier == ${before.get._2.tier}")
      _ <- delete(indexTree(service, owner), 5, 60, batch = 10)
      _ <- settle()
      after <- storedRoot(service)
      fresh = indexTree(service, owner)
      kept <- Future.sequence((0 until 5).map(i => fresh.get(key(i)).map(_.map(_.value.bytes.toList))))
      gone <- Future.sequence((5 until 60).map(i => fresh.get(key(i))))
      walked <- fresh.foldLeft(0)((n, contents) => n + contents.size)
    yield
      after.map(s => (s._1, s._2.tier)) shouldBe Some((owner, 0))
      kept shouldBe (0 until 5).map(i => Some(value(i).bytes.toList))
      gone.flatten shouldBe empty
      walked shouldBe 5

  atest("prepareRootUpdate refuses a root other than the one decided from, staging nothing"):
    for
      (service, owner) <- bucket()
      _ <- insert(indexTree(service, owner), 0, 5)
      _ <- settle()
      before <- storedRoot(service)
      rm = manager(service, owner)
      tx = client.newTransaction()
      // The stored root's tier, but another root object: `matches` must compare the id
      stored = before.get._2.orootObject.get
      other = new KeyValueObjectPointer(ObjectId(UUID.randomUUID()), stored.poolId, stored.storePointer)
      from = RootId(before.get._2.tier, Some(other))
      failed <- rm.prepareRootUpdate(from, 0, None)(using tx).failed
      after <- storedRoot(service)
      walked <- indexTree(service, owner).foldLeft(0)((n, contents) => n + contents.size)
    yield
      failed shouldBe a [RootChanged]
      assert(tx.isEmpty)
      tx.result.value.flatMap(_.failed.toOption).exists(_.isInstanceOf[RootChanged]) shouldBe true
      assert(before.get._2.orootObject.isDefined)
      failed.asInstanceOf[RootChanged].found shouldBe RootId(before.get._2.tier, before.get._2.orootObject)
      after.map(s => (s._1, s._2.tier, s._2.orootObject)) shouldBe before.map(s => (s._1, s._2.tier, s._2.orootObject))
      walked shouldBe 5

  atest("deletes join it back down"):
    for
      (service, owner) <- bucket()
      _ <- insert(indexTree(service, owner), 0, 2000)
      _ <- settle()
      before <- storedRoot(service)
      _ = assert(before.get._2.tier >= 2)
      _ <- delete(indexTree(service, owner), 0, 2000)
      _ <- settle()
      after <- storedRoot(service)
      walked <- indexTree(service, owner).foldLeft(0)((n, contents) => n + contents.size)
    yield
      after.map(_._2.tier) shouldBe Some(0)
      walked shouldBe 0

  atest("a missing host entry reads as an empty tree"):
    for
      service <- newService()
      rm = manager(service, UUID.randomUUID())
      _ <- expectEmpty(rm)
      _ <- expectNoWrites(service, rm)
    yield
      succeed

  // An anyRoot cache keeps an empty root: the default one keeps only roots of tier 1 and up, gone or not
  atest("a gone tree is not cached: the entry written later is read through the same manager"):
    val owner = UUID.randomUUID()
    for
      service <- newService()
      cached = new EntryRootManager(client, registry(service).rootManager, hostKey, RootField.BucketIndex, owner,
        new LruTierCache(TierCache.DefaultNodesPerTier, anyRoot = true))
      (goneTier, _, goneNode) <- cached.getRootNode()
      goneRead <- new TieredKeyValueList(client, cached).get(key(1))
      rec <- record(service, owner)
      _ <- putHost(service, rec.toByteArray)
      _ <- insert(indexTree(service, owner), 0, 10)
      _ <- settle()
      (_, _, node) <- cached.getRootNode()
      found <- new TieredKeyValueList(client, cached).get(key(1))
    yield
      (goneTier, goneNode, goneRead) shouldBe (0, None, None)
      node should not be empty
      found.map(_.value.bytes.toList) shouldBe Some(value(1).bytes.toList)

  atest("a tombstone host reads as an empty tree"):
    val tombstone = IndexValue(IndexValue.Value.Tombstone(IndexValue.Tombstone(System.currentTimeMillis())))
    for
      service <- newService()
      _ <- putHost(service, tombstone.toByteArray)
      rm = manager(service, UUID.randomUUID())
      _ <- expectEmpty(rm)
      _ <- expectNoWrites(service, rm)
    yield
      succeed

  atest("an entry of another owner reads as an empty tree"):
    for
      (service, owner) <- bucket()
      _ <- insert(indexTree(service, owner), 0, 100)
      _ <- settle()
      rm = manager(service, UUID.randomUUID())
      _ <- expectEmpty(rm)
      _ <- expectNoWrites(service, rm)
      // The owner's tree is untouched
      found <- indexTree(service, owner).get(key(1))
    yield
      found.map(_.value.bytes.toList) shouldBe Some(value(1).bytes.toList)

  atest("a host entry deleted with a split pending leaves no finalization action retrying"):
    for
      (service, owner) <- bucket()
      // One batch of many keys into the empty tree: a chain of nodes, each after the first indexed by a pending split
      _ <- insert(indexTree(service, owner), 0, 300, batch = 300)
      _ <- deleteHost(service)
      _ <- settle()
      _ <- expectEmpty(manager(service, owner))
    yield
      succeed

  // The new record names the old tree's root (tier and node) under its own owner id: a pending split's action that
  // took it for its own would rewrite that root with the one it makes
  atest("a host entry recreated with a new owner before a pending split runs is left untouched"):
    val newOwner = UUID.randomUUID()
    for
      (service, owner) <- bucket()
      _ <- insert(indexTree(service, owner), 0, 300, batch = 300)
      oldRoot <- storedRoot(service).map(_.get._2)
      fresh <- record(service, newOwner)
      rec = fresh.withIndexRoot(ByteString.copyFrom(oldRoot.encode()))
      _ <- putHost(service, rec.toByteArray)
      _ <- settle()
      stored <- registry(service).get(hostKey)
      _ = assert(oldRoot.orootObject.isDefined)
      _ = stored.map(vs => BucketRecord.parseFrom(vs.value.bytes)) shouldBe Some(rec)
      _ <- expectEmpty(manager(service, owner))
    yield
      succeed

  atest("root updates are pinned"):
    for
      (service, owner) <- bucket()
      tree = indexTree(service, owner)
      _ <- audited: _ =>
        for
          // The initial node's creation (a chain, whose splits create a new root) and nothing else: not replay safe
          _ <- client.transact: tx =>
            given Transaction = tx
            tree.prepareUpdates((0 until 300).map(i => TKVLInsert(key(i), value(i))).toList, Nil)
          _ <- settle()
        yield ()
      stored <- storedRoot(service)
    yield
      assert(stored.get._2.tier >= 1)

  atest("each field of a bucket keeps its own root, and leaves the others and the rest as they are"):
    def rootOf(rec: BucketRecord, field: RootField): ByteString = field match
      case RootField.BucketIndex => rec.indexRoot
      case RootField.BucketUploads => rec.uploadsRoot
      case RootField.BucketVersions => rec.versionsRoot
    val ids = RootField.values.toList.map(_.id)
    val fields = ids.flatMap(RootField.fromId)
    def tree(service: Service, owner: UUID, field: RootField): TieredKeyValueList =
      new TieredKeyValueList(client,
        new EntryRootManager(client, registry(service).rootManager, hostKey, field, owner, NoCache))
    def stored(service: Service): Future[BucketRecord] =
      registry(service).get(hostKey).map(vs => BucketRecord.parseFrom(vs.get.value.bytes))
    for
      (service, owner) <- bucket()
      empty <- stored(service)
      // Each tree with a number of keys of its own, enough for a split
      _ <- insert(tree(service, owner, RootField.BucketVersions), 0, 300)
      _ <- settle()
      one <- stored(service)
      _ <- insert(tree(service, owner, RootField.BucketUploads), 0, 200)
      _ <- insert(tree(service, owner, RootField.BucketIndex), 0, 100)
      _ <- settle()
      all <- stored(service)
      counts <- Future.traverse(fields)(tree(service, owner, _).foldLeft(0)((n, contents) => n + contents.size))
    yield
      ids shouldBe List(1, 2, 3)
      Root(client, one.versionsRoot.toByteArray).tier should be >= 1
      one shouldBe empty.withVersionsRoot(one.versionsRoot)
      counts shouldBe List(100, 200, 300)
      fields.map(rootOf(all, _)).distinct should have size 3

  atest("encode and the factory round-trip"):
    for
      (service, owner) <- bucket()
      _ <- insert(indexTree(service, owner), 0, 100)
      rm = manager(service, owner)
      decoded = EntryRootManager.createRootManager(client, rm.encode())
      (tier, _, onode) <- rm.getFreshRootNode()
      (dtier, _, donode) <- decoded.getFreshRootNode()
    yield
      decoded.typeId shouldBe rm.typeId
      decoded.encode().toList shouldBe rm.encode().toList
      (dtier, donode.map(_.pointer)) shouldBe (tier, onode.map(_.pointer))

  // "deletes join it back down" with Aspen's own root manager
  atest("Aspen reproduction: KVObjectRootManager joins after deleting a tier-2 tree"):
    for
      service <- newService()
      alloc <- service.indexAllocator
      tx = client.newTransaction()
      _ = tx.replaySafe("test: a new tree under a key nothing else writes")
      frm <- KVObjectRootManager.createNewTree(client, service.root, Key(99), ByteArrayKeyOrdering,
        new NodeAllocator(client, List(alloc.allocatorId -> NodeSize)), Map())(using tx)
      _ <- tx.commit()
      rm <- frm
      tree = new TieredKeyValueList(client, rm)
      _ <- insert(tree, 0, 2000)
      _ <- settle()
      (before, _, _) <- rm.getFreshRootNode()
      _ = assert(before >= 2)
      _ <- delete(tree, 0, 2000)
      _ <- settle()
      (after, _, _) <- rm.getFreshRootNode()
    yield
      after shouldBe 0
