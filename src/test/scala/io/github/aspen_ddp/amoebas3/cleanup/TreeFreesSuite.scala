package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, ObjectStore, RootObjects, SmallTreeStore}
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.PutObjectRequest
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{ListNode, NodeEncoding, Root}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectPointer, Value}

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.util.Random

class TreeFreesSuite extends AmoebaS3Suite with CleanupFixtures:

  private val Bucket = "bucket-a"
  private val Owner = "AKEY"
  /** Above the inline limit, so that each object of several segments is a tree of segments */
  private val Segment = 4096 + 1
  /** A few entries to a node of a tree of segments, so 40 segments make a tree of several tiers */
  private val NodeSize = 256

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry):
    val store = new SmallTreeStore(gateway, buckets, Segment, NodeSize)

    def record: Future[BucketRecord] = buckets.get(Bucket).map(_.get)

    /** The root object of `key`'s tree of segments */
    def rootObject(key: String): Future[KeyValueObjectPointer] =
      record.flatMap: r =>
        buckets.indexTree(Bucket, r).get(IndexEntries.indexKey(key)).map: ovs =>
          IndexEntries.parse(ovs.get.value.bytes).value match
            case IndexValue.Value.Entry(e) =>
              KeyValueObjectPointer(IndexEntries.tree(e).getOrElse(fail(s"$key is no tree")).rootObject.toByteArray)
            case other => fail(s"no object entry at $key: $other")

  private def setup(): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      Fixture(started, buckets)

  private def bytesOf(n: Int, seed: Int = 1): Array[Byte] =
    val b = new Array[Byte](n)
    new Random(seed).nextBytes(b)
    b

  private def put(store: ObjectStore, key: String, bytes: Array[Byte]): Future[Unit] =
    val md5 = MessageDigest.getInstance("MD5").digest(bytes)
    store.put(PutObjectRequest(Bucket, key, bytes.length, ByteStream(bytes),
      Future.successful(BodyDigests(bytes.length, md5, None)), Owner)).map(_ => ())

  /** The tree `root` heads: its tier, every node of every tier, and its tier-0 entries. Walks each tier from its
    * leftmost node along the links, so it finds every node once the tree's splits are finalized
    */
  private case class Walked(tier: Int, nodes: List[ObjectPointer], entries: List[(Key, Value)])

  private def walk(root: Root): Future[Walked] =
    val encoding = NodeEncoding(root.kind)
    def tierList(link: Option[(Key, ObjectPointer)], acc: List[ListNode]): Future[List[ListNode]] =
      link match
        case None => Future.successful(acc.reverse)
        case Some((minimum, pointer)) =>
          encoding.read(client, pointer, minimum, root.ordering, "test walk").flatMap: node =>
            tierList(node.link.map(l => (l.minimum, l.pointer)), node :: acc)
    def descend(tier: Int, leftmost: ObjectPointer, nodes: List[ObjectPointer]): Future[Walked] =
      tierList(Some((Key.AbsoluteMinimum, leftmost)), Nil).flatMap: list =>
        val all = nodes ++ list.map(_.pointer)
        if tier == 0 then
          Future.successful(Walked(root.tier, all, list.flatMap(_.entries)))
        else
          val first = list.head
          val down = first.get(Key.AbsoluteMinimum).getOrElse(first.entries.head._2)
          descend(tier - 1, ObjectPointer(down.bytes), all)
    root.orootObject match
      case None => Future.successful(Walked(root.tier, Nil, Nil))
      case Some(r) => descend(root.tier, r, Nil)

  private def segmentTree(rootObject: KeyValueObjectPointer): Future[Walked] =
    client.read(rootObject).flatMap(s => walk(Root(client, s.contents(RootObjects.TreeKey).value.bytes)))

  private def allProvenDeleted(pointers: Seq[ObjectPointer]): Future[List[Boolean]] =
    Future.traverse(pointers.toList)(provenDeleted(client, _))

  /** A fixture with a 40-segment object at "k", its splits finalized, its root object and its tree */
  private def segmented(): Future[(Fixture, KeyValueObjectPointer, Walked)] =
    for
      f <- setup()
      _ <- put(f.store, "k", bytesOf(40 * Segment))
      _ <- waitForTransactionsToComplete()
      rootObject <- f.rootObject("k")
      tree <- segmentTree(rootObject)
    yield
      (f, rootObject, tree)

  private def segmentsOf(tree: Walked): List[ObjectPointer] = tree.entries.map((_, v) => ObjectPointer(v.bytes))

  atest("freeSegmentTree frees every segment and node of a multi-tier tree"):
    audited: _ =>
      for
        (_, rootObject, tree) <- segmented()
        _ <- TreeFrees.freeSegmentTree(client, rootObject, segments = true)
        segments <- allProvenDeleted(segmentsOf(tree))
        nodes <- allProvenDeleted(tree.nodes)
        root <- provenDeleted(client, rootObject)
      yield
        tree.tier should be >= 2
        tree.entries.size shouldBe 40
        segments should contain only true
        nodes should contain only true
        root shouldBe false

  atest("freeSegmentTree without segments keeps them"):
    audited: _ =>
      for
        (_, rootObject, tree) <- segmented()
        _ <- TreeFrees.freeSegmentTree(client, rootObject, segments = false)
        segments <- allProvenDeleted(segmentsOf(tree))
        nodes <- allProvenDeleted(tree.nodes)
      yield
        segments should contain only false
        nodes should contain only true

  /** Runs `freeSegmentTree`'s deletion with a callback whose 3rd call fails with `failure` */
  private def interrupted(failure: Throwable) =
    audited: _ =>
      val calls = new AtomicInteger(0)
      for
        (_, rootObject, tree) <- segmented()
        failing = (_: Key, v: Value) =>
          if calls.incrementAndGet() == 3 then
            Future.failed(failure)
          else
            TreeFrees.freeSegment(client, v)
        err <- TreeFrees.deleteSegmentTree(client, rootObject, Some(failing)).failed
        partly <- allProvenDeleted(segmentsOf(tree))
        _ <- TreeFrees.freeSegmentTree(client, rootObject, segments = true)
        segments <- allProvenDeleted(segmentsOf(tree))
        nodes <- allProvenDeleted(tree.nodes)
      yield
        err.getMessage shouldBe "test: interrupted"
        partly.count(identity) shouldBe 2
        segments should contain only true
        nodes should contain only true

  atest("freeSegmentTree resumes after an interruption"):
    interrupted(StopRetrying(new Exception("test: interrupted")))

  atest("freeSegmentTree fails, rather than retrying, when a segment's free fails"):
    interrupted(new Exception("test: interrupted"))

  atest("freeSegmentTree of a freed root object does nothing"):
    audited: _ =>
      for
        (_, rootObject, tree) <- segmented()
        _ <- Frees.free(client, List(rootObject))
        _ <- TreeFrees.freeSegmentTree(client, rootObject, segments = true)
        segments <- allProvenDeleted(segmentsOf(tree))
      yield
        segments should contain only false

  atest("freeRecordedTree frees a bucket's index tree from its recorded root"):
    audited: _ =>
      val keys = (1 to 24).map(i => f"key-$i%03d").toList
      val seen = new AtomicInteger(0)
      val onEntry = (_: Key, _: ValueState) =>
        seen.incrementAndGet()
        Future.unit
      for
        f <- setup()
        store = new ObjectStore(f.gateway, f.buckets)
        // Inline objects of 3000 bytes: a few to a 16 KiB node
        _ <- keys.foldLeft(Future.unit)((prev, k) => prev.flatMap(_ => put(store, k, bytesOf(3000))))
        _ <- waitForTransactionsToComplete()
        record <- f.record
        recorded = record.indexRoot.toByteArray
        tree <- walk(Root(client, recorded))
        registry = f.gateway.service.tree(ServiceTree.Buckets, settled = false)
        registered <- registry.get(Buckets.registryKey(Bucket))
        _ <- client.transact: tx =>
          given Transaction = tx
          registry.prepareUpdates(Nil, Nil, deletesAtRevision = List(Buckets.registryKey(Bucket) ->
            registered.get.revision))
        _ <- TreeFrees.freeRecordedTree(client, recorded, onEntry)
        firstCount = seen.get
        nodes <- allProvenDeleted(tree.nodes)
        _ <- TreeFrees.freeRecordedTree(client, recorded, onEntry)
      yield
        tree.tier should be >= 1
        tree.entries.size shouldBe keys.size
        firstCount shouldBe keys.size
        nodes should contain only true
        seen.get shouldBe firstCount
