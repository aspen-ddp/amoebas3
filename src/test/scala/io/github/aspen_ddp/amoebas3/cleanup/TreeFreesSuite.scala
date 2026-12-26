package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, ObjectStore, RootObjects, SmallTreeStore, TreeSlot}
import io.github.aspen_ddp.amoebas3.service.ServiceTree
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.{Authorize, PutObjectRequest}
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.Root
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectPointer, Value}

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.util.Random

class TreeFreesSuite extends AmoebaS3Suite with CleanupFixtures:

  private val Bucket = "bucket-a"
  /** Above the inline limit, so that each object of several segments is a tree of segments */
  private val Segment = 4096 + 1
  /** A few entries to a node of a tree of segments, so 40 segments make a tree of several tiers */
  private val NodeSize = 256
  private val ReadTimeout = 10.seconds

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private case class Fixture(gateway: Gateway, buckets: BucketRegistry):
    val store = new SmallTreeStore(gateway, buckets, Segment, NodeSize)

    def record: Future[BucketRecord] = buckets.getUnchecked(Bucket).map(_.get)

    /** The root object of `key`'s tree of segments */
    def rootObject(key: String): Future[KeyValueObjectPointer] =
      record.flatMap: r =>
        buckets.indexTree(Bucket, r).get(IndexEntries.indexKey(key)).map: ovs =>
          IndexEntries.parse(ovs.get.value.bytes).value match
            case IndexValue.Value.Entry(e) => IndexEntries.rootObject(e).getOrElse(fail(s"$key is no tree"))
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
    store.put(PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
      Future.successful(BodyDigests(bytes.length, md5, None)), Owner)).map(_ => ())

  private def allProvenDeleted(pointers: Seq[ObjectPointer]): Future[List[Boolean]] =
    Future.traverse(pointers.toList)(provenDeleted(client, _))

  /** A fixture with a 40-segment object at "k", its splits finalized, its root object and its tree */
  private def segmented(): Future[(Fixture, KeyValueObjectPointer, Walked)] =
    for
      f <- setup()
      _ <- put(f.store, "k", bytesOf(40 * Segment))
      _ <- waitForTransactionsToComplete()
      rootObject <- f.rootObject("k")
      tree <- segmentTree(client, rootObject)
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
        err <- TreeFrees.deleteSegmentTree(client, rootObject, TreeSlot.First, Some(failing)).failed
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

  /** A bucket's index tree of `keys`, inline objects of 3000 bytes (a few to a 16 KiB node), with the bucket
    * unregistered: its recorded root and the tree as walked
    */
  private def recordedIndexTree(keys: List[String]) =
    for
      f <- setup()
      store = new ObjectStore(f.gateway, f.buckets)
      _ <- keys.foldLeft(Future.unit)((prev, k) => prev.flatMap(_ => put(store, k, bytesOf(3000))))
      _ <- waitForTransactionsToComplete()
      record <- f.record
      recorded = record.indexRoot.toByteArray
      tree <- walk(client, Root(client, recorded))
      registry = f.gateway.service.tree(ServiceTree.Buckets, settled = false)
      registered <- registry.get(Buckets.registryKey(Bucket))
      _ <- client.transact: tx =>
        given Transaction = tx
        registry.prepareUpdates(Nil, Nil, deletesAtRevision = List(Buckets.registryKey(Bucket) ->
          registered.get.revision))
    yield
      (recorded, tree)

  private val indexKeys = (1 to 24).map(i => f"key-$i%03d").toList

  atest("freeRecordedTree frees a bucket's index tree from its recorded root"):
    audited: _ =>
      val seen = new AtomicInteger(0)
      val onEntry = (_: Key, _: ValueState) =>
        seen.incrementAndGet()
        Future.unit
      for
        (recorded, tree) <- recordedIndexTree(indexKeys)
        _ <- TreeFrees.freeRecordedTree(client, recorded, ReadTimeout, onEntry)
        firstCount = seen.get
        nodes <- allProvenDeleted(tree.nodes)
        _ <- TreeFrees.freeRecordedTree(client, recorded, ReadTimeout, onEntry)
      yield
        tree.tier should be >= 1
        tree.entries.size shouldBe indexKeys.size
        firstCount shouldBe indexKeys.size
        nodes should contain only true
        seen.get shouldBe firstCount

  atest("freeRecordedTree fails, rather than retrying, when a callback past the first node fails, and resumes"):
    audited: _ =>
      val calls = new AtomicInteger(0)
      for
        (recorded, tree) <- recordedIndexTree(indexKeys)
        // A callback a few entries past the first node's, whatever the node size
        failAt = tree.firstLeafEntries + 3
        failing = (_: Key, _: ValueState) =>
          if calls.incrementAndGet() == failAt then Future.failed(new Exception("test: interrupted"))
          else Future.unit
        err <- TreeFrees.freeRecordedTree(client, recorded, ReadTimeout, failing).failed
        failedAt = calls.get
        _ <- TreeFrees.freeRecordedTree(client, recorded, ReadTimeout, (_, _) => Future.unit)
        nodes <- allProvenDeleted(tree.nodes)
      yield
        err.getMessage shouldBe "test: interrupted"
        tree.firstLeafEntries should be < indexKeys.size
        // The entries of a node may run together, so more than the failing one can have been called, but not the
        // nodes after it
        failedAt should (be >= failAt and be < indexKeys.size)
        nodes should contain only true
