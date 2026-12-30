package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.cleanup.{CleanupDrainer, CleanupFixtures}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, IndexValue}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDescription, TransactionId}

import com.google.protobuf.ByteString

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

/** What the suites of `BulkDelete` and `BatchDelete` share: a bucket, what its index and cleanup queue hold, and bulk
  * deletes whose attempts a test sees and disturbs
  */
trait DeleteFixtures extends AmoebaS3Suite with CleanupFixtures:
  import BulkDelete.Item

  val Bucket = "bucket-a"
  val Segment = 8 * 1024

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  /** A bulk delete that notes the keys of every attempt staged and runs `atPrepared`, given the attempt's number, from
    * 1, and its keys, before the commit
    */
  class SeamDelete(f: Fixture, atPrepared: (Int, Seq[String]) => Future[Any] = (_, _) => Future.unit,
                   registry: Option[BucketRegistry] = None, store: Option[ObjectStore] = None)
      extends BulkDelete(f.gateway, registry.getOrElse(f.buckets), store.getOrElse(f.store)):
    private val staged = new ConcurrentLinkedQueue[Seq[String]]
    def attempts: List[Seq[String]] = staged.asScala.toList
    override private[amoebas3] def prepared(keys: Seq[String]): Future[Unit] =
      staged.add(keys)
      atPrepared(staged.size, keys).map(_ => ())

  case class Fixture(gateway: Gateway, buckets: BucketRegistry, record: BucketRecord,
                     through: Option[ObjectStore] = None):
    val store: ObjectStore = through.getOrElse(new SmallTreeStore(gateway, buckets, Segment, 256))

    def put(key: String, bytes: Array[Byte], lock: ObjectLock = ObjectLock.None): Future[ObjectInfo] =
      val digests = BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)
      store.put(PutObjectRequest(Authorize.Always, Bucket, key, bytes.length, ByteStream(bytes),
        Future.successful(digests), Owner, lock = lock))

    def putAll(keys: Seq[String], size: Int = 10): Future[Unit] =
      keys.grouped(10).foldLeft(Future.unit): (done, some) =>
        done.flatMap(_ => Future.traverse(some)(put(_, new Array[Byte](size))).map(_ => ()))

    def copy(from: String, to: String): Future[ObjectInfo] =
      store.copy(CopyObjectRequest(Authorize.Always, Authorize.Always, Bucket, to, CopySource(Bucket, from), Owner,
        None, _ => Right(()), None))

    /** A copy of `key` onto itself with new metadata */
    def copyOntoItself(key: String, metadata: ObjectMetadata = ObjectMetadata()): Future[ObjectInfo] =
      store.copy(CopyObjectRequest(Authorize.Always, Authorize.Always, Bucket, key, CopySource(Bucket, key), Owner,
        Some(metadata), _ => Right(()), None))

    def tag(key: String, tags: (String, String)*): Future[Unit] =
      store.putTags(PutObjectTagsRequest(Authorize.Always, Bucket, key, ObjectTags.stored(tags))).map(_ => ())

    def delete(key: String): Future[Unit] =
      store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key)).map(_ => ())

    /** The value that `bytes` hold; of a damaged version that was current again, its version and an empty object */
    def asRead(bytes: Array[Byte]): IndexValue =
      if IndexEntries.unreadableIn(bytes).isDefined then IndexEntries.parseOrDamaged("damaged", bytes)
      else IndexEntries.parse(bytes)

    /** Every value of the index, in key order */
    def index: Future[Vector[(String, IndexValue, ObjectRevision)]] =
      // By `foreach`, as `queued` walks, parsing after it
      val values = Vector.newBuilder[(Key, Array[Byte], ObjectRevision)]
      buckets.indexTree(Bucket, record).foreach: (_, k, vs) =>
        values += ((k, vs.value.bytes, vs.revision))
        Future.unit
      .map: _ =>
        values.result().map((k, bytes, revision) => (new String(k.bytes, "UTF-8"), asRead(bytes), revision))
          .sortBy(_._1)

    def items: Future[Vector[Item]] =
      index.map(_.collect { case (key, IndexValue(IndexValue.Value.Entry(e), _), revision) => Item(key, e, revision) })

    def objects: Future[Vector[String]] = items.map(_.map(_.key))

    /** The delete id of each tombstone */
    def tombstones: Future[Map[String, ByteString]] =
      index.map(_.collect { case (key, IndexValue(IndexValue.Value.Tombstone(t), _), _) => key -> t.deleteId }.toMap)

    def purges: Future[List[CleanupEntry.PurgeTombstone]] =
      queued(gateway).map(_.flatMap(_._2.entry.purgeTombstone))

    /** Every object the data of `item` takes */
    def objectsOf(item: Item): Future[List[ObjectPointer]] =
      IndexEntries.rootObject(item.entry) match
        case None => Future.successful(IndexEntries.segment(item.entry).toList)
        case Some(root) => segmentTree(client, root).map(tree => root :: tree.segments ++ tree.nodes)

    /** Writes `bytes` over the value at `key` */
    def overwrite(key: String, bytes: Array[Byte]): Future[Unit] =
      val indexKey = IndexEntries.indexKey(key)
      for
        held <- buckets.indexTree(Bucket, record).get(indexKey).map(_.get)
        _ <- client.transact: tx =>
          given Transaction = tx
          buckets.indexTree(Bucket, record, settled = false)
            .prepareUpdates(List(TKVLInsert(indexKey, Value(bytes), requiredRevision = Some(held.revision))), Nil)
      yield ()

    /** Passes over the queue, every entry due, until it is empty */
    def drain(): Future[Unit] =
      @volatile var now = System.currentTimeMillis() + 1.day.toMillis
      val drainer = CleanupDrainer.create(gateway, buckets, () => now)
      def round(left: Int): Future[Unit] =
        for
          _ <- waitForTransactionsToComplete()
          _ <- drainer.drainOnce()
          queue <- queued(gateway)
          _ <-
            if queue.isEmpty then Future.unit
            else if left == 0 then fail(s"the queue does not drain: $queue")
            else
              // Past any backoff of an entry whose handler collided
              now += CleanupDrainer.MaxBackoff.toMillis
              round(left - 1)
        yield ()
      round(20)

  def setup(): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID(), repackMinSavings = 100))
      _ = gateway = Some(started)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
      record <- buckets.getUnchecked(Bucket).map(_.get)
    yield Fixture(started, buckets, record)

  def keys(n: Int): Vector[String] = Vector.tabulate(n)(i => f"k$i%03d")

  /** An Unknown outcome for a transaction never sent */
  def unknown(): TransactionOutcomeUnknown =
    TransactionOutcomeUnknown(TransactionDescription(TransactionId(UUID.randomUUID()), HLCTimestamp.now, radicle, 0,
      Nil, Nil, primaryObjectIDA = Replication(3, 2), poolIDAMap = Map.empty))

  def failure() = new RuntimeException("a test's failure")

  def freed(pointers: Seq[ObjectPointer]): Future[Seq[Boolean]] =
    Future.traverse(pointers)(provenDeleted(client, _))
