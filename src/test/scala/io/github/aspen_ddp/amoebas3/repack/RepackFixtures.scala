package io.github.aspen_ddp.amoebas3.repack

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.cleanup.{CleanupDrainer, CleanupFixtures, CleanupHandlers, QueueEntry}
import io.github.aspen_ddp.amoebas3.codec.{CleanupEntry, RepackEntry}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, RootInfo, RootObjects, SmallTreeStore, TreeSlot}
import io.github.aspen_ddp.amoebas3.uploads.Uploads
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.PinAudit
import io.github.aspen_ddp.aspen.client.TransactionOutcomeUnknown
import io.github.aspen_ddp.aspen.client.tkvl.Root
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{KeyValueObjectPointer, ObjectPointer}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, RefcountUpdate, TransactionDescription,
  TransactionId}

import java.security.MessageDigest
import java.util.UUID
import scala.concurrent.Future
import scala.util.Random

/** What the repack suites share: gateways over one bucket, whose Completes enroll rewrites */
trait RepackFixtures extends AmoebaS3Suite with CleanupFixtures:

  protected val MiB: Int = 1 << 20
  protected val Bucket = "bucket-a"

  /** The preferred size of the nodes of a tree of segments: a few entries each */
  private val NodeSize = 256

  /** Every gateway the test started */
  private var gateways = List.empty[Gateway]

  override def subFixtureTeardown(): Unit =
    gateways.foreach(_.stop())
    gateways = Nil

  /** A gateway serving `Bucket` in segments of `segment` bytes */
  protected class RepackFixture(val gateway: Gateway, val buckets: BucketRegistry, val segment: Int):
    val store = new SmallTreeStore(gateway, buckets, segment, NodeSize)
    val uploads = new Uploads(gateway, buckets, store)

    /** The cleanup's clock */
    @volatile var now: Long = System.currentTimeMillis()

    def grace: Long = gateway.config.dataGracePeriod.toMillis

    /** Another gateway of the service, over the same bucket */
    def another(configure: GatewayConfig => GatewayConfig = identity): Future[RepackFixture] =
      startGateway(configure).map(new RepackFixture(_, buckets, segment))

    /** Uploads parts of the sizes given, of `content(sizes*)`; answers the Complete to make */
    def parts(key: String, sizes: Int*): Future[CompleteUploadRequest] =
      for
        created <- uploads.create(CreateUploadRequest(Authorize.Always, Bucket, key, Owner))
        sent <- partsOf(sizes*).zipWithIndex.foldLeft(Future.successful(Vector.empty[CompletedPart])):
          case (done, (bytes, i)) =>
            for
              acc <- done
              part <- uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, key, created.uploadId, i + 1,
                bytes.length, ByteStream(bytes), Future.successful(digestsOf(bytes))))
            yield acc :+ CompletedPart(part.partNumber, part.etag)
      yield
        CompleteUploadRequest(Authorize.Always, Bucket, key, created.uploadId, sent)

    /** A multipart object at `key` of parts of the sizes given, of `content(sizes*)` */
    def upload(key: String, sizes: Int*): Future[ObjectInfo] = parts(key, sizes*).flatMap(uploads.complete)

    def delete(key: String): Future[Unit] =
      store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key)).map(_ => ())

    def copy(from: String, to: String): Future[Unit] =
      store.copy(CopyObjectRequest(Authorize.Always, Authorize.Always, Bucket, to, CopySource(Bucket, from), Owner,
        None, _ => Right(()), None))
        .map(_ => ())

    /** The bytes of the object at `key`, as a GET serves them */
    def bytes(key: String): Future[Array[Byte]] =
      store.get(GetObjectRequest(Authorize.Always, Bucket, key))
        .flatMap(data => ByteStream.readAll(data.body, 64L * MiB))

    def rootOf(key: String): Future[KeyValueObjectPointer] =
      for
        record <- buckets.getUnchecked(Bucket).map(_.get)
        held <- buckets.indexTree(Bucket, record).get(IndexEntries.indexKey(key))
      yield
        IndexEntries.rootObject(IndexEntries.parse(held.get.value.bytes).getEntry).get

    def rootInfo(key: String): Future[RootInfo] = rootOf(key).flatMap(rootInfoOf)

    /** The gateway's waiting list: its entries with their due times, in order */
    def waitingEntries: Future[List[(Long, RepackEntry)]] =
      gateway.waiting().foldLeft(List.empty[(Long, RepackEntry)]): (acc, contents) =>
        acc ++ contents.toList.map((k, vs) => (Gateway.dueOf(k), RepackEntry.parseFrom(vs.value.bytes)))

    /** The `FreeObject`s in the gateway's cleanup queue, with their due times */
    def freeObjects: Future[List[(Long, CleanupEntry.FreeObject)]] =
      queued(gateway).map(_.collect { case (due, CleanupEntry(CleanupEntry.Entry.FreeObject(o), _)) => due -> o })

    /** A cleanup pass at `now`, no entry backed off; answers how many entries it removed */
    def pass(handlers: CleanupHandlers = new CleanupHandlers(gateway, buckets)): Future[Int] =
      waitForTransactionsToComplete().flatMap: _ =>
        CleanupDrainer.create(gateway, buckets, () => now, Some(handlers)).drainOnce()

    /** Cleanup passes at `now` until nothing is due */
    def drain(): Future[Unit] =
      def round(left: Int): Future[Unit] =
        for
          _ <- pass()
          due <- queued(gateway).map(_.filter(_._1 <= now))
          _ <-
            if due.isEmpty then Future.unit
            else if left == 0 then fail(s"the queue does not drain: $due")
            else round(left - 1)
        yield ()
      round(20)

  protected def rootInfoOf(rootObject: KeyValueObjectPointer): Future[RootInfo] =
    RootObjects.read(client, rootObject, client.settledReader)

  /** Every object the data of `rootObject` takes: itself, its trees' nodes and segments, and its part table */
  protected def objectsOf(rootObject: KeyValueObjectPointer): Future[List[ObjectPointer]] =
    for
      _ <- waitForTransactionsToComplete()
      info <- rootInfoOf(rootObject)
      state <- client.settledReader.read(rootObject)
      roots = TreeSlot.values.toList.flatMap(slot => state.contents.get(slot.key))
      trees <- Future.traverse(roots)(vs => walk(client, Root(client, vs.value.bytes)))
    yield
      rootObject :: trees.flatMap(t => t.segments ++ t.nodes) ++ info.partTable

  /** Of each of `pointers`, whether it is proven deleted */
  protected def freed(pointers: List[ObjectPointer]): Future[List[Boolean]] =
    Future.traverse(pointers)(provenDeleted(client, _))

  /** An Unknown outcome for a transaction never sent */
  protected def unknown(): TransactionOutcomeUnknown =
    TransactionOutcomeUnknown(TransactionDescription(TransactionId(UUID.randomUUID()), HLCTimestamp.now, radicle, 0,
      Nil, Nil, primaryObjectIDA = Replication(3, 2), poolIDAMap = Map.empty))

  /** What the key-value updates of `txd` require of keys */
  protected def keyRequirements(txd: TransactionDescription): List[KeyValueUpdate.KeyRequirement] =
    txd.requirements.collect { case u: KeyValueUpdate => u.requirements }.flatten

  /** The gateway's cleanup queue, in order, as a handler is given it */
  protected def gatewayEntries(f: RepackFixture): Future[List[QueueEntry]] =
    f.gateway.cleanupQueue().foldLeft(List.empty[QueueEntry]): (acc, contents) =>
      acc ++ contents.toList.map((k, vs) => QueueEntry(k, vs.revision, Gateway.dueOf(k), vs.value.bytes))

  /** How many transactions freed the object `p` */
  protected def freesOf(audit: PinAudit, p: ObjectPointer): Int =
    audit.built.count(_.description.requirements.exists:
      case u: RefcountUpdate => u.objectPointer.id == p.id && u.newRefcount.count == 0
      case _ => false)

  private def digestsOf(bytes: Array[Byte]): BodyDigests =
    BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None)

  private def partsOf(sizes: Int*): Seq[Array[Byte]] =
    sizes.zipWithIndex.map: (size, i) =>
      val bytes = new Array[Byte](size)
      new Random(i + 1).nextBytes(bytes)
      bytes

  /** What `upload` stores for parts of the sizes given */
  protected def content(sizes: Int*): Array[Byte] = partsOf(sizes*).toArray.flatten

  private def startGateway(configure: GatewayConfig => GatewayConfig): Future[Gateway] =
    Gateway.start(client, configure(GatewayConfig("s3-test", UUID.randomUUID()))).map: started =>
      gateways = started :: gateways
      started

  /** A new service with `Bucket`, and a gateway of it */
  protected def setup(segment: Int = 4 * MiB,
                      configure: GatewayConfig => GatewayConfig = identity): Future[RepackFixture] =
    for
      service <- newService()
      gateway <- startGateway(configure)
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      new RepackFixture(gateway, buckets, segment)
