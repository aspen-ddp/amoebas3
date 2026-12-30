package io.github.aspen_ddp.amoebas3.bench

import io.github.aspen_ddp.amoebas3.accounts.{AccountBeingRemoved, AccountExists, Accounts, NoSuchAccount}
import io.github.aspen_ddp.amoebas3.bucket.AccessCheck
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.gateway.GatewayConfig
import io.github.aspen_ddp.amoebas3.objects.{BulkDelete, IndexEntries, ObjectStore}
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Action}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.AspenClient

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicIntegerArray, AtomicLong}
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Random, Success}

/** The bench's sizes: `small` (rising-keys, overwrite and the patterns that delete prefilled keys), `part`
  * (one-upload), `queue` (queue: above the inline limit, so each overwrite queues a data free), `large` (large-puts: 4
  * segments), `keys` (the prefilled keys of delete-objects, bulk-delete and delete-beside), `deleteBatch` (the keys of
  * one DeleteObjects request) and `overwritten` (the keys that queue and overwrite overwrite)
  */
final case class Sizes(small: Int = 1024, part: Int = 1 << 20, queue: Int = 64 << 10, large: Int = 32 << 20,
                       keys: Int = 20000, deleteBatch: Int = 1000, overwritten: Int = 1000)

/** A random body of `size` bytes, sent as chunks of 64 KiB; its digests computed once */
private[bench] final class Payload(size: Int):
  private val chunks: Seq[Array[Byte]] =
    val bytes = new Array[Byte](size)
    Random.nextBytes(bytes)
    bytes.grouped(Payload.Chunk).toSeq
  val digests: Future[BodyDigests] =
    val md5 = MessageDigest.getInstance("MD5")
    chunks.foreach(md5.update)
    Future.successful(BodyDigests(size.toLong, md5.digest(), None))
  def length: Long = size.toLong
  def body(): ByteStream = ByteStream(chunks*)

private[bench] object Payload:
  val Chunk: Int = 64 * 1024
  private val bySize = TrieMap.empty[Int, Payload]
  /** The one shared payload of `size` bytes */
  def of(size: Int): Payload = bySize.getOrElseUpdate(size, new Payload(size))

/** What a point's variant runs: one operation of writer `writer`, and what the point does after its last: `finish`
  * deletes what the point wrote and still holds in the data pool (an FSIF pool's slot holds one object however
  * small, so a point leaving its objects behind uses up the pool's slots over a run)
  */
private[bench] trait Workload:
  def op(writer: Int): Future[Long]
  def finish(): Future[Unit] = Future.unit

/** A point's surroundings: its gateways, and its bucket, which `owner` owns */
private[bench] final case class PointContext(gateways: BenchGateways, bucket: String, owner: AccountId,
                                             concurrency: Int):
  def backend(writer: Int) = gateways.backend(writer)

  /** The check of a request by `owner` for `action` on `key` */
  def authorize(action: S3Action, key: String): Authorize = Authorization.authorize(owner, action, bucket, Some(key))

/** One side of a pattern. Each point (`setup`) starts its own gateways (`gatewayCount`, a drainer or none), creates a
  * fresh bucket `bench-<pattern>-<8 hex>`, owned by `owner`, and builds its workload by `workload`; `teardown` finishes
  * the workload, waits (at most `drainBound`) until the gateways' queues hold no entry that frees data, so a point
  * leaks none (a variant without a drainer starts one for this, its measurement over), and stops the gateways. Once a
  * gateway's liveness exited, operations fail with the reason
  */
private[bench] final class BenchVariant(val name: String,
                                        pattern: String,
                                        client: AspenClient,
                                        serviceName: String,
                                        owner: AccountId,
                                        gatewayCount: Int,
                                        drainer: Boolean,
                                        tuning: GatewayConfig => GatewayConfig,
                                        drainBound: FiniteDuration,
                                        workload: PointContext => Future[Workload]) extends Variant:
  private given ExecutionContext = client.clientContext

  private final class Running(val context: PointContext, val workload: Future[Workload]):
    val tornDown = new AtomicBoolean(false)

  @volatile private var running: Option[Running] = None

  /** The last point's gateways and bucket */
  def gateways: BenchGateways = running.get.context.gateways
  def bucket: String = running.get.context.bucket

  def setup(concurrency: Int): Future[Unit] =
    val gateways = new BenchGateways(client, serviceName, gatewayCount, drainer, tuning)
    val bucket = s"bench-$pattern-${UUID.randomUUID().toString.take(8)}"
    val context = PointContext(gateways, bucket, owner, concurrency)
    val built =
      for
        _ <- gateways.start()
        _ <- gateways.backend(0).createBucket(CreateBucketRequest(bucket, owner))
        w <- workload(context)
      yield w
    running = Some(Running(context, built))
    built.map(_ => ())

  def op(writer: Int): Future[Long] =
    val r = running.get
    r.context.gateways.exitReason match
      case Some(reason) => Future.failed(BenchGatewayExited(reason))
      case None => r.workload.flatMap(_.op(writer))

  /** Waits for the gateways' data frees; a bound hit is warned of on stderr */
  private def drained(gateways: BenchGateways): Future[Unit] =
    gateways.drained(drainBound).map:
      case Some(0L) => ()
      case Some(left) =>
        System.err.println(s"warning: bench point $pattern ($name) stops its gateways with $left data-freeing " +
          s"cleanup entries left after $drainBound: their data is not freed")
      case None =>
        System.err.println(s"warning: bench point $pattern ($name) stops its gateways without knowing whether " +
          "their data is freed: their cleanup queues could not be read")

  def teardown(): Future[Unit] =
    running match
      case Some(r) if !r.tornDown.getAndSet(true) =>
        r.workload.flatMap(_.finish())
          .recover:
            case err => scribe.warn(s"A bench point of $pattern ($name) did not finish cleanly: $err")
          .flatMap: _ =>
            if !drainer then
              r.context.gateways.startDrainers()
            drained(r.context.gateways)
          .map(_ => r.context.gateways.stop())
      case _ => Future.unit

/** The bench's eight patterns, each a pair of variants (hot, control) differing only in spreading their writes; but
  * delete-beside's differ in whether DeleteObjects run beside their DELETEs, and overwrite's in whether their bucket
  * keeps versions
  */
object Patterns:
  val names: List[String] =
    List("rising-keys", "one-upload", "queue", "delete-objects", "bulk-delete", "delete-beside", "large-puts",
      "overwrite")

  /** The name of the account that owns the bench's buckets and objects */
  val AccountName = "amoebas3-bench"

  /** The id of the account `AccountName` of `service`, created if there is none. Fails AccountBeingRemoved while it is
    * being removed
    */
  def account(service: Service): Future[AccountId] =
    given ExecutionContext = service.client.clientContext
    val accounts = new Accounts(service)
    accounts.find(AccountName).recoverWith:
      case _: NoSuchAccount =>
        accounts.create(AccountName).recoverWith:
          // By another run, since
          case _: AccountExists => accounts.find(AccountName)
    .map: found =>
      if found.removing then
        throw AccountBeingRemoved(found.name)
      found.id

  /** The patterns that delete prefilled keys until they run out */
  private val Consuming = Set("delete-objects", "bulk-delete", "delete-beside")

  /** The patterns whose hot side does more than its control, rather than the same at fewer places: no hot spot is to be
    * read from their ratio (`Report.verdict`)
    */
  private[bench] val ComparesCosts = Set("overwrite")

  /** The writers of a prefill */
  val PrefillWriters = 64

  /** The warm-up of a point of `name` for a warm-up `w`: none for delete-objects, bulk-delete and delete-beside, whose
    * keys a warm-up would consume (their points end when they run out), `w` for the others
    */
  def warmup(name: String, w: FiniteDuration): FiniteDuration =
    if Consuming(name) then Duration.Zero else w

  /** The largest concurrency the pattern `name` runs at, if it has one: that of the patterns whose keys run out.
    * delete-objects and bulk-delete prefill 10 batches per hot writer (and delete-objects' control runs 16 × as many
    * writers); delete-beside's writers share the same keys, however many they are
    */
  def maxConcurrency(name: String): Option[Int] =
    if Consuming(name) then Some(8) else None

  /** The keys delete-objects and bulk-delete prefill for a hot concurrency `c`, for hot and control alike:
    * `sizes.keys`, or 10 batches per hot writer when that is more, so a point measures deleting and not running out of
    * keys. A batch is `deleteBatch` keys for delete-objects, and a transaction's for bulk-delete. For delete-beside,
    * whose writers send no batches, the keys of its batches are `sizes.keys`
    */
  def prefillKeys(name: String, sizes: Sizes, c: Int): Int =
    name match
      case "delete-beside" => sizes.keys
      case "bulk-delete" => math.max(sizes.keys, BulkDelete.MaxBatch * c * 10)
      case _ => math.max(sizes.keys, sizes.deleteBatch * c * 10)

  /** How long a point's teardown waits, at most, for its gateways' data frees */
  val DrainBound: FiniteDuration = 60.seconds

  /** The concurrency the control of `name` runs at for a hot concurrency `c`: delete-objects' single DELETEs run
    * 16 × c. A DeleteObjects has one transaction in flight, of up to `BulkDelete.MaxBatch` keys. It deleted 16 keys at
    * once, a transaction each, when 16 was chosen, which is kept so that figures stay comparable
    */
  def controlConcurrency(name: String, c: Int): Int =
    if name == "delete-objects" then 16 * c else c

  /** (hot, control) of the pattern `name`, run as the account `owner`. `gateways` applies to rising-keys and
    * one-upload; `partLimit` is the part number at which one-upload starts a new upload (the largest S3 allows, unless
    * a test lowers it). `tuning` adjusts the gateways' configuration and `drainBound` bounds a teardown's wait for data
    * frees (tests shorten both)
    */
  def apply(name: String, client: AspenClient, serviceName: String, owner: AccountId, gateways: Int,
            sizes: Sizes = Sizes(), partLimit: Int = 10000, tuning: GatewayConfig => GatewayConfig = identity,
            drainBound: FiniteDuration = DrainBound): (Variant, Variant) =
    given ExecutionContext = client.clientContext
    def variant(side: String, count: Int, drainer: Boolean)(w: PointContext => Future[Workload]): Variant =
      new BenchVariant(side, name, client, serviceName, owner, count, drainer, tuning, drainBound, w)
    def both(count: (Int, Int), drainer: (Boolean, Boolean))(hot: PointContext => Future[Workload],
                                                              control: PointContext => Future[Workload]) =
      (variant("hot", count._1, drainer._1)(hot), variant("control", count._2, drainer._2)(control))
    def ready(w: Workload): Future[Workload] = Future.successful(w)

    name match
      case "rising-keys" =>
        val payload = Payload.of(sizes.small)
        both((gateways, gateways), (true, true))(
          ctx =>
            val counter = new AtomicLong()
            ready(w => put(ctx, w, f"log/${counter.getAndIncrement()}%016d", payload)),
          ctx => ready(w => put(ctx, w, UUID.randomUUID().toString, payload)))
      case "one-upload" =>
        val payload = Payload.of(sizes.part)
        both((gateways, gateways), (true, true))(
          ctx =>
            val shared = new RollingUpload(ctx, "upload", partLimit)
            shared.start().map(_ => uploadWorkload(ctx, payload, List(shared), _ => shared)),
          ctx =>
            val own = (0 until ctx.concurrency).map(w => new RollingUpload(ctx, f"upload-$w%02d", partLimit))
            Future.traverse(own)(_.start()).map(_ => uploadWorkload(ctx, payload, own.toList, own(_))))
      case "queue" =>
        val payload = Payload.of(sizes.queue)
        def key(i: Int) = f"k$i%04d"
        def overwrite(ctx: PointContext): Future[Workload] =
          ready(new Workload:
            def op(writer: Int): Future[Long] = put(ctx, writer, key(Random.nextInt(sizes.overwritten)), payload)
            override def finish(): Future[Unit] = deleteAll(ctx, (0 until sizes.overwritten).map(key)))
        both((1, 1), (true, false))(overwrite, overwrite)
      case "delete-objects" =>
        val payload = Payload.of(sizes.small)
        def deleting(ctx: PointContext, hotConcurrency: Int)
                    (delete: ConcurrentLinkedQueue[String] => Int => Future[Long]): Future[Workload] =
          prefill(ctx, prefillKeys(name, sizes, hotConcurrency), payload).map: keys =>
            new Workload:
              def op(writer: Int): Future[Long] = delete(keys)(writer)
              // The prefill's leftover keys stay in the point's bucket, used by no other point: they are inline
              // (sizes.small), holding no data slot, and deleting tens of thousands of them, at a few
              // hundred a second, would take longer than the point (BenchSettings.phaseBound)
        both((1, 1), (true, true))(
          ctx => deleting(ctx, ctx.concurrency)(keys => w => deleteBatch(ctx, w, keys, sizes.deleteBatch)),
          // The control runs `controlConcurrency` writers for its hot concurrency
          ctx => deleting(ctx, ctx.concurrency / 16)(keys => w => deleteOne(ctx, w, keys)))
      case "bulk-delete" =>
        val payload = Payload.of(sizes.small)
        // Batches of neighbours in the index on the hot side, scattered over it on the control's. No drainer runs
        // beside them: the drain of what they queue is timed after the point
        def deleting(side: String)(order: Vector[BulkDelete.Item] => Vector[BulkDelete.Item])
                    (ctx: PointContext): Future[Workload] =
          for
            _ <- prefill(ctx, prefillKeys(name, sizes, ctx.concurrency), payload)
            check = new AccessCheck(ctx.authorize(S3Action.DeleteObject, ""))
            record <- ctx.gateways.registry(0).get(ctx.bucket, check)
            items <- indexItems(ctx, record)
          yield
            val batches = new ConcurrentLinkedQueue(order(items).grouped(BulkDelete.MaxBatch).toSeq.asJava)
            new Workload:
              def op(writer: Int): Future[Long] = Option(batches.poll()) match
                case None => Future.successful(0L)
                case Some(batch) => bulkDelete(ctx, writer, record, batch)
              override def finish(): Future[Unit] = drainTombstones(ctx, s"$name ($side)")
        both((1, 1), (false, false))(deleting("hot")(identity), deleting("control")(Random.shuffle(_)))
      case "delete-beside" =>
        val payload = Payload.of(sizes.small)
        // The keys of the batches and, half as many, those of the single DELETEs, on both sides
        def prefilled(ctx: PointContext) =
          val batched = prefillKeys(name, sizes, ctx.concurrency)
          for
            forBatches <- prefill(ctx, batched, payload)
            singles <- prefill(ctx, batched / 2, payload)
          yield (forBatches, singles)
        both((1, 1), (true, true))(
          ctx => prefilled(ctx).map: (forBatches, singles) =>
            new BesideBatches(ctx, singles, forBatches, sizes.deleteBatch),
          ctx => prefilled(ctx).map: (_, singles) =>
            new Workload:
              def op(writer: Int): Future[Long] = deleteOne(ctx, writer, singles))
      case "large-puts" =>
        val payload = Payload.of(sizes.large)
        def key(w: Int, i: Int) = f"w$w%02d-$i"
        def puts(ctx: PointContext): Future[Workload] =
          val counts = new AtomicIntegerArray(ctx.concurrency)
          ready(new Workload:
            def op(writer: Int): Future[Long] =
              put(ctx, writer, key(writer, counts.getAndIncrement(writer) % 4), payload)
            override def finish(): Future[Unit] =
              deleteAll(ctx, for w <- 0 until ctx.concurrency; i <- 0 until 4 yield key(w, i)))
        both((1, 4), (true, true))(puts, puts)
      case "overwrite" =>
        val payload = Payload.of(sizes.small)
        val keys = Vector.tabulate(sizes.overwritten)(i => f"k$i%04d")
        // Every key is there before the point, so that each operation overwrites. The point leaves its bucket as it is,
        // tens of thousands of versions on the hot side: they are inline, as those of delete-objects
        def overwrite(ctx: PointContext): Future[Workload] =
          putAll(ctx, keys, payload).map: _ =>
            w => put(ctx, w, keys(Random.nextInt(keys.size)), payload)
        both((1, 1), (true, true))(
          ctx => keepVersions(ctx).flatMap(_ => overwrite(ctx)),
          overwrite)
      case other =>
        throw new IllegalArgumentException(s"No bench pattern $other (patterns: ${names.mkString(", ")})")

  private def put(ctx: PointContext, writer: Int, key: String, payload: Payload)
                 (using ExecutionContext): Future[Long] =
    ctx.backend(writer)
      .putObject(PutObjectRequest(ctx.authorize(S3Action.PutObject, key), ctx.bucket, key, payload.length,
        payload.body(), payload.digests, ctx.owner))
      .map(_ => 1L)

  /** `PrefillWriters` writers PUT `n` objects of `payload` at random keys; the keys, in the order written */
  private def prefill(ctx: PointContext, n: Int, payload: Payload)
                     (using ExecutionContext): Future[ConcurrentLinkedQueue[String]] =
    putAll(ctx, Vector.fill(n)(UUID.randomUUID().toString), payload)

  /** `PrefillWriters` writers PUT an object of `payload` at each of `keys`; the keys, in the order written */
  private def putAll(ctx: PointContext, keys: Vector[String], payload: Payload)
                    (using ExecutionContext): Future[ConcurrentLinkedQueue[String]] =
    val written = new ConcurrentLinkedQueue[String]()
    val next = new AtomicInteger(0)
    def writer(w: Int): Future[Unit] =
      val i = next.getAndIncrement()
      if i < keys.size then
        put(ctx, w, keys(i), payload).flatMap: _ =>
          written.add(keys(i))
          writer(w)
      else
        Future.unit
    Future.traverse((0 until PrefillWriters).toList)(writer).map(_ => written)

  /** Has the point's bucket keep versions */
  private def keepVersions(ctx: PointContext): Future[Unit] =
    ctx.backend(0).putBucketVersioning(PutBucketVersioningRequest(
      Authorization.authorize(ctx.owner, S3Action.PutBucketVersioning, ctx.bucket, None), ctx.bucket,
      BucketVersioning.Enabled))

  /** Deletes `keys` of the point's bucket (those not there too), by DeleteObjects of up to 1000 keys at a time. For a
    * bucket that keeps no versions: in another it would only add delete markers, and free nothing
    */
  private def deleteAll(ctx: PointContext, keys: Seq[String])(using ExecutionContext): Future[Unit] =
    keys.grouped(1000).foldLeft(Future.unit): (prior, batch) =>
      prior.flatMap: _ =>
        ctx.backend(0).deleteObjects(DeleteObjectsRequest(
          id => ctx.authorize(S3Action.DeleteObject, id.key), ctx.bucket,
          batch.map(ObjectIdentifier(_)).toVector))
          .flatMap: results =>
            results.collectFirst { case (id, Left(err)) => (id, err) } match
              case Some((id, err)) => Future.failed(new IllegalStateException(s"DeleteObjects refused ${id.key}: $err"))
              case None => Future.unit

  private def take(keys: ConcurrentLinkedQueue[String], n: Int): Vector[String] =
    Iterator.continually(keys.poll()).take(n).takeWhile(_ != null).toVector

  /** DeleteObjects of the next `n` keys; the keys it deleted. One key refused fails the operation */
  private def deleteBatch(ctx: PointContext, writer: Int, keys: ConcurrentLinkedQueue[String], n: Int)
                         (using ExecutionContext): Future[Long] =
    val batch = take(keys, n)
    if batch.isEmpty then
      Future.successful(0L)
    else
      ctx.backend(writer).deleteObjects(DeleteObjectsRequest(
        id => ctx.authorize(S3Action.DeleteObject, id.key), ctx.bucket,
        batch.map(ObjectIdentifier(_))))
        .flatMap: results =>
          results.collectFirst { case (id, Left(err)) => (id, err) } match
            case Some((id, err)) => Future.failed(new IllegalStateException(s"DeleteObjects refused ${id.key}: $err"))
            case None => Future.successful(results.size.toLong)

  private def deleteOne(ctx: PointContext, writer: Int, keys: ConcurrentLinkedQueue[String])
                       (using ExecutionContext): Future[Long] =
    Option(keys.poll()) match
      case None => Future.successful(0L)
      case Some(key) =>
        ctx.backend(writer)
          .deleteObject(DeleteObjectRequest(ctx.authorize(S3Action.DeleteObject, key), ctx.bucket, key))
          .map(_ => 1L)

  /** DELETEs of `singles`, beside one more client that sends DeleteObjects of `n` keys of `batched` without a pause,
    * from the first operation until those keys run out or `finish`. Once they have run out, an operation answers 0, so
    * that the point measures only the time beside that client; once a request of it failed, every operation fails.
    * `finish` prints how fast that client deleted
    */
  private final class BesideBatches(ctx: PointContext, singles: ConcurrentLinkedQueue[String],
                                    batched: ConcurrentLinkedQueue[String], n: Int)
                                   (using ExecutionContext) extends Workload:
    private val finishing = new AtomicBoolean(false)
    /** The keys the other client deleted, and how long its requests took, once they have ended */
    private val deletedByBatches = new AtomicLong()
    @volatile private var batchSeconds = 0.0

    /** The other client's requests, one after another. Started by the first use */
    private lazy val batches: Future[Unit] =
      val started = System.nanoTime()
      Future.delegate(next()).andThen:
        case _ => batchSeconds = (System.nanoTime() - started) / 1e9

    private def next(): Future[Unit] =
      if finishing.get() then
        Future.unit
      else
        deleteBatch(ctx, 0, batched, n).flatMap: deleted =>
          deletedByBatches.addAndGet(deleted)
          if deleted == 0 then Future.unit else next()

    def op(writer: Int): Future[Long] =
      batches.value match
        case None => deleteOne(ctx, writer, singles)
        case Some(Success(_)) => Future.successful(0L)
        case Some(Failure(err)) => Future.failed(err)

    /** Stops the other client and waits for its request */
    override def finish(): Future[Unit] =
      finishing.set(true)
      batches.andThen:
        case _ =>
          val keys = deletedByBatches.get()
          println(f"delete-beside at concurrency ${ctx.concurrency}: the batch client deleted $keys keys in " +
            f"$batchSeconds%.1f s, ${keys / batchSeconds}%.1f keys/s")

  /** The objects of the point's bucket, in key order, as a lifecycle run would read them */
  private def indexItems(ctx: PointContext, record: BucketRecord)
                        (using ExecutionContext): Future[Vector[BulkDelete.Item]] =
    val items = Vector.newBuilder[BulkDelete.Item]
    ctx.gateways.registry(0).indexTree(ctx.bucket, record, deadlinePerRead = true).foreach: (_, key, vs) =>
      val name = new String(key.bytes, UTF_8)
      items += BulkDelete.Item(name, IndexEntries.parse(vs.value.bytes).getEntry, vs.revision)
      Future.unit
    .map(_ => items.result())

  /** One `BulkDelete.delete` of `batch`; its keys. One not deleted fails the operation */
  private def bulkDelete(ctx: PointContext, writer: Int, record: BucketRecord, batch: Vector[BulkDelete.Item])
                        (using ExecutionContext): Future[Long] =
    val gateway = ctx.gateways.gateway(writer)
    val buckets = ctx.gateways.registry(writer)
    new BulkDelete(gateway, buckets, new ObjectStore(gateway, buckets))
      .delete(ctx.bucket, record, batch)((_, _) => false, (), () => Future.successful(true))
      .map: result =>
        if result.deleted != batch.size then
          throw new IllegalStateException(s"A bulk delete of ${batch.size} objects ended as $result")
        result.deleted.toLong

  /** Starts the drainer of the point's gateway, by a clock that has every purge of a tombstone due, and prints how
    * fast it purges what the point deleted
    */
  private def drainTombstones(ctx: PointContext, label: String)(using ExecutionContext): Future[Unit] =
    val gateway = ctx.gateways.gateway(0)
    def drained(): Future[Unit] =
      BenchGateways.holdsTombstones(gateway).flatMap: left =>
        if !left then Future.unit
        else gateway.service.client.after(BenchGateways.DrainPoll).flatMap(_ => drained())
    BenchGateways.queuedTombstones(gateway).flatMap: tombstones =>
      val started = System.nanoTime()
      ctx.gateways.startDrainers(() => System.currentTimeMillis() + IndexEntries.TombstonePurgeDelay.toMillis)
      drained().map: _ =>
        val seconds = (System.nanoTime() - started) / 1e9
        println(f"$label at concurrency ${ctx.concurrency}: $tombstones tombstones drained in $seconds%.1f s, " +
          f"${tombstones / seconds}%.1f keys/s")

  /** UploadPart of `payload` into the upload `of(writer)` gives; `finish` aborts every upload of `all` */
  private def uploadWorkload(ctx: PointContext, payload: Payload, all: List[RollingUpload],
                             of: Int => RollingUpload)(using ExecutionContext): Workload =
    new Workload:
      def op(writer: Int): Future[Long] =
        of(writer).nextPart().flatMap: (uploadId, part) =>
          val key = of(writer).key
          ctx.backend(writer).uploadPart(UploadPartRequest(ctx.authorize(S3Action.PutObject, key), ctx.bucket, key,
            uploadId, part, payload.length, payload.body(), payload.digests)).map(_ => 1L)
      override def finish(): Future[Unit] =
        Future.traverse(all)(_.abortAll()).map(_ => ())

  /** The uploads of `key`, one at a time: each takes part numbers 1 to `partLimit`, then a new one is created */
  private final class RollingUpload(ctx: PointContext, val key: String, partLimit: Int)(using ExecutionContext):
    private final class Upload(val id: String):
      val next = new AtomicInteger(0)

    /** Every upload created, for `abortAll` */
    private val created = new ConcurrentLinkedQueue[Future[Upload]]()
    @volatile private var current: Future[Upload] = Future.never

    private def create(): Future[Upload] =
      ctx.backend(0)
        .createMultipartUpload(CreateUploadRequest(ctx.authorize(S3Action.PutObject, key), ctx.bucket, key, ctx.owner))
        .map(u => Upload(u.uploadId))

    /** Replaces `seen` with a new upload, unless another caller already did */
    private def roll(seen: Future[Upload]): Unit = synchronized:
      if current eq seen then
        current = create()
        created.add(current)

    def start(): Future[Unit] =
      roll(current)
      current.map(_ => ())

    /** The upload and part number of the next part. A failed creation fails this, and the next call tries again */
    def nextPart(): Future[(String, Int)] =
      val seen = current
      seen.transformWith:
        case Success(u) =>
          val n = u.next.incrementAndGet()
          if n <= partLimit then
            Future.successful((u.id, n))
          else
            roll(seen)
            nextPart()
        case Failure(err) =>
          roll(seen)
          Future.failed(err)

    def abortAll(): Future[Unit] =
      Future.traverse(created.asScala.toList): f =>
        f.transformWith:
          case Success(u) => ctx.backend(0).abortMultipartUpload(AbortUploadRequest(
            ctx.authorize(S3Action.AbortMultipartUpload, key), ctx.bucket, key, u.id))
          case Failure(_) => Future.unit
      .map(_ => ())
