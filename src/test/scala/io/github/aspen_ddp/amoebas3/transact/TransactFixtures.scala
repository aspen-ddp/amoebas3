package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.accounts.Accounts
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketGrants, BucketRegistry}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue}
import io.github.aspen_ddp.amoebas3.credentials.{AccessKeys, AspenCredentialProvider}
import io.github.aspen_ddp.amoebas3.gateway.{Caretaker, Gateway}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, Versions, VersionFixtures}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.{InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, ObjectPointer}

import com.google.protobuf.ByteString

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

/** A gateway process with two buckets of `Owner`'s, whose segments are of 8 KiB, sessions of accounts with different
  * rights in them, and an object of the application's, which its transactions change beside the S3 objects
  */
trait TransactFixtures extends VersionFixtures:
  val OtherBucket = "bucket-b"

  /** Accounts granted a right in both buckets */
  val Reader: AccountId = AccountId.hashOf("reader")
  val Writer: AccountId = AccountId.hashOf("writer")

  /** A store that notes the segments allocated through it, by transactions that commit or not */
  class NotingStore(gateway: Gateway, buckets: BucketRegistry) extends VersionSeams(gateway, buckets):
    val segments = new ConcurrentLinkedQueue[ByteString]
    override private[amoebas3] def content(record: BucketRecord, bytes: Array[Byte])(using Transaction)
        : Future[IndexValue.ObjectEntry.Data] =
      super.content(record, bytes).map: data =>
        data.segment.foreach(segments.add)
        data

  /** A combining step that waits for `atPrepared` once all is staged */
  class SeamCombined(gateway: Gateway, buckets: BucketRegistry, store: NotingStore,
                     limit: FiniteDuration = 1.minute) extends Combined(gateway, buckets, store, limit):
    @volatile var atPrepared: () => Future[Any] = () => Future.unit
    override protected def prepared(): Future[Unit] = atPrepared().map(_ => ())

  /** `own`: the application's object. `ticks`: the clock of the cache of access keys, in nanoseconds */
  case class Setup(f: Fixture, store: NotingStore, process: GatewayProcess, keyIds: Map[AccountId, String],
                   own: DataObjectPointer, ticks: AtomicLong):
    val gateway: Gateway = f.gateway
    val buckets: BucketRegistry = f.buckets
    val owner: S3Session = as(Owner)

    def as(account: AccountId): S3Session = process.as(keyIds(account))

    /** A session of `Owner` through `combined` */
    def through(combined: Combined): S3Session = new S3Session(process.credentials, keyIds(Owner), combined)

    def seams(limit: FiniteDuration = 1.minute): SeamCombined = new SeamCombined(gateway, buckets, store, limit)

    /** What the application's object holds: how often it was changed */
    def owned: Future[Int] = client.settledReader.read(own).map(_.data.getByteArray.head.toInt)

    /** Stages the application's own change */
    def changeOwn()(using tx: Transaction): Future[Unit] =
      client.settledReader.read(own).map: state =>
        tx.overwrite(own, state.revision, DataBuffer(Array((state.data.getByteArray.head + 1).toByte)))

    /** One transaction of the application's change and `changes`, made through `s3` */
    def transact(changes: Change*)(using s3: S3Session = owner): Future[Vector[ChangeResult]] =
      client.transact: tx =>
        given Transaction = tx
        for
          _ <- changeOwn()
          results <- s3.prepare(changes*)
        yield
          results

    /** An object as HTTP puts it */
    def httpPut(bucket: String, key: String, bytes: Array[Byte], lock: ObjectLock = ObjectLock.None)
        : Future[ObjectInfo] =
      store.put(PutObjectRequest(Authorize.Always, bucket, key, bytes.length, ByteStream(bytes),
        Future.successful(BodyDigests.of(bytes)), Owner, lock = lock))

    def bytesAt(bucket: String, key: String): Future[Seq[Byte]] =
      for
        data <- store.get(GetObjectRequest(Authorize.Always, bucket, key, _ => Right(None)))
        bytes <- ByteStream.readAll(data.body, 1L << 24)
      yield
        bytes.toSeq

    def head(bucket: String, key: String): Future[ObjectInfo] =
      store.head(HeadObjectRequest(Authorize.Always, bucket, key))

    /** Every value of the index and the versions tree of `bucket`, by tree and key */
    def stored(bucket: String): Future[Map[(Boolean, Key), Seq[Byte]]] =
      def all(tree: TieredKeyValueList, current: Boolean): Future[List[((Boolean, Key), Seq[Byte])]] =
        val found = List.newBuilder[((Boolean, Key), Seq[Byte])]
        tree.foreach: (_, key, vs) =>
          found += (current, key) -> vs.value.bytes.toSeq
          Future.unit
        .map(_ => found.result())
      for
        record <- buckets.get(bucket, new AccessCheck(Authorize.Always))
        index <- all(buckets.indexTree(bucket, record), current = true)
        archived <- all(buckets.versionsTree(bucket, record), current = false)
      yield
        (index ++ archived).toMap

    /** All that the transactions of the application change: its object, and both buckets */
    def everything: Future[(Int, Map[(Boolean, Key), Seq[Byte]], Map[(Boolean, Key), Seq[Byte]])] =
      for
        _ <- waitForTransactionsToComplete()
        number <- owned
        a <- stored(Bucket)
        b <- stored(OtherBucket)
      yield
        (number, a, b)

    /** The segments, once the cleanup queue is empty, that are there and that no version names. Fails if one that a
      * version names is gone
      */
    def leaked(): Future[Seq[ObjectPointer]] =
      def isThere(segment: ByteString): Future[Boolean] =
        client.readMetadata(ObjectPointer(segment.toByteArray)).map(_ => true).recover:
          case _: InvalidObject => false
      for
        _ <- f.drain()
        buckets <- Future.traverse(List(Bucket, OtherBucket)): name =>
          stored(name).recover { case _: S3Error.NoSuchBucket => Map.empty }
        named = buckets.flatMap(_.values).flatMap(bytes => IndexEntries.parse(bytes.toArray).value.entry)
          .flatMap(_.data.segment).toSet
        there <- each(store.segments.asScala.toSet.union(named).toSeq)(s => isThere(s).map(s -> _))
      yield
        there.collect { case (segment, false) if named(segment) => segment } shouldBe empty
        there.collect { case (segment, true) if !named(segment) => ObjectPointer(segment.toByteArray) }

  def setupTransact(): Future[Setup] =
    for
      base <- setup()
      service = base.gateway.service
      store = new NotingStore(base.gateway, base.buckets)
      accounts = new Accounts(service)
      _ <- accounts.create("reader", Reader)
      _ <- accounts.create("writer", Writer)
      _ <- base.buckets.create(OtherBucket, Owner)
      grants = new BucketGrants(service)
      _ <- each(List(Bucket, OtherBucket)): bucket =>
        for
          _ <- grants.set(bucket, Reader, Set(Permission.Read))
          _ <- grants.set(bucket, Writer, Set(Permission.Write))
        yield ()
      keys = new AccessKeys(service)
      ids <- each(List(Owner, Stranger, Reader, Writer))(account => keys.create(account).map(account -> _.accessKeyId))
      ticks = new AtomicLong
      credentials = new AspenCredentialProvider(keys, base.gateway.config.credentialCacheTtl, () => ticks.get)
      process = new GatewayProcess(base.gateway, base.buckets, credentials,
        new AspenBackend(base.gateway, base.buckets, store), None, Future.unit, Promise[Caretaker]().future)
      allocator <- service.indexAllocator
      own <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: an object that nothing else names")
        allocator.allocateDataObject(DataBuffer(Array[Byte](0)))
      _ <- waitForTransactionsToComplete()
    yield
      Setup(base.through(store), store, process, ids.toMap, own, ticks)

  /** A test of transactions, after which nothing has leaked */
  protected def prepares(name: String)(body: Setup => Future[Any]): Unit =
    atest(name):
      audited: _ =>
        for
          s <- setupTransact()
          _ <- body(s)
          leaked <- s.leaked()
        yield
          leaked shouldBe empty

  /** The ids of the versions of `key` as clients see them, the newest first */
  protected def idsOf(f: Fixture, key: String): Future[Vector[String]] =
    f.versionsOf(key).map(_.map(v => Versions.shownId(v.value)))

  /** `f`, whose refusal is that of the change `index` with the code `code` */
  protected def refused(index: Int, code: String)(f: Future[Any]): Future[ChangeRefused] =
    f.failed.map:
      case refusal: ChangeRefused =>
        (refusal.index, refusal.error.code) shouldBe (index, code)
        refusal
      case other => fail(s"not refused: $other", other)
