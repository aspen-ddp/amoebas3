package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSettings, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue, LifecycleRun}
import io.github.aspen_ddp.amoebas3.gateway.{CaretakingFixtures, Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.IndexEntries
import io.github.aspen_ddp.amoebas3.uploads.UploadKeys
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor

import com.google.protobuf.ByteString

import java.security.MessageDigest
import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt

/** What the suites of lifecycle runs share: a bucket with rules, whose gateways judge by a clock 3 days ahead */
trait LifecycleFixtures extends CaretakingFixtures:
  protected val Segment: Int = 8 * 1024

  protected def expire(id: String, prefix: String, days: Int = 1): LifecycleRule =
    LifecycleRule(id, enabled = true, LifecycleFilter(Some(prefix)), Some(LifecycleExpiration.Days(days)))

  protected def abortUploads(id: String, prefix: String): LifecycleRule =
    LifecycleRule(id, enabled = true, LifecycleFilter(Some(prefix)), None, Some(1))

  protected def rulesOf(rules: LifecycleRule*): LifecycleConfiguration = LifecycleConfiguration(rules.toVector)

  /** The clock by which everything written now is 3 days old */
  protected val ThreeDaysOn: () => Long = () => System.currentTimeMillis() + 3.days.toMillis

  protected def ahead(gateway: Gateway): Gateway =
    gateway.lifecycleClock = ThreeDaysOn
    gateway

  protected class LifecycleFixture(gateway: Gateway, buckets: BucketRegistry)
      extends RepackFixture(gateway, buckets, Segment):
    val settings = new BucketSettings(gateway.service, buckets)
    val rules = new LifecycleRules(gateway.service, buckets, settings)

    /** The same bucket through another gateway */
    def over(other: Gateway): LifecycleFixture = new LifecycleFixture(other, buckets)

    def record: Future[BucketRecord] = buckets.getUnchecked(Bucket).map(_.get)

    def setRules(some: LifecycleRule*): Future[Unit] =
      rules.set(Bucket, new AccessCheck(Authorize.Always), Some(rulesOf(some*)))

    def removeRules(): Future[Unit] = rules.set(Bucket, new AccessCheck(Authorize.Always), None)

    def claim(): Future[Boolean] = LifecycleRuns.claim(gateway, buckets, settings, Bucket)

    def put(key: String, size: Int = 10): Future[Unit] =
      val bytes = new Array[Byte](size)
      val digests = BodyDigests(size, MessageDigest.getInstance("MD5").digest(bytes), None)
      store.put(PutObjectRequest(Authorize.Always, Bucket, key, size, ByteStream(bytes), Future.successful(digests),
        Owner)).map(_ => ())

    def putAll(keys: Seq[String], size: Int = 10): Future[Unit] =
      keys.grouped(10).foldLeft(Future.unit): (done, some) =>
        done.flatMap(_ => Future.traverse(some)(put(_, size)).map(_ => ()))

    def objects: Future[Vector[String]] =
      record.flatMap: r =>
        buckets.indexTree(Bucket, r).foldLeft(Vector.empty[String]): (acc, contents) =>
          acc ++ contents.collect:
            case (k, vs) if !isTombstone(vs.value.bytes) => new String(k.bytes, "UTF-8")
        .map(_.sorted)

    private def isTombstone(bytes: Array[Byte]): Boolean =
      scala.util.Try(IndexValue.parseFrom(bytes)).toOption.exists(_.value.isTombstone)

    def entryOf(key: String): Future[IndexValue.ObjectEntry] =
      record.flatMap: r =>
        buckets.indexTree(Bucket, r).get(IndexEntries.indexKey(key))
          .map(vs => IndexEntries.parse(vs.get.value.bytes).getEntry)

    /** Begins an upload of `key` with one part; answers its record's key */
    def begin(key: String): Future[Key] =
      for
        created <- uploads.create(CreateUploadRequest(Authorize.Always, Bucket, key, Owner))
        bytes = new Array[Byte](10)
        digests = BodyDigests(10, MessageDigest.getInstance("MD5").digest(bytes), None)
        _ <- uploads.uploadPart(UploadPartRequest(Authorize.Always, Bucket, key, created.uploadId, 1, 10,
          ByteStream(bytes), Future.successful(digests)))
      yield
        UploadKeys.uploadKey(key, UploadKeys.parseId(created.uploadId).get)

    def liveUploads: Future[Vector[String]] =
      uploads.listUploads(ListUploadsRequest(Authorize.Always, Bucket)).map: page =>
        page.uploads.map(_.key).toVector

    /** The value of the run key, whatever it is */
    def runKey: Future[Array[Byte]] =
      held.map(_.contents(BucketSettings.RunKey).value.bytes)

    def run: Future[Option[LifecycleRun]] = runKey.map(b => Option.when(b.nonEmpty)(LifecycleRun.parseFrom(b)))

    def setRun(value: Array[Byte]): Future[Unit] =
      record.flatMap(r => setKey(client, Buckets.settingsObject(r), BucketSettings.RunKey, Some(value)))

    /** Waits until the last run is over; answers it */
    def done(): Future[LifecycleRun.Done] =
      eventually("the run is done", 60.seconds)(run.map(_.exists(_.state.isDone))).flatMap(_ => run.map(_.get.getDone))

    /** The settings object as it is */
    def held: Future[KeyValueObjectState] =
      record.flatMap(r => client.settledReader.read(Buckets.settingsObject(r)))

    def rulesId: Future[ByteString] = record.map(_.lifecycleId)

    /** The states of the gateway's task objects that hold a task */
    def tasks: Future[List[Map[Key, Array[Byte]]]] =
      for
        state <- client.settledReader.read(gateway.stateObject)
        executor <- client.settledReader.read(KeyValueObjectPointer(state.contents(Gateway.ExecutorKey).value.bytes))
        held <- Future.traverse(executor.contents.values.toList): vs =>
          client.settledReader.read(KeyValueObjectPointer(vs.value.bytes))
      yield
        held.map(_.contents.map((k, vs) => k -> vs.value.bytes)).filter(_.contains(SimpleTaskExecutor.TaskTypeKey))

    /** Waits until no task of the gateway is left, and none runs here */
    def idle(): Future[Unit] =
      eventually("the task object is free"):
        tasks.map(_.isEmpty && gateway.lifecycleRunning == 0)

    /** The position each task of the gateway saved: its walk, and the last key done as text */
    def positions: Future[List[(Int, String)]] =
      tasks.map(_.map(state => state(LifecycleTask.PositionKey)).map(b => (b(0).toInt, new String(b.drop(1), "UTF-8"))))

  /** Writes `bytes` over what `tree` holds at `key` */
  protected def overwrite(tree: TieredKeyValueList, key: Key, bytes: Array[Byte]): Future[Unit] =
    tree.get(key).flatMap: held =>
      client.transact: tx =>
        given Transaction = tx
        held match
          case Some(vs) =>
            tree.prepareUpdates(List(TKVLInsert(key, Value(bytes), requiredRevision = Some(vs.revision))), Nil)
          case None =>
            tx.replaySafe("test: a key written if absent")
            tree.prepareUpdates(List(TKVLInsert(key, Value(bytes), requireDoesNotExist = true)), Nil)

  protected def lifecycleSetup(rules: LifecycleRule*)
                              (configure: GatewayConfig => GatewayConfig = identity): Future[LifecycleFixture] =
    for
      f <- setup(configure = c => configure(c.copy(repackMinSavings = 100)))
      fixture = new LifecycleFixture(ahead(f.gateway), f.buckets)
      _ = started.add(f.gateway)
      _ <- if rules.isEmpty then Future.unit else fixture.setRules(rules*)
    yield
      fixture

  /** One more gateway of the service, or `id` started again. Its tasks are not resumed */
  protected def startGateway(id: UUID = UUID.randomUUID(),
                             configure: GatewayConfig => GatewayConfig = identity): Future[Gateway] =
    Gateway.start(client, configure(GatewayConfig("s3-test", id, repackMinSavings = 100)), resume = false).map: g =>
      started.add(g)
      ahead(g)
