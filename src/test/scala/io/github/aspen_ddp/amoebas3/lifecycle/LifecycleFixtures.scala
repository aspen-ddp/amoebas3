package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Owner
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry, BucketSettings, Buckets,
  BucketVersioning as Versioning}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue, LifecycleRun}
import io.github.aspen_ddp.amoebas3.gateway.{CaretakingFixtures, Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.{IndexEntries, VersionId, Versions}
import io.github.aspen_ddp.amoebas3.uploads.UploadKeys
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectId, Value}
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor

import com.google.protobuf.ByteString

import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

/** What the suites of lifecycle runs share: a bucket with rules, whose gateways judge by a clock 3 days ahead */
trait LifecycleFixtures extends CaretakingFixtures:
  protected val Segment: Int = 8 * 1024

  protected def expire(id: String, prefix: String, days: Int = 1): LifecycleRule =
    LifecycleRule(id, enabled = true, LifecycleFilter(Some(prefix)), Some(LifecycleExpiration.Days(days)))

  protected def abortUploads(id: String, prefix: String): LifecycleRule =
    LifecycleRule(id, enabled = true, LifecycleFilter(Some(prefix)), None, Some(1))

  /** Old versions go a day after they stopped being current, but for the newest `newer` of them */
  protected def noncurrent(id: String, prefix: String, newer: Option[Int] = None): LifecycleRule =
    LifecycleRule(id, enabled = true, LifecycleFilter(Some(prefix)),
      noncurrentExpiration = Some(NoncurrentExpiration(1, newer)))

  /** Delete markers with nothing under them go at once */
  protected def loneMarkers(id: String, prefix: String): LifecycleRule =
    LifecycleRule(id, enabled = true, LifecycleFilter(Some(prefix)),
      Some(LifecycleExpiration.ExpiredDeleteMarker(true)))

  protected def rulesOf(rules: LifecycleRule*): LifecycleConfiguration = LifecycleConfiguration(rules.toVector)

  /** The clock by which everything written now is 3 days old */
  protected val ThreeDaysOn: () => Long = () => System.currentTimeMillis() + 3.days.toMillis

  protected def ahead(gateway: Gateway): Gateway =
    gateway.lifecycleClock = ThreeDaysOn
    gateway

  /** `body`, given what the runs of `gateway` have logged so far at `level` or above */
  protected def logging[A](level: scribe.Level)(body: (Gateway => List[String]) => Future[A]): Future[A] =
    val lines = new ConcurrentLinkedQueue[String]()
    val handler = scribe.handler.LogHandler(level)(r => lines.add(r.logOutput.plainText))
    LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.lifecycle.LifecycleTask", handler):
      body(gateway => lines.asScala.toList.filter(_.contains(gateway.id.toString)))

  /** The numbers of the summaries in `lines`: entries passed over, objects deleted, entries spared, failed on, and
    * uploads aborted
    */
  protected def summaries(lines: List[String]): List[List[Int]] =
    allNumbers(lines).map(numbers => List(0, 1, 5, 6, 7).map(numbers))

  /** Others of them: objects deleted, delete markers put, lone markers removed, old versions removed */
  protected def versionSummaries(lines: List[String]): List[List[Int]] = allNumbers(lines).map(_.slice(1, 5))

  private def allNumbers(lines: List[String]): List[List[Int]] =
    val pattern = (raw"(\d+) entries passed over, (\d+) objects deleted, (\d+) delete markers put, " +
      raw"(\d+) lone markers and (\d+) old versions removed, (\d+) entries spared, (\d+) failed, (\d+) uploads").r
    lines.flatMap(pattern.findFirstMatchIn).map(_.subgroups.map(_.toInt))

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

    def turn(to: BucketVersioning): Future[Unit] =
      new Versioning(gateway.service, buckets, settings).set(Bucket, new AccessCheck(Authorize.Always), to)

    /** The trees of the bucket, to write what no request does */
    def index: Future[TieredKeyValueList] = record.map(buckets.indexTree(Bucket, _, settled = false))
    def archive: Future[TieredKeyValueList] = record.map(buckets.versionsTree(Bucket, _, settled = false))

    /** Every version of every key that has one, as its value and its id, the current one first. Fails if a key has
      * archived ones and no current one, or if that does not name the archived null version
      */
    def versions: Future[Map[String, Vector[(VersionId, IndexValue)]]] =
      for
        r <- record
        current <- buckets.indexTree(Bucket, r).foldLeft(Vector.empty[(String, (VersionId, IndexValue))]):
          (acc, contents) =>
            acc ++ contents.toVector.map((k, vs) => new String(k.bytes, "UTF-8") -> vs.value.bytes).collect:
              case (key, bytes) if !isTombstone(bytes) =>
                val value = IndexEntries.parseOrDamaged(key, bytes)
                key -> (Versions.idOf(value) -> value)
        archived <- buckets.versionsTree(Bucket, r).foldLeft(Vector.empty[(String, (VersionId, IndexValue))]):
          (acc, contents) =>
            acc ++ contents.toVector.map: (k, vs) =>
              val (key, id) = VersionId.keyParts(k)
              key -> (id -> IndexEntries.parseOrDamaged(key, vs.value.bytes))
      yield
        val under = archived.groupMap(_._1)(_._2).view.mapValues(_.sortBy(_._1)).toMap
        val all = current.toMap.map((key, top) => key -> (top +: under.getOrElse(key, Vector.empty)))
        withClue("archived versions without a current one: "):
          under.keySet.diff(all.keySet) shouldBe empty
        for (key, versions) <- all if !IndexEntries.isDamaged(versions.head._2) do
          withClue(s"the null version of $key: "):
            Versions.nullVersion(versions.head._2) shouldBe
              versions.tail.find((_, v) => !IndexEntries.isDamaged(v) && Versions.isNull(v)).map(_._1)
        all

    /** `versions`, each as the size of its object, 0 for a delete marker and for what is damaged */
    def shapes: Future[Map[String, List[Int]]] =
      versions.map(_.view.mapValues(_.toList.map((_, value) => value.value.entry.fold(0)(_.size.toInt))).toMap)

    /** Objects of the sizes given at `key`, one over the other */
    def putSizes(key: String, sizes: Int*): Future[Unit] =
      sizes.foldLeft(Future.unit)((done, size) => done.flatMap(_ => put(key, size)))

    /** Deletes for good the version of `key` that is at `place`, the current one being at 0 */
    def removeVersion(key: String, place: Int): Future[Unit] =
      versions.flatMap: all =>
        store.delete(DeleteObjectRequest(Authorize.Always, Bucket, key, Some(Versions.shownId(all(key)(place)._2))))
      .map(_ => ())

    /** Writes `change` of the archived version of `key` at `place` in its stead */
    def alterArchived(key: String, place: Int)(change: IndexValue => Array[Byte]): Future[Unit] =
      for
        all <- versions
        (id, value) = all(key)(place)
        tree <- archive
        _ <- overwrite(tree, VersionId.treeKey(key, id), change(value))
      yield ()

    /** The nodes of the versions tree, by tier */
    def archiveNodes: Future[Map[Int, Set[ObjectId]]] =
      val nodes = new ConcurrentLinkedQueue[(Int, ObjectId)]
      for
        r <- record
        _ <- buckets.versionsTree(Bucket, r).foreachNode: (tier, pointer) =>
          nodes.add(tier -> pointer.id)
          Future.unit
      yield nodes.asScala.toList.groupMap(_._1)(_._2).view.mapValues(_.toSet).toMap

    /** Puts what the current version of `from` holds into the versions tree, as an older version of `key` */
    def forgeArchived(key: String, from: String): Future[Unit] =
      for
        all <- versions
        (id, value) = all(from).head
        tree <- archive
        _ <- overwrite(tree, VersionId.treeKey(key, id), Versions.archived(value, 1).toByteArray)
      yield ()

    /** The same of its current version */
    def alterCurrent(key: String)(change: IndexValue => Array[Byte]): Future[Unit] =
      for
        all <- versions
        tree <- index
        _ <- overwrite(tree, IndexEntries.indexKey(key), change(all(key).head._2))
      yield ()

    /** A run, from its claim to its end */
    def runOnce(): Future[Unit] =
      for
        claimed <- claim()
        _ = claimed shouldBe true
        _ <- done()
        _ <- idle()
      yield ()

    /** Has the bucket's next run come due, by this gateway's clock */
    def nextDay(): Future[Unit] =
      val before = gateway.lifecycleClock
      gateway.lifecycleClock = () => before() + 1.day.toMillis
      Future.unit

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
