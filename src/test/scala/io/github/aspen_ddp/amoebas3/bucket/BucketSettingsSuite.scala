package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Action, S3Error}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, CorsConfiguration, CorsRule, DeleteBucketCorsRequest,
  DeleteBucketRequest, DeleteObjectRequest, GetBucketCorsRequest, ObjectInfo, PutBucketCorsRequest,
  PutObjectRequest}
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectRevision}

import com.google.protobuf.ByteString
import org.scalatest.Assertion

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.jdk.CollectionConverters.*

/** What the suites of settings share */
trait SettingsFixtures extends GrantFixtures:
  this: AmoebaS3Suite =>

  private var gateways: List[Gateway] = Nil

  override def subFixtureTeardown(): Unit =
    gateways.foreach(_.stop())
    gateways = Nil

  protected def startGateway(service: Service): Future[Gateway] =
    Gateway.start(client, GatewayConfig(service.name, UUID.randomUUID())).map: gateway =>
      gateways = gateway :: gateways
      gateway

  /** Settings that count their reads and the changes prepared, and run what `atPrepare` gives for the number of a
    * change prepared, before its transaction commits
    */
  protected class SeamSettings(service: Service, buckets: BucketRegistry,
                               atPrepare: PartialFunction[Int, Future[Any]] = PartialFunction.empty)
      extends BucketSettings(service, buckets):
    val prepares = new AtomicInteger
    val reads = new AtomicInteger
    override private[bucket] def prepared(): Future[Unit] =
      atPrepare.applyOrElse(prepares.incrementAndGet(), _ => Future.unit).map(_ => ())
    override private[amoebas3] def settingsRead(bucket: String): Unit = reads.incrementAndGet()

  /** A registry that runs what `atGet` gives for the number of a request's read of a record, before it */
  protected class SeamRegistry(service: Service, atGet: PartialFunction[Int, Future[Any]] = PartialFunction.empty)
      extends BucketRegistry(service):
    val gets = new AtomicInteger
    val guards = new AtomicInteger
    override def getRevised(name: String, check: AccessCheck): Future[(BucketRecord, ObjectRevision)] =
      atGet.applyOrElse(gets.incrementAndGet(), _ => Future.unit).flatMap(_ => super.getRevised(name, check))
    override def prepareGuardLive(name: String, check: AccessCheck)(using Transaction): Future[BucketRecord] =
      guards.incrementAndGet()
      super.prepareGuardLive(name, check)

  protected def always: AccessCheck = new AccessCheck(Authorize.Always)

  protected def bytes(s: String): Array[Byte] = s.getBytes(UTF_8)

  protected def set(settings: BucketSettings, value: String): Future[Unit] =
    settings.write(Bucket, always, BucketSetting.Cors, bytes(value))

  protected def get(settings: BucketSettings): Future[String] =
    settings.read(Bucket, always, BucketSetting.Cors).map(new String(_, UTF_8))

  /** The settings object of `Bucket` as it is */
  protected def stored(buckets: BucketRegistry): Future[KeyValueObjectState] =
    buckets.getUnchecked(Bucket).flatMap(record => client.settledReader.read(Buckets.settingsObject(record.get)))

  /** Deletes the settings object of `Bucket`, which its record goes on naming */
  protected def deleteSettings(buckets: BucketRegistry): Future[Unit] =
    stored(buckets).flatMap(settings => deleteObject(settings.pointer))

  /** Deletes the object `pointer`, whatever names it */
  protected def deleteObject(pointer: KeyValueObjectPointer): Future[Unit] =
    for
      state <- client.settledReader.read(pointer)
      _ <- client.transact: tx =>
        tx.setRefcount(state.pointer, state.refcount, state.refcount.decrement())
        Future.unit
      _ <- waitForTransactionsToComplete()
      deleted <- provenDeleted(client, state.pointer)
    yield
      deleted shouldBe true
      ()

  /** Deletes `Bucket`, and creates it for `owner` */
  protected def recreate(service: Service, gateway: Gateway, owner: AccountId = Owner): Future[Unit] =
    val buckets = new BucketRegistry(service)
    for
      _ <- buckets.delete(Bucket, gateway, Authorize.Always)
      _ <- buckets.create(Bucket, owner)
    yield ()

  protected def putObject(backend: AspenBackend, key: String): Future[Any] =
    putBytes(backend, key, bytes(s"content of $key"))

  protected def putBytes(backend: AspenBackend, key: String, data: Array[Byte]): Future[ObjectInfo] =
    val digests = BodyDigests(data.length, MessageDigest.getInstance("MD5").digest(data), None)
    backend.putObject(PutObjectRequest(Authorize.Always, Bucket, key, data.length, ByteStream(data),
      Future.successful(digests), Owner))

class BucketSettingsSuite extends AmoebaS3Suite, SettingsFixtures:

  atest("a setting is written, read, replaced and unset"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        settings = new BucketSettings(service, buckets)
        unset <- get(settings)
        _ <- set(settings, "one")
        first <- get(settings)
        _ <- set(settings, "another")
        second <- get(settings)
        _ <- set(settings, "")
        last <- get(settings)
        held <- stored(buckets)
      yield
        List(unset, first, second, last) shouldBe List("", "one", "another", "")
        held.contents.keySet shouldBe BucketSettings.initialContent.keySet

  atest("a new bucket's settings object holds every setting and the run key, all empty"):
    for
      (_, buckets, _) <- setup()
      held <- stored(buckets)
    yield
      held.contents.keySet shouldBe (1 to 4).map(Key(_)).toSet
      held.contents.values.map(_.value.bytes.length).toSet shouldBe Set(0)

  atest("a value already there is not written again"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        settings = new SeamSettings(service, buckets)
        _ <- set(settings, "")
        untouched = settings.prepares.get
        _ <- set(settings, "one")
        _ <- waitForTransactionsToComplete()
        before <- stored(buckets)
        _ <- set(settings, "one")
        _ <- waitForTransactionsToComplete()
        after <- stored(buckets)
      yield
        untouched shouldBe 0
        settings.prepares.get shouldBe 1
        after.revision shouldBe before.revision
        after.contents(BucketSetting.Cors.key).revision shouldBe before.contents(BucketSetting.Cors.key).revision

  atest("a refused check changes and reads nothing"):
    audited: _ =>
      def refused = new AccessCheck(Authorization.authorize(Stranger, S3Action.PutBucketCORS, Bucket, None))
      for
        (service, buckets, _) <- setup()
        _ <- set(new BucketSettings(service, buckets), "one")
        settings = new SeamSettings(service, buckets)
        write <- settings.write(Bucket, refused, BucketSetting.Cors, bytes("two")).failed
        read <- settings.read(Bucket, refused, BucketSetting.Cors).failed
        reads = settings.reads.get
        kept <- get(settings)
      yield
        write shouldBe a[S3Error.AccessDenied]
        read shouldBe a[S3Error.AccessDenied]
        reads shouldBe 0
        settings.prepares.get shouldBe 0
        kept shouldBe "one"

  atest("a missing bucket is NoSuchBucket"):
    for
      (service, buckets, _) <- setup()
      settings = new BucketSettings(service, buckets)
      write <- settings.write("missing", always, BucketSetting.Cors, bytes("one")).failed
      read <- settings.read("missing", always, BucketSetting.Cors).failed
    yield
      List(write, read) shouldBe List.fill(2)(S3Error.NoSuchBucket("missing"))

  // Collisions

  // The attempts are counted through seams, not with RetryCounters: those count for the whole process, in which other
  // suites change settings and put objects at once
  atest("content writes and changes of settings do not collide"):
    audited: _ =>
      def put40(backend: AspenBackend): Future[Any] =
        Future.sequence((1 to 40).map(i => putObject(backend, f"${i * 7919 % 100000}%05d-key")))
      for
        (service, _, _) <- setup()
        gateway <- startGateway(service)
        buckets = new SeamRegistry(service)
        backend = new AspenBackend(gateway, buckets)
        // So that the puts counted find the keys there, and the index tree with its first node
        _ <- inTurn(1 to 40)(i => putObject(backend, f"${i * 7919 % 100000}%05d-key"))
        _ <- waitForTransactionsToComplete()
        _ = buckets.guards.set(0)
        _ <- put40(backend)
        alone = buckets.guards.getAndSet(0)
        _ <- waitForTransactionsToComplete()
        settings = new SeamSettings(service, new BucketRegistry(service))
        puts = put40(backend)
        _ <- inTurn(1 to 20)(i => set(settings, s"value $i"))
        _ <- puts
        beside = buckets.guards.get
        last <- get(settings)
      yield
        settings.prepares.get shouldBe 20
        alone shouldBe 40
        beside shouldBe 40
        last shouldBe "value 20"

  atest("two changes at once both succeed, and one of them stays"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        raced = new SeamSettings(service, buckets,
          { case 1 => set(new BucketSettings(service, buckets), "other") })
        _ <- set(raced, "one")
        last <- get(raced)
      yield
        raced.prepares.get shouldBe 2
        last shouldBe "one"

  atest("10 changes at once all succeed, and one of them stays"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        values = (1 to 10).map(i => s"value $i")
        _ <- Future.traverse(values)(set(new BucketSettings(service, buckets), _))
        last <- get(new BucketSettings(service, buckets))
      yield
        values should contain(last)

  // Deletion

  atest("a change while the bucket is being deleted is OperationAborted"):
    val scanning = Promise[Unit]()
    val released = Promise[Unit]()
    @volatile var deletion: Future[Unit] = Future.failed(new IllegalStateException("not started"))
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        gateway <- startGateway(service)
        _ = gateway.beforeScanPage = _ =>
          scanning.trySuccess(())
          released.future
        raced = new SeamSettings(service, buckets, { case 1 =>
          deletion = buckets.delete(Bucket, gateway, Authorize.Always)
          scanning.future })
        during <- set(raced, "one").failed
        later <- set(raced, "one").failed
        held <- get(raced)
        _ = released.success(())
        _ <- deletion
        gone <- set(raced, "one").failed
      yield
        during shouldBe a[S3Error.OperationAborted]
        later shouldBe a[S3Error.OperationAborted]
        held shouldBe ""
        gone shouldBe S3Error.NoSuchBucket(Bucket)

  atest("a change that commits first does not keep the bucket"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        gateway <- startGateway(service)
        _ <- set(new BucketSettings(service, buckets), "one")
        _ <- buckets.delete(Bucket, gateway, Authorize.Always)
        gone <- buckets.getUnchecked(Bucket)
      yield
        gone shouldBe None

  for (what, outcome) <- List("aborts" -> None, "fails Unknown" -> Some(() => unknown())) do
    atest(s"a change that $what: a bucket recreated meanwhile is not changed"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          gateway <- startGateway(service)
          raced = new SeamSettings(service, buckets, { case 1 =>
            recreate(service, gateway).flatMap(_ => outcome.fold(Future.unit)(err => Future.failed(err()))) })
          err <- set(raced, "one").failed
          held <- get(raced)
        yield
          err shouldBe S3Error.NoSuchBucket(Bucket)
          raced.prepares.get shouldBe 1
          held shouldBe ""

  // Unknown outcomes

  for (what, value) <- List("change" -> "two", "removal" -> "") do
    atest(s"a $what reported Unknown after it committed recognises its own commit"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          settings = new SeamSettings(service, buckets)
          _ <- set(new BucketSettings(service, buckets), "one")
          _ <- waitForTransactionsToComplete()
          _ = net.reportCommitAsUnknown(_ => true)
          _ <- set(settings, value)
          held <- get(settings)
        yield
          net.pendingUnknownCommits shouldBe 0
          settings.prepares.get shouldBe 1
          held shouldBe value

    atest(s"a $what that fails Unknown without committing is made again"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          settings = new SeamSettings(service, buckets, { case 1 => Future.failed(unknown()) })
          _ <- set(new BucketSettings(service, buckets), "one")
          _ <- set(settings, value)
          held <- get(settings)
        yield
          settings.prepares.get shouldBe 2
          held shouldBe value

    atest(s"a $what that committed, reported Unknown, does not undo the change that followed it"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          others = new BucketSettings(service, buckets)
          _ <- set(others, "one")
          _ <- waitForTransactionsToComplete()
          settings = new SeamSettings(service, new SeamRegistry(service, { case 2 => set(others, "other") }))
          _ = net.reportCommitAsUnknown(_ => true)
          err <- set(settings, value).failed
          held <- get(others)
        yield
          net.pendingUnknownCommits shouldBe 0
          settings.prepares.get shouldBe 1
          err shouldBe a[S3Error.ServiceUnavailable]
          held shouldBe "other"

    // The first attempt ends Unknown unsent. What it would have written is written once the second has read the setting
    // as the first required it: the first's commit, come late
    atest(s"a $what whose first attempt commits late, under the second, does not undo the change that followed it"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          others = new BucketSettings(service, buckets)
          _ <- set(others, "one")
          settings = new SeamSettings(service, buckets, {
            case 1 => Future.failed(unknown())
            case 2 => set(others, value).flatMap(_ => set(others, "other"))
          })
          err <- set(settings, value).failed
          held <- get(others)
        yield
          settings.prepares.get shouldBe 2
          err shouldBe a[S3Error.ServiceUnavailable]
          held shouldBe "other"

  atest("a change refused by the check after an attempt of unknown outcome is ServiceUnavailable"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        gateway <- startGateway(service)
        settings = new SeamSettings(service,
          new SeamRegistry(service, { case 2 => recreate(service, gateway, Stranger) }))
        _ <- waitForTransactionsToComplete()
        _ = net.reportCommitAsUnknown(_ => true)
        err <- settings.write(Bucket,
          new AccessCheck(Authorization.authorize(Owner, S3Action.PutBucketCORS, Bucket, None)), BucketSetting.Cors,
          bytes("one")).failed
        held <- get(new BucketSettings(service, buckets))
      yield
        net.pendingUnknownCommits shouldBe 0
        err shouldBe a[S3Error.ServiceUnavailable]
        held shouldBe ""

  // Damage

  private val Rules = CorsConfiguration(Vector(CorsRule(Vector("GET"), Vector("*"))))

  private def getCors(backend: AspenBackend): Future[Option[CorsConfiguration]] =
    backend.getBucketCors(GetBucketCorsRequest(Authorize.Always, Bucket))

  private def putCors(backend: AspenBackend): Future[Unit] =
    backend.putBucketCors(PutBucketCorsRequest(Authorize.Always, Bucket, Rules))

  private def deleteCors(backend: AspenBackend): Future[Unit] =
    backend.deleteBucketCors(DeleteBucketCorsRequest(Authorize.Always, Bucket))

  /** `f`, and the errors logged meanwhile by `logger`, a class of amoebas3, that name `Bucket` and the setting */
  private def logged[A](logger: String)(f: => Future[A]): Future[(A, Int)] =
    val lines = new ConcurrentLinkedQueue[String]()
    val errors = scribe.handler.LogHandler(scribe.Level.Error)(r => lines.add(r.logOutput.plainText))
    LogCapture.duringFuture(s"io.github.aspen_ddp.amoebas3.$logger", errors)(f).map: result =>
      (result, lines.asScala.count(line => line.contains(Bucket) && line.contains("Cors")))

  /** That the bucket takes an object, and once emptied can be deleted */
  private def usable(backend: AspenBackend, buckets: BucketRegistry): Future[Assertion] =
    for
      _ <- putObject(backend, "key")
      _ <- backend.deleteObject(DeleteObjectRequest(Authorize.Always, Bucket, "key"))
      _ <- backend.deleteBucket(DeleteBucketRequest(Authorize.Always, Bucket))
      gone <- buckets.getUnchecked(Bucket)
    yield
      gone shouldBe None

  private def damagedSetup(): Future[(Service, BucketRegistry, AspenBackend)] =
    for
      (service, buckets, _) <- setup()
      gateway <- startGateway(service)
      backend = new AspenBackend(gateway, buckets)
      _ <- putCors(backend)
    yield
      (service, buckets, backend)

  private def damage(buckets: BucketRegistry, value: Option[Array[Byte]]): Future[Unit] =
    buckets.getUnchecked(Bucket).flatMap: record =>
      setKey(client, Buckets.settingsObject(record.get), BucketSetting.Cors.key, value)

  atest("a value that does not parse fails a get, and a put and a delete write over it"):
    for
      (_, buckets, backend) <- damagedSetup()
      _ <- damage(buckets, Some(Array[Byte](-1)))
      (get, errors) <- logged("backend.AspenBackend")(getCors(backend).failed)
      _ <- putCors(backend)
      put <- getCors(backend)
      _ <- damage(buckets, Some(Array[Byte](-1)))
      _ <- deleteCors(backend)
      deleted <- getCors(backend)
      _ <- damage(buckets, Some(Array[Byte](-1)))
      _ <- usable(backend, buckets)
    yield
      get shouldBe a[S3Error.InternalError]
      errors shouldBe 1
      put shouldBe Some(Rules)
      deleted shouldBe None

  atest("a missing key reads as not set, and a put and a delete write it"):
    for
      (_, buckets, backend) <- damagedSetup()
      _ <- damage(buckets, None)
      (get, errors) <- logged("bucket.BucketSettings")(getCors(backend))
      _ <- putCors(backend)
      put <- getCors(backend)
      _ <- damage(buckets, None)
      _ <- deleteCors(backend)
      deleted <- getCors(backend)
      held <- stored(buckets)
      _ <- damage(buckets, None)
      _ <- usable(backend, buckets)
    yield
      get shouldBe None
      errors shouldBe 1
      put shouldBe Some(Rules)
      deleted shouldBe None
      held.contents(BucketSetting.Cors.key).value.bytes shouldBe empty

  atest("a missing key is written under its pin, and two such writes at once both succeed"):
    for
      (service, buckets, _) <- setup()
      _ <- damage(buckets, None)
      raced = new SeamSettings(service, buckets, { case 1 => set(new BucketSettings(service, buckets), "other") })
      _ <- audited(_ => set(raced, "one"))
      held <- get(raced)
    yield
      raced.prepares.get shouldBe 2
      held shouldBe "one"

  private val losses = List[(String, (Service, BucketRegistry) => Future[Unit])](
    "settings object that is gone" -> ((_, buckets) => deleteSettings(buckets)),
    "settings pointer that is damaged" -> ((service, _) =>
      change(service)(_.withSettingsObject(ByteString.copyFrom(Array[Byte](1, 2, 3))))))

  for (what, lose) <- losses do
    atest(s"a $what is InternalError for all three calls, and nothing else"):
      for
        (service, buckets, backend) <- damagedSetup()
        _ <- lose(service, buckets)
        (failures, errors) <- logged("bucket.BucketSettings"):
          for
            get <- getCors(backend).failed
            put <- putCors(backend).failed
            delete <- deleteCors(backend).failed
          yield List(get, put, delete)
        _ <- usable(backend, buckets)
      yield
        failures.foreach(_ shouldBe a[S3Error.InternalError])
        errors shouldBe 3

/** Settings in a service whose index pool takes only small objects */
class SmallPoolSettingsSuite extends AmoebaS3Suite, SettingsFixtures:
  override def testPoolMaxSliceSize: Option[Int] = Some(16 * 1024)

  atest("rules larger than the pool's objects are InvalidRequest"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        settings = new SeamSettings(service, buckets)
        _ <- set(settings, "one")
        err <- set(settings, "x" * 60000).failed
        kept <- get(settings)
      yield
        err shouldBe a[S3Error.InvalidRequest]
        err.getMessage should include("metadata pool are too small")
        kept shouldBe "one"

  /** The largest size of a value accepted, from `low`, which is, up to `high`, which is not */
  private def largest(settings: BucketSettings, low: Int, high: Int): Future[Int] =
    if high - low <= 1 then
      Future.successful(low)
    else
      val size = (low + high) / 2
      for
        _ <- set(settings, "")
        accepted <- set(settings, "x" * size).map(_ => true).recover:
          case _: S3Error.InvalidRequest => false
        found <- if accepted then largest(settings, size, high) else largest(settings, low, size)
      yield found

  // A claim of a run without room for it would be refused as a collision is, and tried for ever
  atest("the largest value that is not refused leaves room for a run key's, whatever that holds by then"):
    for
      (service, buckets, _) <- setup()
      settings = new BucketSettings(service, buckets)
      record <- buckets.getUnchecked(Bucket).map(_.get)
      run = (size: Int) => setKey(client, Buckets.settingsObject(record), BucketSettings.RunKey,
        Some(new Array[Byte](size)))
      size <- largest(settings, 1, 60000)
      _ <- set(settings, "x" * size)
      _ <- run(BucketSettings.RunRoom)
      full <- largest(settings, 1, 60000)
      held <- stored(buckets)
    yield
      full shouldBe size
      held.contents(BucketSettings.RunKey).value.bytes should have length BucketSettings.RunRoom

  // Whatever is not refused must be what the stores take: they refuse a larger update as they do a collision
  atest("the largest value that is not refused is written, and can be replaced by one no larger, and unset"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        settings = new BucketSettings(service, buckets)
        size <- largest(settings, 1, 60000)
        _ <- set(settings, "x" * size)
        _ <- set(settings, "y" * size)
        held <- get(settings)
        _ <- set(settings, "")
        unset <- get(settings)
      yield
        size should be > 8000
        held shouldBe "y" * size
        unset shouldBe ""
