package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketGrants, BucketRegistry, BucketSetting, BucketSettings,
  Buckets, SettingsFixtures}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, LifecycleSettings}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.{ObjectStore, SmallTreeStore}
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Action, S3Error}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, CopyObjectRequest, CopySource, DeleteBucketLifecycleRequest,
  GetBucketLifecycleRequest, GetObjectRequest, HeadObjectRequest, LifecycleConfiguration, LifecycleExpiration,
  LifecycleFilter, LifecycleRule, ObjectInfo, Permission, PutBucketLifecycleRequest}
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.KeyValueObjectState

import com.google.protobuf.ByteString

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

class LifecycleRulesSuite extends AmoebaS3Suite, SettingsFixtures:

  /** Every object expires after `days` days */
  private def after(days: Int): LifecycleConfiguration =
    LifecycleConfiguration(Vector(LifecycleRule(s"after $days", enabled = true, LifecycleFilter(),
      Some(LifecycleExpiration.Days(days)))))

  private val One = after(1)
  private val Two = after(2)
  private val Three = after(3)

  /** Rules that count the changes prepared, and run what `atPrepare` gives for the number of one, before its
    * transaction commits
    */
  private class SeamRules(service: Service, buckets: BucketRegistry,
                          atPrepare: PartialFunction[Int, Future[Any]] = PartialFunction.empty)
      extends LifecycleRules(service, buckets, new BucketSettings(service, buckets)):
    val prepares = new AtomicInteger
    override private[lifecycle] def prepared(): Future[Unit] =
      atPrepare.applyOrElse(prepares.incrementAndGet(), _ => Future.unit).map(_ => ())

  private def rulesOf(service: Service, buckets: BucketRegistry): LifecycleRules =
    new LifecycleRules(service, buckets, new BucketSettings(service, buckets))

  private def put(rules: LifecycleRules, configuration: LifecycleConfiguration): Future[Unit] =
    rules.set(Bucket, always, Some(configuration))

  private def remove(rules: LifecycleRules): Future[Unit] = rules.set(Bucket, always, None)

  /** The rules in force by the record of `Bucket`, and by its settings object. Fails unless both name one id */
  private def held(buckets: BucketRegistry): Future[Option[LifecycleRecords.Stored]] =
    for
      record <- buckets.getUnchecked(Bucket).map(_.get)
      settings <- stored(buckets)
    yield
      val found = LifecycleRecords.decode(settings.contents(BucketSetting.Lifecycle.key).value.bytes)
      record.lifecycleId shouldBe found.fold(ByteString.EMPTY)(_.rulesId)
      found

  private def heldRules(buckets: BucketRegistry): Future[Option[LifecycleConfiguration]] =
    held(buckets).map(_.map(_.configuration))

  private def damage(buckets: BucketRegistry, value: Option[Array[Byte]]): Future[Unit] =
    buckets.getUnchecked(Bucket).flatMap: record =>
      setKey(client, Buckets.settingsObject(record.get), BucketSetting.Lifecycle.key, value)

  // Over a backend

  private def getRules(backend: AspenBackend): Future[Option[LifecycleConfiguration]] =
    backend.getBucketLifecycle(GetBucketLifecycleRequest(Authorize.Always, Bucket))

  private def putRules(backend: AspenBackend, configuration: LifecycleConfiguration): Future[Unit] =
    backend.putBucketLifecycle(PutBucketLifecycleRequest(Authorize.Always, Bucket, configuration))

  private def deleteRules(backend: AspenBackend): Future[Unit] =
    backend.deleteBucketLifecycle(DeleteBucketLifecycleRequest(Authorize.Always, Bucket))

  private def head(backend: AspenBackend, key: String = "key"): Future[ObjectInfo] =
    backend.headObject(HeadObjectRequest(Authorize.Always, Bucket, key))

  /** A backend, whose `Bucket` holds `key` */
  private def served(): Future[(Service, BucketRegistry, AspenBackend)] =
    for
      (service, buckets, _) <- setup()
      gateway <- startGateway(service)
      backend = new AspenBackend(gateway, buckets)
      _ <- putObject(backend, "key")
    yield
      (service, buckets, backend)

  /** Whether `info` says that its object expires, and when and by which rule `rules` say */
  private def expiring(info: ObjectInfo, rules: LifecycleConfiguration): Boolean =
    info.expiration.isDefined &&
      info.expiration == rules.expirationOf(info.key, info.size, info.tags, info.lastModified)

  // Changes

  atest("a put gives the record and the setting one new id, and a removal empties both"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        rules = rulesOf(service, buckets)
        created <- held(buckets)
        none <- rules.get(Bucket, always)
        _ <- put(rules, One)
        first <- held(buckets)
        got <- rules.get(Bucket, always)
        _ <- put(rules, Two)
        second <- held(buckets)
        _ <- put(rules, Two)
        equal <- held(buckets)
        _ <- remove(rules)
        removed <- held(buckets)
        gone <- rules.get(Bucket, always)
      yield
        List(created, removed) shouldBe List(None, None)
        List(none, got, gone) shouldBe List(None, Some(One), None)
        List(first, second, equal).flatten.map(_.configuration) shouldBe List(One, Two, Two)
        List(first, second, equal).flatten.map(_.rulesId).distinct should have size 3

  atest("a removal of absent rules commits nothing"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        rules = new SeamRules(service, buckets)
        (_, before) <- buckets.getRevised(Bucket, always)
        settings <- stored(buckets)
        _ <- remove(rules)
        (_, after) <- buckets.getRevised(Bucket, always)
        same <- stored(buckets)
      yield
        rules.prepares.get shouldBe 0
        after shouldBe before
        same.contents(BucketSetting.Lifecycle.key).revision shouldBe
          settings.contents(BucketSetting.Lifecycle.key).revision

  atest("a put without rules is InvalidRequest, and changes nothing"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        rules = new SeamRules(service, buckets)
        _ <- put(rules, One)
        before <- held(buckets)
        err <- put(rules, LifecycleConfiguration(Vector.empty)).failed
        after <- held(buckets)
      yield
        err shouldBe an[S3Error.InvalidRequest]
        rules.prepares.get shouldBe 1
        after shouldBe before

  atest("a refused check changes and reads nothing, and a missing bucket is NoSuchBucket"):
    def refused = new AccessCheck(Authorization.authorize(Stranger, S3Action.PutLifecycleConfiguration, Bucket, None))
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        _ <- put(rulesOf(service, buckets), One)
        settings = new SeamSettings(service, buckets)
        rules = new LifecycleRules(service, buckets, settings)
        denied <- Future.sequence(List(rules.get(Bucket, refused).failed, rules.set(Bucket, refused, Some(Two)).failed,
          rules.set(Bucket, refused, None).failed))
        missing <- Future.sequence(List(rules.get("missing", always).failed,
          rules.set("missing", always, Some(Two)).failed, rules.set("missing", always, None).failed))
        now <- heldRules(buckets)
      yield
        denied.foreach(_ shouldBe a[S3Error.AccessDenied])
        missing shouldBe List.fill(3)(S3Error.NoSuchBucket("missing"))
        settings.reads.get shouldBe 0
        now shouldBe Some(One)

  // Collisions

  atest("a put and a grant at once are both kept"):
    audited: _ =>
      for
        (service, buckets, grants) <- setup()
        rules = new SeamRules(service, buckets, { case 1 => grants.set(Bucket, Stranger, Set(Permission.Read)) })
        _ <- put(rules, One)
        granted <- grants.list(Bucket)
        now <- heldRules(buckets)
      yield
        rules.prepares.get shouldBe 2
        granted.grants shouldBe Map(Stranger -> Set(Permission.Read))
        now shouldBe Some(One)

  // The attempts of the puts are counted by the guards they take, not with RetryCounters: those count for the whole
  // process, in which other suites put objects at once
  atest("PUTs of objects and changes of the rules do not collide"):
    audited: _ =>
      for
        (service, _, _) <- setup()
        gateway <- startGateway(service)
        buckets = new SeamRegistry(service)
        backend = new AspenBackend(gateway, buckets)
        // So that the puts counted find the key there, and the index tree with its first node
        _ <- putObject(backend, "key")
        _ <- waitForTransactionsToComplete()
        _ = buckets.guards.set(0)
        rules = new SeamRules(service, new BucketRegistry(service), { case _ => putObject(backend, "key") })
        _ <- inTurn(1 to 10)(i => if i % 5 == 0 then remove(rules) else put(rules, after(i)))
        now <- heldRules(buckets)
      yield
        rules.prepares.get shouldBe 10
        buckets.guards.get shouldBe 10
        now shouldBe None

  for (what, change) <- List[(String, LifecycleRules => Future[Unit])]("put" -> (put(_, Two)), "removal" -> remove) do
    atest(s"a $what during a deletion of the bucket is OperationAborted"):
      val scanning = Promise[Unit]()
      val released = Promise[Unit]()
      @volatile var deletion: Future[Unit] = Future.failed(new IllegalStateException("not started"))
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          _ <- put(rulesOf(service, buckets), One)
          gateway <- startGateway(service)
          _ = gateway.beforeScanPage = _ =>
            scanning.trySuccess(())
            released.future
          raced = new SeamRules(service, buckets, { case 1 =>
            deletion = buckets.delete(Bucket, gateway, Authorize.Always)
            scanning.future })
          during <- change(raced).failed
          later <- change(raced).failed
          now <- heldRules(buckets)
          _ = released.success(())
          _ <- deletion
          gone <- change(raced).failed
        yield
          during shouldBe a[S3Error.OperationAborted]
          later shouldBe a[S3Error.OperationAborted]
          now shouldBe Some(One)
          gone shouldBe S3Error.NoSuchBucket(Bucket)

    atest(s"a $what does not change a bucket recreated meanwhile"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          _ <- put(rulesOf(service, buckets), One)
          gateway <- startGateway(service)
          raced = new SeamRules(service, buckets, { case 1 => recreate(service, gateway) })
          err <- change(raced).failed
          now <- heldRules(buckets)
        yield
          err shouldBe S3Error.NoSuchBucket(Bucket)
          raced.prepares.get shouldBe 1
          now shouldBe None

  // Unknown outcomes

  for (what, change, left) <- List[(String, LifecycleRules => Future[Unit], Option[LifecycleConfiguration])](
    ("put", put(_, Two), Some(Two)), ("removal", remove, None)) do
    atest(s"a $what reported Unknown after it committed is success"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          _ <- put(rulesOf(service, buckets), One)
          _ <- waitForTransactionsToComplete()
          rules = new SeamRules(service, buckets)
          _ = net.reportCommitAsUnknown(_ => true)
          _ <- change(rules)
          now <- heldRules(buckets)
        yield
          net.pendingUnknownCommits shouldBe 0
          rules.prepares.get shouldBe 1
          now shouldBe left

    atest(s"a $what that fails Unknown without committing is made again"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          _ <- put(rulesOf(service, buckets), One)
          rules = new SeamRules(service, buckets, { case 1 => Future.failed(unknown()) })
          _ <- change(rules)
          now <- heldRules(buckets)
        yield
          rules.prepares.get shouldBe 2
          now shouldBe left

    atest(s"a $what that committed, reported Unknown, does not undo the put that followed it"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          others = rulesOf(service, buckets)
          _ <- put(others, One)
          _ <- waitForTransactionsToComplete()
          rules = new SeamRules(service, new SeamRegistry(service, { case 2 => put(others, Three) }))
          _ = net.reportCommitAsUnknown(_ => true)
          err <- change(rules).failed
          now <- heldRules(buckets)
        yield
          net.pendingUnknownCommits shouldBe 0
          rules.prepares.get shouldBe 1
          err shouldBe a[S3Error.ServiceUnavailable]
          now shouldBe Some(Three)

  // Damage

  private val damages = List[(String, ByteString => Option[Array[Byte]])](
    "do not parse" -> (_ => Some(Array[Byte](-1))),
    "are missing" -> (_ => None),
    "are empty" -> (_ => Some(Array.emptyByteArray)),
    "lost a number of days" -> (id => Some(LifecycleRecords.encode(LifecycleRecords.Stored(id, after(0))))))

  for (what, value) <- damages do
    atest(s"rules that $what fail a get, leave an answer without expiration, and are written over"):
      def damaged(buckets: BucketRegistry): Future[Unit] =
        buckets.getUnchecked(Bucket).flatMap(record => damage(buckets, value(record.get.lifecycleId)))
      for
        (_, buckets, backend) <- served()
        _ <- putRules(backend, One)
        _ <- damaged(buckets)
        err <- getRules(backend).failed
        info <- head(backend)
        _ <- putRules(backend, Two)
        put <- heldRules(buckets)
        again <- head(backend)
        _ <- damaged(buckets)
        _ <- deleteRules(backend)
        removed <- held(buckets)
        none <- getRules(backend)
      yield
        err shouldBe a[S3Error.InternalError]
        info.expiration shouldBe None
        put shouldBe Some(Two)
        expiring(again, Two) shouldBe true
        removed shouldBe None
        none shouldBe None

  atest("a settings object that is lost fails every call of the rules, and no request of an object"):
    for
      (_, buckets, backend) <- served()
      _ <- putRules(backend, One)
      _ <- deleteSettings(buckets)
      failures <- Future.sequence(List(getRules(backend).failed, putRules(backend, Two).failed,
        deleteRules(backend).failed))
      info <- head(backend)
      _ <- putObject(backend, "another")
      another <- head(backend, "another")
    yield
      failures.foreach(_ shouldBe a[S3Error.InternalError])
      List(info, another).map(_.expiration) shouldBe List(None, None)

  for (how, damage) <- List[(String, BucketRecord => Future[Unit])](
    "does not parse" -> (record =>
      setKey(client, Buckets.stateObject(record), Buckets.StateKey, Some(Array[Byte](-1)))),
    "is gone with its object" -> (record => deleteObject(Buckets.stateObject(record)))) do
    atest(s"a bucket whose state $how takes no rules, and gives up those it has"):
      for
        (service, buckets, _) <- setup()
        rules = rulesOf(service, buckets)
        _ <- put(rules, One)
        _ <- buckets.getUnchecked(Bucket).flatMap(record => damage(record.get))
        err <- put(rules, Two).failed
        kept <- heldRules(buckets)
        _ <- audited(_ => remove(rules))
        now <- heldRules(buckets)
      yield
        err shouldBe an[IllegalStateException]
        kept shouldBe Some(One)
        now shouldBe None

  // Removed between the read of the record and that of the setting, and put again, if at all, before the record is read
  // again
  for (what, again) <- List("removed" -> None, "removed and put again" -> Some(Two)) do
    atest(s"rules $what while they are read are not taken for damage"):
      for
        (service, buckets, _) <- setup()
        others = rulesOf(service, buckets)
        _ <- put(others, One)
        registry = new SeamRegistry(service, { case 2 => others.set(Bucket, always, again) })
        settings = new BucketSettings(service, registry):
          override private[amoebas3] def readObject(bucket: String, record: BucketRecord, setting: BucketSetting)
              : Future[KeyValueObjectState] =
            val before = if registry.gets.get == 1 then remove(others) else Future.unit
            before.flatMap(_ => super.readObject(bucket, record, setting))
        read <- new LifecycleRules(service, registry, settings).get(Bucket, always)
      yield
        read shouldBe again

  // The expiration of answers

  /** A registry and settings that count their settled reads, and a store over them */
  private class Reads(service: Service, gateway: Gateway,
                      damageKept: FiniteDuration = LifecycleRules.DamageKept):
    private val records = new AtomicInteger
    private val settingsReads = new AtomicInteger
    val buckets: BucketRegistry = new BucketRegistry(service):
      override private[amoebas3] def recordRead(name: String): Unit = records.incrementAndGet()
    private val settings = new BucketSettings(service, buckets):
      override private[amoebas3] def settingsRead(bucket: String): Unit = settingsReads.incrementAndGet()
    val rules = new LifecycleRules(service, buckets, settings, damageKept)
    val backend = new AspenBackend(gateway, buckets, new ObjectStore(gateway, buckets, rules), settings)

    /** What `f` answers, and its reads of records and of settings */
    def of[A](f: => Future[A]): Future[(A, (Int, Int))] =
      records.set(0)
      settingsReads.set(0)
      f.map(_ -> (records.get, settingsReads.get))

  atest("an answer costs no read without rules, and with them one until the gateway knows them"):
    audited: _ =>
      for
        (service, _, others) <- served()
        gateway <- startGateway(service)
        reads = new Reads(service, gateway)
        backend = reads.backend
        (without, first) <- reads.of(head(backend))
        _ <- putRules(others, One)
        (one, second) <- reads.of(head(backend))
        (same, third) <- reads.of(head(backend))
        _ <- putRules(others, Two)
        (two, fourth) <- reads.of(head(backend))
        _ <- putRules(backend, Three)
        (three, fifth) <- reads.of(head(backend))
        _ <- deleteRules(others)
        (last, sixth) <- reads.of(head(backend))
      yield
        List(first, second, third, fourth, fifth, sixth) shouldBe List((1, 0), (1, 1), (1, 0), (1, 1), (1, 1), (1, 0))
        List(without, last).map(_.expiration) shouldBe List(None, None)
        expiring(one, One) shouldBe true
        same shouldBe one
        expiring(two, Two) shouldBe true
        expiring(three, Three) shouldBe true

  /** `f`, and the lines about `Bucket` that the lifecycle package logs meanwhile, warnings and errors */
  private def logged[A](f: => Future[A]): Future[(A, List[String])] =
    val lines = new ConcurrentLinkedQueue[String]()
    val handler = scribe.handler.LogHandler(scribe.Level.Warn)(r => lines.add(r.logOutput.plainText))
    LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.lifecycle", handler)(f).map: result =>
      (result, lines.asScala.toList.filter(_.contains(Bucket)))

  atest("damaged rules are read and logged once in a while, not by every request, and new ones apply at once"):
    for
      (service, buckets, others) <- served()
      gateway <- startGateway(service)
      _ <- putRules(others, One)
      _ <- damage(buckets, Some(Array[Byte](-1)))
      reads = new Reads(service, gateway)
      ((first, firstReads), firstLines) <- logged(reads.of(head(reads.backend)))
      ((later, laterReads), laterLines) <- logged(reads.of(inTurn(1 to 3)(_ => head(reads.backend))))
      _ <- putRules(others, Two)
      (mended, mendedReads) <- reads.of(head(reads.backend))
    yield
      first.expiration shouldBe None
      firstReads shouldBe (1, 1)
      firstLines should have size 1
      firstLines.head should include("not applied")
      laterReads shouldBe (3, 0)
      laterLines shouldBe empty
      expiring(mended, Two) shouldBe true
      mendedReads shouldBe (1, 1)

  atest("damaged rules are read again once the time they are remembered for is over"):
    for
      (service, buckets, others) <- served()
      gateway <- startGateway(service)
      _ <- putRules(others, One)
      _ <- damage(buckets, Some(Array[Byte](-1)))
      reads = new Reads(service, gateway, damageKept = 100.millis)
      _ <- head(reads.backend)
      _ <- client.after(300.millis)
      (_, again) <- reads.of(head(reads.backend))
    yield
      again shouldBe (1, 1)

  // Nothing is known of the rules then
  atest("a read of the rules that fails is not remembered"):
    for
      (service, buckets, others) <- served()
      _ <- putRules(others, One)
      record <- buckets.getUnchecked(Bucket).map(_.get)
      info <- head(others).map(_.copy(expiration = None))
      reads = new AtomicInteger
      settings = new BucketSettings(service, buckets):
        override private[amoebas3] def readObject(bucket: String, record: BucketRecord, setting: BucketSetting)
            : Future[KeyValueObjectState] =
          if reads.incrementAndGet() == 1 then Future.failed(new RuntimeException("a test's failure"))
          else super.readObject(bucket, record, setting)
      rules = new LifecycleRules(service, buckets, settings)
      failed <- rules.withExpiration(Bucket, record, info)
      next <- rules.withExpiration(Bucket, record, info)
    yield
      failed.expiration shouldBe None
      expiring(next, One) shouldBe true

  atest("rules put since the record was read are the ones an answer goes by, and are then known"):
    audited: _ =>
      for
        (service, _, others) <- served()
        gateway <- startGateway(service)
        reads = new Reads(service, gateway)
        _ <- putRules(others, One)
        record <- reads.buckets.getUnchecked(Bucket).map(_.get)
        info <- head(others).map(_.copy(expiration = None))
        _ <- putRules(others, Two)
        (late, (_, lateReads)) <- reads.of(reads.rules.withExpiration(Bucket, record, info))
        (now, (_, nowReads)) <- reads.of(head(reads.backend))
        _ <- deleteRules(others)
        gone <- rulesOf(service, reads.buckets).withExpiration(Bucket, record, info)
      yield
        List(lateReads, nowReads) shouldBe List(1, 0)
        List(late, now).filterNot(expiring(_, Two)) shouldBe empty
        gone shouldBe info

  atest("an object kept in a tree of segments is answered with its expiration, written, copied and read"):
    val data = new Array[Byte](10000)
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        gateway <- startGateway(service)
        store = new SmallTreeStore(gateway, buckets, 4096, 256)
        backend = new AspenBackend(gateway, buckets, store)
        _ <- putRules(backend, One)
        written <- putBytes(backend, "key", data)
        copied <- backend.copyObject(CopyObjectRequest(Authorize.Always, Authorize.Always, Bucket, "copy",
          CopySource(Bucket, "key"), Owner))
        got <- backend.getObject(GetObjectRequest(Authorize.Always, Bucket, "key"))
        _ = got.body.cancel()
        headed <- head(backend)
      yield
        List(written, copied, got.info, headed).filterNot(expiring(_, One)) shouldBe empty

  atest("the setting holds the rules by the id in the record"):
    for
      (service, buckets, _) <- setup()
      _ <- put(rulesOf(service, buckets), One)
      record <- buckets.getUnchecked(Bucket).map(_.get)
      settings <- stored(buckets)
      message = LifecycleSettings.parseFrom(settings.contents(BucketSetting.Lifecycle.key).value.bytes)
    yield
      record.lifecycleId.size shouldBe 16
      message.rulesId shouldBe record.lifecycleId
