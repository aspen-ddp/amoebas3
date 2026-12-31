package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Stranger
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, ObjectLockSettings, Versioning}
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Action, S3Error}
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.asyncs3.storage.{DefaultRetention, ObjectLockConfiguration, Permission, RetentionMode,
  RetentionPeriod}
import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, ReadTimeout}

import com.google.protobuf.ByteString

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future

class BucketObjectLockSuite extends AmoebaS3Suite, VersioningFixtures:

  private val Plain = ObjectLockConfiguration()
  private val Thirty = withDefault(RetentionMode.Governance, RetentionPeriod.Days(30))
  private val Seven = withDefault(RetentionMode.Compliance, RetentionPeriod.Years(7))

  private def withDefault(mode: RetentionMode, period: RetentionPeriod): ObjectLockConfiguration =
    ObjectLockConfiguration(Some(DefaultRetention(mode, period)))

  /** The setting, as `SeamVersioning` */
  private class SeamLock(service: Service, buckets: BucketRegistry,
                         atPrepare: PartialFunction[Int, Future[Any]] = PartialFunction.empty,
                         settings: Option[BucketSettings] = None)
      extends BucketObjectLock(service, buckets, settings.getOrElse(new BucketSettings(service, buckets))):
    val prepares = new AtomicInteger
    override private[bucket] def prepared(): Future[Unit] =
      atPrepare.applyOrElse(prepares.incrementAndGet(), _ => Future.unit).map(_ => ())

  private def record(buckets: BucketRegistry): Future[BucketRecord] = buckets.getUnchecked(Bucket).map(_.get)

  /** A bucket that keeps versions */
  private def enabled(): Future[(Service, BucketRegistry, BucketGrants)] =
    for
      all @ (service, buckets, _) <- setup()
      _ <- turn(new SeamVersioning(service, buckets), Enabled)
    yield all

  atest("Object Lock is turned on, and its default set, replaced and removed"):
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        before <- record(buckets)
        lock = new SeamLock(service, buckets)
        off <- lock.get(Bucket, always)
        seen <- inOrder(List(Plain, Thirty, Seven, Plain)): to =>
          lock.set(Bucket, always, to).flatMap(_ => lock.get(Bucket, always))
        now <- record(buckets)
      yield
        off shouldBe None
        seen shouldBe List(Plain, Thirty, Seven, Plain).map(Some(_))
        lock.prepares.get shouldBe 4
        now shouldBe before.withObjectLock(ObjectLockSettings())

  /** `f` of each, one after another, and what it gave */
  private def inOrder[A, B](values: List[A])(f: A => Future[B]): Future[List[B]] =
    values.foldLeft(Future.successful(List.empty[B])): (done, value) =>
      done.flatMap(all => f(value).map(all :+ _))

  atest("the same configuration again writes nothing"):
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        lock = new SeamLock(service, buckets)
        _ <- lock.set(Bucket, always, Thirty)
        (_, before) <- buckets.getRevised(Bucket, always)
        rules <- rulesKey(buckets)
        _ <- lock.set(Bucket, always, Thirty)
        (_, after) <- buckets.getRevised(Bucket, always)
        same <- rulesKey(buckets)
      yield
        lock.prepares.get shouldBe 1
        after shouldBe before
        same.revision shouldBe rules.revision

  for (what, state) <- List("never set" -> None, "Suspended" -> Some(Suspended)) do
    atest(s"a bucket whose versioning is $what is InvalidBucketState, and stays as it was"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          _ <- state.fold(Future.unit)(turn(new SeamVersioning(service, buckets), _))
          before <- record(buckets)
          lock = new SeamLock(service, buckets)
          err <- lock.set(Bucket, always, Thirty).failed
          now <- record(buckets)
        yield
          err shouldBe an[S3Error.InvalidBucketState]
          lock.prepares.get shouldBe 0
          now shouldBe before

  atest("a refused check changes nothing, and a missing bucket is NoSuchBucket"):
    def refused =
      new AccessCheck(Authorization.authorize(Stranger, S3Action.PutBucketObjectLockConfiguration, Bucket, None))
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        lock = new SeamLock(service, buckets)
        denied <- Future.sequence(List(lock.get(Bucket, refused).failed, lock.set(Bucket, refused, Plain).failed))
        missing <- Future.sequence(List(lock.get("missing", always).failed, lock.set("missing", always, Plain).failed))
        now <- record(buckets)
      yield
        denied.foreach(_ shouldBe a[S3Error.AccessDenied])
        missing shouldBe List.fill(2)(S3Error.NoSuchBucket("missing"))
        now.objectLock shouldBe None

  atest("a damaged default fails its read, and is replaced"):
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        _ <- change(service)(_.withObjectLock(ObjectLockSettings(defaultDays = 3)))
        lock = new SeamLock(service, buckets)
        err <- lock.get(Bucket, always).failed
        _ <- lock.set(Bucket, always, Plain)
        now <- lock.get(Bucket, always)
      yield
        err shouldBe an[IllegalStateException]
        now shouldBe Some(Plain)

  // The lifecycle rules' key

  atest("each change writes the lifecycle rules' key anew, its value staying"):
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        held <- record(buckets)
        _ <- setKey(client, Buckets.settingsObject(held), BucketSetting.Lifecycle.key, Some(Array[Byte](7)))
        lock = new SeamLock(service, buckets)
        before <- rulesKey(buckets)
        seen <- inOrder(List(Plain, Thirty, Seven)): to =>
          lock.set(Bucket, always, to).flatMap(_ => rulesKey(buckets))
      yield
        seen.foreach(_.value.bytes.toList shouldBe List[Byte](7))
        (before +: seen).map(_.revision).distinct should have size 4

  atest("a change of the rules' key while a change commits aborts it, record included, and it is made again"):
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        lock = new SeamLock(service, buckets, {
          case 1 => record(buckets).flatMap: held =>
            setKey(client, Buckets.settingsObject(held), BucketSetting.Lifecycle.key, Some(Array[Byte](7)))
          case 2 => record(buckets).map(_.objectLock shouldBe None)
        })
        _ <- lock.set(Bucket, always, Thirty)
        rules <- rulesKey(buckets)
        now <- lock.get(Bucket, always)
      yield
        lock.prepares.get shouldBe 2
        rules.value.bytes.toList shouldBe List[Byte](7)
        now shouldBe Some(Thirty)

  for (what, lose) <- List[(String, (Service, BucketRegistry) => Future[Unit])](
      "is lost" -> ((_, buckets) => deleteSettings(buckets)),
      "is not named by the record any more" -> ((service, _) =>
        change(service)(_.withSettingsObject(ByteString.copyFrom(Array[Byte](1, 2, 3)))))) do
    atest(s"a bucket whose settings object $what has its record changed alone"):
      audited: _ =>
        for
          (service, buckets, _) <- enabled()
          _ <- lose(service, buckets)
          before <- record(buckets)
          lock = new SeamLock(service, buckets)
          _ <- lock.set(Bucket, always, Thirty)
          now <- record(buckets)
        yield
          now shouldBe before.withObjectLock(BucketLocks.encode(Thirty))
          lock.prepares.get shouldBe 1

  atest("a settings object that cannot be read, but is not proven lost, fails a change"):
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        slow = new BucketSettings(service, buckets):
          override private[amoebas3] def readObject(bucket: String, record: BucketRecord, setting: BucketSetting)
              : Future[KeyValueObjectState] =
            Future.failed(new ReadTimeout(Buckets.settingsObject(record)))
        lock = new SeamLock(service, buckets, settings = Some(slow))
        err <- lock.set(Bucket, always, Thirty).failed
        now <- record(buckets)
      yield
        err shouldBe a[ReadTimeout]
        lock.prepares.get shouldBe 0
        now.objectLock shouldBe None

  // Object Lock and versioning

  atest("a bucket with Object Lock cannot be suspended, whatever its default, and Enabled is taken and writes nothing"):
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        _ <- new SeamLock(service, buckets).set(Bucket, always, Thirty)
        versioning = new SeamVersioning(service, buckets)
        err <- turn(versioning, Suspended).failed
        _ <- turn(versioning, Enabled)
        _ <- change(service)(_.withObjectLock(ObjectLockSettings(defaultDays = 3)))
        damaged <- turn(versioning, Suspended).failed
        now <- recorded(buckets)
      yield
        List(err, damaged).foreach(_ shouldBe an[S3Error.InvalidBucketState])
        versioning.prepares.get shouldBe 0
        now shouldBe Versioning.VERSIONING_ENABLED

  atest("a bucket suspended while Object Lock is turned on is suspended, without it"):
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        versioning = new SeamVersioning(service, buckets)
        lock = new SeamLock(service, buckets, { case 1 => turn(versioning, Suspended) })
        err <- lock.set(Bucket, always, Thirty).failed
        now <- record(buckets)
      yield
        err shouldBe an[S3Error.InvalidBucketState]
        lock.prepares.get shouldBe 1
        now.versioning shouldBe Versioning.VERSIONING_SUSPENDED
        now.objectLock shouldBe None

  atest("a bucket that gets Object Lock while it is suspended stays Enabled"):
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        lock = new SeamLock(service, buckets)
        versioning = new SeamVersioning(service, buckets, { case 1 => lock.set(Bucket, always, Thirty) })
        err <- turn(versioning, Suspended).failed
        now <- record(buckets)
      yield
        err shouldBe an[S3Error.InvalidBucketState]
        versioning.prepares.get shouldBe 1
        now.versioning shouldBe Versioning.VERSIONING_ENABLED
        BucketLocks.of(now) shouldBe Some(Thirty)

  atest("a grant at once is kept"):
    audited: _ =>
      for
        (service, buckets, grants) <- enabled()
        lock = new SeamLock(service, buckets, { case 1 => grants.set(Bucket, Stranger, Set(Permission.Read)) })
        _ <- lock.set(Bucket, always, Thirty)
        granted <- grants.list(Bucket)
        now <- lock.get(Bucket, always)
      yield
        lock.prepares.get shouldBe 2
        granted.grants shouldBe Map(Stranger -> Set(Permission.Read))
        now shouldBe Some(Thirty)

  // Unknown outcomes

  atest("a change reported Unknown after it committed is success"):
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        _ <- waitForTransactionsToComplete()
        lock = new SeamLock(service, buckets)
        _ = net.reportCommitAsUnknown(_ => true)
        _ <- lock.set(Bucket, always, Thirty)
        now <- lock.get(Bucket, always)
      yield
        net.pendingUnknownCommits shouldBe 0
        lock.prepares.get shouldBe 1
        now shouldBe Some(Thirty)

  atest("a change that fails Unknown without committing is made again"):
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        lock = new SeamLock(service, buckets, { case 1 => Future.failed(unknown()) })
        _ <- lock.set(Bucket, always, Thirty)
        now <- lock.get(Bucket, always)
      yield
        lock.prepares.get shouldBe 2
        now shouldBe Some(Thirty)

  atest("a change that committed, reported Unknown, does not undo the one that followed it"):
    audited: _ =>
      for
        (service, buckets, _) <- enabled()
        others = new SeamLock(service, buckets)
        _ <- waitForTransactionsToComplete()
        lock = new SeamLock(service, new SeamRegistry(service, { case 2 => others.set(Bucket, always, Seven) }))
        _ = net.reportCommitAsUnknown(_ => true)
        err <- lock.set(Bucket, always, Thirty).failed
        now <- others.get(Bucket, always)
      yield
        net.pendingUnknownCommits shouldBe 0
        lock.prepares.get shouldBe 1
        err shouldBe a[S3Error.ServiceUnavailable]
        now shouldBe Some(Seven)
