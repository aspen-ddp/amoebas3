package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.Stranger
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, Versioning}
import io.github.aspen_ddp.amoebas3.lifecycle.LifecycleRules
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.amoebas3.tree.EntryRoom
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Action, S3Error}
import io.github.aspen_ddp.asyncs3.storage
import io.github.aspen_ddp.asyncs3.storage.BucketVersioning.{Enabled, Suspended}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, LifecycleConfiguration, LifecycleExpiration, LifecycleFilter,
  LifecycleRule, Permission}
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, ReadTimeout, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.Root
import io.github.aspen_ddp.aspen.common.objects.{Insert, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision

import com.google.protobuf.ByteString

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.jdk.CollectionConverters.*

/** What the suites of the versioning setting share */
trait VersioningFixtures extends SettingsFixtures:
  this: AmoebaS3Suite =>

  /** The setting, counting the changes prepared, and running what `atPrepare` gives for the number of one, before its
    * transaction commits
    */
  protected class SeamVersioning(service: Service, buckets: BucketRegistry,
                                 atPrepare: PartialFunction[Int, Future[Any]] = PartialFunction.empty,
                                 settings: Option[BucketSettings] = None)
      extends BucketVersioning(service, buckets, settings.getOrElse(new BucketSettings(service, buckets))):
    val prepares = new AtomicInteger
    override private[bucket] def prepared(): Future[Unit] =
      atPrepare.applyOrElse(prepares.incrementAndGet(), _ => Future.unit).map(_ => ())

  protected def turn(versioning: BucketVersioning, to: storage.BucketVersioning): Future[Unit] =
    versioning.set(Bucket, always, to)

  protected def recorded(buckets: BucketRegistry): Future[Versioning] =
    buckets.getUnchecked(Bucket).map(_.get.versioning)

  /** What the key of the lifecycle rules holds */
  protected def rulesKey(buckets: BucketRegistry): Future[ValueState] =
    stored(buckets).map(_.contents(BucketSetting.Lifecycle.key))

class BucketVersioningSuite extends AmoebaS3Suite, VersioningFixtures:

  private val Rules = LifecycleConfiguration(Vector(LifecycleRule("one", enabled = true, LifecycleFilter(),
    Some(LifecycleExpiration.Days(1)))))

  private def rulesOf(service: Service, buckets: BucketRegistry): LifecycleRules =
    new LifecycleRules(service, buckets, new BucketSettings(service, buckets))

  private def putRules(service: Service, buckets: BucketRegistry): Future[Unit] =
    rulesOf(service, buckets).set(Bucket, always, Some(Rules))

  atest("a bucket's versioning was never set, and is then turned on, suspended and turned on again"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        versioning = new SeamVersioning(service, buckets)
        never <- versioning.get(Bucket, always)
        _ <- turn(versioning, Enabled)
        on <- versioning.get(Bucket, always)
        record <- recorded(buckets)
        _ <- turn(versioning, Suspended)
        suspended <- versioning.get(Bucket, always)
        _ <- turn(versioning, Enabled)
        again <- versioning.get(Bucket, always)
      yield
        List(never, on, suspended, again) shouldBe List(None, Some(Enabled), Some(Suspended), Some(Enabled))
        record shouldBe Versioning.VERSIONING_ENABLED
        versioning.prepares.get shouldBe 3

  for to <- List(Enabled, Suspended) do
    atest(s"$to is taken first, and setting it again writes nothing"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          versioning = new SeamVersioning(service, buckets)
          _ <- turn(versioning, to)
          (_, before) <- buckets.getRevised(Bucket, always)
          rules <- rulesKey(buckets)
          _ <- turn(versioning, to)
          (_, after) <- buckets.getRevised(Bucket, always)
          same <- rulesKey(buckets)
          now <- versioning.get(Bucket, always)
        yield
          now shouldBe Some(to)
          versioning.prepares.get shouldBe 1
          after shouldBe before
          same.revision shouldBe rules.revision

  atest("a refused check changes and reads nothing, and a missing bucket is NoSuchBucket"):
    def refused = new AccessCheck(Authorization.authorize(Stranger, S3Action.PutBucketVersioning, Bucket, None))
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        settings = new SeamSettings(service, buckets)
        versioning = new SeamVersioning(service, buckets, settings = Some(settings))
        denied <- Future.sequence(List(versioning.get(Bucket, refused).failed,
          versioning.set(Bucket, refused, Enabled).failed))
        missing <- Future.sequence(List(versioning.get("missing", always).failed,
          versioning.set("missing", always, Enabled).failed))
        now <- recorded(buckets)
      yield
        denied.foreach(_ shouldBe a[S3Error.AccessDenied])
        missing shouldBe List.fill(2)(S3Error.NoSuchBucket("missing"))
        settings.reads.get shouldBe 0
        now shouldBe Versioning.VERSIONING_NEVER

  atest("a value that is not known is logged and reads as Enabled, which may be written over it"):
    val errors = new ConcurrentLinkedQueue[String]
    val handler = scribe.handler.LogHandler(scribe.Level.Error)(r => errors.add(r.logOutput.plainText))
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        versioning = new SeamVersioning(service, buckets)
        _ <- change(service)(_.withVersioning(Versioning.Unrecognized(9)))
        bucket <- buckets.getUnchecked(Bucket).map(record => Buckets.creationId(record.get).toString)
        damaged <- LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.bucket", handler):
          versioning.get(Bucket, always)
        // Other suites may log at the same time
        logged = errors.asScala.count(_.contains(bucket))
        _ <- turn(versioning, Enabled)
        now <- recorded(buckets)
      yield
        damaged shouldBe Some(Enabled)
        logged shouldBe 1
        now shouldBe Versioning.VERSIONING_ENABLED

  // The lifecycle rules' key

  for (what, prepare) <- List[(String, (Service, BucketRegistry) => Future[Unit])](
      "rules" -> putRules,
      "no rules yet" -> ((_, _) => Future.unit),
      "rules that do not parse" -> ((_, buckets) => buckets.getUnchecked(Bucket).flatMap: record =>
        setKey(client, Buckets.settingsObject(record.get), BucketSetting.Lifecycle.key, Some(Array[Byte](-1))))) do
    atest(s"a change writes the lifecycle rules' key anew, its value staying: $what"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          _ <- prepare(service, buckets)
          before <- rulesKey(buckets)
          record <- buckets.getUnchecked(Bucket).map(_.get)
          _ <- turn(new SeamVersioning(service, buckets), Enabled)
          after <- rulesKey(buckets)
          now <- buckets.getUnchecked(Bucket).map(_.get)
        yield
          after.revision should not be before.revision
          after.value.bytes.toList shouldBe before.value.bytes.toList
          now shouldBe record.withVersioning(Versioning.VERSIONING_ENABLED)

  atest("a missing key of the rules is written, without rules"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        record <- buckets.getUnchecked(Bucket).map(_.get)
        _ <- setKey(client, Buckets.settingsObject(record), BucketSetting.Lifecycle.key, None)
        _ <- turn(new SeamVersioning(service, buckets), Enabled)
        after <- rulesKey(buckets)
        now <- recorded(buckets)
      yield
        after.value.bytes shouldBe empty
        now shouldBe Versioning.VERSIONING_ENABLED

  /** A transaction as a run's deletions are: it guards the key of the rules at the revision in `held` */
  private def guardingRules(held: KeyValueObjectState): Future[Unit] =
    val run = held.contents(BucketSettings.RunKey)
    client.transact: tx =>
      tx.update(held.pointer, None, None,
        List(KeyRevision(BucketSetting.Lifecycle.key, held.contents(BucketSetting.Lifecycle.key).revision),
          KeyRevision(BucketSettings.RunKey, run.revision)),
        List(Insert(BucketSettings.RunKey, run.value.bytes)))
      Future.unit

  atest("what guards the revision the rules' key had before a change does not commit after it"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        _ <- putRules(service, buckets)
        before <- stored(buckets)
        _ <- turn(new SeamVersioning(service, buckets), Enabled)
        err <- guardingRules(before).failed
        after <- stored(buckets)
        _ <- guardingRules(after)
      yield err shouldBe a[TransactionAborted]

  // The record and the key go together: what changes the key alone meanwhile has the change made again
  atest("a change of the rules' key while a change commits aborts it, record included, and it is made again"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        raced = new SeamVersioning(service, buckets, {
          case 1 =>
            buckets.getUnchecked(Bucket).flatMap: record =>
              setKey(client, Buckets.settingsObject(record.get), BucketSetting.Lifecycle.key, Some(Array[Byte](7)))
          case 2 => recorded(buckets).map(_ shouldBe Versioning.VERSIONING_NEVER)
        })
        _ <- turn(raced, Enabled)
        rules <- rulesKey(buckets)
        now <- recorded(buckets)
      yield
        raced.prepares.get shouldBe 2
        rules.value.bytes.toList shouldBe List[Byte](7)
        now shouldBe Versioning.VERSIONING_ENABLED

  for (what, lose) <- List[(String, (Service, BucketRegistry) => Future[Unit])](
      "is lost" -> ((_, buckets) => deleteSettings(buckets)),
      "is not named by the record any more" -> ((service, _) =>
        change(service)(_.withSettingsObject(ByteString.copyFrom(Array[Byte](1, 2, 3)))))) do
    atest(s"a bucket whose settings object $what has its record changed alone"):
      audited: _ =>
        for
          (service, buckets, _) <- setup()
          _ <- putRules(service, buckets)
          _ <- lose(service, buckets)
          before <- buckets.getUnchecked(Bucket).map(_.get)
          versioning = new SeamVersioning(service, buckets)
          _ <- turn(versioning, Enabled)
          now <- buckets.getUnchecked(Bucket).map(_.get)
        yield
          now shouldBe before.withVersioning(Versioning.VERSIONING_ENABLED)
          versioning.prepares.get shouldBe 1

  atest("a settings object that cannot be read, but is not proven lost, fails a change"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        slow = new BucketSettings(service, buckets):
          override private[amoebas3] def readObject(bucket: String, record: BucketRecord, setting: BucketSetting)
              : Future[KeyValueObjectState] =
            Future.failed(new ReadTimeout(Buckets.settingsObject(record)))
        versioning = new SeamVersioning(service, buckets, settings = Some(slow))
        err <- turn(versioning, Enabled).failed
        now <- recorded(buckets)
      yield
        err shouldBe a[ReadTimeout]
        versioning.prepares.get shouldBe 0
        now shouldBe Versioning.VERSIONING_NEVER

  // Collisions

  atest("a change and a grant at once are both kept"):
    audited: _ =>
      for
        (service, buckets, grants) <- setup()
        versioning = new SeamVersioning(service, buckets, { case 1 =>
          grants.set(Bucket, Stranger, Set(Permission.Read)) })
        _ <- turn(versioning, Enabled)
        granted <- grants.list(Bucket)
        now <- recorded(buckets)
      yield
        versioning.prepares.get shouldBe 2
        granted.grants shouldBe Map(Stranger -> Set(Permission.Read))
        now shouldBe Versioning.VERSIONING_ENABLED

  atest("a PUT of an object at once does not collide with a change"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        gateway <- startGateway(service)
        backend = new AspenBackend(gateway, buckets)
        // So that the index tree has its first node, whose creation changes the record
        _ <- putObject(backend, "key")
        _ <- waitForTransactionsToComplete()
        versioning = new SeamVersioning(service, buckets, { case _ => putObject(backend, "key") })
        _ <- turn(versioning, Enabled)
      yield versioning.prepares.get shouldBe 1

  atest("a change during a deletion of the bucket is OperationAborted"):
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
        raced = new SeamVersioning(service, buckets, { case 1 =>
          deletion = buckets.delete(Bucket, gateway, Authorize.Always)
          scanning.future })
        during <- turn(raced, Enabled).failed
        later <- turn(raced, Enabled).failed
        now <- recorded(buckets)
        _ = released.success(())
        _ <- deletion
        gone <- turn(raced, Enabled).failed
      yield
        during shouldBe a[S3Error.OperationAborted]
        later shouldBe a[S3Error.OperationAborted]
        now shouldBe Versioning.VERSIONING_NEVER
        gone shouldBe S3Error.NoSuchBucket(Bucket)

  atest("a change does not touch a bucket recreated meanwhile"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        gateway <- startGateway(service)
        raced = new SeamVersioning(service, buckets, { case 1 => recreate(service, gateway) })
        err <- turn(raced, Enabled).failed
        now <- recorded(buckets)
      yield
        err shouldBe S3Error.NoSuchBucket(Bucket)
        now shouldBe Versioning.VERSIONING_NEVER

  // Unknown outcomes

  atest("a change reported Unknown after it committed is success"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        _ <- waitForTransactionsToComplete()
        versioning = new SeamVersioning(service, buckets)
        _ = net.reportCommitAsUnknown(_ => true)
        _ <- turn(versioning, Enabled)
        now <- recorded(buckets)
      yield
        net.pendingUnknownCommits shouldBe 0
        versioning.prepares.get shouldBe 1
        now shouldBe Versioning.VERSIONING_ENABLED

  atest("a change that fails Unknown without committing is made again"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        versioning = new SeamVersioning(service, buckets, { case 1 => Future.failed(unknown()) })
        _ <- turn(versioning, Enabled)
        now <- recorded(buckets)
      yield
        versioning.prepares.get shouldBe 2
        now shouldBe Versioning.VERSIONING_ENABLED

  atest("a change that committed, reported Unknown, does not undo the one that followed it"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        others = new SeamVersioning(service, buckets)
        _ <- waitForTransactionsToComplete()
        versioning = new SeamVersioning(service,
          new SeamRegistry(service, { case 2 => turn(others, Suspended) }))
        _ = net.reportCommitAsUnknown(_ => true)
        err <- turn(versioning, Enabled).failed
        now <- recorded(buckets)
      yield
        net.pendingUnknownCommits shouldBe 0
        versioning.prepares.get shouldBe 1
        err shouldBe a[S3Error.ServiceUnavailable]
        now shouldBe Versioning.VERSIONING_SUSPENDED

  // Room

  atest("a new bucket's versions tree is empty and has room for whatever the index holds"):
    for
      (_, buckets, _) <- setup()
      record <- buckets.getUnchecked(Bucket).map(_.get)
    yield
      val versions = Root(client, record.versionsRoot.toByteArray)
      val index = Root(client, record.indexRoot.toByteArray)
      versions.orootObject shouldBe None
      val room = EntryRoom.most(versions.nodeAllocator.getMaxNodeSize(0), EntryRoom.VersionKeyBytes)
      room shouldBe 32 * 1024 - 3 * 2066 - 512
      room should be >= EntryRoom.most(index.nodeAllocator.getMaxNodeSize(0), EntryRoom.IndexKeyBytes) + 2048

  atest("a bucket whose versions root is damaged keeps its versioning as it is"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        _ <- change(service)(_.withVersionsRoot(ByteString.copyFrom(Array[Byte](1, 2, 3))))
        versioning = new SeamVersioning(service, buckets)
        err <- turn(versioning, Enabled).failed
        now <- recorded(buckets)
      yield
        err should not be a[S3Error.InvalidRequest]
        versioning.prepares.get shouldBe 0
        now shouldBe Versioning.VERSIONING_NEVER

  atest("a bucket of before there were versions trees says so, stays never set, and serves as it did"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        _ <- change(service)(_.withVersionsRoot(ByteString.EMPTY))
        versioning = new SeamVersioning(service, buckets)
        failures <- Future.traverse(List(Enabled, Suspended))(turn(versioning, _).failed)
        now <- versioning.get(Bucket, always)
      yield
        failures.foreach: err =>
          err shouldBe an[S3Error.InvalidRequest]
          err.getMessage should include("created before")
        versioning.prepares.get shouldBe 0
        now shouldBe None

/** Versioning in a service whose index pool takes only small objects */
class SmallPoolVersioningSuite extends AmoebaS3Suite, VersioningFixtures:
  override def testPoolMaxSliceSize: Option[Int] = Some(16 * 1024)

  atest("versioning is InvalidRequest where the versions tree's nodes would be too small, and stays never set"):
    audited: _ =>
      for
        (service, buckets, _) <- setup()
        versioning = new SeamVersioning(service, buckets)
        failures <- Future.traverse(List(Enabled, Suspended))(turn(versioning, _).failed)
        now <- versioning.get(Bucket, always)
      yield
        failures.foreach(_ shouldBe an[S3Error.InvalidRequest])
        versioning.prepares.get shouldBe 0
        now shouldBe None
