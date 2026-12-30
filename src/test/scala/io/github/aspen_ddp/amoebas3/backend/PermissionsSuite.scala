package io.github.aspen_ddp.amoebas3.backend

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.accounts.{AccountFixtures, AccountIds, Accounts}
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketGrants, BucketNotDamaged, BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.objects.SeamStore
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Action, S3Error}
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.asyncs3.storage.Authorize.Always
import io.github.aspen_ddp.asyncs3.storage.Permission.{Read, Write}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.Value

import com.google.protobuf.ByteString
import org.scalatest.Assertion

import java.security.MessageDigest
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Future
import scala.util.{Failure, Success, Try}

/** The checks of AspenBackend's operations: how many reads of a bucket's record they take, and what becomes of a
  * request whose grant is revoked, or whose bucket is recreated by another account, while it runs. Which operation asks
  * for which right is the library's conformance suite's, but for the rights of Object Lock, tried here with real grants
  */
class PermissionsSuite extends AmoebaS3Suite with AccountFixtures:
  private val Bucket = "bucket-a"
  private val Other = "bucket-b"
  private val Segment = 8192
  private val Small = 100
  private val Large = 3 * Segment + 5
  /** An account granted rights in a bucket of `Owner` */
  private val Grantee = AccountId.hashOf("grantee")

  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  /** A registry that counts the settled reads of bucket records, and runs a test's code at a request's reads and
    * around the guards of its commits
    */
  private class Registry(service: Service) extends BucketRegistry(service):
    val reads = ArrayBuffer.empty[String]
    @volatile var beforeGet: () => Future[Any] = () => Future.unit
    @volatile var afterGet: () => Future[Any] = () => Future.unit
    @volatile var beforeGuard: () => Future[Any] = () => Future.unit
    @volatile var afterGuard: () => Future[Any] = () => Future.unit

    override private[amoebas3] def recordRead(name: String): Unit = reads.synchronized(reads += name)

    override def get(name: String, check: AccessCheck): Future[BucketRecord] =
      for
        _ <- beforeGet()
        record <- super.get(name, check)
        _ <- afterGet()
      yield record

    private def around(guard: => Future[BucketRecord]): Future[BucketRecord] =
      for
        _ <- beforeGuard()
        record <- guard
        _ <- afterGuard()
      yield record

    override def prepareGuardLive(name: String, check: AccessCheck)(using Transaction): Future[BucketRecord] =
      around(super.prepareGuardLive(name, check))

    override def prepareGuardSame(name: String, record: BucketRecord)(using Transaction): Future[BucketRecord] =
      around(super.prepareGuardSame(name, record))

  /** `f` at the first call only */
  private def once(f: => Future[Any]): () => Future[Any] =
    val ran = new AtomicBoolean
    () => if ran.compareAndSet(false, true) then f else Future.unit

  private def by(account: AccountId, action: S3Action, bucket: String = Bucket): Authorize =
    Authorization.authorize(account, action, bucket, None)

  private def grant(id: ByteString, rights: Set[Permission]): BucketRecord.Grant =
    BucketRecord.Grant(id, read = rights(Read), write = rights(Write))

  private case class Fixture(service: Service, gateway: Gateway, registry: Registry, store: SeamStore,
                             backend: AspenBackend):
    /** What a test does beside the request it watches, through no seam */
    val others: BucketRegistry = new BucketRegistry(service)
    val quiet: AspenBackend = new AspenBackend(gateway, others)

    def record(bucket: String): Future[BucketRecord] = others.getUnchecked(bucket).map(_.get)

    /** Rewrites the record of `bucket`, at its revision */
    def change(bucket: String)(f: BucketRecord => BucketRecord): Future[Unit] =
      val key = Buckets.registryKey(bucket)
      service.tree(ServiceTree.Buckets).get(key).flatMap: held =>
        client.transact: tx =>
          given Transaction = tx
          service.tree(ServiceTree.Buckets, settled = false).prepareUpdates(List(TKVLInsert(key,
            Value(f(BucketRecord.parseFrom(held.get.value.bytes)).toByteArray),
            requiredRevision = Some(held.get.revision))), Nil)
      .map(_ => ())

    def setGrants(bucket: String, grants: (AccountId, Set[Permission])*): Future[Unit] =
      change(bucket)(_.withGrants(grants.map((id, rights) => grant(AccountIds.encode(id), rights))))

    def revoke(): Future[Unit] = setGrants(Bucket)

    /** Empties and deletes `Bucket`, and creates it for `Stranger` */
    def recreate(): Future[Unit] =
      for
        listed <- quiet.listObjects(ListObjectsRequest(Always, Bucket))
        _ <- quiet.deleteObjects(DeleteObjectsRequest(_ => Always, Bucket,
          listed.objects.map(o => ObjectIdentifier(o.key))))
        _ <- others.delete(Bucket, gateway, Always)
        _ <- others.create(Bucket, Stranger)
      yield ()

    /** That `Bucket` is `Stranger`'s, and holds no object and no upload */
    def untouched(): Future[Assertion] =
      for
        info <- quiet.headBucket(HeadBucketRequest(Always, Bucket))
        objects <- quiet.listObjects(ListObjectsRequest(Always, Bucket))
        uploads <- quiet.listMultipartUploads(ListUploadsRequest(Always, Bucket))
      yield
        info.owner shouldBe Stranger
        objects.objects shouldBe empty
        uploads.uploads shouldBe empty

    def put(authorize: Authorize, key: String, size: Int, through: AspenBackend = backend): Future[ObjectInfo] =
      val data = new Array[Byte](size)
      through.putObject(PutObjectRequest(authorize, Bucket, key, size, ByteStream(data), digests(data), Owner))

    def createUpload(authorize: Authorize = Always): Future[String] =
      backend.createMultipartUpload(CreateUploadRequest(authorize, Bucket, "up", Owner)).map(_.uploadId)

    def part(authorize: Authorize, upload: String, number: Int, size: Int): Future[PartInfo] =
      val data = new Array[Byte](size)
      backend.uploadPart(UploadPartRequest(authorize, Bucket, "up", upload, number, size, ByteStream(data),
        digests(data)))

    def complete(authorize: Authorize, upload: String, part: PartInfo): Future[ObjectInfo] =
      backend.completeMultipartUpload(CompleteUploadRequest(authorize, Bucket, "up", upload,
        Vector(CompletedPart(part.partNumber, part.etag))))

    def copyObject(authorize: Authorize, authorizeSource: Authorize, from: (String, String), to: (String, String),
                   selectSource: ObjectInfo => Either[S3Error, Unit] = _ => Right(())): Future[ObjectInfo] =
      backend.copyObject(CopyObjectRequest(authorize, authorizeSource, to._1, to._2, CopySource(from._1, from._2),
        Owner, selectSource = selectSource))

    def putTags(authorize: Authorize, key: String): Future[Unit] =
      backend.putObjectTags(PutObjectTagsRequest(authorize, Bucket, key, ObjectTags.stored(Seq("a" -> "1"))))
        .map(_ => ())

    def partCopy(upload: String, number: Int, key: String): Future[PartInfo] =
      backend.uploadPartCopy(UploadPartCopyRequest(Always, Always, Bucket, "up", upload, number,
        CopySource(Bucket, key)))

    /** What `f` answers, and the bucket of each settled read of a record it made */
    def reading[T](f: => Future[T]): Future[(T, List[String])] =
      registry.reads.clear()
      f.map(_ -> registry.reads.synchronized(registry.reads.toList))

    def readsOf(f: => Future[Any]): Future[List[String]] = reading(f).map(_._2)

  private def digests(bytes: Array[Byte]): Future[BodyDigests] =
    Future.successful(BodyDigests(bytes.length, MessageDigest.getInstance("MD5").digest(bytes), None))

  /** `Bucket` and `Other`, both `Owner`'s */
  private def setup(): Future[Fixture] =
    for
      service <- newService()
      started <- Gateway.start(client, GatewayConfig("s3-test", UUID.randomUUID()))
      _ = gateway = Some(started)
      _ <- new Accounts(service).create("grantee", Grantee)
      registry = new Registry(service)
      _ <- registry.create(Bucket, Owner)
      _ <- registry.create(Other, Owner)
    yield
      val store = new SeamStore(started, registry, Segment, 16 * 1024)
      Fixture(service, started, registry, store, new AspenBackend(started, registry, store))

  // Object Lock

  /** A bucket of `Owner` with Object Lock */
  private val Locked = "locked"
  private val Writer = AccountId.hashOf("writer")
  private val Both = AccountId.hashOf("both")

  /** What is asked of `Locked`, whom it is allowed besides the owner, and how an account asks it */
  private def lockRights(f: Fixture): List[(String, Set[AccountId], AccountId => Future[Any])] =
    val b = f.backend
    val governed = ObjectRetention(RetentionMode.Governance, Instant.parse("2100-01-01T00:00:00Z"))
    val sooner = governed.copy(until = governed.until.minusSeconds(1))
    val retained = ObjectLock(Some(governed))
    val held = ObjectLock(hold = Some(LegalHold.On))
    val lifted = ObjectLock(hold = Some(LegalHold.Off))
    val not: BypassGovernance = _ => false

    def put(authorize: Authorize, lock: ObjectLock): Future[ObjectInfo] =
      val data = new Array[Byte](Small)
      b.putObject(PutObjectRequest(authorize, Locked, "k", Small, ByteStream(data), digests(data), Owner, lock = lock))

    /** A write of `account` that names `lock` */
    def writing(lock: ObjectLock)(account: AccountId): Future[Any] =
      val actions = Authorization.writing(None, None, ObjectTags.Empty, lock)
      put(Authorization.authorizeAll(account, actions, Locked, None), lock)

    /** `call` on the id of a new version with `lock` */
    def on(lock: ObjectLock)(call: (AccountId, String) => Future[Any])(account: AccountId): Future[Any] =
      put(Always, lock).flatMap(made => call(account, made.versionId.get))

    def retain(to: ObjectRetention, bypass: AccountId => BypassGovernance)(account: AccountId, id: String) =
      b.putObjectRetention(PutObjectRetentionRequest(by(account, S3Action.PutObjectRetention, Locked), Locked, "k", to,
        bypass(account), Some(id)))

    def hold(to: LegalHold)(account: AccountId, id: String) =
      b.putObjectLegalHold(PutObjectLegalHoldRequest(by(account, Authorization.holding(to), Locked), Locked, "k", to,
        Some(id)))

    def see(action: S3Action)(account: AccountId, id: String) =
      b.headObject(HeadObjectRequest(by(account, action, Locked), Locked, "k", Some(id)))

    def delete(account: AccountId, id: String) =
      b.deleteObject(DeleteObjectRequest(by(account, S3Action.DeleteObjectVersion, Locked), Locked, "k", Some(id), None,
        bypassing(account)))

    def bypassing(account: AccountId): BypassGovernance =
      Authorization.allows(account, S3Action.BypassGovernanceRetention, _)

    List(
      ("a retention put", Set(Writer, Both), on(ObjectLock.None)(retain(governed, _ => not))),
      ("a write that names a retention", Set(Writer, Both), writing(retained)),
      ("a hold put on", Set(Writer, Both), on(ObjectLock.None)(hold(LegalHold.On))),
      ("a write that names a hold, ON", Set(Writer, Both), writing(held)),
      ("a write that names a hold, OFF", Set(Writer, Both), writing(lifted)),
      ("a hold lifted", Set(), on(held)(hold(LegalHold.Off))),
      ("a hold lifted, none being on", Set(), on(ObjectLock.None)(hold(LegalHold.Off))),
      ("governance shortened by a bypass", Set(), on(retained)(retain(sooner, bypassing))),
      // It also needs the right to delete a version, the owner's alone as well: only the row above tests the bypass
      ("a version deleted by a bypass", Set(), on(retained)(delete)),
      ("the retention seen", Set(Grantee, Both), on(retained)(see(S3Action.GetObjectRetention))),
      ("the hold seen", Set(Grantee, Both), on(held)(see(S3Action.GetObjectLegalHold))),
      ("the configuration seen", Set(Grantee, Writer, Both), account =>
        b.getObjectLockConfiguration(GetObjectLockConfigurationRequest(
          by(account, S3Action.GetBucketObjectLockConfiguration, Locked), Locked))),
      ("the configuration put", Set(), account =>
        b.putObjectLockConfiguration(PutObjectLockConfigurationRequest(
          by(account, S3Action.PutBucketObjectLockConfiguration, Locked), Locked, ObjectLockConfiguration()))))

  atest("who may lock a version, lift, bypass and see its lock, and configure the bucket: its owner and grants"):
    val accounts = List("the owner" -> Owner, "a Read grant" -> Grantee, "a Write grant" -> Writer,
      "both grants" -> Both, "a stranger" -> Stranger)
    audited: _ =>
      for
        f <- setup()
        _ <- new Accounts(f.service).create("writer", Writer)
        _ <- new Accounts(f.service).create("both", Both)
        _ <- f.backend.createBucket(CreateBucketRequest(Locked, Owner, objectLock = true))
        grants = new BucketGrants(f.service)
        _ <- grants.set(Locked, Grantee, Set(Read))
        _ <- grants.set(Locked, Writer, Set(Write))
        _ <- grants.set(Locked, Both, Set(Read, Write))
        asked = for (what, allowed, ask) <- lockRights(f); (who, account) <- accounts yield
          (s"$what by $who", account == Owner || allowed(account), () => ask(account))
        // One after another: they change one key
        answers <- asked.foldLeft(Future.successful(Vector.empty[Try[Any]])):
          case (done, (_, _, ask)) => done.flatMap(all => ask().transform(answer => Success(all :+ answer)))
      yield
        val wrong = asked.zip(answers).collect:
          case ((what, true, _), Failure(err)) => s"$what: $err"
          case ((what, false, _), answer) if !answer.failed.toOption.exists(_.isInstanceOf[S3Error.AccessDenied]) =>
            s"$what: $answer"
        wrong shouldBe empty
        answers.size shouldBe 13 * 5

  // Reads

  atest("an operation reads its bucket's record as often as it did before it was checked"):
    audited: _ =>
      for
        f <- setup()
        b = f.backend
        small <- f.readsOf(f.put(Always, "small", Small))
        large <- f.readsOf(f.put(Always, "large", Large))
        get <- f.readsOf(b.getObject(GetObjectRequest(Always, Bucket, "large")))
        head <- f.readsOf(b.headObject(HeadObjectRequest(Always, Bucket, "large")))
        headBucket <- f.readsOf(b.headBucket(HeadBucketRequest(Always, Bucket)))
        tag <- f.readsOf(f.putTags(Always, "large"))
        tagAgain <- f.readsOf(f.putTags(Always, "large"))
        list <- f.readsOf(b.listObjects(ListObjectsRequest(Always, Bucket)))
        (upload, create) <- f.reading(f.createUpload())
        (stored, part) <- f.reading(f.part(Always, upload, 1, Small))
        partCopy <- f.readsOf(f.partCopy(upload, 2, "small"))
        listParts <- f.readsOf(b.listParts(ListPartsRequest(Always, Bucket, "up", upload)))
        listUploads <- f.readsOf(b.listMultipartUploads(ListUploadsRequest(Always, Bucket)))
        complete <- f.readsOf(f.complete(Always, upload, stored))
        second <- f.createUpload()
        (staged, largePart) <- f.reading(f.part(Always, second, 1, Large))
        assembled <- f.readsOf(f.complete(Always, second, staged))
        third <- f.createUpload()
        abort <- f.readsOf(b.abortMultipartUpload(AbortUploadRequest(Always, Bucket, "up", third)))
        delete <- f.readsOf(b.deleteObject(DeleteObjectRequest(Always, Bucket, "small")))
        deletes <- f.readsOf(b.deleteObjects(DeleteObjectsRequest(_ => Always, Bucket,
          Vector(ObjectIdentifier("large"), ObjectIdentifier("absent")))))
        deleteBucket <- f.readsOf(b.deleteBucket(DeleteBucketRequest(Always, Other)))
      yield
        (small.size, large.size) shouldBe (2, 2)
        (get.size, head.size, headBucket.size, list.size) shouldBe (1, 1, 1, 1)
        // The second finds the tags there, and commits nothing
        (tag.size, tagAgain.size) shouldBe (2, 1)
        (create.size, part.size, largePart.size, partCopy.size) shouldBe (1, 2, 2, 4)
        (listParts.size, listUploads.size) shouldBe (1, 1)
        (complete.size, assembled.size, abort.size) shouldBe (2, 2, 1)
        // The deletes: the call's own, and one for the one attempt at their batch
        (delete.size, deletes.size, deleteBucket.size) shouldBe (1, 2, 1)

  atest("a copy reads the record twice within a bucket, and across two the target's first, one read more"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.put(Always, "small", Small)
        _ <- f.put(Always, "large", Large)
        within <- f.readsOf(f.copyObject(Always, Always, Bucket -> "small", Bucket -> "c"))
        shared <- f.readsOf(f.copyObject(Always, Always, Bucket -> "large", Bucket -> "d"))
        across <- f.readsOf(f.copyObject(Always, Always, Bucket -> "small", Other -> "c"))
        sharedAcross <- f.readsOf(f.copyObject(Always, Always, Bucket -> "large", Other -> "d"))
      yield
        within shouldBe List(Bucket, Bucket)
        shared shouldBe List(Bucket, Bucket)
        across shouldBe List(Other, Bucket, Other)
        sharedAcross shouldBe List(Other, Bucket, Other)

  atest("a copy whose target is refused reads nothing of its source"):
    val write = by(Stranger, S3Action.PutObject, Other)
    var selected = false
    val select: ObjectInfo => Either[S3Error, Unit] = _ =>
      selected = true
      Left(S3Error.PreconditionFailed("select"))
    for
      f <- setup()
      _ <- f.put(Always, "k", Small)
      (missing, first) <- f.reading(f.copyObject(write, Always, Bucket -> "no", Other -> "c").failed)
      (noBucket, second) <- f.reading(f.copyObject(write, Always, "bucket-c" -> "k", Other -> "c").failed)
      (unselected, third) <- f.reading(f.copyObject(write, Always, Bucket -> "k", Other -> "c", select).failed)
    yield
      List(missing, noBucket, unselected).foreach(_ shouldBe an [S3Error.AccessDenied])
      List(first, second, third).foreach(_ shouldBe List(Other))
      selected shouldBe false

  // A grant revoked

  /** Writes of `Grantee`, each given what to do first, unwatched, and then to run */
  private val writes: List[(String, Fixture => Future[() => Future[Any]])] =
    val write = by(Grantee, S3Action.PutObject)
    val read = by(Grantee, S3Action.GetObject)
    List(
      "a small PUT" -> (f => Future.successful(() => f.put(write, "k", Small))),
      "a large PUT" -> (f => Future.successful(() => f.put(write, "k", Large))),
      "an UploadPart" -> (f => f.createUpload().map(id => () => f.part(write, id, 1, Small))),
      "a large UploadPart" -> (f => f.createUpload().map(id => () => f.part(write, id, 1, Large))),
      "a Complete" -> (f =>
        for
          id <- f.createUpload()
          part <- f.part(Always, id, 1, Small)
        yield () => f.complete(write, id, part)),
      "a Complete that assembles" -> (f =>
        for
          id <- f.createUpload()
          part <- f.part(Always, id, 1, Large)
        yield () => f.complete(write, id, part)),
      "a PutObjectTagging" -> (f =>
        f.put(Always, "k", Small).map(_ => () => f.putTags(by(Grantee, S3Action.PutObjectTagging), "k"))),
      "a CopyObject within the bucket" -> (f =>
        f.put(Always, "source", Large).map(_ => () => f.copyObject(write, read, Bucket -> "source", Bucket -> "k"))),
      "a CopyObject from another bucket" -> (f =>
        f.put(Always, "source", Small)
          .flatMap(_ => f.copyObject(Always, Always, Bucket -> "source", Other -> "source"))
          .map(_ => () => f.copyObject(write, Always, Other -> "source", Bucket -> "k"))))

  for (what, prepare) <- writes; retried <- List(false, true) do
    val how = if retried then ", its first attempt then failing Unknown," else ""
    atest(s"$what in progress when its grant is revoked$how finishes, and the next is refused"):
      audited: _ =>
        for
          f <- setup()
          run <- prepare(f)
          _ <- f.setGrants(Bucket, Grantee -> Set(Read, Write))
          _ = f.registry.beforeGuard = once:
            f.revoke().flatMap(_ => if retried then Future.failed(unknown()) else Future.unit)
          _ <- run()
          revoked <- f.record(Bucket)
          next <- f.put(by(Grantee, S3Action.PutObject), "next", Small).failed
        yield
          revoked.grants shouldBe empty
          next shouldBe an [S3Error.AccessDenied]

  // A bucket recreated

  /** Writes of `Owner` into `Bucket` that commit through a check of their own */
  private val checkedAgain: List[(String, Fixture => Future[Any])] =
    val write = by(Owner, S3Action.PutObject)
    List(
      "a small PUT" -> (_.put(write, "k", Small)),
      "a CreateMultipartUpload" -> (_.createUpload(write)),
      "a CopyObject" -> (_.copyObject(write, Always, Other -> "source", Bucket -> "k")))

  /** A small and a large object, `source`, in `Other` */
  private def withSource(f: Fixture): Future[Unit] =
    for
      _ <- f.put(Always, "source", Large)
      _ <- f.copyObject(Always, Always, Bucket -> "source", Other -> "source")
    yield ()

  for (what, run) <- checkedAgain; guarded <- List(false, true) do
    val when = if guarded then "after its commit's guard" else "before its commit's guard"
    atest(s"$what whose bucket another account recreates $when is refused, and the new bucket stays empty"):
      audited: _ =>
        for
          f <- setup()
          _ <- withSource(f)
          recreate = once(f.recreate())
          _ = if guarded then f.registry.afterGuard = recreate else f.registry.beforeGuard = recreate
          err <- run(f).failed
          result <- f.untouched()
        yield
          assert(err.isInstanceOf[S3Error.AccessDenied] || err.isInstanceOf[S3Error.NoSuchBucket], err)
          result

  for (what, prepare) <- writes if !what.contains("small PUT") && !what.contains("CopyObject") do
    atest(s"$what whose bucket is recreated, though its account may write there too, stores nothing in it"):
      audited: _ =>
        for
          f <- setup()
          run <- prepare(f)
          _ <- f.setGrants(Bucket, Grantee -> Set(Read, Write))
          _ = f.registry.beforeGuard = once:
            f.recreate().flatMap(_ => f.setGrants(Bucket, Grantee -> Set(Read, Write)))
          err <- run().failed
          result <- f.untouched()
        yield
          err shouldBe S3Error.NoSuchBucket(Bucket)
          result

  // Unknown outcomes

  atest("a PUT that committed, its outcome unknown and its bucket then recreated, is not answered AccessDenied"):
    for
      f <- setup()
      _ <- waitForTransactionsToComplete()
      stored = new AtomicInteger
      _ = f.store.prepared = once:
        net.reportCommitAsUnknown(_ => true)
        Future.unit
      _ = f.store.beforeRecognition = once:
        for
          listed <- f.quiet.listObjects(ListObjectsRequest(Always, Bucket))
          _ = stored.set(listed.objects.size)
          _ <- f.recreate()
        yield ()
      err <- f.put(by(Owner, S3Action.PutObject), "k", Small).failed
      result <- f.untouched()
    yield
      stored.get shouldBe 1
      err shouldBe a [S3Error.ServiceUnavailable]
      result

  for (what, run) <- checkedAgain do
    atest(s"$what refused after an attempt of unknown outcome is not answered AccessDenied"):
      audited: _ =>
        for
          f <- setup()
          _ <- withSource(f)
          _ = f.registry.afterGuard = once(f.recreate().flatMap(_ => Future.failed(unknown())))
          err <- run(f).failed
          result <- f.untouched()
        yield
          err shouldBe a [S3Error.ServiceUnavailable]
          result

  /** Requests of `Owner` that read the record at each attempt, prepared as `writes` are */
  private val rereading: List[(String, Fixture => Future[() => Future[Any]])] =
    val write = by(Owner, S3Action.PutObject)
    List(
      "an UploadPart" -> (f => f.createUpload().map(id => () => f.part(write, id, 1, Small))),
      "a Complete" -> (f =>
        for
          id <- f.createUpload()
          part <- f.part(Always, id, 1, Small)
        yield () => f.complete(write, id, part)),
      "a Complete that assembles" -> (f =>
        for
          id <- f.createUpload()
          part <- f.part(Always, id, 1, Large)
        yield () => f.complete(write, id, part)))

  for (what, prepare) <- rereading do
    atest(s"$what refused after an attempt of unknown outcome is not answered AccessDenied"):
      audited: _ =>
        for
          f <- setup()
          run <- prepare(f)
          _ = f.registry.afterGuard = once(f.recreate().flatMap(_ => Future.failed(unknown())))
          err <- run().failed
          result <- f.untouched()
        yield
          err shouldBe a [S3Error.ServiceUnavailable]
          result

  atest("a DeleteObject refused after an attempt of unknown outcome is not answered AccessDenied"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.put(Always, "k", Small)
        // Armed by the first attempt's failure: the second starts in the new bucket
        _ = f.store.beforeIndexWrite = once:
          f.registry.beforeGet = once(f.recreate())
          Future.failed(unknown())
        err <- f.backend.deleteObject(DeleteObjectRequest(by(Owner, S3Action.DeleteObject), Bucket, "k")).failed
        result <- f.untouched()
      yield
        err shouldBe a [S3Error.ServiceUnavailable]
        result

  atest("a DeleteBucket leaves alone the bucket another account made since it read the record"):
    audited: _ =>
      for
        f <- setup()
        _ = f.registry.afterGet = once(f.recreate())
        // Success or not: the bucket it was checked against is gone
        _ <- f.backend.deleteBucket(DeleteBucketRequest(by(Owner, S3Action.DeleteBucket), Bucket)).transform(Success(_))
        _ <- waitForTransactionsToComplete()
        result <- f.untouched()
      yield
        result

  // Owners

  for (what, owner) <- List("of 31 bytes" -> new Array[Byte](31), "of no bytes" -> Array.emptyByteArray,
      "of zeros" -> new Array[Byte](32)) do
    atest(s"a bucket whose owner is damaged ($what) is its grantees', but only an administrator can remove it"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.put(Always, "k", Small)
          _ <- f.setGrants(Bucket, Grantee -> Set(Read, Write))
          _ <- f.change(Bucket)(_.withOwner(ByteString.copyFrom(owner)))
          _ <- f.backend.getObject(GetObjectRequest(by(Grantee, S3Action.GetObject), Bucket, "k"))
          _ <- f.put(by(Grantee, S3Action.PutObject), "k2", Small)
          accounts = List(Owner, Grantee, Stranger, AccountIds.Unknown)
          deletes <- Future.sequence(accounts.map: account =>
            f.backend.deleteBucket(DeleteBucketRequest(by(account, S3Action.DeleteBucket), Bucket)).failed)
          reads <- Future.sequence(List(Owner, Stranger, AccountIds.Unknown).map: account =>
            f.backend.headBucket(HeadBucketRequest(by(account, S3Action.ListBucket), Bucket)).failed)
          sound <- f.others.removeDamaged(Other).failed
          _ <- f.others.removeDamaged(Bucket)
          gone <- f.others.getUnchecked(Bucket)
        yield
          (deletes ++ reads).foreach(_ shouldBe an [S3Error.AccessDenied])
          sound shouldBe BucketNotDamaged(Other)
          gone shouldBe None

  test("a bucket's access: malformed grants give nothing, and two of one account add up"):
    val record = BucketRecord(owner = AccountIds.encode(Owner), grants = Seq(
      grant(AccountIds.encode(Grantee), Set(Read)),
      grant(ByteString.copyFrom(Array[Byte](1)), Set(Read, Write)),
      grant(AccountIds.encode(AccountIds.Unknown), Set(Read, Write)),
      grant(AccountIds.encode(Grantee), Set(Write)),
      grant(AccountIds.encode(Stranger), Set(Write))))
    Buckets.access(Bucket, record) shouldBe
      BucketAccess(Owner, Map(Grantee -> Set(Read, Write), Stranger -> Set(Write)))

  atest("DeleteObjects judges each key"):
    for
      f <- setup()
      _ <- f.put(Always, "a", Small)
      _ <- f.put(Always, "b", Small)
      results <- f.backend.deleteObjects(DeleteObjectsRequest(
        id => by(if id.key == "a" then Owner else Stranger, S3Action.DeleteObject), Bucket,
        Vector(ObjectIdentifier("a"), ObjectIdentifier("b"), ObjectIdentifier("absent"))))
      left <- f.quiet.listObjects(ListObjectsRequest(Always, Bucket))
    yield
      results.map(_._2.isRight) shouldBe Vector(true, false, false)
      results.tail.foreach((_, result) => result.left.toOption.get shouldBe an [S3Error.AccessDenied])
      left.objects.map(_.key) shouldBe Vector("b")
