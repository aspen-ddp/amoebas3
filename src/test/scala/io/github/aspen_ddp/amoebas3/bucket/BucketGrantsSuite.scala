package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.accounts.{AccountFixtures, AccountIds, Accounts}
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.cleanup.CleanupFixtures
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.amoebas3.tree.RootField
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Action, S3Error}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketAccess, HeadBucketRequest, KeyPattern, Permission,
  PublicAccessBlock, PublicRules, PutObjectRequest}
import io.github.aspen_ddp.asyncs3.storage.Permission.{Read, Write}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{TieredKeyValueList, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision, Value}

import com.google.protobuf.ByteString

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.util.{Failure, Success}

/** What the suites of grants share */
trait GrantFixtures extends AccountFixtures, CleanupFixtures:
  this: AmoebaS3Suite =>

  protected val Bucket = "bucket-a"

  protected def account(i: Int): AccountId = AccountId.hashOf(s"account-$i")

  /** A service, its registry with `Bucket`, `Owner`'s, and its grants */
  protected def setup(): Future[(Service, BucketRegistry, BucketGrants)] =
    for
      service <- newService()
      buckets = new BucketRegistry(service)
      _ <- buckets.create(Bucket, Owner)
    yield
      (service, buckets, new BucketGrants(service))

  /** Rewrites the record of `Bucket`, at its revision */
  protected def change(service: Service)(f: BucketRecord => BucketRecord): Future[Unit] =
    val key = Buckets.registryKey(Bucket)
    service.tree(ServiceTree.Buckets).get(key).flatMap: held =>
      client.transact: tx =>
        given Transaction = tx
        service.tree(ServiceTree.Buckets, settled = false).prepareUpdates(List(TKVLInsert(key,
          Value(f(BucketRecord.parseFrom(held.get.value.bytes)).toByteArray),
          requiredRevision = Some(held.get.revision))), Nil)
    .map(_ => ())

  /** `f` of each, one after another */
  protected def inTurn[A](items: Iterable[A])(f: A => Future[Any]): Future[Unit] =
    items.foldLeft(Future.unit)((prev, item) => prev.flatMap(_ => f(item)).map(_ => ()))

  protected def objectKey(i: Int): Key = Key(f"key-$i%03d".getBytes(UTF_8))

  /** Inserts keys `from` until `until`, of 500 bytes each, into the tree of `field` of `Bucket` */
  protected def fill(buckets: BucketRegistry, field: RootField, from: Int, until: Int): Future[Unit] =
    inTurn((from until until).grouped(10).toList): group =>
      buckets.getUnchecked(Bucket).flatMap: record =>
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: inserts of keys nothing else writes")
          treeOf(buckets, field, record.get, settled = false)
            .prepareUpdates(group.toList.map(i => TKVLInsert(objectKey(i), Value(new Array[Byte](500)))), Nil)

  protected def treeOf(buckets: BucketRegistry, field: RootField, record: BucketRecord, settled: Boolean)
      : TieredKeyValueList =
    field match
      case RootField.BucketIndex => buckets.indexTree(Bucket, record, settled)
      case RootField.BucketUploads => buckets.uploadsTree(Bucket, record, settled)
      case RootField.BucketVersions => buckets.versionsTree(Bucket, record, settled)

  /** The tier of the root of that tree, and how many keys it holds */
  protected def shape(buckets: BucketRegistry, field: RootField): Future[(Int, Int)] =
    for
      record <- buckets.getUnchecked(Bucket).map(_.get)
      tree = treeOf(buckets, field, record, settled = true)
      root <- tree.rootManager.getRoot()
      count <- tree.foldLeft(0)((n, contents) => n + contents.size)
    yield
      (root.tier, count)

class BucketGrantsSuite extends AmoebaS3Suite, GrantFixtures:

  private var gateways: List[Gateway] = Nil

  override def subFixtureTeardown(): Unit =
    gateways.foreach(_.stop())
    gateways = Nil

  private def startGateway(service: Service): Future[Gateway] =
    Gateway.start(client, GatewayConfig(service.name, UUID.randomUUID())).map: gateway =>
      gateways = gateway :: gateways
      gateway

  /** Grants that run `between` when the first change is prepared, before its transaction commits */
  private class RacedGrants(service: Service, between: () => Future[Any]) extends BucketGrants(service):
    val attempts = new AtomicInteger
    override private[bucket] def prepared(): Future[Unit] =
      if attempts.incrementAndGet() == 1 then
        between().map(_ => ())
      else
        Future.unit

  /** Grants that run what `atPrepare` gives for the number of a change prepared, before its transaction commits, and
    * what `atRead` gives for the number of a read of the record, before it
    */
  private class SeamGrants(service: Service,
                           atPrepare: PartialFunction[Int, Future[Any]] = PartialFunction.empty,
                           atRead: PartialFunction[Int, Future[Any]] = PartialFunction.empty)
      extends BucketGrants(service):
    val prepares = new AtomicInteger
    val reads = new AtomicInteger
    override private[bucket] def prepared(): Future[Unit] =
      atPrepare.applyOrElse(prepares.incrementAndGet(), _ => Future.unit).map(_ => ())
    override private[bucket] def read(bucket: String): Future[Option[(BucketRecord, ObjectRevision)]] =
      atRead.applyOrElse(reads.incrementAndGet(), _ => Future.unit).flatMap(_ => super.read(bucket))

  /** The access of a bucket as it was created, but for its owner and grants */
  private def created(owner: AccountId, grants: Map[AccountId, Set[Permission]] = Map.empty): BucketAccess =
    BucketAccess(owner, grants, block = Some(PublicAccessBlock.All))

  private def grants(entries: (AccountId, Set[Permission])*): BucketAccess = created(Owner, entries.toMap)

  atest("a right is set, replaced and revoked, and revoked again"):
    audited: _ =>
      for
        (_, _, grants) <- setup()
        none <- grants.list(Bucket)
        _ <- grants.set(Bucket, Stranger, Set(Write))
        write <- grants.list(Bucket)
        _ <- grants.set(Bucket, Stranger, Set(Read))
        read <- grants.list(Bucket)
        _ <- grants.set(Bucket, account(1), Set(Read, Write))
        both <- grants.list(Bucket)
        _ <- grants.set(Bucket, Stranger, Set.empty)
        revoked <- grants.list(Bucket)
        _ <- grants.set(Bucket, Stranger, Set.empty)
        again <- grants.list(Bucket)
      yield
        none shouldBe this.grants()
        write shouldBe this.grants(Stranger -> Set(Write))
        read shouldBe this.grants(Stranger -> Set(Read))
        both shouldBe this.grants(Stranger -> Set(Read), account(1) -> Set(Read, Write))
        revoked shouldBe this.grants(account(1) -> Set(Read, Write))
        again shouldBe revoked

  atest("the owner is refused, and the record stays as it was"):
    for
      (_, buckets, grants) <- setup()
      before <- buckets.getUnchecked(Bucket)
      set <- grants.set(Bucket, Owner, Set(Read)).failed
      revoke <- grants.set(Bucket, Owner, Set.empty).failed
      after <- buckets.getUnchecked(Bucket)
    yield
      set shouldBe GrantToOwner(Bucket)
      revoke shouldBe GrantToOwner(Bucket)
      after shouldBe before

  atest("a bucket takes 100 grants, each of which can be replaced, and refuses another until one is revoked"):
    audited: _ =>
      for
        (_, _, grants) <- setup()
        _ <- inTurn(1 to 100)(i => grants.set(Bucket, account(i), Set(Read, Write)))
        full <- grants.list(Bucket)
        refused <- grants.set(Bucket, account(101), Set(Read)).failed
        _ <- grants.set(Bucket, account(50), Set(Read))
        replaced <- grants.list(Bucket)
        _ <- grants.set(Bucket, account(1), Set.empty)
        _ <- grants.set(Bucket, account(101), Set(Read))
        last <- grants.list(Bucket)
      yield
        full.grants shouldBe (1 to 100).map(i => account(i) -> Set(Read, Write)).toMap
        refused shouldBe TooManyGrants(Bucket)
        replaced.grants shouldBe full.grants.updated(account(50), Set(Read))
        last.grants shouldBe (replaced.grants - account(1)).updated(account(101), Set(Read))

  atest("a grant keeps the policy's rules and the block"):
    val rules = PublicRules(Vector(KeyPattern("photos/", true)), listPrefixes = Vector(KeyPattern("one", false)),
      location = true)
    val block = PublicAccessBlock(blockPublicPolicy = true)
    audited: _ =>
      for
        (service, buckets, grants) <- setup()
        _ <- change(service)(_.copy(publicRules = PublicAccessRecords.encode(rules),
          publicAccessBlock = Some(PublicAccessRecords.encode(block))))
        _ <- grants.set(Bucket, Stranger, Set(Read))
        granted <- grants.list(Bucket)
        record <- buckets.getUnchecked(Bucket).map(_.get)
        _ <- grants.set(Bucket, Stranger, Set.empty)
        revoked <- grants.list(Bucket)
      yield
        granted shouldBe BucketAccess(Owner, Map(Stranger -> Set(Read)), rules, Some(block))
        Buckets.access(Bucket, record) shouldBe granted
        revoked shouldBe BucketAccess(Owner, Map.empty, rules, Some(block))

  atest("a policy can take the room of a grant"):
    // Each takes less of the record than a grant
    def withRules(record: BucketRecord, count: Int): BucketRecord =
      record.copy(publicRules = PublicAccessRecords.encode(
        PublicRules((1 to count).map(i => KeyPattern(f"photos/$i%08d", true)).toVector)))
    audited: _ =>
      for
        (service, buckets, grants) <- setup()
        room <- service.tree(ServiceTree.Buckets).rootManager.getMaxNodeSize(0).map(_ / 2)
        _ <- change(service)(record =>
          Iterator.from(1).map(withRules(record, _)).takeWhile(_.serializedSize <= room).toList.last)
        full <- buckets.getUnchecked(Bucket).map(_.get)
        fits <- buckets.fitsRecord(full)
        refused <- grants.set(Bucket, Stranger, Set(Read)).failed
        still <- buckets.getUnchecked(Bucket).map(_.get)
        _ <- change(service)(_.clearPublicRules)
        _ <- grants.set(Bucket, Stranger, Set(Read))
        access <- grants.list(Bucket)
      yield
        room shouldBe 8192
        fits shouldBe true
        refused shouldBe TooManyGrants(Bucket)
        refused.getMessage should include("the bucket's policy")
        still shouldBe full
        access shouldBe this.grants(Stranger -> Set(Read))

  atest("a missing bucket is refused"):
    for
      (_, _, grants) <- setup()
      set <- grants.set("missing", Stranger, Set(Read)).failed
      revoke <- grants.set("missing", Stranger, Set.empty).failed
      list <- grants.list("missing").failed
    yield
      List(set, revoke, list) shouldBe List.fill(3)(NoBucketRecord("missing"))

  // Collisions

  for (what, field) <- List("index" -> RootField.BucketIndex, "uploads" -> RootField.BucketUploads) do
    atest(s"a set colliding with a split of the root of the $what tree: both are kept"):
      audited: _ =>
        for
          (service, buckets, grants) <- setup()
          _ <- fill(buckets, field, 0, 10)
          before <- shape(buckets, field)
          raced = new RacedGrants(service, () =>
            fill(buckets, field, 10, 60).flatMap(_ => waitForTransactionsToComplete()))
          _ <- raced.set(Bucket, Stranger, Set(Read))
          access <- grants.list(Bucket)
          after <- shape(buckets, field)
        yield
          before shouldBe (0, 10)
          raced.attempts.get shouldBe 2
          access shouldBe this.grants(Stranger -> Set(Read))
          after shouldBe (1, 60)

    atest(s"sets while the root of the $what tree splits: every one is kept, and so is the split"):
      audited: _ =>
        for
          (_, buckets, grants) <- setup()
          // The tree's first node, whose creation rewrites the record too: only its splits race the sets
          _ <- fill(buckets, field, 0, 10)
          filled = fill(buckets, field, 10, 100)
          _ <- inTurn(1 to 20)(i => grants.set(Bucket, account(i), Set(Read)))
          _ <- filled
          _ <- waitForTransactionsToComplete()
          access <- grants.list(Bucket)
          (tier, count) <- shape(buckets, field)
        yield
          access.grants shouldBe (1 to 20).map(i => account(i) -> Set(Read)).toMap
          (tier, count) shouldBe (1, 100)

  atest("16 concurrent sets for different accounts are all kept"):
    audited: _ =>
      for
        (service, _, grants) <- setup()
        _ <- Future.traverse((1 to 16).toList)(i => new BucketGrants(service).set(Bucket, account(i), Set(Write)))
        access <- grants.list(Bucket)
      yield
        access.grants shouldBe (1 to 16).map(i => account(i) -> Set(Write)).toMap

  // Unknown outcomes

  for (what, rights) <- List("set" -> Set(Read), "revoke" -> Set.empty[Permission]) do
    atest(s"a $what reported Unknown after it committed recognises its own commit"):
      audited: _ =>
        for
          (service, _, grants) <- setup()
          _ <- grants.set(Bucket, Stranger, Set(Write))
          _ <- waitForTransactionsToComplete()
          counted = new RacedGrants(service, () => Future.unit)
          _ = net.reportCommitAsUnknown(_ => true)
          _ <- counted.set(Bucket, Stranger, rights)
          access <- grants.list(Bucket)
        yield
          net.pendingUnknownCommits shouldBe 0
          counted.attempts.get shouldBe 1
          access.grants.getOrElse(Stranger, Set.empty) shouldBe rights

    atest(s"a $what that fails Unknown without committing is made again"):
      audited: _ =>
        for
          (service, _, grants) <- setup()
          _ <- grants.set(Bucket, Stranger, Set(Write))
          unsent = new RacedGrants(service, () => Future.failed(unknown()))
          _ <- unsent.set(Bucket, Stranger, rights)
          access <- grants.list(Bucket)
        yield
          unsent.attempts.get shouldBe 2
          access.grants.getOrElse(Stranger, Set.empty) shouldBe rights

  // A change and the one another administrator makes after it
  private val opposed = List(
    ("set", Set[Permission](Read), "revoke", Set.empty[Permission]),
    ("revoke", Set.empty[Permission], "set", Set[Permission](Read)))

  for (what, rights, other, others) <- opposed do
    atest(s"a $what that committed, reported Unknown, does not undo the $other that followed it"):
      audited: _ =>
        for
          (service, _, grants) <- setup()
          _ <- grants.set(Bucket, Stranger, others)
          _ <- waitForTransactionsToComplete()
          retried = new SeamGrants(service, atRead = { case 2 => grants.set(Bucket, Stranger, others) })
          _ = net.reportCommitAsUnknown(_ => true)
          err <- retried.set(Bucket, Stranger, rights).failed
          access <- grants.list(Bucket)
        yield
          net.pendingUnknownCommits shouldBe 0
          (retried.reads.get, retried.prepares.get) shouldBe (2, 1)
          err shouldBe GrantOutcomeUnknown(Bucket)
          err.getMessage should include("grant-list")
          access.grants.getOrElse(Stranger, Set.empty) shouldBe others

    // The first attempt ends Unknown unsent. What it would have written is written once the second has read the record
    // as the first required it: the first's commit, come late
    atest(s"a $what whose first attempt commits late, under the second, does not undo the $other that followed it"):
      audited: _ =>
        for
          (service, _, grants) <- setup()
          _ <- grants.set(Bucket, Stranger, others)
          retried = new SeamGrants(service, atPrepare = {
            case 1 => Future.failed(unknown())
            case 2 => grants.set(Bucket, Stranger, rights).flatMap(_ => grants.set(Bucket, Stranger, others))
          })
          err <- retried.set(Bucket, Stranger, rights).failed
          access <- grants.list(Bucket)
        yield
          retried.prepares.get shouldBe 2
          err shouldBe GrantOutcomeUnknown(Bucket)
          access.grants.getOrElse(Stranger, Set.empty) shouldBe others

    atest(s"a $what whose first attempt commits late, under the second, is done"):
      audited: _ =>
        for
          (service, _, grants) <- setup()
          _ <- grants.set(Bucket, Stranger, others)
          retried = new SeamGrants(service, atPrepare = {
            case 1 => Future.failed(unknown())
            case 2 => grants.set(Bucket, Stranger, rights)
          })
          _ <- retried.set(Bucket, Stranger, rights)
          access <- grants.list(Bucket)
        yield
          retried.prepares.get shouldBe 2
          access.grants.getOrElse(Stranger, Set.empty) shouldBe rights

  // Deletion

  /** Deletes `Bucket`, and creates it for `account(1)` */
  private def recreate(service: Service, buckets: BucketRegistry, gateway: Gateway): Future[Unit] =
    for
      _ <- buckets.delete(Bucket, gateway, Authorize.Always)
      _ <- new Accounts(service).create("another", account(1))
      _ <- buckets.create(Bucket, account(1))
    yield ()

  atest("a deletion started during a set refuses the set, and finishes"):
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
        raced = new RacedGrants(service, () =>
          deletion = buckets.delete(Bucket, gateway, Authorize.Always)
          scanning.future)
        set <- raced.set(Bucket, Stranger, Set(Read)).failed
        held <- buckets.getUnchecked(Bucket)
        revoke <- raced.set(Bucket, Stranger, Set.empty).failed
        _ = released.success(())
        _ <- deletion
        gone <- buckets.getUnchecked(Bucket)
      yield
        set shouldBe BucketBeingDeleted(Bucket)
        revoke shouldBe BucketBeingDeleted(Bucket)
        held.get.grants shouldBe empty
        gone shouldBe None

  atest("a bucket recreated under its name has no grants"):
    audited: _ =>
      for
        (service, buckets, grants) <- setup()
        gateway <- startGateway(service)
        _ <- grants.set(Bucket, Stranger, Set(Read, Write))
        _ <- recreate(service, buckets, gateway)
        access <- grants.list(Bucket)
      yield
        access shouldBe created(account(1))

  for (what, outcome) <- List("aborts" -> None, "fails Unknown" -> Some(() => unknown())) do
    atest(s"a set that $what, its bucket recreated meanwhile, grants nothing in the new bucket"):
      audited: _ =>
        for
          (service, buckets, grants) <- setup()
          gateway <- startGateway(service)
          raced = new RacedGrants(service, () =>
            recreate(service, buckets, gateway).flatMap(_ => outcome.fold(Future.unit)(err => Future.failed(err()))))
          err <- raced.set(Bucket, Stranger, Set(Read)).failed
          access <- grants.list(Bucket)
        yield
          err shouldBe NoBucketRecord(Bucket)
          access shouldBe created(account(1))

  // Damage

  atest("a change drops grants of malformed account ids, and keeps the others"):
    def grant(id: ByteString): BucketRecord.Grant = BucketRecord.Grant(id, read = true, write = true)
    audited: _ =>
      for
        (service, buckets, grants) <- setup()
        _ <- change(service)(_.withGrants(Seq(
          grant(ByteString.copyFrom(new Array[Byte](31))),
          grant(AccountIds.encode(account(1))),
          grant(AccountIds.encode(AccountIds.Unknown)))))
        before <- grants.list(Bucket)
        _ <- grants.set(Bucket, Stranger, Set(Read))
        record <- buckets.getUnchecked(Bucket)
      yield
        before shouldBe this.grants(account(1) -> Set(Read, Write))
        record.get.grants shouldBe Seq(
          grant(AccountIds.encode(account(1))),
          BucketRecord.Grant(AccountIds.encode(Stranger), read = true))

  atest("a bucket whose owner is malformed is listed as owned by an id of zeros, and takes grants"):
    audited: _ =>
      for
        (service, _, grants) <- setup()
        _ <- change(service)(_.withOwner(ByteString.EMPTY))
        _ <- grants.set(Bucket, Owner, Set(Read))
        access <- grants.list(Bucket)
      yield
        access shouldBe created(AccountIds.Unknown, Map(Owner -> Set(Read)))

  for (what, state) <- List("damaged" -> Some(Array[Byte](-1)), "lost" -> None) do
    atest(s"a bucket whose state is $what takes no change; only its owner can remove it, over S3"):
      for
        (service, buckets, grants) <- setup()
        gateway <- startGateway(service)
        record <- buckets.getUnchecked(Bucket).map(_.get)
        _ <- setKey(client, Buckets.stateObject(record), Buckets.StateKey, state)
        set <- grants.set(Bucket, Stranger, Set(Read)).failed
        revoke <- grants.set(Bucket, Stranger, Set.empty).failed
        damaged <- buckets.removeDamaged(Bucket).failed
        _ <- buckets.delete(Bucket, gateway, Authorization.authorize(Owner, S3Action.DeleteBucket, Bucket, None))
        gone <- buckets.getUnchecked(Bucket)
      yield
        List(set, revoke) shouldBe List.fill(2)(BucketStateDamaged(Bucket))
        damaged shouldBe BucketNotDamaged(Bucket)
        gone shouldBe None

  // Gateways

  atest("a grant, then its revocation, decides the next request on both gateways of the service"):
    def head(backend: AspenBackend): Future[Boolean] = allowed:
      backend.headBucket(HeadBucketRequest(
        Authorization.authorize(Stranger, S3Action.ListBucket, Bucket, None), Bucket))
    def put(backend: AspenBackend): Future[Boolean] = allowed:
      val data = Array[Byte](1, 2, 3)
      val digests = BodyDigests(data.length, MessageDigest.getInstance("MD5").digest(data), None)
      backend.putObject(PutObjectRequest(
        Authorization.authorize(Stranger, S3Action.PutObject, Bucket, Some("k")), Bucket, "k", data.length,
        ByteStream(data), Future.successful(digests), Stranger))
    def allowed(f: Future[Any]): Future[Boolean] = f.transform:
      case Success(_) => Success(true)
      case Failure(_: S3Error.AccessDenied) => Success(false)
      case Failure(err) => Failure(err)
    audited: _ =>
      for
        (service, _, grants) <- setup()
        first <- startGateway(service).map(new AspenBackend(_))
        second <- startGateway(service).map(new AspenBackend(_))
        backends = List(first, second)
        ask = () => Future.traverse(backends)(b => head(b).zip(put(b)))
        before <- ask()
        _ <- grants.set(Bucket, Stranger, Set(Read, Write))
        both <- ask()
        _ <- grants.set(Bucket, Stranger, Set(Read))
        read <- ask()
        _ <- grants.set(Bucket, Stranger, Set.empty)
        after <- ask()
      yield
        before shouldBe List.fill(2)((false, false))
        both shouldBe List.fill(2)((true, true))
        read shouldBe List.fill(2)((true, false))
        after shouldBe before

/** Grants in a service whose trees have small nodes, as its index pool takes only small slices */
class SmallNodeGrantsSuite extends AmoebaS3Suite, GrantFixtures:
  override def testPoolMaxSliceSize: Option[Int] = Some(4096)

  atest("a grant that would make the record larger than half a node is refused, though the bucket has fewer than 100"):
    def grantAll(grants: BucketGrants, i: Int): Future[(Int, Throwable)] =
      grants.set(Bucket, account(i), Set(Read)).transformWith:
        case Success(_) => grantAll(grants, i + 1)
        case Failure(err) => Future.successful((i - 1, err))
    audited: _ =>
      for
        (service, buckets, grants) <- setup()
        nodeSize <- service.tree(ServiceTree.Buckets).rootManager.getMaxNodeSize(0)
        (count, refused) <- grantAll(grants, 1)
        full <- buckets.getUnchecked(Bucket).map(_.get)
        _ <- grants.set(Bucket, account(1), Set(Write))
        _ <- grants.set(Bucket, account(2), Set.empty)
        access <- grants.list(Bucket)
      yield
        nodeSize should be < 4096
        refused shouldBe TooManyGrants(Bucket)
        refused.getMessage should include("fewer")
        count should (be > 5 and be < 100)
        full.serializedSize should (be <= nodeSize / 2 and be > nodeSize / 2 - 50)
        access.grants shouldBe
          (1 to count).map(i => account(i) -> Set(Read)).toMap.updated(account(1), Set(Write)) - account(2)

  atest("in a record already larger than half a node, a grant is replaced unless that enlarges the record"):
    def stored(i: Int): BucketRecord.Grant =
      BucketRecord.Grant(AccountIds.encode(account(i)), read = true, write = true)
    audited: _ =>
      for
        (service, _, grants) <- setup()
        _ <- change(service)(_.withGrants((1 to 40).map(stored)))
        _ <- grants.set(Bucket, account(1), Set(Read))
        _ <- grants.set(Bucket, account(1), Set(Write))
        larger <- grants.set(Bucket, account(1), Set(Read, Write)).failed
        another <- grants.set(Bucket, account(41), Set(Read)).failed
        access <- grants.list(Bucket)
      yield
        larger shouldBe TooManyGrants(Bucket)
        another shouldBe TooManyGrants(Bucket)
        access.grants shouldBe (1 to 40).map(i => account(i) -> Set(Read, Write)).toMap.updated(account(1), Set(Write))
