package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, BucketState}
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.amoebas3.tree.RootField
import io.github.aspen_ddp.asyncs3.auth.Anonymous
import io.github.aspen_ddp.asyncs3.s3.{Authorization, S3Action, S3Error}
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketPolicy, DeleteBucketPolicyRequest,
  GetBucketPolicyRequest, GetObjectRequest, KeyPattern, Permission, PublicAccessBlock, PublicRules,
  PutBucketPolicyRequest, PutPublicAccessBlockRequest}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState
import io.github.aspen_ddp.aspen.client.tkvl.KeyNotAtRevision
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import com.google.protobuf.ByteString

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}

/** What the suites of policies and blocks share */
trait PublicAccessFixtures extends SettingsFixtures:
  this: AmoebaS3Suite =>

  /** What is held of the public access of `Bucket`: the policy's rules and block in its record, and the policy's text
    * in its settings object
    */
  protected case class Held(rules: PublicRules, text: String, block: Option[PublicAccessBlock])

  protected object Held:
    def apply(policy: Option[BucketPolicy], block: Option[PublicAccessBlock]): Held =
      Held(policy.fold(PublicRules.None)(_.rules), policy.fold("")(_.text), block)

  /** Changes that count those prepared, and run what `atPrepare` gives for the number of one, before its transaction
    * commits
    */
  protected class SeamAccess(service: Service, buckets: BucketRegistry,
                             atPrepare: PartialFunction[Int, Future[Any]] = PartialFunction.empty)
      extends BucketPublicAccess(service, buckets, new BucketSettings(service, buckets)):
    val prepares = new AtomicInteger
    override private[bucket] def prepared(): Future[Unit] =
      atPrepare.applyOrElse(prepares.incrementAndGet(), _ => Future.unit).map(_ => ())

  protected def accessOf(service: Service, buckets: BucketRegistry): BucketPublicAccess =
    new BucketPublicAccess(service, buckets, new BucketSettings(service, buckets))

  protected def policyOf(prefix: String): BucketPolicy =
    BucketPolicy(s"everyone reads $prefix", PublicRules(read = Vector(KeyPattern(prefix, prefix = true))))

  protected val One: BucketPolicy = policyOf("one/")
  protected val Two: BucketPolicy = policyOf("two/")
  protected val Three: BucketPolicy = policyOf("three/")

  protected def setPolicy(policy: Option[BucketPolicy])(access: BucketPublicAccess): Future[Unit] =
    access.setPolicy(Bucket, always, policy)

  protected def setBlock(block: Option[PublicAccessBlock])(access: BucketPublicAccess): Future[Unit] =
    access.setBlock(Bucket, always, block)

  protected def held(buckets: BucketRegistry): Future[Held] =
    for
      record <- buckets.getUnchecked(Bucket).map(_.get)
      settings <- stored(buckets)
    yield
      Held(PublicAccessRecords.decode(record.publicRules),
        new String(settings.contents(BucketSetting.Policy.key).value.bytes, UTF_8),
        record.publicAccessBlock.map(PublicAccessRecords.decode))

  /** `setup`, with `Bucket` not blocked, so that it takes policies */
  protected def unblocked(): Future[(Service, BucketRegistry, BucketPublicAccess)] =
    for
      (service, buckets, _) <- setup()
      access = accessOf(service, buckets)
      _ <- setBlock(None)(access)
      _ <- waitForTransactionsToComplete()
    yield
      (service, buckets, access)

class BucketPublicAccessSuite extends AmoebaS3Suite, PublicAccessFixtures:

  private val Blocking = PublicAccessBlock(blockPublicPolicy = true)
  private val Restricting = PublicAccessBlock(restrictPublicBuckets = true)

  private def revision(buckets: BucketRegistry): Future[ObjectRevision] =
    buckets.getRevised(Bucket, always).map(_._2)

  atest("a policy and a block are written, read, replaced and removed"):
    audited: _ =>
      /** Makes `change`, and yields what is held, and what is read */
      def after(buckets: BucketRegistry, access: BucketPublicAccess)(change: BucketPublicAccess => Future[Unit])
          : Future[(Held, Option[String], Option[PublicAccessBlock])] =
        for
          _ <- change(access)
          now <- held(buckets)
          text <- access.policy(Bucket, always)
          block <- access.block(Bucket, always)
        yield
          (now, text, block)
      def expected(policy: Option[BucketPolicy], block: Option[PublicAccessBlock]) =
        (Held(policy, block), policy.map(_.text), block)
      for
        (service, buckets, grants) <- setup()
        _ <- grants.set(Bucket, Stranger, Set(Permission.Read))
        _ <- set(new BucketSettings(service, buckets), "cors")
        step = after(buckets, accessOf(service, buckets))
        created <- step(_ => Future.unit)
        lifted <- step(setBlock(None))
        put <- step(setPolicy(Some(One)))
        replaced <- step(setPolicy(Some(Two)))
        restricted <- step(setBlock(Some(Restricting)))
        blocked <- step(setBlock(Some(Blocking)))
        removed <- step(setPolicy(None))
        cors <- get(new BucketSettings(service, buckets))
        granted <- grants.list(Bucket)
      yield
        created shouldBe expected(None, Some(PublicAccessBlock.All))
        lifted shouldBe expected(None, None)
        put shouldBe expected(Some(One), None)
        replaced shouldBe expected(Some(Two), None)
        restricted shouldBe expected(Some(Two), Some(Restricting))
        blocked shouldBe expected(Some(Two), Some(Blocking))
        removed shouldBe expected(None, Some(Blocking))
        cors shouldBe "cors"
        granted.grants shouldBe Map(Stranger -> Set(Permission.Read))

  atest("what is already so is not written again"):
    val reworded = One.copy(text = "the same in other words")
    audited: _ =>
      for
        (service, buckets, _) <- unblocked()
        access = new SeamAccess(service, buckets)
        created <- revision(buckets)
        _ <- setPolicy(None)(access)
        _ <- setBlock(None)(access)
        untouched <- revision(buckets)
        _ <- setPolicy(Some(One))(access)
        _ <- setBlock(Some(Restricting))(access)
        before <- revision(buckets)
        _ <- setPolicy(Some(One))(access)
        _ <- setBlock(Some(Restricting))(access)
        after <- revision(buckets)
        prepares = access.prepares.get
        _ <- setPolicy(Some(reworded))(access)
        now <- held(buckets)
      yield
        untouched shouldBe created
        after shouldBe before
        prepares shouldBe 2
        now shouldBe Held(Some(reworded), Some(Restricting))

  atest("a refused check changes nothing, and a missing bucket is NoSuchBucket"):
    def refused = new AccessCheck(Authorization.authorize(Stranger, S3Action.PutBucketPolicy, Bucket, None))
    audited: _ =>
      for
        (service, buckets, _) <- unblocked()
        access = new SeamAccess(service, buckets)
        denied <- Future.sequence(List(access.policy(Bucket, refused).failed, access.block(Bucket, refused).failed,
          access.setPolicy(Bucket, refused, Some(One)).failed, access.setBlock(Bucket, refused, Some(Blocking)).failed))
        missing <- Future.sequence(List(access.policy("missing", always).failed, access.block("missing", always).failed,
          access.setPolicy("missing", always, Some(One)).failed, access.setBlock("missing", always, None).failed))
        now <- held(buckets)
      yield
        denied.foreach(_ shouldBe a[S3Error.AccessDenied])
        missing shouldBe List.fill(4)(S3Error.NoSuchBucket("missing"))
        access.prepares.get shouldBe 0
        now shouldBe Held(None, None)

  // The block

  atest("a policy prepared before the block was set is refused"):
    audited: _ =>
      for
        (service, buckets, access) <- unblocked()
        raced = new SeamAccess(service, buckets, { case 1 => setBlock(Some(Blocking))(access) })
        err <- setPolicy(Some(One))(raced).failed
        now <- held(buckets)
      yield
        err shouldBe a[S3Error.AccessDenied]
        err.getMessage should include("BlockPublicPolicy")
        raced.prepares.get shouldBe 1
        now shouldBe Held(None, Some(Blocking))

  atest("the policy a bucket has is refused once the bucket is blocked, and can be removed"):
    audited: _ =>
      for
        (service, buckets, _) <- unblocked()
        access = new SeamAccess(service, buckets)
        _ <- setPolicy(Some(One))(access)
        _ <- setBlock(Some(Blocking))(access)
        before <- revision(buckets)
        err <- setPolicy(Some(One))(access).failed
        after <- revision(buckets)
        kept <- held(buckets)
        prepares = access.prepares.get
        _ <- setPolicy(None)(access)
        removed <- held(buckets)
      yield
        err shouldBe a[S3Error.AccessDenied]
        after shouldBe before
        kept shouldBe Held(Some(One), Some(Blocking))
        prepares shouldBe 2
        removed shouldBe Held(None, Some(Blocking))

  // Collisions

  atest("a change and a grant at once are both kept"):
    audited: _ =>
      for
        (service, buckets, _) <- unblocked()
        grants = new BucketGrants(service)
        policy = new SeamAccess(service, buckets, { case 1 => grants.set(Bucket, Stranger, Set(Permission.Read)) })
        _ <- setPolicy(Some(One))(policy)
        block = new SeamAccess(service, buckets, { case 1 => grants.set(Bucket, account(1), Set(Permission.Write)) })
        _ <- setBlock(Some(Restricting))(block)
        granted <- grants.list(Bucket)
        now <- held(buckets)
      yield
        (policy.prepares.get, block.prepares.get) shouldBe (2, 2)
        granted.grants shouldBe Map(Stranger -> Set(Permission.Read), account(1) -> Set(Permission.Write))
        now shouldBe Held(Some(One), Some(Restricting))

  private val changes = List[(String, BucketPublicAccess => Future[Unit], Held)](
    ("policy", setPolicy(Some(One)), Held(Some(One), None)),
    ("block", setBlock(Some(Restricting)), Held(None, Some(Restricting))))

  for (what, change, made) <- changes do
    atest(s"a change of the $what and a split of the index's root are both kept"):
      audited: _ =>
        for
          (service, buckets, _) <- unblocked()
          _ <- fill(buckets, RootField.BucketIndex, 0, 10)
          before <- shape(buckets, RootField.BucketIndex)
          raced = new SeamAccess(service, buckets, { case 1 =>
            fill(buckets, RootField.BucketIndex, 10, 60).flatMap(_ => waitForTransactionsToComplete()) })
          _ <- change(raced)
          after <- shape(buckets, RootField.BucketIndex)
          now <- held(buckets)
        yield
          before shouldBe (0, 10)
          raced.prepares.get shouldBe 2
          after shouldBe (1, 60)
          now shouldBe made

    // What a stale read of the registry's node, on the way to the write, fails with
    atest(s"a change of the $what that finds the record at another revision than it read is made again"):
      audited: _ =>
        for
          (service, buckets, _) <- unblocked()
          stale = new SeamAccess(service, buckets, { case 1 =>
            Future.failed(KeyNotAtRevision(Buckets.registryKey(Bucket), ObjectRevision.Null)) })
          _ <- change(stale)
          now <- held(buckets)
        yield
          stale.prepares.get shouldBe 2
          now shouldBe made

  atest("two policies at once: one stays, its rules and text together"):
    audited: _ =>
      for
        (service, buckets, _) <- unblocked()
        _ <- inTurn(1 to 10): i =>
          val both = List(policyOf(s"$i/a/"), policyOf(s"$i/b/"))
          for
            _ <- Future.traverse(both)(policy => setPolicy(Some(policy))(accessOf(service, buckets)))
            now <- held(buckets)
          yield
            both.map(policy => Held(Some(policy), None)) should contain(now)
      yield
        succeed

  // A put is made while each change is prepared, and 40 more beside them all
  atest("content writes and changes do not collide"):
    def key(i: Int): String = f"${i * 7919 % 100000}%05d-key"
    audited: _ =>
      for
        (service, _, _) <- unblocked()
        gateway <- startGateway(service)
        buckets = new SeamRegistry(service)
        backend = new AspenBackend(gateway, buckets)
        // So that the puts counted find the keys there, and the index tree with its first node
        _ <- inTurn(1 to 60)(i => putObject(backend, key(i)))
        _ <- waitForTransactionsToComplete()
        _ = buckets.guards.set(0)
        access = new SeamAccess(service, new BucketRegistry(service), { case i => putObject(backend, key(40 + i)) })
        puts = Future.sequence((1 to 40).map(i => putObject(backend, key(i))))
        _ <- inTurn(1 to 10): i =>
          for
            _ <- setPolicy(Some(policyOf(s"$i/")))(access)
            _ <- setBlock(Option.when(i % 2 == 1)(Restricting))(access)
          yield ()
        _ <- puts
        now <- held(buckets)
      yield
        access.prepares.get shouldBe 20
        buckets.guards.get shouldBe 60
        now shouldBe Held(Some(policyOf("10/")), None)

  // Deletion

  // Each on a bucket that has the policy `One`
  private val besideDeletion = List[(String, BucketPublicAccess => Future[Unit])](
    "policy" -> setPolicy(Some(Two)),
    "policy, its removal," -> setPolicy(None),
    "block" -> setBlock(Some(Restricting)))

  for (what, change) <- besideDeletion do
    atest(s"a change of the $what while the bucket is being deleted is OperationAborted"):
      val scanning = Promise[Unit]()
      val released = Promise[Unit]()
      @volatile var deletion: Future[Unit] = Future.failed(new IllegalStateException("not started"))
      audited: _ =>
        for
          (service, buckets, access) <- unblocked()
          _ <- setPolicy(Some(One))(access)
          gateway <- startGateway(service)
          _ = gateway.beforeScanPage = _ =>
            scanning.trySuccess(())
            released.future
          raced = new SeamAccess(service, buckets, { case 1 =>
            deletion = buckets.delete(Bucket, gateway, Authorize.Always)
            scanning.future })
          during <- change(raced).failed
          later <- change(raced).failed
          now <- held(buckets)
          _ = released.success(())
          _ <- deletion
          gone <- change(raced).failed
        yield
          during shouldBe a[S3Error.OperationAborted]
          later shouldBe a[S3Error.OperationAborted]
          now shouldBe Held(Some(One), None)
          gone shouldBe S3Error.NoSuchBucket(Bucket)

    for (how, outcome) <- List("aborts" -> None, "fails Unknown" -> Some(() => unknown())) do
      atest(s"a change of the $what that $how: a bucket recreated meanwhile is not changed"):
        audited: _ =>
          for
            (service, buckets, access) <- unblocked()
            _ <- setPolicy(Some(One))(access)
            gateway <- startGateway(service)
            raced = new SeamAccess(service, buckets, { case 1 =>
              recreate(service, gateway).flatMap(_ => outcome.fold(Future.unit)(err => Future.failed(err()))) })
            err <- change(raced).failed
            now <- held(buckets)
          yield
            err shouldBe S3Error.NoSuchBucket(Bucket)
            raced.prepares.get shouldBe 1
            now shouldBe Held(None, Some(PublicAccessBlock.All))

  // Unknown outcomes

  /** `change`, made after `start`, which leaves `after`, and `other`, which another caller makes after it */
  private case class Case(what: String, start: BucketPublicAccess => Future[Unit],
                          change: BucketPublicAccess => Future[Unit], after: Held,
                          other: BucketPublicAccess => Future[Unit], others: Held)

  private val cases = List(
    Case("policy", setPolicy(Some(One)), setPolicy(Some(Two)), Held(Some(Two), None),
      setPolicy(Some(Three)), Held(Some(Three), None)),
    Case("policy's removal", setPolicy(Some(One)), setPolicy(None), Held(None, None),
      setPolicy(Some(Three)), Held(Some(Three), None)),
    Case("block", setBlock(None), setBlock(Some(Restricting)), Held(None, Some(Restricting)),
      setBlock(Some(Blocking)), Held(None, Some(Blocking))),
    Case("block's removal", setBlock(Some(Restricting)), setBlock(None), Held(None, None),
      setBlock(Some(Blocking)), Held(None, Some(Blocking))))

  for c <- cases do
    atest(s"a ${c.what} reported Unknown after it committed recognises its own commit"):
      audited: _ =>
        for
          (service, buckets, access) <- unblocked()
          _ <- c.start(access)
          _ <- waitForTransactionsToComplete()
          counted = new SeamAccess(service, buckets)
          _ = net.reportCommitAsUnknown(_ => true)
          _ <- c.change(counted)
          now <- held(buckets)
        yield
          net.pendingUnknownCommits shouldBe 0
          counted.prepares.get shouldBe 1
          now shouldBe c.after

    atest(s"a ${c.what} that fails Unknown without committing is made again"):
      audited: _ =>
        for
          (service, buckets, access) <- unblocked()
          _ <- c.start(access)
          unsent = new SeamAccess(service, buckets, { case 1 => Future.failed(unknown()) })
          _ <- c.change(unsent)
          now <- held(buckets)
        yield
          unsent.prepares.get shouldBe 2
          now shouldBe c.after

    atest(s"a ${c.what} that committed, reported Unknown, does not undo the change that followed it"):
      audited: _ =>
        for
          (service, buckets, access) <- unblocked()
          _ <- c.start(access)
          _ <- waitForTransactionsToComplete()
          retried = new SeamAccess(service, new SeamRegistry(service, { case 2 => c.other(access) }))
          _ = net.reportCommitAsUnknown(_ => true)
          err <- c.change(retried).failed
          now <- held(buckets)
        yield
          net.pendingUnknownCommits shouldBe 0
          retried.prepares.get shouldBe 1
          err shouldBe a[S3Error.ServiceUnavailable]
          now shouldBe c.others

    // The first attempt ends Unknown unsent. What it would have written is written once the second has read the record
    // as the first required it: the first's commit, come late
    atest(s"a ${c.what} whose first attempt commits late, under the second, does not undo the change that followed it"):
      audited: _ =>
        for
          (service, buckets, access) <- unblocked()
          _ <- c.start(access)
          retried = new SeamAccess(service, buckets, {
            case 1 => Future.failed(unknown())
            case 2 => c.change(access).flatMap(_ => c.other(access))
          })
          err <- c.change(retried).failed
          now <- held(buckets)
        yield
          retried.prepares.get shouldBe 2
          err shouldBe a[S3Error.ServiceUnavailable]
          now shouldBe c.others

  for (what, action, change) <- List[(String, S3Action, (BucketPublicAccess, AccessCheck) => Future[Unit])](
    ("policy", S3Action.PutBucketPolicy, _.setPolicy(Bucket, _, Some(One))),
    ("block", S3Action.PutBucketPublicAccessBlock, _.setBlock(Bucket, _, Some(Blocking)))) do
    atest(s"a $what refused by the check after an attempt of unknown outcome is ServiceUnavailable"):
      audited: _ =>
        for
          (service, buckets, _) <- unblocked()
          gateway <- startGateway(service)
          access = new SeamAccess(service,
            new SeamRegistry(service, { case 2 => recreate(service, gateway, Stranger) }))
          _ <- waitForTransactionsToComplete()
          _ = net.reportCommitAsUnknown(_ => true)
          err <- change(access, new AccessCheck(Authorization.authorize(Owner, action, Bucket, None))).failed
          now <- held(buckets)
        yield
          net.pendingUnknownCommits shouldBe 0
          err shouldBe a[S3Error.ServiceUnavailable]
          now shouldBe Held(None, Some(PublicAccessBlock.All))

  atest("a policy that committed, reported Unknown, recognises its own commit though the bucket was blocked since"):
    audited: _ =>
      for
        (service, buckets, access) <- unblocked()
        retried = new SeamAccess(service, new SeamRegistry(service, { case 2 => setBlock(Some(Blocking))(access) }))
        _ = net.reportCommitAsUnknown(_ => true)
        _ <- setPolicy(Some(One))(retried)
        now <- held(buckets)
      yield
        net.pendingUnknownCommits shouldBe 0
        retried.prepares.get shouldBe 1
        now shouldBe Held(Some(One), Some(Blocking))

  atest("a policy whose bucket is blocked after an attempt of unknown outcome is ServiceUnavailable"):
    audited: _ =>
      for
        (service, buckets, access) <- unblocked()
        unsent = new SeamAccess(service, buckets, { case 1 =>
          setBlock(Some(Blocking))(access).flatMap(_ => Future.failed(unknown())) })
        err <- setPolicy(Some(One))(unsent).failed
        now <- held(buckets)
      yield
        err shouldBe a[S3Error.ServiceUnavailable]
        now shouldBe Held(None, Some(Blocking))

  // Room

  private def patterns(count: Int): PublicRules =
    PublicRules(read = (1 to count).map(i => KeyPattern(f"photos/$i%033d", prefix = true)).toVector)

  atest("a policy too large for the record is InvalidRequest"):
    val large = BucketPolicy("large", patterns(400))
    audited: _ =>
      for
        (service, buckets, _) <- unblocked()
        access = new SeamAccess(service, buckets)
        _ <- setPolicy(Some(One))(access)
        err <- setPolicy(Some(large))(access).failed
        kept <- held(buckets)
        _ <- setPolicy(Some(Two))(access)
        now <- held(buckets)
      yield
        large.rules.read.map(_.text.length).toSet shouldBe Set(40)
        err shouldBe a[S3Error.InvalidRequest]
        err.getMessage should include("rules")
        access.prepares.get shouldBe 2
        kept shouldBe Held(Some(One), None)
        now shouldBe Held(Some(Two), None)

  atest("a record without room for more takes a block, a smaller policy and the policy's removal"):
    def withRules(record: BucketRecord, count: Int): BucketRecord =
      record.copy(publicRules = PublicAccessRecords.encode(patterns(count)))
    audited: _ =>
      for
        (service, buckets, access) <- unblocked()
        room <- service.tree(ServiceTree.Buckets).rootManager.getMaxNodeSize(0).map(_ / 2)
        _ <- change(service): record =>
          val full = Iterator.from(1).map(withRules(record, _)).takeWhile(_.serializedSize <= room).toList.last
          // The last pattern is made longer, to fill what is left
          full.copy(publicRules = full.publicRules.map(rules => rules.withRead(rules.read.init :+
            rules.read.last.withText(rules.read.last.text + "x" * (room - full.serializedSize)))))
        full <- buckets.getUnchecked(Bucket).map(_.get)
        _ <- setBlock(Some(Restricting))(access)
        blocked <- buckets.getUnchecked(Bucket).map(_.get)
        fits <- buckets.fitsRecord(blocked)
        smaller = BucketPolicy("smaller", patterns(PublicAccessRecords.decode(full.publicRules).read.size - 1))
        _ <- setPolicy(Some(smaller))(access)
        taken <- held(buckets)
        _ <- setPolicy(None)(access)
        removed <- held(buckets)
      yield
        full.serializedSize shouldBe room
        fits shouldBe false
        taken shouldBe Held(Some(smaller), Some(Restricting))
        removed shouldBe Held(None, Some(Restricting))

  // Damage

  /** Whether an unsigned GET of `one/key` is served */
  private def served(backend: AspenBackend): Future[Boolean] =
    val authorize = Authorization.authorize(Anonymous, S3Action.GetObject, Bucket, Some("one/key"))
    backend.getObject(GetObjectRequest(authorize, Bucket, "one/key")).map(_ => true).recover:
      case _: S3Error.AccessDenied => false

  private def getText(backend: AspenBackend): Future[Option[String]] =
    backend.getBucketPolicy(GetBucketPolicyRequest(Authorize.Always, Bucket))

  private def putPolicy(backend: AspenBackend, policy: BucketPolicy): Future[Unit] =
    backend.putBucketPolicy(PutBucketPolicyRequest(Authorize.Always, Bucket, policy))

  private def deletePolicy(backend: AspenBackend): Future[Unit] =
    backend.deleteBucketPolicy(DeleteBucketPolicyRequest(Authorize.Always, Bucket))

  /** A backend, whose `Bucket` holds `one/key` and has the policy `One` */
  private def public(): Future[(BucketRegistry, AspenBackend, BucketPublicAccess)] =
    for
      (service, buckets, access) <- unblocked()
      gateway <- startGateway(service)
      backend = new AspenBackend(gateway, buckets)
      _ <- putObject(backend, "one/key")
      _ <- setPolicy(Some(One))(access)
    yield
      (buckets, backend, access)

  for (what, value) <- List("that is not UTF-8" -> Some(Array[Byte]('a', -1)), "whose key is missing" -> None,
    "that is empty" -> Some(Array.emptyByteArray)) do
    atest(s"a policy's text $what fails GetBucketPolicy alone, and a put and a delete write over it"):
      def damage(buckets: BucketRegistry): Future[Unit] =
        buckets.getUnchecked(Bucket).flatMap: record =>
          setKey(client, Buckets.settingsObject(record.get), BucketSetting.Policy.key, value)
      for
        (buckets, backend, _) <- public()
        _ <- damage(buckets)
        err <- getText(backend).failed
        read <- served(backend)
        // The same policy, whose rules are in the record already
        _ <- putPolicy(backend, One)
        put <- held(buckets)
        _ <- damage(buckets)
        _ <- deletePolicy(backend)
        deleted <- held(buckets)
        after <- served(backend)
      yield
        err shouldBe a[S3Error.InternalError]
        read shouldBe true
        put shouldBe Held(Some(One), None)
        deleted shouldBe Held(None, None)
        after shouldBe false

  atest("a missing key of the text of a bucket without a policy reads as none, and is written"):
    for
      (service, buckets, access) <- unblocked()
      record <- buckets.getUnchecked(Bucket).map(_.get)
      missing = () => setKey(client, Buckets.settingsObject(record), BucketSetting.Policy.key, None)
      _ <- missing()
      none <- access.policy(Bucket, always)
      _ <- setPolicy(Some(One))(access)
      now <- held(buckets)
    yield
      none shouldBe None
      now shouldBe Held(Some(One), None)

  atest("a policy's text without its rules in the record reads as none, and a put writes them again"):
    for
      (service, buckets, access) <- unblocked()
      gateway <- startGateway(service)
      backend = new AspenBackend(gateway, buckets)
      _ <- putObject(backend, "one/key")
      _ <- setPolicy(Some(One))(access)
      _ <- change(service)(_.copy(publicRules = None))
      none <- getText(backend)
      read <- served(backend)
      _ <- putPolicy(backend, One)
      now <- held(buckets)
      after <- served(backend)
    yield
      none shouldBe None
      read shouldBe false
      now shouldBe Held(Some(One), None)
      after shouldBe true

  // Removed between the read of the record and that of the text, and put again, if at all, before the record is read
  // again
  for (what, again) <- List("removed" -> None, "removed and put again" -> Some(Two)) do
    atest(s"a policy $what while it is read is not taken for damage"):
      for
        (service, buckets, access) <- unblocked()
        _ <- setPolicy(Some(One))(access)
        registry = new SeamRegistry(service, { case 2 => setPolicy(again)(access) })
        settings = new BucketSettings(service, registry):
          override private[bucket] def readObject(bucket: String, record: BucketRecord, setting: BucketSetting)
              : Future[KeyValueObjectState] =
            val before = if registry.gets.get == 1 then setPolicy(None)(access) else Future.unit
            before.flatMap(_ => super.readObject(bucket, record, setting))
        read <- new BucketPublicAccess(service, registry, settings).policy(Bucket, always)
      yield
        read shouldBe again.map(_.text)

  atest("without its settings object a bucket takes no policy, and a block stops the reads"):
    for
      (buckets, backend, _) <- public()
      _ <- deleteSettings(buckets)
      get <- getText(backend).failed
      put <- putPolicy(backend, Two).failed
      delete <- deletePolicy(backend).failed
      read <- served(backend)
      _ <- backend.putPublicAccessBlock(
        PutPublicAccessBlockRequest(Authorize.Always, Bucket, PublicAccessBlock.All))
      blocked <- served(backend)
    yield
      List(get, put, delete).foreach(_ shouldBe a[S3Error.InternalError])
      read shouldBe true
      blocked shouldBe false

  private val DamagedDeleting = "is a deletion's with a damaged request id"

  // Each on the bucket's state, which reads never look at
  private val stateDamages = List[(String, BucketRecord => Future[Unit])](
    "does not parse" -> (record =>
      setKey(client, Buckets.stateObject(record), Buckets.StateKey, Some(Array[Byte](-1)))),
    "is missing" -> (record => setKey(client, Buckets.stateObject(record), Buckets.StateKey, None)),
    DamagedDeleting -> (record =>
      setKey(client, Buckets.stateObject(record), Buckets.StateKey, Some(BucketState(BucketState.State.Deleting(
        BucketState.Deleting(ByteString.copyFrom(new Array[Byte](15))))).toByteArray))),
    "is gone with its object" -> (record => deleteObject(Buckets.stateObject(record))))

  private val closings = List[(String, BucketPublicAccess => Future[Unit], Held)](
    ("block set", setBlock(Some(PublicAccessBlock.All)), Held(Some(One), Some(PublicAccessBlock.All))),
    ("policy removed", setPolicy(None), Held(None, None)))

  for (how, damage) <- stateDamages do
    for (what, close, closed) <- closings do
      atest(s"a bucket whose state $how is closed by its $what"):
        for
          (buckets, backend, access) <- public()
          _ <- buckets.getUnchecked(Bucket).flatMap(record => damage(record.get))
          before <- served(backend)
          _ <- audited(_ => close(access))
          after <- served(backend)
          now <- held(buckets)
        yield
          before shouldBe true
          after shouldBe false
          now shouldBe closed

      // The deletion is held once its mark committed. Without a state object it has nothing to mark, and then takes the
      // record as the change left it
      atest(s"a bucket whose state $how, its deletion begun before its $what"):
        val scanning = Promise[Unit]()
        val released = Promise[Unit]()
        @volatile var deletion: Future[Unit] = Future.failed(new IllegalStateException("not started"))
        for
          (service, buckets, access) <- unblocked()
          _ <- setPolicy(Some(One))(access)
          gateway <- startGateway(service)
          _ <- buckets.getUnchecked(Bucket).flatMap(record => damage(record.get))
          _ = gateway.beforeScanPage = _ =>
            scanning.trySuccess(())
            released.future
          raced = new SeamAccess(service, buckets, { case 1 =>
            deletion = buckets.delete(Bucket, gateway, Authorize.Always)
            scanning.future })
          outcome <- close(raced).map(_ => None).recover(err => Some(err))
          now <- held(buckets)
          _ = released.success(())
          _ <- deletion
          gone <- buckets.getUnchecked(Bucket)
        yield
          raced.prepares.get shouldBe 1
          if how == "is gone with its object" then
            outcome shouldBe None
            now shouldBe closed
          else
            outcome.get shouldBe a[S3Error.OperationAborted]
            now shouldBe Held(Some(One), None)
          gone shouldBe None

    atest(s"a bucket whose state $how takes no policy"):
      for
        (buckets, backend, _) <- public()
        before <- buckets.getUnchecked(Bucket).map(_.get)
        _ <- damage(before)
        err <- putPolicy(backend, Two).failed
        after <- buckets.getUnchecked(Bucket).map(_.get)
        now <- held(buckets)
      yield
        if how == DamagedDeleting then
          err shouldBe a[S3Error.OperationAborted]
        else
          err shouldBe a[S3Error.InternalError]
        after shouldBe before
        now shouldBe Held(Some(One), None)

/** Policies in a service whose index pool takes only small objects */
class SmallPoolPublicAccessSuite extends AmoebaS3Suite, PublicAccessFixtures:
  override def testPoolMaxSliceSize: Option[Int] = Some(16 * 1024)

  atest("a policy whose text is larger than the pool's objects is InvalidRequest, and its rules are not kept"):
    audited: _ =>
      for
        (_, buckets, access) <- unblocked()
        _ <- setPolicy(Some(One))(access)
        err <- setPolicy(Some(Two.copy(text = "x" * 60000)))(access).failed
        now <- held(buckets)
      yield
        err shouldBe a[S3Error.InvalidRequest]
        now shouldBe Held(Some(One), None)
