package io.github.aspen_ddp.amoebas3.accounts

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.credentials.{AccessKeys, NoSuchAccessKey}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.Authorize
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.Value

import com.google.protobuf.ByteString

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.{Future, Promise}
import scala.jdk.CollectionConverters.*
import scala.util.Success

class AccountRemovalSuite extends AmoebaS3Suite, AccountFixtures:
  private var gateway: Option[Gateway] = None

  override def subFixtureTeardown(): Unit =
    gateway.foreach(_.stop())
    gateway = None

  private class Fixture(val service: Service):
    val accounts = new Accounts(service)
    val keys = new AccessKeys(service)
    val buckets = new BucketRegistry(service)
    val removal = new AccountRemoval(service)
    def keyIds: Future[List[String]] = keys.list().map(_.map(_.id))
    def account(id: AccountId): Future[Option[Account]] =
      accounts.list().map(_.find(_.id == id))

  /** Accounts of `service` whose every write fails Unknown, never sent, the first time it is made */
  private class HalfUnsentAccounts(service: Service) extends Accounts(service):
    val prepares = new AtomicInteger
    override private[accounts] def prepared(): Future[Unit] =
      if prepares.incrementAndGet() % 2 == 1 then Future.failed(unknown()) else Future.unit

  /** A service whose `Owner` has the keys AKEY and CKEY, and `Stranger` BKEY */
  private def setup(): Future[Fixture] =
    for
      service <- newService()
      f = new Fixture(service)
      _ <- f.keys.add(Owner, "AKEY", "a")
      _ <- f.keys.add(Stranger, "BKEY", "b")
      _ <- f.keys.add(Owner, "CKEY", "c")
      _ <- waitForTransactionsToComplete()
    yield f

  /** A removal that stops after its step `at`, as if its process had died there */
  private def interruptedAt(f: Fixture, at: Int): Future[Unit] =
    val removal = new AccountRemoval(f.service):
      override private[accounts] def step(n: Int): Future[Unit] =
        if n == at then Future.failed(Interrupted(n)) else Future.unit
    recoverToExceptionIf[Interrupted](removal.run(Owner)).map(_ => ())

  /** A removal of `Owner` held after its step `at`, the first time it gets there */
  private class Held(f: Fixture, at: Int):
    private val reached = Promise[Unit]()
    private val released = Promise[Unit]()
    private val removal = new AccountRemoval(f.service):
      private val held = new AtomicBoolean(false)
      override private[accounts] def step(n: Int): Future[Unit] =
        if n == at && !held.getAndSet(true) then
          reached.trySuccess(())
          released.future
        else
          Future.unit
    private val outcome = removal.run(Owner)
    // Ending before the step fails the wait for it
    outcome.onComplete(o => reached.tryFailure(new AssertionError(s"The removal ended before step $at: $o")))

    def ready: Future[Unit] = reached.future
    def finish(): Future[Unit] =
      released.trySuccess(())
      outcome

  private def deleteBucket(f: Fixture, name: String): Future[Unit] =
    for
      g <- gateway.fold(Gateway.start(client, GatewayConfig(f.service.name, UUID.randomUUID())))(Future.successful)
      _ = gateway = Some(g)
      _ <- f.buckets.delete(name, g, Authorize.Always)
    yield ()

  atest("an account without a bucket goes, its keys too, and its name can be used again"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.buckets.create("others", Stranger)
        _ <- f.removal.run(Owner)
        byName <- f.accounts.find("owner").failed
        byId <- f.accounts.find(Owner.toString).failed
        left <- f.keyIds
        count <- entries(f.service)
        again <- f.accounts.create("owner")
        repeated <- f.removal.run(Owner).failed
        listed <- f.accounts.list()
      yield
        byName shouldBe NoSuchAccount("owner")
        byId shouldBe NoSuchAccount(Owner.toString)
        left shouldBe List("BKEY")
        count shouldBe 2
        again.id should not be Owner
        repeated shouldBe NoSuchAccount(Owner.toString)
        listed.map(_.name) shouldBe List("owner", "stranger")

  atest("an account owning buckets stays, live, and the failure names them"):
    audited: _ =>
      for
        f <- setup()
        before <- f.account(Owner)
        _ <- f.buckets.create("bucket-b", Owner)
        _ <- f.buckets.create("bucket-a", Owner)
        err <- f.removal.run(Owner).failed
        after <- f.account(Owner)
        left <- f.keyIds
        _ <- f.buckets.create("bucket-c", Owner)
        _ <- f.keys.add(Owner, "DKEY", "d")
      yield
        err shouldBe AccountOwnsBuckets("owner", Vector("bucket-a", "bucket-b"))
        err.getMessage should (include("owner") and include("bucket-a") and include("bucket-b"))
        after shouldBe before
        left shouldBe List("AKEY", "BKEY", "CKEY")

  for at <- 1 to 4 do
    atest(s"a removal interrupted after step $at blocks new keys and buckets, and ends when it is run again"):
      audited: _ =>
        for
          f <- setup()
          _ <- interruptedAt(f, at)
          marked <- f.account(Owner)
          left <- f.keyIds
          key <- f.keys.add(Owner, "DKEY", "d").failed
          bucket <- f.buckets.create("bucket-a", Owner).failed
          _ <- f.removal.run(Owner)
          gone <- f.account(Owner)
          leftAfter <- f.keyIds
          count <- entries(f.service)
        yield
          marked.map(_.removing) shouldBe Some(true)
          left shouldBe (if at == 4 then List("BKEY") else List("AKEY", "BKEY", "CKEY"))
          key shouldBe AccountBeingRemoved("owner")
          bucket shouldBe S3Error.AccessDenied()
          gone shouldBe None
          leftAfter shouldBe List("BKEY")
          count shouldBe 2

  for at <- 1 to 2 do
    atest(s"a removal of an account owning a bucket, interrupted after step $at, is undone when it is run again"):
      audited: _ =>
        for
          f <- setup()
          before <- f.account(Owner)
          _ <- f.buckets.create("bucket-a", Owner)
          _ <- interruptedAt(f, at)
          marked <- f.account(Owner)
          err <- f.removal.run(Owner).failed
          after <- f.account(Owner)
          left <- f.keyIds
          _ <- f.buckets.create("bucket-b", Owner)
        yield
          marked.map(_.removing) shouldBe Some(true)
          err shouldBe AccountOwnsBuckets("owner", Vector("bucket-a"))
          after shouldBe before
          left shouldBe List("AKEY", "BKEY", "CKEY")

  atest("buckets whose owner or whole record cannot be read do not keep an account"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.buckets.create("bucket-a", Owner)
        record <- f.buckets.getUnchecked("bucket-a").map(_.get)
        ownerless = record.withOwner(ByteString.copyFrom(new Array[Byte](31))).toByteArray
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: writes fixed values under keys nothing else writes")
          f.service.tree(ServiceTree.Buckets, settled = false).prepareUpdates(List(
            TKVLInsert(Buckets.registryKey("bucket-a"), Value(ownerless)),
            TKVLInsert(Buckets.registryKey("broken"), Value(Array[Byte](-1)))), Nil)
        _ <- f.removal.run(Owner)
        gone <- f.account(Owner)
      yield
        gone shouldBe None

  atest("two removals started together both succeed"):
    audited: _ =>
      for
        f <- setup()
        _ <- Future.sequence(List(f.removal.run(Owner), new AccountRemoval(f.service).run(Owner)))
        gone <- f.account(Owner)
        left <- f.keyIds
        count <- entries(f.service)
      yield
        gone shouldBe None
        left shouldBe List("BKEY")
        count shouldBe 2

  for at <- 1 to 4 do
    atest(s"a removal held after step $at while another one finishes succeeds, leaving a new account of the name"):
      audited: _ =>
        for
          f <- setup()
          held = new Held(f, at)
          _ <- held.ready
          _ <- f.removal.run(Owner)
          again <- f.accounts.create("owner")
          _ <- f.keys.add(again.id, "AKEY", "new")
          _ <- held.finish()
          listed <- f.accounts.list()
          left <- f.keys.list()
        yield
          listed.map(_.id) shouldBe List(again.id, Stranger)
          left.map(k => k.id -> k.account) shouldBe List("AKEY" -> again.id, "BKEY" -> Stranger)

  atest("a removal that found no bucket, held after its scan, removes nothing once another one unmarked the account " +
    "and a bucket was created"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.buckets.create("bucket-a", Owner)
        // Found bucket-a, and will unmark the account
        unmarking = new Held(f, at = 2)
        _ <- unmarking.ready
        _ <- deleteBucket(f, "bucket-a")
        // Adopts the mark, and finds no bucket
        stale = new Held(f, at = 2)
        _ <- stale.ready
        unmarked <- unmarking.finish().failed
        live <- f.account(Owner)
        _ <- f.buckets.create("bucket-b", Owner)
        err <- stale.finish().failed
        after <- f.account(Owner)
        byName <- f.accounts.find("owner")
        left <- f.keyIds
        _ <- f.buckets.create("bucket-c", Owner)
      yield
        unmarked shouldBe AccountOwnsBuckets("owner", Vector("bucket-a"))
        live.map(_.removing) shouldBe Some(false)
        err shouldBe AccountOwnsBuckets("owner", Vector("bucket-b"))
        after shouldBe live
        byName.id shouldBe Owner
        left shouldBe List("AKEY", "BKEY", "CKEY")

  for at <- 3 to 4 do
    atest(s"a removal that found a bucket, deleted since, does not unmark an account that another one, held after " +
      s"step $at, found without buckets: the account goes"):
      audited: _ =>
        for
          f <- setup()
          _ <- f.buckets.create("bucket-a", Owner)
          unmarking = new Held(f, at = 2)
          _ <- unmarking.ready
          _ <- deleteBucket(f, "bucket-a")
          removing = new Held(f, at)
          _ <- removing.ready
          _ <- unmarking.finish()
          gone <- f.account(Owner)
          bucket <- f.buckets.create("bucket-b", Owner).failed
          _ <- removing.finish()
          left <- f.keyIds
          count <- entries(f.service)
        yield
          gone shouldBe None
          bucket shouldBe S3Error.AccessDenied()
          left shouldBe List("BKEY")
          count shouldBe 2

  atest("a removal that adopts the mark of one that found no bucket does not scan again"):
    audited: _ =>
      val steps = new ConcurrentLinkedQueue[Int]()
      for
        f <- setup()
        _ <- interruptedAt(f, 3)
        flagged <- f.accounts.read(Owner)
        again = new AccountRemoval(f.service):
          override private[accounts] def step(n: Int): Future[Unit] =
            steps.add(n)
            Future.unit
        _ <- again.run(Owner)
        gone <- f.account(Owner)
      yield
        flagged.map((record, _) => (record.removing, record.noBuckets)) shouldBe Some((true, true))
        steps.asScala.toList shouldBe List(1, 4)
        gone shouldBe None

  atest("a removal that found no bucket removes nothing under the mark of a later removal"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.buckets.create("bucket-a", Owner)
        unmarking = new Held(f, at = 2)
        _ <- unmarking.ready
        _ <- deleteBucket(f, "bucket-a")
        stale = new Held(f, at = 2)
        _ <- stale.ready
        _ <- unmarking.finish().failed
        _ <- f.buckets.create("bucket-b", Owner)
        // The account is marked again, at another revision, when the stale removal goes on
        _ <- interruptedAt(f, 1)
        err <- stale.finish().failed
        after <- f.account(Owner)
        left <- f.keyIds
      yield
        err shouldBe AccountOwnsBuckets("owner", Vector("bucket-b"))
        after.map(_.removing) shouldBe Some(false)
        left shouldBe List("AKEY", "BKEY", "CKEY")

  atest("a removal whose every write is reported Unknown after it committed succeeds"):
    audited: _ =>
      for
        f <- setup()
        // The mark, its rewrite once no bucket was found, two keys and the entries
        _ = net.reportCommitAsUnknown(_ => true, count = 5)
        _ <- f.removal.run(Owner)
        gone <- f.account(Owner)
        left <- f.keyIds
      yield
        net.pendingUnknownCommits shouldBe 0
        gone shouldBe None
        left shouldBe List("BKEY")

  atest("a removal refused for a bucket, its mark and unmark reported Unknown after they committed, is undone"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.buckets.create("bucket-a", Owner)
        _ <- waitForTransactionsToComplete()
        _ = net.reportCommitAsUnknown(_ => true, count = 2)
        err <- f.removal.run(Owner).failed
        after <- f.account(Owner)
      yield
        net.pendingUnknownCommits shouldBe 0
        err shouldBe AccountOwnsBuckets("owner", Vector("bucket-a"))
        after.map(_.removing) shouldBe Some(false)

  atest("a removal's writes of the account that fail Unknown without committing are made again"):
    audited: _ =>
      for
        f <- setup()
        _ <- f.buckets.create("bucket-a", Owner)
        refused = new HalfUnsentAccounts(f.service)
        err <- new AccountRemoval(f.service, refused).run(Owner).failed
        after <- f.account(Owner)
        _ <- deleteBucket(f, "bucket-a")
        removing = new HalfUnsentAccounts(f.service)
        _ <- new AccountRemoval(f.service, removing).run(Owner)
        gone <- f.account(Owner)
      yield
        // The mark and the unmark, then the mark, its rewrite and the deletion, twice each
        (refused.prepares.get, removing.prepares.get) shouldBe (4, 6)
        err shouldBe AccountOwnsBuckets("owner", Vector("bucket-a"))
        after.map(_.removing) shouldBe Some(false)
        gone shouldBe None

  atest("a removal racing key additions and bucket creations leaves no key or bucket of a removed account"):
    audited: _ =>
      def outcome(f: Future[Any]): Future[Option[Throwable]] = f.transform(r => Success(r.failed.toOption))
      for
        f <- setup()
        adds = Future.traverse((0 until 8).toList)(i => outcome(f.keys.add(Owner, s"NEW$i", "s")))
        create = outcome(f.buckets.create("bucket-a", Owner))
        removed <- outcome(f.removal.run(Owner))
        added <- adds
        created <- create
        account <- f.account(Owner)
        owned <- f.buckets.list(Owner)
        listed <- f.keys.list()
      yield
        added.flatten.foreach: err =>
          List(AccountBeingRemoved("owner"), NoSuchAccount(Owner.toString)) should contain(err)
        removed match
          case None =>
            account shouldBe None
            owned shouldBe empty
            created shouldBe Some(S3Error.AccessDenied())
            listed.map(_.id) shouldBe List("BKEY")
          case Some(err) =>
            err shouldBe AccountOwnsBuckets("owner", Vector("bucket-a"))
            account.map(_.removing) shouldBe Some(false)
            created shouldBe None

  atest("a key removed while its account is being removed is no obstacle"):
    audited: _ =>
      for
        f <- setup()
        held = new Held(f, at = 2)
        _ <- held.ready
        _ <- f.keys.remove("AKEY")
        _ <- held.finish()
        left <- f.keyIds
        missing <- f.keys.remove("CKEY").failed
      yield
        left shouldBe List("BKEY")
        missing shouldBe NoSuchAccessKey("CKEY")
