package io.github.aspen_ddp.amoebas3.accounts

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.credentials.AccessKeys
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.util.{Failure, Success}

class AccountsSuite extends AmoebaS3Suite, AccountFixtures:

  private val Missing = AccountId.hashOf("missing")

  /** A service without an account */
  private def bareService(): Future[Service] =
    client.getStoragePool(radicle.poolId).flatMap: pool =>
      val allocator = new PoolObjectAllocator(client, pool)
      Service.create(client, "bare", allocator, allocator)

  private def bare(): Future[(Service, Accounts)] = bareService().map(s => (s, new Accounts(s)))

  atest("a created account is found by name and by id, and listed in name order"):
    audited: _ =>
      for
        (_, accounts) <- bare()
        none <- accounts.list()
        before = System.currentTimeMillis()
        zoe <- accounts.create("zoe")
        amy <- accounts.create("Amy.b_c-1")
        after = System.currentTimeMillis()
        byName <- accounts.find("zoe")
        byId <- accounts.find(zoe.id.toString)
        listed <- accounts.list()
      yield
        none shouldBe Nil
        zoe.name shouldBe "zoe"
        zoe.removing shouldBe false
        zoe.createdMillis should (be >= before and be <= after)
        zoe.id should not be amy.id
        byName shouldBe zoe
        byId shouldBe zoe
        listed shouldBe List(amy, zoe)

  atest("an unknown name and an unknown id fail NoSuchAccount"):
    for
      (_, accounts) <- bare()
      onEmpty <- accounts.find("nobody").failed
      _ <- accounts.create("zoe")
      name <- accounts.find("nobody").failed
      id <- accounts.find(Missing.toString).failed
      unknown <- accounts.find(AccountIds.Unknown.toString).failed
      rename <- accounts.rename(Missing, "new").failed
    yield
      onEmpty shouldBe NoSuchAccount("nobody")
      name shouldBe NoSuchAccount("nobody")
      name.getMessage should include("nobody")
      id shouldBe NoSuchAccount(Missing.toString)
      unknown shouldBe NoSuchAccount(AccountIds.Unknown.toString)
      rename shouldBe NoSuchAccount(Missing.toString)

  atest("a taken name fails AccountExists, and changes nothing"):
    audited: _ =>
      for
        (service, accounts) <- bare()
        zoe <- accounts.create("zoe")
        err <- accounts.create("zoe").failed
        listed <- accounts.list()
        count <- entries(service)
      yield
        err shouldBe AccountExists("zoe")
        err.getMessage should include("zoe")
        listed shouldBe List(zoe)
        count shouldBe 2

  atest("a bad name is refused by create and rename, and nothing is written"):
    val bad = List("", "a" * 65, "zoé", "a b", "a/b", "a\n", "a" * 64, "0" * 64, "0123456789abcdef" * 4)
    for
      (service, accounts) <- bare()
      zoe <- accounts.create("zoe")
      _ <- waitForTransactionsToComplete()
      (created, renamed) <- audited: audit =>
        for
          created <- Future.traverse(bad)(accounts.create(_).failed)
          renamed <- Future.traverse(bad)(accounts.rename(zoe.id, _).failed)
        yield
          audit.builtExceptMarks shouldBe empty
          (created, renamed)
      count <- entries(service)
      longest <- accounts.create("z" * 64)
    yield
      created shouldBe bad.map(BadAccountName(_))
      renamed shouldBe created
      created.foreach(_.getMessage should include("1 to 64"))
      count shouldBe 2
      longest.name shouldBe "z" * 64

  atest("rename keeps the id and frees the old name"):
    audited: _ =>
      for
        (service, accounts) <- bare()
        zoe <- accounts.create("zoe")
        _ <- accounts.rename(zoe.id, "yan")
        yan <- accounts.find("yan")
        byId <- accounts.find(zoe.id.toString)
        old <- accounts.find("zoe").failed
        _ <- accounts.rename(zoe.id, "yan")
        again <- accounts.create("zoe")
        count <- entries(service)
      yield
        yan shouldBe zoe.copy(name = "yan")
        byId shouldBe yan
        old shouldBe NoSuchAccount("zoe")
        again.id should not be zoe.id
        count shouldBe 4

  atest("rename onto a taken name fails AccountExists, and changes nothing"):
    audited: _ =>
      for
        (service, accounts) <- bare()
        amy <- accounts.create("amy")
        zoe <- accounts.create("zoe")
        err <- accounts.rename(zoe.id, "amy").failed
        listed <- accounts.list()
        byName <- accounts.find("zoe")
        count <- entries(service)
      yield
        err shouldBe AccountExists("amy")
        listed shouldBe List(amy, zoe)
        byName shouldBe zoe
        count shouldBe 4

  atest("an account being removed is not renamed"):
    for
      service <- newService()
      _ <- mark(service, Owner)
      err <- new Accounts(service).rename(Owner, "new").failed
    yield
      err shouldBe AccountBeingRemoved("owner")
      err.getMessage should include("owner")

  atest("concurrent first creates on a fresh service, its accounts tree empty, all succeed"):
    // Started a millisecond apart, so some read the tree empty just before another's first node commits
    val names = (0 until 32).map(i => f"account-$i%02d").toList
    audited: _ =>
      for
        (service, accounts) <- bare()
        created <- Future.traverse(names.zipWithIndex): (name, i) =>
          client.after(i.millis).flatMap(_ => accounts.create(name))
        listed <- accounts.list()
        count <- entries(service)
      yield
        listed shouldBe created
        listed.map(_.name) shouldBe names
        count shouldBe 64

  atest("of two concurrent creates of one name, one succeeds"):
    audited: _ =>
      for
        (service, accounts) <- bare()
        results <- Future.traverse(List(accounts, new Accounts(service)))(_.create("zoe").transform(Success(_)))
        listed <- accounts.list()
        count <- entries(service)
      yield
        val winners = results.collect { case Success(a) => a }
        results.collect { case Failure(err) => err } shouldBe List(AccountExists("zoe"))
        listed shouldBe winners
        count shouldBe 2

  atest("a create reported Unknown after it committed recognises its own commit"):
    audited: _ =>
      for
        (service, accounts) <- bare()
        _ <- waitForTransactionsToComplete()
        _ = net.reportCommitAsUnknown(_ => true)
        zoe <- accounts.create("zoe")
        found <- accounts.find("zoe")
        count <- entries(service)
      yield
        net.pendingUnknownCommits shouldBe 0
        found shouldBe zoe
        count shouldBe 2

  atest("a create that committed, reported Unknown, does not bring back the account removed since"):
    audited: _ =>
      for
        (service, accounts) <- bare()
        _ <- waitForTransactionsToComplete()
        retried = new SeamAccounts(service, atRead = {
          case 1 => accounts.find("zoe").flatMap(zoe => new AccountRemoval(service).run(zoe.id))
        })
        _ = net.reportCommitAsUnknown(_ => true)
        err <- retried.create("zoe").failed
        count <- entries(service)
      yield
        net.pendingUnknownCommits shouldBe 0
        retried.prepares.get shouldBe 1
        err shouldBe CreateOutcomeUnknown("zoe")
        err.getMessage should (include("zoe") and include("account-list"))
        count shouldBe 0

  atest("a create that fails Unknown and finds no account of its id is not made again, nor takes another's"):
    audited: _ =>
      for
        (service, accounts) <- bare()
        unsent = new UnsentAccounts(service)
        none <- unsent.create("zoe").failed
        lost <- new UnsentAccounts(service, beforeFailure = () => accounts.create("amy")).create("amy").failed
        amy <- accounts.find("amy")
        listed <- accounts.list()
      yield
        unsent.prepares.get shouldBe 1
        none shouldBe CreateOutcomeUnknown("zoe")
        lost shouldBe CreateOutcomeUnknown("amy")
        listed shouldBe List(amy)

  atest("a rename reported Unknown after it committed recognises its own commit"):
    audited: _ =>
      for
        (service, accounts) <- bare()
        zoe <- accounts.create("zoe")
        _ <- waitForTransactionsToComplete()
        _ = net.reportCommitAsUnknown(_ => true)
        _ <- accounts.rename(zoe.id, "yan")
        listed <- accounts.list()
        count <- entries(service)
      yield
        net.pendingUnknownCommits shouldBe 0
        listed shouldBe List(zoe.copy(name = "yan"))
        count shouldBe 2

  atest("a rename that fails Unknown without committing is made again, unless another account took the name"):
    audited: _ =>
      for
        (service, accounts) <- bare()
        zoe <- accounts.create("zoe")
        _ <- new UnsentAccounts(service).rename(zoe.id, "yan")
        yan <- accounts.find("yan")
        lost <- new UnsentAccounts(service, beforeFailure = () => accounts.create("amy")).rename(zoe.id, "amy").failed
        amy <- accounts.find("amy")
        listed <- accounts.list()
      yield
        yan.id shouldBe zoe.id
        lost shouldBe AccountExists("amy")
        listed shouldBe List(amy, yan)

  atest("a rename that committed, reported Unknown, does not undo the rename that followed it"):
    audited: _ =>
      for
        (service, accounts) <- bare()
        zoe <- accounts.create("zoe")
        _ <- waitForTransactionsToComplete()
        retried = new SeamAccounts(service, atRead = { case 2 => accounts.rename(zoe.id, "xan") })
        _ = net.reportCommitAsUnknown(_ => true)
        err <- retried.rename(zoe.id, "yan").failed
        listed <- accounts.list()
        count <- entries(service)
      yield
        net.pendingUnknownCommits shouldBe 0
        (retried.reads.get, retried.prepares.get) shouldBe (2, 1)
        err shouldBe RenameOutcomeUnknown(zoe.id)
        err.getMessage should include("account-list")
        listed shouldBe List(zoe.copy(name = "xan"))
        count shouldBe 2

  // The first attempt ends Unknown unsent. What it would have written is written once the second has read the record as
  // the first required it: the first's commit, come late
  atest("a rename whose first attempt commits late, under the second, does not undo the rename that followed it"):
    audited: _ =>
      for
        (service, accounts) <- bare()
        zoe <- accounts.create("zoe")
        retried = new SeamAccounts(service, atPrepare = {
          case 1 => Future.failed(unknown())
          case 2 => accounts.rename(zoe.id, "yan").flatMap(_ => accounts.rename(zoe.id, "xan"))
        })
        err <- retried.rename(zoe.id, "yan").failed
        listed <- accounts.list()
        count <- entries(service)
      yield
        retried.prepares.get shouldBe 2
        err shouldBe RenameOutcomeUnknown(zoe.id)
        listed shouldBe List(zoe.copy(name = "xan"))
        count shouldBe 2

  atest("a rename whose first attempt commits late, under the second, is done"):
    audited: _ =>
      for
        (service, accounts) <- bare()
        zoe <- accounts.create("zoe")
        retried = new SeamAccounts(service, atPrepare = {
          case 1 => Future.failed(unknown())
          case 2 => accounts.rename(zoe.id, "yan")
        })
        _ <- retried.rename(zoe.id, "yan")
        listed <- accounts.list()
      yield
        retried.prepares.get shouldBe 2
        listed shouldBe List(zoe.copy(name = "yan"))

  // The guards

  atest("a key is added only for an account that exists and is not being removed"):
    audited: _ =>
      for
        service <- newService()
        keys = new AccessKeys(service)
        missing <- keys.add(Missing, "AKEY", "s").failed
        missingCreate <- keys.create(Missing).failed
        unknown <- keys.add(AccountIds.Unknown, "AKEY", "s").failed
        _ <- mark(service, Stranger)
        removing <- keys.add(Stranger, "AKEY", "s").failed
        _ <- keys.add(Owner, "BKEY", "s")
        listed <- keys.list()
      yield
        missing shouldBe NoSuchAccount(Missing.toString)
        missingCreate shouldBe NoSuchAccount(Missing.toString)
        unknown shouldBe NoSuchAccount(AccountIds.Unknown.toString)
        removing shouldBe AccountBeingRemoved("stranger")
        listed.map(_.id) shouldBe List("BKEY")

  atest("a bucket is created only for an account that exists and is not being removed"):
    audited: _ =>
      for
        service <- newService()
        buckets = new BucketRegistry(service)
        missing <- buckets.create("bucket-a", Missing).failed
        _ <- mark(service, Stranger)
        removing <- buckets.create("bucket-a", Stranger).failed
        record <- buckets.getUnchecked("bucket-a")
        _ <- buckets.create("bucket-a", Owner)
      yield
        missing shouldBe S3Error.AccessDenied()
        removing shouldBe S3Error.AccessDenied()
        record shouldBe None

  atest("a key's add collides with a mark committed between its read of the account and its commit"):
    audited: _ =>
      for
        service <- newService()
        raced = new RacedAccounts(service, () => mark(service, Owner))
        err <- new AccessKeys(service, raced).add(Owner, "AKEY", "s").failed
        listed <- new AccessKeys(service).list()
      yield
        raced.guards.get shouldBe 1
        err shouldBe AccountBeingRemoved("owner")
        listed shouldBe Nil

  atest("a bucket's creation collides with a mark committed between its read of the account and its commit"):
    audited: _ =>
      for
        service <- newService()
        raced = new RacedAccounts(service, () => mark(service, Owner))
        err <- new BucketRegistry(service, raced).create("bucket-a", Owner).failed
        record <- new BucketRegistry(service).getUnchecked("bucket-a")
      yield
        raced.guards.get shouldBe 1
        err shouldBe S3Error.AccessDenied()
        record shouldBe None

  atest("a rename between the read and the commit of a key's add or a bucket's creation only delays them"):
    audited: _ =>
      for
        service <- newService()
        accounts = new Accounts(service)
        toOne = new RacedAccounts(service, () => accounts.rename(Owner, "one"))
        toTwo = new RacedAccounts(service, () => accounts.rename(Owner, "two"))
        _ <- new AccessKeys(service, toOne).add(Owner, "AKEY", "s")
        _ <- new BucketRegistry(service, toTwo).create("bucket-a", Owner)
        owned <- new BucketRegistry(service).list(Owner)
      yield
        (toOne.guards.get, toTwo.guards.get) shouldBe (2, 2)
        owned.map(_.name) shouldBe Vector("bucket-a")

  atest("a bucket's creation refused after an attempt that may have committed is not answered AccessDenied"):
    for
      service <- newService()
      raced = new RacedAccounts(service, () => mark(service, Owner).flatMap(_ => Future.failed(unknown())))
      err <- new BucketRegistry(service, raced).create("bucket-a", Owner).failed
    yield
      err shouldBe a [S3Error.ServiceUnavailable]

  atest("a bucket's creation that starts again, its name freed, remembers an attempt that may have committed"):
    for
      service <- newService()
      others = new BucketRegistry(service)
      // The first attempt fails Unknown, another account taking the name meanwhile
      raced = new RacedAccounts(service,
        () => others.create("bucket-a", Stranger).flatMap(_ => Future.failed(unknown())))
      gets = new AtomicInteger
      buckets = new BucketRegistry(service, raced):
        // The second read is made once the second attempt found the name taken: it is freed first, and the account
        // marked
        override def getUnchecked(name: String): Future[Option[BucketRecord]] =
          if gets.incrementAndGet() == 2 then
            for
              _ <- freeName(service, name)
              _ <- mark(service, Owner)
              record <- super.getUnchecked(name)
            yield record
          else
            super.getUnchecked(name)
      err <- buckets.create("bucket-a", Owner).failed
    yield
      gets.get shouldBe 2
      raced.guards.get shouldBe 2
      err shouldBe a [S3Error.ServiceUnavailable]

  /** Removes the record of the bucket `name` */
  private def freeName(service: Service, name: String): Future[Unit] =
    val key = Buckets.registryKey(name)
    service.tree(ServiceTree.Buckets).get(key).flatMap: found =>
      client.transact: tx =>
        given Transaction = tx
        service.tree(ServiceTree.Buckets, settled = false)
          .prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> found.get.revision))
