package io.github.aspen_ddp.amoebas3.credentials

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.accounts.{AccountFixtures, AccountIds, AccountRemoval}
import io.github.aspen_ddp.amoebas3.codec.AccessKeyRecord
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

import com.github.benmanes.caffeine.cache.Ticker
import com.google.protobuf.ByteString

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

class AccessKeysSuite extends AmoebaS3Suite, AccountFixtures:

  /** Keys of `service` that run what `atPrepare` gives for the number of a change prepared, before its transaction
    * commits, and what `atRead` gives for the number of a read of a key, before it
    */
  private class SeamKeys(service: Service,
                         atPrepare: PartialFunction[Int, Future[Any]] = PartialFunction.empty,
                         atRead: PartialFunction[Int, Future[Any]] = PartialFunction.empty)
      extends AccessKeys(service):
    val prepares = new AtomicInteger
    val reads = new AtomicInteger
    override private[credentials] def prepared(): Future[Unit] =
      atPrepare.applyOrElse(prepares.incrementAndGet(), _ => Future.unit).map(_ => ())
    override private[credentials] def read(id: String): Future[Option[ValueState]] =
      atRead.applyOrElse(reads.incrementAndGet(), _ => Future.unit).flatMap(_ => super.read(id))

  /** A service with the key AKEY, `Owner`'s, enabled or not, and its keys */
  private def withKey(enabled: Boolean = true): Future[(Service, AccessKeys)] =
    for
      service <- newService()
      keys = new AccessKeys(service)
      _ <- keys.add(Owner, "AKEY", "s3cret")
      _ <- keys.setEnabled("AKEY", enabled)
    yield
      (service, keys)

  /** A cache clock that moves only when a test advances it */
  private class ManualTicker extends Ticker:
    private val nanos = new AtomicLong(0)
    def read(): Long = nanos.get()
    def advance(d: FiniteDuration): Unit = nanos.addAndGet(d.toNanos)

  private val Ttl = 10.seconds

  private def keysAndProvider(ticker: Ticker = Ticker.systemTicker()): Future[(AccessKeys, AspenCredentialProvider)] =
    newService().map: service =>
      val keys = new AccessKeys(service)
      (keys, new AspenCredentialProvider(keys, Ttl, ticker))

  /** The next client transaction commits, and the client is told TransactionOutcomeUnknown. Armed once the network is
    * quiet, so the transaction is the call's
    */
  private def nextCommitReportedUnknown(): Future[Unit] =
    waitForTransactionsToComplete().map(_ => net.reportCommitAsUnknown(_ => true))

  atest("concurrent first adds on a fresh service, its key tree empty, all succeed"):
    // Started a millisecond apart, so some read the tree empty just before another's first node commits
    val ids = (0 until 32).map(i => f"KEY$i%02d").toList
    for
      (keys, _) <- keysAndProvider()
      _ <- Future.traverse(ids.zipWithIndex): (id, i) =>
        client.after(i.millis).flatMap(_ => keys.add(Owner, id, "s3cret"))
      listed <- keys.list()
    yield
      listed shouldBe ids.map(KeySummary(_, Owner, enabled = true))

  atest("add then lookup returns the credentials"):
    for
      (keys, provider) <- keysAndProvider()
      _ <- keys.add(Owner, "AKEY", "s3cret")
      found <- provider.lookup("AKEY")
      record <- keys.get("AKEY")
    yield
      found shouldBe Some(Credentials("AKEY", "s3cret", Owner))
      record.map(_.secret) shouldBe Some("s3cret")
      record.map(_.disabled) shouldBe Some(false)

  atest("a key whose account id is malformed or unknown does not authenticate, and is listed as of no known account"):
    audited: _ =>
      val damaged = Seq(0, 31, 32, 33).map(size => s"KEY$size" -> ByteString.copyFrom(new Array[Byte](size)))
      for
        service <- newService()
        keys = new AccessKeys(service)
        provider = new AspenCredentialProvider(keys, Ttl)
        _ <- keys.add(Owner, "AKEY", "s3cret")
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: writes fixed values under keys nothing else writes")
          service.tree(ServiceTree.AccessKeys, settled = false).prepareUpdates(damaged.toList.map: (id, account) =>
            TKVLInsert(Key(id.getBytes(UTF_8)), Value(AccessKeyRecord("s3cret", accountId = account).toByteArray)), Nil)
        found <- Future.traverse(damaged)((id, _) => provider.lookup(id))
        sound <- provider.lookup("AKEY")
        listed <- keys.list()
      yield
        found shouldBe Seq.fill(damaged.size)(None)
        sound shouldBe Some(Credentials("AKEY", "s3cret", Owner))
        listed shouldBe KeySummary("AKEY", Owner, enabled = true) ::
          damaged.toList.map((id, _) => KeySummary(id, AccountIds.Unknown, enabled = true))

  atest("a lookup refusing a key of the unknown account logs it, naming the key"):
    val lines = new ConcurrentLinkedQueue[String]()
    val errors = scribe.handler.LogHandler(scribe.Level.Error)(r => lines.add(r.logOutput.plainText))
    for
      service <- newService()
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: writes a fixed value under a key nothing else writes")
        service.tree(ServiceTree.AccessKeys, settled = false).prepareUpdates(List(TKVLInsert(
          Key("ZEROS".getBytes(UTF_8)),
          Value(AccessKeyRecord("s3cret", accountId = AccountIds.encode(AccountIds.Unknown)).toByteArray))), Nil)
      found <- LogCapture.duringFuture("io.github.aspen_ddp.amoebas3.credentials.AspenCredentialProvider", errors):
        new AspenCredentialProvider(new AccessKeys(service), Ttl).lookup("ZEROS")
    yield
      found shouldBe None
      lines.asScala.filter(_.contains("ZEROS")) should have size 1

  atest("a key record that does not parse is left out of listings, keeps no account, and can be removed"):
    audited: _ =>
      for
        service <- newService()
        keys = new AccessKeys(service)
        _ <- keys.add(Owner, "AKEY", "a")
        _ <- keys.add(Stranger, "CKEY", "c")
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: writes a fixed value under a key nothing else writes")
          service.tree(ServiceTree.AccessKeys, settled = false)
            .prepareUpdates(List(TKVLInsert(Key("BROKEN".getBytes(UTF_8)), Value(Array[Byte](-1)))), Nil)
        listed <- keys.list()
        _ <- new AccountRemoval(service).run(Owner)
        left <- keys.list()
        _ <- keys.remove("BROKEN")
        again <- keys.remove("BROKEN").failed
      yield
        listed.map(_.id) shouldBe List("AKEY", "CKEY")
        left.map(_.id) shouldBe List("CKEY")
        again shouldBe NoSuchAccessKey("BROKEN")

  atest("add of an existing id fails AccessKeyExists"):
    for
      (keys, _) <- keysAndProvider()
      _ <- keys.add(Owner, "AKEY", "one")
      err <- recoverToExceptionIf[AccessKeyExists](keys.add(Owner, "AKEY", "two"))
      record <- keys.get("AKEY")
    yield
      err.id shouldBe "AKEY"
      record.map(_.secret) shouldBe Some("one")

  atest("a disabled key keeps working from the cache until the cache time passes"):
    val clock = new ManualTicker
    for
      (keys, provider) <- keysAndProvider(clock)
      _ <- keys.add(Owner, "AKEY", "s3cret")
      before <- provider.lookup("AKEY")
      _ <- keys.setEnabled("AKEY", false)
      cached <- provider.lookup("AKEY")
      _ = clock.advance(Ttl + 1.second)
      disabled <- provider.lookup("AKEY")
      _ <- keys.setEnabled("AKEY", true)
      enabled <- provider.lookup("AKEY")
    yield
      before shouldBe Some(Credentials("AKEY", "s3cret", Owner))
      cached shouldBe before
      disabled shouldBe None
      // A miss is not cached: enabled again, the key works at once
      enabled shouldBe before

  atest("a key disabled through the service stops on a second gateway once its cache's time passes"):
    val clock = new ManualTicker
    for
      service <- newService()
      keys = new AccessKeys(service)
      _ <- keys.add(Owner, "AKEY", "s3cret")
      // What a second gateway serves from: its own view of the service, and its own cache
      second <- Service.load(client, service.name).map: loaded =>
        new AspenCredentialProvider(new AccessKeys(loaded), Ttl, clock)
      before <- second.lookup("AKEY")
      _ <- keys.setEnabled("AKEY", false)
      _ = clock.advance(Ttl - 1.second)
      cached <- second.lookup("AKEY")
      _ = clock.advance(2.seconds)
      after <- second.lookup("AKEY")
    yield
      before shouldBe Some(Credentials("AKEY", "s3cret", Owner))
      cached shouldBe before
      after shouldBe None

  atest("a removed key keeps working from the cache until the cache time passes"):
    val clock = new ManualTicker
    for
      (keys, provider) <- keysAndProvider(clock)
      _ <- keys.add(Owner, "AKEY", "s3cret")
      before <- provider.lookup("AKEY")
      _ <- keys.remove("AKEY")
      cached <- provider.lookup("AKEY")
      _ = clock.advance(Ttl + 1.second)
      found <- provider.lookup("AKEY")
      record <- keys.get("AKEY")
      err <- recoverToExceptionIf[NoSuchAccessKey](keys.remove("AKEY"))
      err2 <- recoverToExceptionIf[NoSuchAccessKey](keys.setEnabled("AKEY", false))
      _ <- keys.add(Owner, "AKEY", "new")
      again <- provider.lookup("AKEY")
    yield
      before shouldBe Some(Credentials("AKEY", "s3cret", Owner))
      cached shouldBe before
      found shouldBe None
      record shouldBe None
      err.id shouldBe "AKEY"
      err2.id shouldBe "AKEY"
      again shouldBe Some(Credentials("AKEY", "new", Owner))

  atest("a missing key is not cached: added later, it works at once"):
    for
      (keys, provider) <- keysAndProvider()
      missing <- provider.lookup("AKEY")
      _ <- keys.add(Owner, "AKEY", "s3cret")
      found <- provider.lookup("AKEY")
    yield
      missing shouldBe None
      found shouldBe Some(Credentials("AKEY", "s3cret", Owner))

  atest("a non-ASCII key id round-trips"):
    for
      (keys, provider) <- keysAndProvider()
      _ <- keys.add(Owner, "ÄKEY", "s3cret")
      found <- provider.lookup("ÄKEY")
    yield
      found shouldBe Some(Credentials("ÄKEY", "s3cret", Owner))

  atest("create returns a 20-character id and 40-character secret that look up"):
    for
      (keys, provider) <- keysAndProvider()
      created <- keys.create(Owner)
      found <- provider.lookup(created.accessKeyId)
    yield
      created.accessKeyId should fullyMatch regex "[A-Z0-9]{20}"
      created.secretAccessKey should fullyMatch regex "[A-Za-z0-9+/]{40}"
      found shouldBe Some(created)

  atest("every write is pinned"):
    audited: audit =>
      for
        (keys, _) <- keysAndProvider()
        _ <- keys.add(Owner, "AKEY", "s3cret")
        _ <- keys.setEnabled("AKEY", false)
        _ <- keys.setEnabled("AKEY", true)
        _ <- keys.remove("AKEY")
        _ <- keys.create(Owner)
      yield
        audit.built should not be empty

  atest("an add reported TransactionOutcomeUnknown recognises its own commit"):
    for
      (keys, _) <- keysAndProvider()
      _ <- nextCommitReportedUnknown()
      _ <- keys.add(Owner, "AKEY", "s3cret")
      record <- keys.get("AKEY")
    yield
      net.pendingUnknownCommits shouldBe 0
      record.map(_.secret) shouldBe Some("s3cret")

  atest("a setEnabled reported TransactionOutcomeUnknown recognises its own commit"):
    for
      (keys, _) <- keysAndProvider()
      _ <- keys.add(Owner, "AKEY", "s3cret")
      _ <- nextCommitReportedUnknown()
      _ <- keys.setEnabled("AKEY", false)
      record <- keys.get("AKEY")
    yield
      net.pendingUnknownCommits shouldBe 0
      record.map(_.disabled) shouldBe Some(true)

  atest("a remove reported TransactionOutcomeUnknown recognises its own commit"):
    for
      (keys, _) <- keysAndProvider()
      _ <- keys.add(Owner, "AKEY", "s3cret")
      _ <- nextCommitReportedUnknown()
      _ <- keys.remove("AKEY")
      record <- keys.get("AKEY")
    yield
      net.pendingUnknownCommits shouldBe 0
      record shouldBe None

  // What others change while the outcome of a change is unknown. In the tests of a late commit the first attempt ends
  // Unknown unsent, and what it would have written is written once the second has read the key as the first required it

  for (what, enabled) <- List("enable" -> true, "disable" -> false) do
    atest(s"a key's $what that committed, reported Unknown, does not undo the opposite change that followed it"):
      audited: _ =>
        for
          (service, keys) <- withKey(!enabled)
          retried = new SeamKeys(service, atRead = { case 2 => keys.setEnabled("AKEY", !enabled) })
          _ <- nextCommitReportedUnknown()
          err <- retried.setEnabled("AKEY", enabled).failed
          listed <- keys.list()
        yield
          net.pendingUnknownCommits shouldBe 0
          (retried.reads.get, retried.prepares.get) shouldBe (2, 1)
          err shouldBe KeyOutcomeUnknown("AKEY")
          err.getMessage should (include("AKEY") and include("key-list"))
          listed shouldBe List(KeySummary("AKEY", Owner, enabled = !enabled))

    atest(s"a key's $what whose first attempt commits late, under the second, does not undo the opposite after it"):
      audited: _ =>
        for
          (service, keys) <- withKey(!enabled)
          retried = new SeamKeys(service, atPrepare = {
            case 1 => Future.failed(unknown())
            case 2 => keys.setEnabled("AKEY", enabled).flatMap(_ => keys.setEnabled("AKEY", !enabled))
          })
          err <- retried.setEnabled("AKEY", enabled).failed
          listed <- keys.list()
        yield
          retried.prepares.get shouldBe 2
          err shouldBe KeyOutcomeUnknown("AKEY")
          listed shouldBe List(KeySummary("AKEY", Owner, enabled = !enabled))

    atest(s"a key's $what whose first attempt commits late, under the second, is done"):
      audited: _ =>
        for
          (service, keys) <- withKey(!enabled)
          retried = new SeamKeys(service, atPrepare = {
            case 1 => Future.failed(unknown())
            case 2 => keys.setEnabled("AKEY", enabled)
          })
          _ <- retried.setEnabled("AKEY", enabled)
          listed <- keys.list()
        yield
          retried.prepares.get shouldBe 2
          listed shouldBe List(KeySummary("AKEY", Owner, enabled = enabled))

    atest(s"a key's $what that fails Unknown without committing is made again"):
      audited: _ =>
        for
          (service, keys) <- withKey(!enabled)
          unsent = new SeamKeys(service, atPrepare = { case 1 => Future.failed(unknown()) })
          _ <- unsent.setEnabled("AKEY", enabled)
          listed <- keys.list()
        yield
          unsent.prepares.get shouldBe 2
          listed shouldBe List(KeySummary("AKEY", Owner, enabled = enabled))

  atest("a remove that committed, reported Unknown, leaves a key of the id added since"):
    audited: _ =>
      for
        (service, keys) <- withKey()
        retried = new SeamKeys(service, atRead = { case 2 => keys.add(Stranger, "AKEY", "new") })
        _ <- nextCommitReportedUnknown()
        err <- retried.remove("AKEY").failed
        record <- keys.get("AKEY")
      yield
        net.pendingUnknownCommits shouldBe 0
        (retried.reads.get, retried.prepares.get) shouldBe (2, 1)
        err shouldBe KeyOutcomeUnknown("AKEY")
        record.map(_.secret) shouldBe Some("new")

  atest("a remove whose first attempt commits late, under the second, leaves a key of the id added since"):
    audited: _ =>
      for
        (service, keys) <- withKey()
        retried = new SeamKeys(service, atPrepare = {
          case 1 => Future.failed(unknown())
          case 2 => keys.remove("AKEY").flatMap(_ => keys.add(Owner, "AKEY", "new"))
        })
        err <- retried.remove("AKEY").failed
        record <- keys.get("AKEY")
      yield
        retried.prepares.get shouldBe 2
        err shouldBe KeyOutcomeUnknown("AKEY")
        record.map(_.secret) shouldBe Some("new")

  atest("a remove whose first attempt commits late, under the second, is done"):
    audited: _ =>
      for
        (service, keys) <- withKey()
        retried = new SeamKeys(service, atPrepare = {
          case 1 => Future.failed(unknown())
          case 2 => keys.remove("AKEY")
        })
        _ <- retried.remove("AKEY")
        record <- keys.get("AKEY")
      yield
        retried.prepares.get shouldBe 2
        record shouldBe None

  atest("a remove that fails Unknown without committing is made again"):
    audited: _ =>
      for
        (service, keys) <- withKey()
        unsent = new SeamKeys(service, atPrepare = { case 1 => Future.failed(unknown()) })
        _ <- unsent.remove("AKEY")
        record <- keys.get("AKEY")
      yield
        unsent.prepares.get shouldBe 2
        record shouldBe None

  atest("an add that committed, reported Unknown, does not bring back the key removed since, nor does a create"):
    audited: _ =>
      for
        (service, keys) <- withKey()
        // The key that the add or the create made, whatever its id
        removed = () => keys.list().flatMap(l => Future.traverse(l.map(_.id).filter(_ != "AKEY"))(keys.remove))
        adding = new SeamKeys(service, atRead = { case 1 => removed() })
        _ <- nextCommitReportedUnknown()
        added <- adding.add(Owner, "BKEY", "s3cret").failed
        creating = new SeamKeys(service, atRead = { case 1 => removed() })
        _ <- nextCommitReportedUnknown()
        created <- creating.create(Owner).failed
        listed <- keys.list()
      yield
        net.pendingUnknownCommits shouldBe 0
        (adding.prepares.get, creating.prepares.get) shouldBe (1, 1)
        added shouldBe KeyOutcomeUnknown("BKEY")
        created shouldBe a[KeyOutcomeUnknown]
        listed.map(_.id) shouldBe List("AKEY")

  atest("an add that fails Unknown and finds no key is not made again, as it may have been removed"):
    audited: _ =>
      for
        service <- newService()
        unsent = new SeamKeys(service, atPrepare = { case 1 => Future.failed(unknown()) })
        err <- unsent.add(Owner, "AKEY", "s3cret").failed
        listed <- unsent.list()
      yield
        unsent.prepares.get shouldBe 1
        err shouldBe KeyOutcomeUnknown("AKEY")
        listed shouldBe Nil

  atest("an add that fails Unknown and commits late, before the key is read, is done, disabled since or not"):
    audited: _ =>
      for
        service <- newService()
        keys = new AccessKeys(service)
        late = new SeamKeys(service, atPrepare = { case 1 => Future.failed(unknown()) },
          atRead = { case 1 => keys.add(Owner, "AKEY", "s3cret").flatMap(_ => keys.setEnabled("AKEY", false)) })
        _ <- late.add(Owner, "AKEY", "s3cret")
        listed <- keys.list()
      yield
        late.prepares.get shouldBe 1
        listed shouldBe List(KeySummary("AKEY", Owner, enabled = false))

  for (whose, account, secret) <- List(("of another account", Stranger, "s3cret"), ("of another secret", Owner, "s")) do
    atest(s"an add that fails Unknown does not take a key $whose for its own"):
      audited: _ =>
        for
          service <- newService()
          keys = new AccessKeys(service)
          raced = new SeamKeys(service, atPrepare = {
            case 1 => keys.add(account, "AKEY", secret).flatMap(_ => Future.failed(unknown()))
          })
          err <- raced.add(Owner, "AKEY", "s3cret").failed
          record <- keys.get("AKEY")
        yield
          err shouldBe AccessKeyExists("AKEY")
          record.map(_.secret) shouldBe Some(secret)

  atest("list returns ids, accounts and enabled state in id order"):
    for
      (keys, _) <- keysAndProvider()
      empty <- keys.list()
      _ <- keys.add(Stranger, "BKEY", "b")
      _ <- keys.add(Owner, "AKEY", "a")
      _ <- keys.add(Owner, "CKEY", "c")
      _ <- keys.setEnabled("BKEY", false)
      listed <- keys.list()
    yield
      empty shouldBe Nil
      listed shouldBe List(KeySummary("AKEY", Owner, enabled = true),
        KeySummary("BKEY", Stranger, enabled = false), KeySummary("CKEY", Owner, enabled = true))
