package io.github.aspen_ddp.amoebas3.credentials

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.accounts.{AccountIds, AccountRemoval}
import io.github.aspen_ddp.amoebas3.codec.AccessKeyRecord
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

import com.github.benmanes.caffeine.cache.Ticker
import com.google.protobuf.ByteString

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

class AccessKeysSuite extends AmoebaS3Suite:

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

  atest("a retry after an unknown outcome recognises its own add"):
    for
      (keys, _) <- keysAndProvider()
      _ <- keys.add(Owner, "AKEY", "s3cret")
      same <- keys.recognisedAdd(Owner, "AKEY", "s3cret")
      other <- keys.recognisedAdd(Owner, "AKEY", "other")
      otherAccount <- keys.recognisedAdd(Stranger, "AKEY", "s3cret")
      absent <- keys.recognisedAdd(Owner, "NOKEY", "s3cret")
    yield
      (same, other, otherAccount, absent) shouldBe (true, false, false, false)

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
