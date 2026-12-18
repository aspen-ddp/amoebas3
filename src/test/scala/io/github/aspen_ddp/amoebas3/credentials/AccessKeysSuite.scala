package io.github.aspen_ddp.amoebas3.credentials

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.asyncs3.auth.Credentials

import com.github.benmanes.caffeine.cache.Ticker

import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}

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
        client.after(i.millis).flatMap(_ => keys.add(id, "s3cret"))
      listed <- keys.list()
    yield
      listed shouldBe ids.map(_ -> true)

  atest("add then lookup returns the credentials"):
    for
      (keys, provider) <- keysAndProvider()
      _ <- keys.add("AKEY", "s3cret")
      found <- provider.lookup("AKEY")
      record <- keys.get("AKEY")
    yield
      found shouldBe Some(Credentials("AKEY", "s3cret"))
      record.map(_.secret) shouldBe Some("s3cret")
      record.map(_.disabled) shouldBe Some(false)

  atest("add of an existing id fails AccessKeyExists"):
    for
      (keys, _) <- keysAndProvider()
      _ <- keys.add("AKEY", "one")
      err <- recoverToExceptionIf[AccessKeyExists](keys.add("AKEY", "two"))
      record <- keys.get("AKEY")
    yield
      err.id shouldBe "AKEY"
      record.map(_.secret) shouldBe Some("one")

  atest("a disabled key keeps working from the cache until the cache time passes"):
    val clock = new ManualTicker
    for
      (keys, provider) <- keysAndProvider(clock)
      _ <- keys.add("AKEY", "s3cret")
      before <- provider.lookup("AKEY")
      _ <- keys.setEnabled("AKEY", false)
      cached <- provider.lookup("AKEY")
      _ = clock.advance(Ttl + 1.second)
      disabled <- provider.lookup("AKEY")
      _ <- keys.setEnabled("AKEY", true)
      enabled <- provider.lookup("AKEY")
    yield
      before shouldBe Some(Credentials("AKEY", "s3cret"))
      cached shouldBe before
      disabled shouldBe None
      // A miss is not cached: enabled again, the key works at once
      enabled shouldBe before

  atest("a removed key keeps working from the cache until the cache time passes"):
    val clock = new ManualTicker
    for
      (keys, provider) <- keysAndProvider(clock)
      _ <- keys.add("AKEY", "s3cret")
      before <- provider.lookup("AKEY")
      _ <- keys.remove("AKEY")
      cached <- provider.lookup("AKEY")
      _ = clock.advance(Ttl + 1.second)
      found <- provider.lookup("AKEY")
      record <- keys.get("AKEY")
      err <- recoverToExceptionIf[NoSuchAccessKey](keys.remove("AKEY"))
      err2 <- recoverToExceptionIf[NoSuchAccessKey](keys.setEnabled("AKEY", false))
      _ <- keys.add("AKEY", "new")
      again <- provider.lookup("AKEY")
    yield
      before shouldBe Some(Credentials("AKEY", "s3cret"))
      cached shouldBe before
      found shouldBe None
      record shouldBe None
      err.id shouldBe "AKEY"
      err2.id shouldBe "AKEY"
      again shouldBe Some(Credentials("AKEY", "new"))

  atest("a missing key is not cached: added later, it works at once"):
    for
      (keys, provider) <- keysAndProvider()
      missing <- provider.lookup("AKEY")
      _ <- keys.add("AKEY", "s3cret")
      found <- provider.lookup("AKEY")
    yield
      missing shouldBe None
      found shouldBe Some(Credentials("AKEY", "s3cret"))

  atest("a non-ASCII key id round-trips"):
    for
      (keys, provider) <- keysAndProvider()
      _ <- keys.add("ÄKEY", "s3cret")
      found <- provider.lookup("ÄKEY")
    yield
      found shouldBe Some(Credentials("ÄKEY", "s3cret"))

  atest("create returns a 20-character id and 40-character secret that look up"):
    for
      (keys, provider) <- keysAndProvider()
      created <- keys.create()
      found <- provider.lookup(created.accessKeyId)
    yield
      created.accessKeyId should fullyMatch regex "[A-Z0-9]{20}"
      created.secretAccessKey should fullyMatch regex "[A-Za-z0-9+/]{40}"
      found shouldBe Some(created)

  atest("every write is pinned"):
    audited: audit =>
      for
        (keys, _) <- keysAndProvider()
        _ <- keys.add("AKEY", "s3cret")
        _ <- keys.setEnabled("AKEY", false)
        _ <- keys.setEnabled("AKEY", true)
        _ <- keys.remove("AKEY")
        _ <- keys.create()
      yield
        audit.built should not be empty

  atest("a retry after an unknown outcome recognises its own add"):
    for
      (keys, _) <- keysAndProvider()
      _ <- keys.add("AKEY", "s3cret")
      same <- keys.recognisedAdd("AKEY", "s3cret")
      other <- keys.recognisedAdd("AKEY", "other")
      absent <- keys.recognisedAdd("NOKEY", "s3cret")
    yield
      (same, other, absent) shouldBe (true, false, false)

  atest("an add reported TransactionOutcomeUnknown recognises its own commit"):
    for
      (keys, _) <- keysAndProvider()
      _ <- nextCommitReportedUnknown()
      _ <- keys.add("AKEY", "s3cret")
      record <- keys.get("AKEY")
    yield
      net.pendingUnknownCommits shouldBe 0
      record.map(_.secret) shouldBe Some("s3cret")

  atest("a setEnabled reported TransactionOutcomeUnknown recognises its own commit"):
    for
      (keys, _) <- keysAndProvider()
      _ <- keys.add("AKEY", "s3cret")
      _ <- nextCommitReportedUnknown()
      _ <- keys.setEnabled("AKEY", false)
      record <- keys.get("AKEY")
    yield
      net.pendingUnknownCommits shouldBe 0
      record.map(_.disabled) shouldBe Some(true)

  atest("a remove reported TransactionOutcomeUnknown recognises its own commit"):
    for
      (keys, _) <- keysAndProvider()
      _ <- keys.add("AKEY", "s3cret")
      _ <- nextCommitReportedUnknown()
      _ <- keys.remove("AKEY")
      record <- keys.get("AKEY")
    yield
      net.pendingUnknownCommits shouldBe 0
      record shouldBe None

  atest("list returns ids and enabled state in id order"):
    for
      (keys, _) <- keysAndProvider()
      empty <- keys.list()
      _ <- keys.add("BKEY", "b")
      _ <- keys.add("AKEY", "a")
      _ <- keys.add("CKEY", "c")
      _ <- keys.setEnabled("BKEY", false)
      listed <- keys.list()
    yield
      empty shouldBe Nil
      listed shouldBe List(("AKEY", true), ("BKEY", false), ("CKEY", true))
