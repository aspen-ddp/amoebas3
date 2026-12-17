package io.github.aspen_ddp.amoebas3.credentials

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.asyncs3.auth.Credentials

import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{DurationInt, FiniteDuration}

class AccessKeysSuite extends AmoebaS3Suite:

  private def after(d: FiniteDuration): Future[Unit] =
    val p = Promise[Unit]()
    val timer = new java.util.Timer(true)
    timer.schedule(new java.util.TimerTask { def run(): Unit = p.success(()) }, d.toMillis)
    p.future

  private def keysAndProvider(ttl: FiniteDuration = 10.seconds): Future[(AccessKeys, AspenCredentialProvider)] =
    newService().map: service =>
      val keys = new AccessKeys(service)
      (keys, new AspenCredentialProvider(keys, ttl))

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

  atest("a disabled key looks up None once the cache time passed"):
    for
      (keys, provider) <- keysAndProvider(100.millis)
      _ <- keys.add("AKEY", "s3cret")
      before <- provider.lookup("AKEY")
      _ <- keys.setEnabled("AKEY", false)
      _ <- after(300.millis)
      disabled <- provider.lookup("AKEY")
      _ <- keys.setEnabled("AKEY", true)
      _ <- after(300.millis)
      enabled <- provider.lookup("AKEY")
    yield
      before shouldBe Some(Credentials("AKEY", "s3cret"))
      disabled shouldBe None
      enabled shouldBe Some(Credentials("AKEY", "s3cret"))

  atest("a removed key looks up None"):
    for
      (keys, provider) <- keysAndProvider(100.millis)
      _ <- keys.add("AKEY", "s3cret")
      _ <- keys.remove("AKEY")
      _ <- after(300.millis)
      found <- provider.lookup("AKEY")
      record <- keys.get("AKEY")
      err <- recoverToExceptionIf[NoSuchAccessKey](keys.remove("AKEY"))
      err2 <- recoverToExceptionIf[NoSuchAccessKey](keys.setEnabled("AKEY", false))
      again <- keys.add("AKEY", "new")
    yield
      found shouldBe None
      record shouldBe None
      err.id shouldBe "AKEY"
      err2.id shouldBe "AKEY"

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
