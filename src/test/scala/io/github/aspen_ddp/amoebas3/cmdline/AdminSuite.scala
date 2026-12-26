package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.accounts.{AccountBeingRemoved, AccountExists, AccountFixtures, AccountIds,
  AccountOwnsBuckets, Accounts, BadAccountName, NoSuchAccount}
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.credentials.{AccessKeyExists, AccessKeys, NoSuchAccessKey}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, GatewayNames, InFlightEntries, StampFixtures}
import io.github.aspen_ddp.amoebas3.codec.AccessKeyRecord
import io.github.aspen_ddp.amoebas3.service.{NoSuchService, Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

import com.google.protobuf.ByteString

import java.nio.charset.StandardCharsets.UTF_8

import java.util.UUID
import scala.concurrent.duration.DurationInt

/** The administrative commands on the in-memory system */
class AdminSuite extends AmoebaS3Suite with AccountFixtures:
  private val ServiceName = "s3-test"

  private def pool: String = radicle.poolId.uuid.toString

  atest("createService then listServices shows it"):
    for
      empty <- Admin.listServices(client)
      created <- Admin.createService(client, "svc-a", pool, None)
      listed <- Admin.listServices(client)
      loaded <- Service.load(client, "svc-a")
      split <- Admin.createService(client, "svc-b", pool, Some(pool))
      taken <- Admin.createService(client, "svc-a", pool, None).failed
      unknown <- Admin.createService(client, "svc-c", "no-such-pool", None).failed
    yield
      empty shouldBe ""
      created should include("svc-a")
      created should include(loaded.id.toString)
      listed shouldBe s"svc-a ${loaded.id}"
      split should include("svc-b")
      taken.getMessage should include("svc-a")
      unknown.getMessage should include("no-such-pool")

  atest("createKey's output holds an id and secret that authenticate"):
    for
      _ <- newService()
      out <- Admin.createKey(client, ServiceName, "owner")
      id = "Access key id: (\\S+)".r.findFirstMatchIn(out).get.group(1)
      secret = "Secret access key: (\\S+)".r.findFirstMatchIn(out).get.group(1)
      service <- Service.load(client, ServiceName)
      record <- new AccessKeys(service).get(id)
    yield
      record.map(_.secret) shouldBe Some(secret)
      record.map(_.disabled) shouldBe Some(false)

  atest("createKey and addKey take the key's account by name or by id, and refuse one that does not exist"):
    for
      service <- newService()
      byName <- Admin.createKey(client, ServiceName, "stranger")
      byId <- Admin.createKey(client, ServiceName, Stranger.toString)
      _ <- Admin.addKey(client, ServiceName, "owner", "AKEY", "s")
      _ <- Admin.addKey(client, ServiceName, Owner.toString, "BKEY", "s")
      createFor <- Admin.createKey(client, ServiceName, "nobody").failed
      addFor <- Admin.addKey(client, ServiceName, "nobody", "CKEY", "s").failed
      listed <- new AccessKeys(service).list()
    yield
      def id(out: String): String = "Access key id: (\\S+)".r.findFirstMatchIn(out).get.group(1)
      listed.map(k => k.id -> k.account).toMap shouldBe
        Map(id(byName) -> Stranger, id(byId) -> Stranger, "AKEY" -> Owner, "BKEY" -> Owner)
      createFor shouldBe NoSuchAccount("nobody")
      addFor shouldBe NoSuchAccount("nobody")
      createFor.getMessage should include("nobody")

  atest("createAccount names the account and its id; listAccounts shows each, in name order, and one being removed"):
    for
      service <- newService()
      created <- Admin.createAccount(client, ServiceName, "alice")
      alice <- new Accounts(service).find("alice")
      listed <- Admin.listAccounts(client, ServiceName)
      _ <- mark(service, alice.id)
      removing <- Admin.listAccounts(client, ServiceName)
    yield
      created shouldBe s"Created account alice (${alice.id})"
      listed shouldBe s"alice ${alice.id}\nowner $Owner\nstranger $Stranger"
      removing shouldBe s"alice ${alice.id} removing\nowner $Owner\nstranger $Stranger"

  atest("renameAccount takes the account by name or by id"):
    for
      service <- newService()
      byName <- Admin.renameAccount(client, ServiceName, "owner", "alice")
      byId <- Admin.renameAccount(client, ServiceName, Stranger.toString, "bob")
      listed <- Admin.listAccounts(client, ServiceName)
    yield
      byName shouldBe "Renamed account owner to alice"
      byId shouldBe "Renamed account stranger to bob"
      listed shouldBe s"alice $Owner\nbob $Stranger"

  atest("removeAccount takes the account by name or by id, and its keys go too"):
    for
      _ <- newService()
      _ <- Admin.addKey(client, ServiceName, "owner", "AKEY", "s")
      _ <- Admin.addKey(client, ServiceName, "stranger", "BKEY", "s")
      byName <- Admin.removeAccount(client, ServiceName, "owner")
      keys <- Admin.listKeys(client, ServiceName)
      byId <- Admin.removeAccount(client, ServiceName, Stranger.toString)
      accounts <- Admin.listAccounts(client, ServiceName)
      left <- Admin.listKeys(client, ServiceName)
    yield
      byName shouldBe "Removed account owner"
      byId shouldBe "Removed account stranger"
      keys shouldBe "BKEY stranger enabled"
      accounts shouldBe ""
      left shouldBe ""

  atest("removeAccount refuses an account that owns buckets, naming them, and leaves it live"):
    for
      service <- newService()
      buckets = new BucketRegistry(service)
      _ <- buckets.create("bucket-a", Owner)
      _ <- buckets.create("bucket-b", Owner)
      refused <- Admin.removeAccount(client, ServiceName, "owner").failed
      listed <- Admin.listAccounts(client, ServiceName)
    yield
      refused shouldBe a[AccountOwnsBuckets]
      refused.getMessage shouldBe "Account owner owns buckets: bucket-a, bucket-b"
      listed shouldBe s"owner $Owner\nstranger $Stranger"

  atest("the account commands fail with printable messages"):
    for
      service <- newService()
      noServiceCreate <- Admin.createAccount(client, "missing", "alice").failed
      noServiceList <- Admin.listAccounts(client, "missing").failed
      noServiceRename <- Admin.renameAccount(client, "missing", "owner", "alice").failed
      noServiceRemove <- Admin.removeAccount(client, "missing", "owner").failed
      noServiceKey <- Admin.createKey(client, "missing", "owner").failed
      renameUnknown <- Admin.renameAccount(client, ServiceName, "nobody", "alice").failed
      removeUnknown <- Admin.removeAccount(client, ServiceName, "nobody").failed
      unknownId = AccountId.hashOf("nobody").toString
      removeUnknownId <- Admin.removeAccount(client, ServiceName, unknownId).failed
      taken <- Admin.createAccount(client, ServiceName, "owner").failed
      renameTaken <- Admin.renameAccount(client, ServiceName, "owner", "stranger").failed
      badName <- Admin.createAccount(client, ServiceName, "no spaces").failed
      _ <- mark(service, Owner)
      renameRemoving <- Admin.renameAccount(client, ServiceName, "owner", "alice").failed
      keyRemoving <- Admin.createKey(client, ServiceName, "owner").failed
    yield
      for err <- List(noServiceCreate, noServiceList, noServiceRename, noServiceRemove, noServiceKey) do
        err shouldBe a[NoSuchService]
        err.getMessage should include("missing")
      renameUnknown shouldBe NoSuchAccount("nobody")
      removeUnknown shouldBe NoSuchAccount("nobody")
      removeUnknownId shouldBe NoSuchAccount(unknownId)
      taken shouldBe AccountExists("owner")
      renameTaken shouldBe AccountExists("stranger")
      badName shouldBe BadAccountName("no spaces")
      renameRemoving shouldBe AccountBeingRemoved("owner")
      keyRemoving shouldBe AccountBeingRemoved("owner")
      val refused = List(renameUnknown, removeUnknown, taken, renameTaken, badName, renameRemoving)
      all(refused.map(_.getMessage.linesIterator.size)) shouldBe 1

  atest("listKeys shows the id of an account that cannot be found, and zeros for a malformed one"):
    val gone = AccountId.hashOf("gone")
    for
      service <- newService()
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: writes fixed values under keys nothing else writes")
        service.tree(ServiceTree.AccessKeys, settled = false).prepareUpdates(List(
          TKVLInsert(Key("AKEY".getBytes(UTF_8)),
            Value(AccessKeyRecord(secret = "s", accountId = AccountIds.encode(gone)).toByteArray)),
          TKVLInsert(Key("BKEY".getBytes(UTF_8)),
            Value(AccessKeyRecord(secret = "s", accountId = ByteString.copyFrom(Array[Byte](1))).toByteArray))), Nil)
      listed <- Admin.listKeys(client, ServiceName)
    yield
      listed shouldBe s"AKEY $gone enabled\nBKEY ${"0" * 64} enabled"

  atest("listKeys shows ids, accounts and enabled state and never a secret"):
    for
      _ <- newService()
      _ <- Admin.addKey(client, ServiceName, "stranger", "BKEY", "s3cret-of-b-unique")
      _ <- Admin.addKey(client, ServiceName, "owner", "AKEY", "s3cret-of-a-unique")
      created <- Admin.createKey(client, ServiceName, "owner")
      listed <- Admin.listKeys(client, ServiceName)
      secret = "Secret access key: (\\S+)".r.findFirstMatchIn(created).get.group(1)
    yield
      // The generated id is random, so it may sort anywhere; the added ones keep their order
      val lines = listed.linesIterator.toList
      lines.size shouldBe 3
      lines.filter(l => l.startsWith("AKEY") || l.startsWith("BKEY")) shouldBe
        List("AKEY owner enabled", "BKEY stranger enabled")
      lines shouldBe lines.sorted
      listed should not include "s3cret-of-b-unique"
      listed should not include "s3cret-of-a-unique"
      listed should not include secret

  atest("disable then listKeys shows it disabled"):
    for
      _ <- newService()
      _ <- Admin.addKey(client, ServiceName, "owner", "AKEY", "s")
      _ <- Admin.setKeyEnabled(client, ServiceName, "AKEY", false)
      disabled <- Admin.listKeys(client, ServiceName)
      _ <- Admin.setKeyEnabled(client, ServiceName, "AKEY", true)
      enabled <- Admin.listKeys(client, ServiceName)
    yield
      disabled shouldBe "AKEY owner disabled"
      enabled shouldBe "AKEY owner enabled"

  atest("removeKey then listKeys omits it"):
    for
      _ <- newService()
      _ <- Admin.addKey(client, ServiceName, "owner", "AKEY", "s")
      _ <- Admin.addKey(client, ServiceName, "owner", "BKEY", "s")
      _ <- Admin.removeKey(client, ServiceName, "AKEY")
      listed <- Admin.listKeys(client, ServiceName)
    yield
      listed shouldBe "BKEY owner enabled"

  atest("errors are failed futures with printable messages"):
    for
      _ <- newService()
      _ <- Admin.addKey(client, ServiceName, "owner", "AKEY", "s")
      noService <- Admin.listKeys(client, "missing").failed
      noServiceGateways <- Admin.listGateways(client, "missing").failed
      noKey <- Admin.removeKey(client, ServiceName, "NOPE").failed
      noKeyEnable <- Admin.setKeyEnabled(client, ServiceName, "NOPE", true).failed
      exists <- Admin.addKey(client, ServiceName, "owner", "AKEY", "t").failed
    yield
      noService shouldBe a[NoSuchService]
      noService.getMessage should include("missing")
      noServiceGateways shouldBe a[NoSuchService]
      noKey shouldBe a[NoSuchAccessKey]
      noKey.getMessage should include("NOPE")
      noKeyEnable shouldBe a[NoSuchAccessKey]
      exists shouldBe a[AccessKeyExists]
      exists.getMessage should include("AKEY")

  atest("deleteDamagedBucket removes a bucket whose record is damaged, and refuses any other"):
    for
      service <- newService()
      buckets = new BucketRegistry(service)
      _ <- buckets.create("good", Owner)
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: writes a fixed value under a key nothing else writes")
        service.tree(ServiceTree.Buckets, settled = false)
          .prepareUpdates(List(TKVLInsert(Buckets.registryKey("broken"), Value(Array[Byte](-1)))), Nil)
      out <- Admin.deleteDamagedBucket(client, ServiceName, "broken")
      again <- Admin.deleteDamagedBucket(client, ServiceName, "broken").failed
      intact <- Admin.deleteDamagedBucket(client, ServiceName, "good").failed
      still <- buckets.getUnchecked("good")
    yield
      out should include("broken")
      again.getMessage should include("broken")
      intact.getMessage should include("good")
      still should not be None

  atest("listGateways shows a named gateway's name, id, stamp age, queue length and waiting rewrites, " +
    "and '-' for an unnamed one"):
    for
      service <- newService()
      empty <- Admin.listGateways(client, ServiceName)
      (namedId, _) <- GatewayNames.resolveName(client, ServiceName, "gw-a")
      named <- Gateway.start(client, GatewayConfig(ServiceName, namedId, gatewayName = Some("gw-a")), resume = false)
      unnamedId = UUID.randomUUID()
      unnamed <- Gateway.start(client, GatewayConfig(ServiceName, unnamedId), resume = false)
      _ <- StampFixtures.foreignStamp(named, 5.seconds)
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: a queued purge")
        named.prepareQueueAll(List(
          InFlightEntries.purge(namedId, UUID.randomUUID()) -> 0L,
          InFlightEntries.purge(namedId, UUID.randomUUID()) -> 0L))
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: waiting rewrites that are only counted")
        named.waiting(settled = false).prepareUpdates(
          List.fill(3)(TKVLInsert(Gateway.newKeyDue(0L), Value(Array[Byte](1)))), Nil)
      listed <- Admin.listGateways(client, ServiceName, () => System.currentTimeMillis() + 60000)
      summaries <- Gateway.describe(service, () => System.currentTimeMillis() + 60000)
    yield
      named.stop()
      unnamed.stop()
      empty shouldBe ""
      val lines = listed.linesIterator.toList
      lines.size shouldBe 2
      lines should contain(s"- $unnamedId never 0 0")
      lines.count(_.matches(s"gw-a $namedId \\d+s 2 3")) shouldBe 1
      val byId = summaries.map(s => s.id -> s).toMap
      byId(namedId).name shouldBe Some("gw-a")
      byId(namedId).stampAgeMillis.get should be >= 60000L
      byId(namedId).waitingRewrites shouldBe 3
      byId(unnamedId).name shouldBe None
      byId(unnamedId).stampAgeMillis shouldBe None
