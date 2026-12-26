package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.accounts.NoSuchAccount
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.credentials.{AccessKeyExists, AccessKeys, NoSuchAccessKey}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, GatewayNames, InFlightEntries, StampFixtures}
import io.github.aspen_ddp.amoebas3.service.{NoSuchService, Service, ServiceTree}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.Value

import java.util.UUID
import scala.concurrent.duration.DurationInt

/** The administrative commands on the in-memory system */
class AdminSuite extends AmoebaS3Suite:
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

  atest("listKeys shows ids and enabled state and never a secret"):
    for
      _ <- newService()
      _ <- Admin.addKey(client, ServiceName, "owner", "BKEY", "s3cret-of-b-unique")
      _ <- Admin.addKey(client, ServiceName, "owner", "AKEY", "s3cret-of-a-unique")
      created <- Admin.createKey(client, ServiceName, "owner")
      listed <- Admin.listKeys(client, ServiceName)
      secret = "Secret access key: (\\S+)".r.findFirstMatchIn(created).get.group(1)
    yield
      // The generated id is random, so it may sort anywhere; the added ones keep their order
      val lines = listed.linesIterator.toList
      lines.size shouldBe 3
      lines.filter(l => l.startsWith("AKEY") || l.startsWith("BKEY")) shouldBe List("AKEY enabled", "BKEY enabled")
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
      disabled shouldBe "AKEY disabled"
      enabled shouldBe "AKEY enabled"

  atest("removeKey then listKeys omits it"):
    for
      _ <- newService()
      _ <- Admin.addKey(client, ServiceName, "owner", "AKEY", "s")
      _ <- Admin.addKey(client, ServiceName, "owner", "BKEY", "s")
      _ <- Admin.removeKey(client, ServiceName, "AKEY")
      listed <- Admin.listKeys(client, ServiceName)
    yield
      listed shouldBe "BKEY enabled"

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
      still <- buckets.get("good")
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
