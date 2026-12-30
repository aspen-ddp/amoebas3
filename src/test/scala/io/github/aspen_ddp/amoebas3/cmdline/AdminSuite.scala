package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite.{Owner, Stranger}
import io.github.aspen_ddp.amoebas3.accounts.{AccountBeingRemoved, AccountExists, AccountIds, AccountOwnsBuckets,
  Accounts, BadAccountName, NoSuchAccount}
import io.github.aspen_ddp.amoebas3.bucket.{AclRecords, BucketRegistry, Buckets, GrantFixtures, GrantToOwner,
  NoBucketRecord, PublicAccessRecords}
import io.github.aspen_ddp.amoebas3.credentials.{AccessKeyExists, AccessKeys, NoSuchAccessKey}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, GatewayHasWork, GatewayNames, GatewayRemoval,
  InFlightEntries, NoSuchGateway, StampFixtures}
import io.github.aspen_ddp.amoebas3.codec.AccessKeyRecord
import io.github.aspen_ddp.amoebas3.service.{NoSuchService, Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.storage.{CannedAcl, KeyPattern, ObjectOwnership, PublicAccessBlock, PublicRules}
import io.github.aspen_ddp.asyncs3.storage.Permission.{Read, Write}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

import com.google.protobuf.ByteString

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.concurrent.duration.DurationInt

/** The administrative commands on the in-memory system */
class AdminSuite extends AmoebaS3Suite with GrantFixtures:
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

  /** What `Main.report` answers and prints for `command`, awaited on a thread of its own: it blocks */
  private def reported(command: String, limits: Main.Limits)(ran: => Future[String]): Future[(Int, String)] =
    val printed = new ByteArrayOutputStream()
    Future(blocking(Console.withOut(printed)(Main.report(command, ran, limits))))(using ExecutionContext.global)
      .map(code => (code, printed.toString.trim))

  private val Short = Main.Limits(read = 50.millis, change = 100.millis)

  atest("account-remove is waited for however long it takes"):
    audited: _ =>
      for
        service <- newService()
        slow = new SlowRemoval(service, 100.millis)
        (code, printed) <- reported("account-remove", Short)(slow.run(Owner).map(_ => "Removed"))
        listed <- Admin.listAccounts(client, ServiceName)
      yield
        (code, printed) shouldBe (0, "Removed")
        listed shouldBe s"stranger $Stranger"

  atest("another change is waited for longer than a read; past that, it says what to check"):
    for
      waited <- reported("key-enable", Short.copy(change = 1.minute))(client.after(200.millis).map(_ => "enabled"))
      change <- reported("key-enable", Short)(Future.never)
      read <- reported("key-list", Short)(Future.never)
      failed <- reported("key-enable", Short)(Future.failed(NoSuchAccessKey("AKEY")))
    yield
      waited shouldBe (0, "enabled")
      change._1 shouldBe 1
      change._2 should (startWith("Error: ") and include("may have been made") and include("key-list"))
      read._1 shouldBe 1
      read._2 should (startWith("Error: ") and not include "may have been made")
      failed shouldBe (1, "Error: No access key AKEY")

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
      out should (include("broken") and include("everything in it") and include("never reclaimed"))
      again.getMessage should include("broken")
      intact.getMessage should include("good")
      still should not be None

  atest("grant says what the account may do; listGrants shows the owner, then each account in name order"):
    for
      service <- newService()
      _ <- new BucketRegistry(service).create("bucket-a", Owner)
      zoe <- new Accounts(service).create("zoe")
      _ <- new Accounts(service).create("amy")
      none <- Admin.listGrants(client, ServiceName, "bucket-a")
      read <- Admin.grant(client, ServiceName, "bucket-a", "stranger", Set(Read))
      write <- Admin.grant(client, ServiceName, "bucket-a", zoe.id.toString, Set(Write))
      both <- Admin.grant(client, ServiceName, "bucket-a", "amy", Set(Read, Write))
      listed <- Admin.listGrants(client, ServiceName, "bucket-a")
      byName <- Admin.revoke(client, ServiceName, "bucket-a", "amy")
      byId <- Admin.revoke(client, ServiceName, "bucket-a", zoe.id.toString)
      again <- Admin.revoke(client, ServiceName, "bucket-a", "zoe")
      left <- Admin.listGrants(client, ServiceName, "bucket-a")
    yield
      none shouldBe "owner owner"
      read shouldBe "stranger may read bucket-a"
      write shouldBe "zoe may write bucket-a"
      both shouldBe "amy may read and write bucket-a"
      listed shouldBe "owner owner\namy read-write\nstranger read\nzoe write"
      byName shouldBe "amy has no grant on bucket-a"
      byId shouldBe "zoe has no grant on bucket-a"
      again shouldBe byId
      left shouldBe "owner owner\nstranger read"

  atest("listGrants shows what everyone may do"):
    val read = Vector(KeyPattern("photos/", true), KeyPattern("one", false))
    val byPrefix = PublicRules(read, listPrefixes = Vector(KeyPattern("photos/", true)), location = true,
      readTags = read, readAttributes = Vector(KeyPattern("", true)))
    // What everyone may do while the bucket has these rules and this block
    def shown(service: Service, rules: PublicRules, block: Option[PublicAccessBlock]): Future[String] =
      for
        _ <- change(service)(_.copy(publicRules = PublicAccessRecords.encode(rules),
          publicAccessBlock = block.map(PublicAccessRecords.encode)))
        listed <- Admin.listGrants(client, ServiceName, Bucket)
      yield
        listed
    for
      (service, _, _) <- setup()
      _ <- Admin.grant(client, ServiceName, Bucket, "stranger", Set(Read))
      without <- Admin.listGrants(client, ServiceName, Bucket)
      prefixes <- shown(service, byPrefix, None)
      all <- shown(service, PublicRules(Vector(KeyPattern("", true)), listAll = true), Some(PublicAccessBlock()))
      others <- shown(service, byPrefix, Some(PublicAccessBlock.All.copy(restrictPublicBuckets = false)))
      blocked <- shown(service, byPrefix, Some(PublicAccessBlock(restrictPublicBuckets = true)))
      // Keys that could be taken for a rule on tags
      alike <- shown(service, PublicRules(Vector(KeyPattern("tags of x", true)),
        readTags = Vector(KeyPattern("x", true))), None)
    yield
      val accounts = "owner owner\nstranger read"
      val everyone = List("(everyone) read photos/*", "(everyone) read one", "(everyone) read-tags photos/*",
        "(everyone) read-tags one", "(everyone) read-attributes *", "(everyone) list photos/*",
        "(everyone) location")
      without shouldBe accounts
      prefixes shouldBe (accounts :: everyone).mkString("\n")
      all shouldBe s"$accounts\n(everyone) read *\n(everyone) list"
      others shouldBe prefixes
      blocked shouldBe (accounts :: everyone.map(_.replace("(everyone)", "(everyone, blocked)"))).mkString("\n")
      alike shouldBe s"$accounts\n(everyone) read tags of x*\n(everyone) read-tags x*"

  atest("listGrants shows what the ACLs give"):
    import CannedAcl.{AuthenticatedRead, Private, PublicRead}
    import ObjectOwnership.{BucketOwnerEnforced, BucketOwnerPreferred, ObjectWriter}
    val rules = PublicRules(listPrefixes = Vector(KeyPattern("photos/", true)))
    val ignoring = PublicAccessBlock(ignorePublicAcls = true)
    val objects = "object ACLs are in force: single objects may be public"
    // Each ownership, ACL and block, and the lines after the policy's
    val cases = List[(Option[ObjectOwnership], CannedAcl, Option[PublicAccessBlock], List[String])](
      (Some(ObjectWriter), PublicRead, None, List("(everyone) list, by ACL", objects)),
      (None, AuthenticatedRead, None, List("(every account) list, by ACL", objects)),
      (Some(BucketOwnerPreferred), Private, None, List(objects)),
      (Some(ObjectWriter), PublicRead, Some(PublicAccessBlock(blockPublicAcls = true)),
        List("(everyone) list, by ACL", objects)),
      (Some(ObjectWriter), PublicRead, Some(ignoring), List("(everyone, blocked) list, by ACL")),
      (None, AuthenticatedRead, Some(ignoring), List("(every account, blocked) list, by ACL")),
      (None, Private, Some(ignoring), Nil),
      (Some(BucketOwnerEnforced), PublicRead, None, Nil),
      (Some(BucketOwnerEnforced), PublicRead, Some(ignoring), Nil))
    for
      (service, _, _) <- setup()
      _ <- Admin.grant(client, ServiceName, Bucket, "stranger", Set(Read))
      _ <- inTurn(cases): (ownership, acl, block, expected) =>
        for
          _ <- change(service)(_.copy(publicRules = PublicAccessRecords.encode(rules), acl = AclRecords.encode(acl),
            ownership = AclRecords.encode(ownership), publicAccessBlock = block.map(PublicAccessRecords.encode)))
          listed <- Admin.listGrants(client, ServiceName, Bucket)
        yield
          withClue((ownership, acl, block)):
            listed.split("\n").toList shouldBe
              "owner owner" :: "stranger read" :: "(everyone) list photos/*" :: expected
    yield
      succeed

  atest("listGrants escapes what could forge or hide a line in the policy's patterns"):
    def unit(hex: String): String = Integer.parseInt(hex, 16).toChar.toString
    // Each text of a pattern, and how it is shown
    val patterns = List(
      ("a\n(everyone) list", "a\\u000a(everyone) list"),
      (s"b${unit("1b")}[2K${unit("7f")}${unit("9b")}", "b\\u001b[2K\\u007f\\u009b"),
      (s"c${unit("202e")}${unit("2028")}${unit("2029")}", "c\\u202e\\u2028\\u2029"),
      // U+E0001, a format character outside the BMP, and U+1F600, which is none
      (s"d${unit("db40")}${unit("dc01")}${unit("d83d")}${unit("de00")}",
        s"d\\udb40\\udc01${unit("d83d")}${unit("de00")}"),
      ("e\\u000a", "e\\\\u000a"),
      ("één twee", "één twee"),
      // Not taken for a suspended rule, whose line starts otherwise
      ("one (blocked)", "one (blocked)"))
    val rules = PublicRules(patterns.map((text, _) => KeyPattern(text, false)).toVector,
      listPrefixes = Vector(KeyPattern("p\n", true)))
    for
      (service, _, _) <- setup()
      _ <- change(service)(_.copy(publicRules = PublicAccessRecords.encode(rules), publicAccessBlock = None))
      listed <- Admin.listGrants(client, ServiceName, Bucket)
    yield
      listed.split("\n").toList shouldBe
        "owner owner" :: patterns.map((_, shown) => s"(everyone) read $shown") ::: List("(everyone) list p\\u000a*")

  test("an unpaired surrogate in a pattern is escaped"):
    // Protobuf would replace it in a record
    val high = Integer.parseInt("d83d", 16).toChar
    val low = Integer.parseInt("de00", 16).toChar
    Admin.escaped(s"a${high}b$low") shouldBe "a\\ud83db\\ude00"

  atest("listGrants shows a removed account by its id, which revoke takes"):
    for
      service <- newService()
      _ <- new BucketRegistry(service).create("bucket-a", Owner)
      _ <- Admin.grant(client, ServiceName, "bucket-a", "stranger", Set(Read))
      _ <- Admin.removeAccount(client, ServiceName, "stranger")
      listed <- Admin.listGrants(client, ServiceName, "bucket-a")
      grant <- Admin.grant(client, ServiceName, "bucket-a", Stranger.toString, Set(Write)).failed
      revoked <- Admin.revoke(client, ServiceName, "bucket-a", Stranger.toString)
      left <- Admin.listGrants(client, ServiceName, "bucket-a")
    yield
      listed shouldBe s"owner owner\n$Stranger read"
      grant shouldBe NoSuchAccount(Stranger.toString)
      revoked shouldBe s"$Stranger has no grant on bucket-a"
      left shouldBe "owner owner"

  atest("revoke takes the id of an account whose record is damaged, which listGrants shows"):
    for
      service <- newService()
      _ <- new BucketRegistry(service).create("bucket-a", Owner)
      _ <- Admin.grant(client, ServiceName, "bucket-a", "stranger", Set(Read))
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: writes a fixed value over a record nothing else writes")
        service.tree(ServiceTree.Accounts, settled = false)
          .prepareUpdates(List(TKVLInsert(Key(1.toByte +: Stranger.bytes), Value(Array[Byte](-1)))), Nil)
      listed <- Admin.listGrants(client, ServiceName, "bucket-a")
      revoked <- Admin.revoke(client, ServiceName, "bucket-a", Stranger.toString)
      left <- Admin.listGrants(client, ServiceName, "bucket-a")
    yield
      listed shouldBe s"owner owner\n$Stranger read"
      revoked shouldBe s"$Stranger has no grant on bucket-a"
      left shouldBe "owner owner"

  atest("the grant commands fail with printable messages"):
    for
      service <- newService()
      _ <- new BucketRegistry(service).create("bucket-a", Owner)
      noService <- Admin.grant(client, "missing", "bucket-a", "stranger", Set(Read)).failed
      noBucket <- Admin.grant(client, ServiceName, "bucket-b", "stranger", Set(Read)).failed
      noBucketRevoke <- Admin.revoke(client, ServiceName, "bucket-b", "stranger").failed
      noBucketList <- Admin.listGrants(client, ServiceName, "bucket-b").failed
      noAccount <- Admin.grant(client, ServiceName, "bucket-a", "nobody", Set(Read)).failed
      noAccountRevoke <- Admin.revoke(client, ServiceName, "bucket-a", "nobody").failed
      toOwner <- Admin.grant(client, ServiceName, "bucket-a", "owner", Set(Read)).failed
    yield
      noService shouldBe a[NoSuchService]
      List(noBucket, noBucketRevoke, noBucketList).foreach(_ shouldBe NoBucketRecord("bucket-b"))
      List(noAccount, noAccountRevoke).foreach(_ shouldBe NoSuchAccount("nobody"))
      toOwner shouldBe GrantToOwner("bucket-a")
      all(List(noBucket, noAccount, toOwner).map(_.getMessage.linesIterator.size)) shouldBe 1
      noBucket.getMessage should include("bucket-b")
      toOwner.getMessage should include("bucket-a")

  atest("listGateways shows a named gateway's name, id, stamp age, caretaker, queue length and waiting rewrites, " +
    "'-' for an unnamed one and for no caretaker, and the id of a caretaker without a name"):
    for
      service <- newService()
      empty <- Admin.listGateways(client, ServiceName)
      (namedId, _) <- GatewayNames.resolveName(client, ServiceName, "gw-a")
      named <- Gateway.start(client, GatewayConfig(ServiceName, namedId, gatewayName = Some("gw-a")), resume = false)
      unnamedId = UUID.randomUUID()
      unnamed <- Gateway.start(client, GatewayConfig(ServiceName, unnamedId), resume = false)
      _ <- StampFixtures.foreignStamp(named, 5.seconds)
      lookedAfterId = UUID.randomUUID()
      lookedAfter <- Gateway.start(client, GatewayConfig(ServiceName, lookedAfterId), resume = false)
      _ <- StampFixtures.foreignStamp(lookedAfter, 5.seconds, Some(namedId))
      orphanedId = UUID.randomUUID()
      orphaned <- Gateway.start(client, GatewayConfig(ServiceName, orphanedId), resume = false)
      goneId = UUID.randomUUID()
      _ <- StampFixtures.foreignStamp(orphaned, 5.seconds, Some(goneId))
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: a queued purge")
        named.prepareQueueAll(List(
          InFlightEntries.purge(namedId, UUID.randomUUID()) -> 0L,
          InFlightEntries.purge(namedId, UUID.randomUUID()) -> 0L))
      // And one in each cleanup queue
      _ <- Future.traverse((0 until 16).toList): queue =>
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: a queued purge")
          named.cleanupQueue(queue, settled = false)
            .prepareUpdates(named.queueInserts(List(InFlightEntries.purge(namedId, UUID.randomUUID()) -> 0L)), Nil)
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
      lookedAfter.stop()
      orphaned.stop()
      empty shouldBe ""
      val lines = listed.linesIterator.toList
      lines.size shouldBe 4
      lines should contain(s"- $unnamedId never - 0 0")
      lines.count(_.matches(s"gw-a $namedId \\d+s - 18 3")) shouldBe 1
      lines.count(_.matches(s"- $lookedAfterId \\d+s gw-a 0 0")) shouldBe 1
      lines.count(_.matches(s"- $orphanedId \\d+s $goneId 0 0")) shouldBe 1
      val byId = summaries.map(s => s.id -> s).toMap
      byId(namedId).name shouldBe Some("gw-a")
      byId(namedId).stampAgeMillis.get should be >= 60000L
      byId(namedId).waitingRewrites shouldBe 3
      byId(unnamedId).name shouldBe None
      byId(unnamedId).stampAgeMillis shouldBe None

  /** A gateway of the service that is down, and that a gateway which is gone looked after last */
  private def downGateway(name: Option[String]): Future[Gateway] =
    for
      gateway <- Gateway.start(client, GatewayConfig(ServiceName, UUID.randomUUID(), gatewayName = name),
        resume = false)
      _ <- StampFixtures.foreignStamp(gateway, 200.millis, Some(UUID.randomUUID()))
    yield
      gateway.stop()
      gateway

  atest("removeGateway takes the gateway by name or by id"):
    audited: _ =>
      for
        _ <- newService()
        _ <- downGateway(Some("gw-a"))
        unnamed <- downGateway(None)
        byName <- Admin.removeGateway(client, ServiceName, "gw-a", 2.seconds)
        byId <- Admin.removeGateway(client, ServiceName, unnamed.id.toString, 2.seconds)
        listed <- Admin.listGateways(client, ServiceName)
        again <- Admin.removeGateway(client, ServiceName, "gw-a", 2.seconds).failed
      yield
        byName shouldBe "Removed gateway gw-a"
        byId shouldBe s"Removed gateway ${unnamed.id}"
        listed shouldBe ""
        again shouldBe NoSuchGateway("gw-a")

  atest("removeGateway takes a gateway's name before another gateway's id"):
    audited: _ =>
      for
        service <- newService()
        other <- downGateway(None)
        _ <- downGateway(Some(other.id.toString))
        byName <- Admin.removeGateway(client, ServiceName, other.id.toString, 2.seconds)
        kept <- Gateway.describe(service, () => 0L)
        byId <- Admin.removeGateway(client, ServiceName, other.id.toString, 2.seconds)
        listed <- Admin.listGateways(client, ServiceName)
      yield
        byName shouldBe s"Removed gateway ${other.id}"
        kept.map(g => (g.name, g.id)) shouldBe List((None, other.id))
        byId shouldBe s"Removed gateway ${other.id}"
        listed shouldBe ""

  atest("removeGateway fails for an unknown gateway, and for one with work left, saying what finishes the work"):
    audited: _ =>
      val unknownId = UUID.randomUUID().toString
      for
        _ <- newService()
        down <- downGateway(Some("gw-a"))
        _ <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: a queued purge")
          down.prepareQueue(InFlightEntries.purge(down.id, UUID.randomUUID()), 0L)
        noName <- Admin.removeGateway(client, ServiceName, "gw-b").failed
        noId <- Admin.removeGateway(client, ServiceName, unknownId).failed
        noService <- Admin.removeGateway(client, "missing", "gw-a").failed
        hasWork <- Admin.removeGateway(client, ServiceName, "gw-a").failed
        listed <- Admin.listGateways(client, ServiceName)
      yield
        noName shouldBe NoSuchGateway("gw-b")
        noName.getMessage should include("gw-b")
        noId shouldBe NoSuchGateway(unknownId)
        noId.getMessage should include(unknownId)
        noService shouldBe a[NoSuchService]
        hasWork shouldBe a[GatewayHasWork]
        hasWork.getMessage should (include("1 cleanup") and include("A running gateway of the service"))
        all(List(noName, noId, hasWork).map(_.getMessage.linesIterator.size)) shouldBe 1
        listed should startWith(s"gw-a ${down.id} ")

  atest("removeGateway says that a gateway is removed whose objects could not all be freed"):
    audited: _ =>
      for
        service <- newService()
        down <- downGateway(Some("gw-a"))
        removal = new GatewayRemoval(service, down.id, 2.seconds)
        _ = removal.beforeFree = () => Future.failed(new Exception("test: no free"))
        answer <- Admin.removeGateway(removal, "gw-a")
        listed <- Admin.listGateways(client, ServiceName)
      yield
        answer should (startWith("Removed gateway gw-a.") and include("may be left behind"))
        answer.linesIterator.size shouldBe 1
        listed shouldBe ""
