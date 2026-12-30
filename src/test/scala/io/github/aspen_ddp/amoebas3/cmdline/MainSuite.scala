package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.gateway.GatewayConfig
import io.github.aspen_ddp.asyncs3.storage.Permission.{Read, Write}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.ByteArrayOutputStream
import java.util.UUID
import scala.concurrent.duration.DurationInt

/** The program's parsing, through its own parser: no system is started */
class MainSuite extends AnyFunSuite with Matchers:
  private def parse(args: String*): Option[AmoebaS3Args] =
    Main.buildParser.parse(args, Main.emptyArgs)

  test("serve parses its positional arguments and every flag into ServeOptions and GatewayConfig"):
    val c = parse("serve", "--host", "127.0.0.1", "--port", "9100", "--region", "eu-1", "--public-endpoint",
      "https://s3.example.com", "--force", "--stamp-interval", "2s", "--read-deadline", "3s",
      "--credential-cache-ttl", "4s", "--data-grace-period", "5 minutes", "--delete-bucket-wait", "6s",
      "--deleted-bucket-memory", "7 minutes", "--cleanup-parallelism", "8", "--cleanup-batch", "9",
      "--cleanup-poll-interval", "500ms", "--in-flight-sweep-interval", "2 minutes",
      "--repack-min-savings", "25", "--repack-parallelism", "3", "--take-over-after", "30s",
      "--lifecycle-parallelism", "4", "--lifecycle-day", "10s", "svc", "gw-1").get
    val o = c.serveOptions
    (o.serviceName, o.gatewayName, o.host, o.port, o.region, o.publicEndpoint, o.force) shouldBe
      (("svc", "gw-1", "127.0.0.1", 9100, "eu-1", Some("https://s3.example.com"), true))
    o.gateway(GatewayConfig("svc", UUID.randomUUID())) should matchPattern:
      case GatewayConfig("svc", _, d3, d4, d5, d6, d7, 8, 9, d500, d120, None, d2, 25, 3, d30, 4, d10)
        if d3 == 3.seconds && d4 == 4.seconds && d5 == 5.minutes && d6 == 6.seconds && d7 == 7.minutes &&
          d500 == 500.millis && d120 == 2.minutes && d2 == 2.seconds && d30 == 30.seconds && d10 == 10.seconds =>

  test("serve defaults"):
    val o = parse("serve", "svc", "gw").get.serveOptions
    (o.host, o.port, o.region, o.publicEndpoint, o.force) shouldBe (("0.0.0.0", 9000, "us-east-1", None, false))
    o.baseDomains shouldBe Nil
    val id = UUID.randomUUID()
    o.gateway(GatewayConfig("svc", id)) shouldBe GatewayConfig("svc", id)
    o.gateway(GatewayConfig("svc", id)).takeOverAfter shouldBe 1.minute

  test("--base-domain may be given more than once, is lowercased, and must be a domain name"):
    val c = parse("serve", "--base-domain", "S3.example.com", "--base-domain", "localhost", "svc", "gw").get
    val o = c.serveOptions
    o.baseDomains shouldBe Seq("s3.example.com", "localhost")
    val err = new ByteArrayOutputStream()
    Console.withErr(err):
      parse("serve", "--base-domain", "http://x", "svc", "gw") shouldBe None
    err.toString should include("--base-domain: 'http://x' is not a domain name")

  test("serve refuses --port 70000, a negative or infinite duration, and a missing gateway name"):
    parse("serve", "--port", "70000", "svc", "gw") shouldBe None
    parse("serve", "--port", "-1", "svc", "gw") shouldBe None
    parse("serve", "--stamp-interval", "-5s", "svc", "gw") shouldBe None
    parse("serve", "--read-deadline", "0s", "svc", "gw") shouldBe None
    parse("serve", "--read-deadline", "Inf", "svc", "gw") shouldBe None
    parse("serve", "--cleanup-poll-interval", "soon", "svc", "gw") shouldBe None
    parse("serve", "--take-over-after", "0s", "svc", "gw") shouldBe None
    parse("serve", "--cleanup-batch", "0", "svc", "gw") shouldBe None
    parse("serve", "svc") shouldBe None

  test("--repack-min-savings is a whole percent from 0 to 100, and --repack-parallelism positive"):
    def config(args: String*): Option[GatewayConfig] =
      parse("serve" +: args :+ "svc" :+ "gw"*).map(_.serveOptions.gateway(GatewayConfig("svc", UUID.randomUUID())))
    for refused <- List("101", "-1", "x", "10.5") do
      config("--repack-min-savings", refused) shouldBe None
    for taken <- List(0, 100) do
      config("--repack-min-savings", taken.toString).map(_.repackMinSavings) shouldBe Some(taken)
    for refused <- List("0", "-1", "x") do
      config("--repack-parallelism", refused) shouldBe None

  test("--lifecycle-parallelism is 0 or more, and --lifecycle-day at least a second"):
    def refusal(args: String*): String =
      val err = new ByteArrayOutputStream()
      Console.withErr(err):
        parse("serve" +: args :+ "svc" :+ "gw"*) shouldBe None
      err.toString
    refusal("--lifecycle-parallelism", "-1") should include("--lifecycle-parallelism must not be negative")
    for refused <- List("999ms", "1ns") do
      refusal("--lifecycle-day", refused) should include("--lifecycle-day must be at least 1 second")
    refusal("--lifecycle-day", "0s") should include("not a finite, positive duration")
    val taken = parse("serve", "--lifecycle-parallelism", "0", "--lifecycle-day", "1s", "svc", "gw").get
      .serveOptions.gateway(GatewayConfig("svc", UUID.randomUUID()))
    (taken.lifecycleParallelism, taken.lifecycleDay) shouldBe ((0, 1.second))

  test("a percent out of range is refused with a message that names the option and its range"):
    val err = new ByteArrayOutputStream()
    Console.withErr(err):
      parse("serve", "--repack-min-savings", "101", "svc", "gw") shouldBe None
    err.toString should include("--repack-min-savings must be between 0 and 100")

  test("key-add takes service, account, id and secret"):
    val c = parse("key-add", "svc", "acct", "AKID", "s3cret").get
    (c.mode, c.service, c.account, c.keyId, c.secret) shouldBe (("key-add", "svc", "acct", "AKID", "s3cret"))
    parse("key-add", "svc", "acct", "AKID") shouldBe None
    parse("key-add", "svc", "", "AKID", "s3cret") shouldBe None

  test("account-create takes service and name"):
    val c = parse("account-create", "svc", "alice").get
    (c.mode, c.service, c.account) shouldBe (("account-create", "svc", "alice"))
    parse("account-create", "svc") shouldBe None
    parse("account-create", "svc", "") shouldBe None

  test("account-list takes the service"):
    val c = parse("account-list", "svc").get
    (c.mode, c.service) shouldBe (("account-list", "svc"))
    parse("account-list") shouldBe None

  test("account-rename takes service, account and new name"):
    val c = parse("account-rename", "svc", "alice", "bob").get
    (c.mode, c.service, c.account, c.newName) shouldBe (("account-rename", "svc", "alice", "bob"))
    parse("account-rename", "svc", "alice") shouldBe None
    parse("account-rename", "svc", "alice", "") shouldBe None
    parse("account-rename", "svc", "", "bob") shouldBe None

  test("account-remove takes service and account"):
    val c = parse("account-remove", "svc", "alice").get
    (c.mode, c.service, c.account) shouldBe (("account-remove", "svc", "alice"))
    parse("account-remove", "svc") shouldBe None
    parse("account-remove", "svc", "") shouldBe None

  test("key-create takes service and account"):
    val c = parse("key-create", "svc", "acct").get
    (c.mode, c.service, c.account) shouldBe (("key-create", "svc", "acct"))
    parse("key-create", "svc") shouldBe None

  test("grant takes service, bucket, account and rights: read, write or read-write"):
    val c = parse("grant", "svc", "bucket-a", "alice", "read").get
    (c.mode, c.service, c.bucket, c.account, c.rights) shouldBe (("grant", "svc", "bucket-a", "alice", Set(Read)))
    parse("grant", "svc", "bucket-a", "alice", "write").get.rights shouldBe Set(Write)
    parse("grant", "svc", "bucket-a", "alice", "read-write").get.rights shouldBe Set(Read, Write)
    for bad <- List("", "READ", "write-read", "full", "read,write") do
      val err = new ByteArrayOutputStream()
      Console.withErr(err):
        parse("grant", "svc", "bucket-a", "alice", bad) shouldBe None
      err.toString should include("read, write or read-write")
    parse("grant", "svc", "bucket-a", "alice") shouldBe None
    parse("grant", "svc", "", "alice", "read") shouldBe None
    parse("grant", "svc", "bucket-a", "", "read") shouldBe None

  test("revoke takes service, bucket and account, and grant-list service and bucket"):
    val r = parse("revoke", "svc", "bucket-a", "alice").get
    (r.mode, r.service, r.bucket, r.account) shouldBe (("revoke", "svc", "bucket-a", "alice"))
    parse("revoke", "svc", "bucket-a") shouldBe None
    val l = parse("grant-list", "svc", "bucket-a").get
    (l.mode, l.service, l.bucket) shouldBe (("grant-list", "svc", "bucket-a"))
    parse("grant-list", "svc") shouldBe None

  test("the other commands parse their arguments"):
    val c = parse("service-create", "--data-allocator", "d", "svc", "pool").get
    (c.service, c.allocator, c.dataAllocator) shouldBe (("svc", "pool", Some("d")))
    parse("service-list").get.mode shouldBe "service-list"
    for name <- List("key-list", "gateway-list") do
      parse(name, "svc").get.service shouldBe "svc"
    for name <- List("key-disable", "key-enable", "key-remove") do
      parse(name, "svc", "AKID").get.keyId shouldBe "AKID"
    val b = parse("bucket-delete-damaged", "svc", "bucket-a").get
    (b.service, b.bucket) shouldBe (("svc", "bucket-a"))
    parse("bucket-delete-damaged", "svc") shouldBe None

  test("gateway-remove takes service and gateway"):
    val c = parse("gateway-remove", "svc", "gw-1").get
    (c.mode, c.service, c.gatewayName) shouldBe (("gateway-remove", "svc", "gw-1"))
    parse("gateway-remove", "svc") shouldBe None
    parse("gateway-remove", "svc", "") shouldBe None

  test("bench parses its options"):
    val c = parse("bench", "rising-keys", "--service", "svc", "--gateways", "2", "--concurrency", "1,4,16",
      "--duration", "10s", "--warmup", "2s", "--repeat", "5", "--keys", "500", "--out", "/tmp/b",
      "--cleanup-parallelism", "8").get
    c.benchPattern shouldBe "rising-keys"
    c.service shouldBe "svc"
    c.bench.gateways shouldBe Some(2)
    c.bench.concurrency shouldBe List(1, 4, 16)
    c.bench.duration shouldBe 10.seconds
    c.bench.warmup shouldBe 2.seconds
    c.bench.repeat shouldBe 5
    c.bench.keys shouldBe 500
    c.bench.out shouldBe "/tmp/b"
    c.bench.cleanupParallelism shouldBe Some(8)
    parse("bench", "queue", "--service", "svc", "--cleanup-parallelism", "0") shouldBe None
    val d = parse("bench", "all", "--service", "svc").get
    d.bench.gateways shouldBe None
    d.bench.concurrency shouldBe List(1, 2, 4, 8, 16, 32, 64)
    d.bench.repeat shouldBe 3
    d.bench.keys shouldBe 20000
    d.bench.cleanupParallelism shouldBe None

  test("bench rejects an unknown pattern"):
    parse("bench", "nonsense", "--service", "svc") shouldBe None
    val help = Main.helpRequest(Seq("bench", "--help")).get
    for n <- List("rising-keys", "one-upload", "queue", "delete-objects", "bulk-delete", "delete-beside",
        "large-puts", "overwrite", "all") do
      help should include(n)

  test("bench rejects bad gateways, concurrency and repeat"):
    parse("bench", "queue", "--service", "s", "--gateways", "3") shouldBe None
    parse("bench", "queue", "--service", "s", "--concurrency", "0,1") shouldBe None
    parse("bench", "queue", "--service", "s", "--repeat", "0") shouldBe None
    parse("bench", "queue") shouldBe None

  test("the commands are these twenty, in this order"):
    Main.Commands.map(_.name) shouldBe List("serve", "service-create", "service-list", "account-create",
      "account-list", "account-rename", "account-remove", "key-create", "key-add", "key-disable", "key-enable",
      "key-remove", "key-list", "grant", "revoke", "grant-list", "gateway-list", "gateway-remove",
      "bucket-delete-damaged", "bench")

  test("every administrative command that is not a listing is a change, whose listing exists; two wait without " +
    "limit"):
    val names = Main.Commands.map(_.name)
    Main.Changes.keySet shouldBe names.filterNot(n => n.endsWith("-list") || n == "serve" || n == "bench").toSet
    names should contain allElementsOf Main.Changes.values.toSet
    Main.Unlimited shouldBe Set("account-remove", "gateway-remove")
    Main.Changes("gateway-remove") shouldBe "gateway-list"
    Main.Limits() shouldBe Main.Limits(read = 30.seconds, change = 2.minutes)

  test("every command has a description in --help"):
    val help = Main.helpRequest(Seq("--help")).get
    Main.Commands.foreach: command =>
      command.description should not be empty
      help should include(command.name)
      help should include(command.description)
      Main.helpRequest(Seq(command.name, "--help")).get should include(command.description)
