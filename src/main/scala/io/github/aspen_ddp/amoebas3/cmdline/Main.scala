package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.StaticTypeRegistry
import io.github.aspen_ddp.amoebas3.bench.{BenchSettings, Patterns, Sizes}
import io.github.aspen_ddp.amoebas3.gateway.GatewayConfig
import io.github.aspen_ddp.asyncs3.s3.BaseDomains
import io.github.aspen_ddp.asyncs3.storage.Permission
import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.cmdline.{ClientSession, Command, CommandLineProgram}
import io.github.aspen_ddp.aspen.cmdline.ClientSession.createAspenClient
import io.github.aspen_ddp.aspen.cmdline.CommandSupport.{awaitAndReport, configureLogging}
import scopt.OptionDef

import java.util.concurrent.TimeoutException
import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration, SECONDS}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** The `amoebas3` command line program */
object Main extends CommandLineProgram[AmoebaS3Args]("amoebas3"):

  def emptyArgs: AmoebaS3Args = AmoebaS3Args()

  /** A finite, positive duration such as `500ms`, `5s` or `15 minutes` */
  private given durationRead: scopt.Read[FiniteDuration] = scopt.Read.reads: text =>
    Try(Duration(text)) match
      case Success(d: FiniteDuration) if d.length > 0 => d
      case Success(_) => throw IllegalArgumentException(s"'$text' is not a finite, positive duration")
      case Failure(_) => throw IllegalArgumentException(s"'$text' is not a duration (such as 5s or 15 minutes)")

  private def nonEmpty(what: String)(x: String): Either[String, Unit] =
    if x.nonEmpty then Right(()) else Left(s"$what must not be empty")

  private def serviceArg(p: ArgParser): OptionDef[?, AmoebaS3Args] =
    p.arg[String]("<service>").text("Name of the service").
      action((x, c) => c.copy(service = x)).
      validate(nonEmpty("Service name"))

  private def accountArg(p: ArgParser): OptionDef[?, AmoebaS3Args] =
    p.arg[String]("<account>").text("Name or id of the account").
      action((x, c) => c.copy(account = x)).
      validate(nonEmpty("Account"))

  private def accountCreateArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    serviceArgs(p) ::: List(
      p.arg[String]("<name>").text("Name of the new account. Letters, digits, '.', '_' and '-', up to 64").
        action((x, c) => c.copy(account = x)).
        validate(nonEmpty("Account name")))

  private def oneAccountArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    serviceArgs(p) ::: List(accountArg(p))

  private def accountRenameArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    oneAccountArgs(p) ::: List(
      p.arg[String]("<new-name>").text("The account's new name").
        action((x, c) => c.copy(newName = x)).
        validate(nonEmpty("New name")))

  private def keyIdArg(p: ArgParser): OptionDef[?, AmoebaS3Args] =
    p.arg[String]("<key-id>").text("Access key id").
      action((x, c) => c.copy(keyId = x)).
      validate(nonEmpty("Access key id"))

  private def serveArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    import p.*

    def durationOption(name: String, use: String)
                      (set: (GatewayConfig, FiniteDuration) => GatewayConfig): OptionDef[?, AmoebaS3Args] =
      opt[FiniteDuration](name).valueName("<duration>").text(use).
        action((x, c) => c.copy(gateway = c.gateway.andThen(set(_, x))))

    def countOption(name: String, use: String)
                   (set: (GatewayConfig, Int) => GatewayConfig): OptionDef[?, AmoebaS3Args] =
      opt[Int](name).valueName("<count>").text(use).
        validate(x => if x > 0 then success else failure(s"--$name must be positive")).
        action((x, c) => c.copy(gateway = c.gateway.andThen(set(_, x))))

    val d = GatewayConfig("", new java.util.UUID(0, 0))

    clientArgs(p) ::: List(
      networkCacheDirOption(p,
        "Directory in which to cache network lookups across restarts. It must not be shared by two amoebas3 processes"),

      opt[String]("host").valueName("<host>").text("Address to listen on. Default: 0.0.0.0").
        action((x, c) => c.copy(host = x)),
      opt[Int]("port").valueName("<port>").text("Port to listen on, 0 for any free one. Default: 9000").
        validate(x => if x >= 0 && x <= 65535 then success else failure("--port must be between 0 and 65535")).
        action((x, c) => c.copy(port = x)),
      opt[String]("region").valueName("<region>").text("Region SigV4 requests are signed for. Default: us-east-1").
        action((x, c) => c.copy(region = x)),
      opt[String]("public-endpoint").valueName("<url>").
        text("Endpoint clients reach the gateway by, when it differs from host and port. Default: none").
        action((x, c) => c.copy(publicEndpoint = Some(x))),
      opt[String]("base-domain").valueName("<domain>").unbounded().
        text("Domain under which a bucket may be the first part of the hostname (bucket.<domain>). May be given " +
          "more than once. Default: none, path-style only").
        validate(x => BaseDomains.validate(x).fold(error => failure(s"--base-domain: $error"), _ => success)).
        action((x, c) => c.copy(baseDomains = c.baseDomains ++ BaseDomains.validate(x).toOption)),
      opt[Unit]("force").
        text("Take the gateway's liveness stamp at once, without watching it first: a takeover of a running " +
          "gateway, whose old process exits within one of its stamp intervals. Background work still waits for " +
          "the settle period").
        action((_, c) => c.copy(force = true)),

      durationOption("stamp-interval", s"How often the liveness stamp is written. Default: ${d.stampInterval}"):
        (g, x) => g.copy(stampInterval = x),
      durationOption("read-deadline", s"How long each read of metadata may wait. Default: ${d.readDeadline}"):
        (g, x) => g.copy(readDeadline = x),
      durationOption("credential-cache-ttl",
        s"How long a looked-up access key is cached, which bounds how long a disabled key keeps working. " +
          s"Default: ${d.credentialCacheTtl}"):
        (g, x) => g.copy(credentialCacheTtl = x),
      durationOption("data-grace-period",
        s"How long a replaced or deleted object's data is kept before it is freed. The same on every gateway of a " +
          s"service. Default: ${d.dataGracePeriod}"):
        (g, x) => g.copy(dataGracePeriod = x),
      durationOption("delete-bucket-wait",
        s"How long DeleteBucket waits for the deletion before answering ServiceUnavailable. " +
          s"Default: ${d.deleteBucketWait}"):
        (g, x) => g.copy(deleteBucketWait = x),
      durationOption("deleted-bucket-memory",
        s"How long a deleted bucket is remembered, to answer a retried DeleteBucket. " +
          s"Default: ${d.deletedBucketMemory}"):
        (g, x) => g.copy(deletedBucketMemory = x),
      countOption("cleanup-parallelism",
        s"How many cleanup queue entries are handled at once. Default: ${d.cleanupParallelism}"):
        (g, x) => g.copy(cleanupParallelism = x),
      countOption("cleanup-batch",
        s"How many due entries each read of a cleanup queue takes. Default: ${d.cleanupBatch}"):
        (g, x) => g.copy(cleanupBatch = x),
      durationOption("cleanup-poll-interval",
        s"The longest wait between passes over the cleanup queues, or looks at the waiting rewrites. " +
          s"Default: ${d.cleanupPollInterval}"):
        (g, x) => g.copy(cleanupPollInterval = x),
      durationOption("in-flight-sweep-interval",
        s"How often in-flight entries are swept for abandoned writes. Default: ${d.inFlightSweepInterval}"):
        (g, x) => g.copy(inFlightSweepInterval = x),
      opt[Int]("repack-min-savings").valueName("<percent>").
        text("The least share of a multipart object's slots, in percent, that rewriting it into full segments must " +
          "save for the gateway to do so, two data grace periods after the upload. 100 turns repack off: for data " +
          s"pools without fixed slots, where it gains almost nothing. Default: ${d.repackMinSavings}").
        validate(x => if x >= 0 && x <= 100 then success
                      else failure("--repack-min-savings must be between 0 and 100")).
        action((x, c) => c.copy(gateway = c.gateway.andThen(_.copy(repackMinSavings = x)))),
      countOption("repack-parallelism", s"How many objects are rewritten at once. Default: ${d.repackParallelism}"):
        (g, x) => g.copy(repackParallelism = x),
      durationOption("take-over-after",
        "How long another gateway of the service must show no sign of life before this one does its background " +
          "work, and how long a task that no process seems to run is left before it is run here. " +
          s"Default: ${d.takeOverAfter}"):
        (g, x) => g.copy(takeOverAfter = x),
      opt[Int]("lifecycle-parallelism").valueName("<count>").
        text("How many lifecycle runs, each of one bucket, may be under way when the gateway begins another. 0: this " +
          s"gateway begins none. Default: ${d.lifecycleParallelism}").
        validate(x => if x >= 0 then success else failure("--lifecycle-parallelism must not be negative")).
        action((x, c) => c.copy(gateway = c.gateway.andThen(_.copy(lifecycleParallelism = x)))),
      opt[FiniteDuration]("lifecycle-day").valueName("<duration>").
        text("For tests only: how long a day of a lifecycle rule lasts, at least 1s. With less than a day, objects " +
          s"expire far too soon. The same on every gateway of a service. Default: ${d.lifecycleDay}").
        validate(x => if x >= 1.second then success else failure("--lifecycle-day must be at least 1 second")).
        action((x, c) => c.copy(gateway = c.gateway.andThen(_.copy(lifecycleDay = x)))),

      serviceArg(p),
      arg[String]("<gateway-name>").
        text("Name of the gateway, registered on its first start. Letters, digits, '.', '_' and '-', up to 64").
        action((x, c) => c.copy(gatewayName = x)).
        validate(nonEmpty("Gateway name")),
    )

  private def benchArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    import p.*
    val d = BenchOptions()
    val patterns = Patterns.names :+ "all"
    clientArgs(p) ::: List(
      opt[String]("service").required().valueName("<name>").text("Name of the service to benchmark").
        action((x, c) => c.copy(service = x)).
        validate(nonEmpty("Service name")),
      opt[Int]("gateways").valueName("<1|2>").
        text("Gateways of rising-keys and one-upload. Default: 1, and with all, both 1 and 2").
        validate(x => if x == 1 || x == 2 then success else failure("--gateways must be 1 or 2")).
        action((x, c) => c.copy(bench = c.bench.copy(gateways = Some(x)))),
      opt[Seq[Int]]("concurrency").valueName("<n,n,...>").
        text(s"Writer counts to run. Default: ${d.concurrency.mkString(",")}").
        validate(xs => if xs.nonEmpty && xs.forall(_ > 0) then success else failure("--concurrency must be positive")).
        action((x, c) => c.copy(bench = c.bench.copy(concurrency = x.toList))),
      opt[FiniteDuration]("duration").valueName("<duration>").
        text(s"Measured window of a point. Default: ${d.duration}").
        action((x, c) => c.copy(bench = c.bench.copy(duration = x))),
      opt[FiniteDuration]("warmup").valueName("<duration>").text(s"Warm-up of a point. Default: ${d.warmup}").
        action((x, c) => c.copy(bench = c.bench.copy(warmup = x))),
      opt[Int]("repeat").valueName("<count>").text(s"Runs of each point. Default: ${d.repeat}").
        validate(x => if x > 0 then success else failure("--repeat must be positive")).
        action((x, c) => c.copy(bench = c.bench.copy(repeat = x))),
      opt[Int]("keys").valueName("<count>").text(
        s"Keys delete-objects, bulk-delete and delete-beside prefill for their batches. Default: ${d.keys}").
        validate(x => if x > 0 then success else failure("--keys must be positive")).
        action((x, c) => c.copy(bench = c.bench.copy(keys = x))),
      opt[Int]("cleanup-parallelism").valueName("<count>").text("How many cleanup queue entries each of the bench's " +
        "gateways handles at once. Default: as serve's").
        validate(x => if x > 0 then success else failure("--cleanup-parallelism must be positive")).
        action((x, c) => c.copy(bench = c.bench.copy(cleanupParallelism = Some(x)))),
      opt[String]("out").valueName("<dir>").text(s"Directory of the jsonl results. Default: ${d.out}").
        action((x, c) => c.copy(bench = c.bench.copy(out = x))),
      arg[String]("<pattern>").text(s"One of ${patterns.mkString(", ")}").
        action((x, c) => c.copy(benchPattern = x)).
        validate(x => if patterns.contains(x) then success
                      else failure(s"unknown pattern '$x': one of ${patterns.mkString(", ")}")),
    )

  private def serviceCreateArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    import p.*
    clientArgs(p) ::: List(
      opt[String]("data-allocator").valueName("<allocator>").
        text("Storage pool or allocation group (name or UUID) for object data. Default: <allocator>").
        action((x, c) => c.copy(dataAllocator = Some(x))),
      arg[String]("<service>").text("Name of the new service").
        action((x, c) => c.copy(service = x)).
        validate(nonEmpty("Service name")),
      arg[String]("<allocator>").
        text("Storage pool or allocation group (name or UUID) for the service's metadata, and for object data " +
          "unless --data-allocator says otherwise").
        action((x, c) => c.copy(allocator = x)),
    )

  private def serviceArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    clientArgs(p) ::: List(serviceArg(p))

  private def keyArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    clientArgs(p) ::: List(serviceArg(p), keyIdArg(p))

  private def bucketArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    serviceArgs(p) ::: List(
      p.arg[String]("<bucket>").text("Name of the bucket").
        action((x, c) => c.copy(bucket = x)).
        validate(nonEmpty("Bucket name")))

  private def bucketAccountArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    bucketArgs(p) ::: List(accountArg(p))

  private def oneGatewayArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    serviceArgs(p) ::: List(
      p.arg[String]("<gateway>").text("Name of the gateway, or its id").
        action((x, c) => c.copy(gatewayName = x)).
        validate(nonEmpty("Gateway")))

  /** What `grant` can give, by its argument */
  private val Rights: Map[String, Set[Permission]] = Map(
    "read" -> Set(Permission.Read),
    "write" -> Set(Permission.Write),
    "read-write" -> Set(Permission.Read, Permission.Write))

  private def grantArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    def known(x: String): Either[String, Unit] =
      if Rights.contains(x) then
        p.success
      else
        p.failure(s"'$x' is not a right: one of read, write or read-write")

    bucketAccountArgs(p) ::: List(
      p.arg[String]("<rights>").text("read, write or read-write. Write does not include read").
        validate(known).
        action((x, c) => c.copy(rights = Rights.getOrElse(x, Set.empty))))

  private def keyAddArgs(p: ArgParser): List[OptionDef[?, AmoebaS3Args]] =
    oneAccountArgs(p) ::: List(
      keyIdArg(p),
      p.arg[String]("<secret>").text("Secret access key").
        action((x, c) => c.copy(secret = x)).
        validate(nonEmpty("Secret")))

  override protected def unconfirmedMessage: String =
    "Could not confirm that all messages left this process."

  val Commands: List[Command[AmoebaS3Args]] = List(
    Command("serve", "Serves a gateway of a service over S3", serveArgs, serve),
    Command("service-create", "Creates a service", serviceCreateArgs,
      c => admin(c)(Admin.createService(_, c.service, c.allocator, c.dataAllocator))),
    Command("service-list", "Lists the services", clientArgs, c => admin(c)(Admin.listServices)),
    Command("account-create", "Creates an account, and prints its name and id", accountCreateArgs,
      c => admin(c)(Admin.createAccount(_, c.service, c.account))),
    Command("account-list", "Lists the accounts of a service, marking those whose removal was interrupted",
      serviceArgs,
      c => admin(c)(Admin.listAccounts(_, c.service))),
    Command("account-rename", "Gives an account another name", accountRenameArgs,
      c => admin(c)(Admin.renameAccount(_, c.service, c.account, c.newName))),
    Command("account-remove", "Removes an account and its keys, unless it owns buckets", oneAccountArgs,
      c => admin(c)(Admin.removeAccount(_, c.service, c.account))),
    Command("key-create", "Creates an access key of an account, with a generated id and secret, and prints them",
      oneAccountArgs,
      c => admin(c)(Admin.createKey(_, c.service, c.account))),
    Command("key-add", "Adds an access key of a given id and secret to an account", keyAddArgs,
      c => admin(c)(Admin.addKey(_, c.service, c.account, c.keyId, c.secret))),
    Command("key-disable", "Disables an access key", keyArgs,
      c => admin(c)(Admin.setKeyEnabled(_, c.service, c.keyId, false))),
    Command("key-enable", "Enables an access key", keyArgs,
      c => admin(c)(Admin.setKeyEnabled(_, c.service, c.keyId, true))),
    Command("key-remove", "Removes an access key", keyArgs,
      c => admin(c)(Admin.removeKey(_, c.service, c.keyId))),
    Command("key-list", "Lists the access keys of a service, with their accounts", serviceArgs,
      c => admin(c)(Admin.listKeys(_, c.service))),
    Command("grant", "Sets what an account may do in a bucket it does not own, in place of what it could do before",
      grantArgs,
      c => admin(c)(Admin.grant(_, c.service, c.bucket, c.account, c.rights))),
    Command("revoke", "Revokes what an account was granted in a bucket", bucketAccountArgs,
      c => admin(c)(Admin.revoke(_, c.service, c.bucket, c.account))),
    Command("grant-list", "Lists who has access to a bucket: its owner, the accounts granted rights in it, " +
      "then what its policy and its ACL give",
      bucketArgs,
      c => admin(c)(Admin.listGrants(_, c.service, c.bucket))),
    Command("gateway-list",
      "Lists the gateways of a service, with their stamps, caretakers, queues and waiting rewrites",
      serviceArgs,
      c => admin(c)(Admin.listGateways(_, c.service))),
    Command("gateway-remove",
      "Removes a gateway that is not running and has no work left, for good. Takes about half a minute",
      oneGatewayArgs,
      c => admin(c)(Admin.removeGateway(_, c.service, c.gatewayName))),
    Command("bucket-delete-damaged",
      "Permanently removes a bucket whose registry record is so damaged that its objects or their old versions " +
        "cannot be reached, or that it has no owner. All of its objects are lost, those that can still be read too: " +
        "copy them out first. The space of all it held is never reclaimed",
      bucketArgs,
      c => admin(c)(Admin.deleteDamagedBucket(_, c.service, c.bucket))),
    Command("bench", "Runs the collision benchmarks against a service", benchArgs, runBench),
  )

  /** Runs the benchmarks and exits 0 when they ran, whatever the verdicts; 1 on a failure to set up */
  private def runBench(c: AmoebaS3Args): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(c.session, c.client.networkCacheDir, StaticTypeRegistry.factories)
    network.startIoThread(client)
    val o = c.bench
    val patterns = if c.benchPattern == "all" then Patterns.names else List(c.benchPattern)
    val counts = if c.benchPattern == "all" && o.gateways.isEmpty then Some(List(1, 2)) else None
    val settings = BenchSettings(o.concurrency, o.warmup, o.duration, o.repeat, o.gateways.getOrElse(1),
      os.Path(o.out, os.pwd))
    val tuning = (g: GatewayConfig) => o.cleanupParallelism.fold(g)(n => g.copy(cleanupParallelism = n))
    val ran = Bench.run(client, c.service, patterns, settings, System.out, Sizes(keys = o.keys), counts,
      tuning)
    Try(Await.result(ran, Duration.Inf)) match
      case Success(code) => code
      case Failure(err) =>
        Console.err.println(s"Error: ${err.getMessage}")
        1

  /** Runs `command` against the system and prints the text it yields, or its failure */
  private def admin(c: AmoebaS3Args)(command: AspenClient => Future[String]): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(c.session, c.client.networkCacheDir, StaticTypeRegistry.factories)
    network.startIoThread(client)
    report(c.mode, command(client))

  /** The administrative commands that change something, each with the one that shows whether it did */
  private[cmdline] val Changes: Map[String, String] = Map(
    "service-create" -> "service-list",
    "account-create" -> "account-list",
    "account-rename" -> "account-list",
    "account-remove" -> "account-list",
    "key-create" -> "key-list",
    "key-add" -> "key-list",
    "key-disable" -> "key-list",
    "key-enable" -> "key-list",
    "key-remove" -> "key-list",
    "grant" -> "grant-list",
    "revoke" -> "grant-list",
    "gateway-remove" -> "gateway-list",
    "bucket-delete-damaged" -> "grant-list")

  /** The changes waited for without limit. The work of account-remove grows with the service: it reads every bucket's
    * record and every key, and deletes the account's keys one by one. gateway-remove waits for stamp intervals, as long
    * as those the gateway's stamp records, and must not end between the removal and the freeing of what is left
    */
  private[cmdline] val Unlimited: Set[String] = Set("account-remove", "gateway-remove")

  /** How long an administrative command is waited for: one that only reads, and one that makes a change. A change may
    * take a transaction of unknown outcome, known only past Aspen's transaction horizon (20 s), and more after it
    */
  private[cmdline] case class Limits(read: Duration = 30.seconds, change: Duration = 2.minutes)

  /** Waits for `ran`, the work of the administrative command `command`, and prints the text it yields, or its failure.
    * Returns the exit code
    */
  private[cmdline] def report(command: String, ran: Future[String], limits: Limits = Limits()): Int =
    val limit =
      if Unlimited(command) then
        Duration.Inf
      else if Changes.contains(command) then
        limits.change
      else
        limits.read
    try
      awaitAndReport(ran, limit):
        case Success(text) => if text.nonEmpty then println(text)
        case Failure(err) => println(s"Error: ${err.getMessage}")
    catch
      case _: TimeoutException =>
        val unsure = Changes.get(command).fold(""): list =>
          s" The change may have been made, or may still be: check with $list"
        println(s"Error: the storage system did not answer within $limit.$unsure")
        1

  /** Serves until the process is killed. The wait for `Serve.start` is bounded by 6 read deadlines (at least 30 s):
    * it resolves a name, starts the gateway and binds, each read bounded by the deadline. Everything after the
    * listener binds (the stamp, the settle period) is in the background, and ends the process through `Serve.halt`
    */
  private def serve(c: AmoebaS3Args): Int =
    configureLogging()
    val options = c.serveOptions
    val (client, network, _) = createAspenClient(c.session, c.client.networkCacheDir, StaticTypeRegistry.factories)
    network.startIoThread(client)
    val readDeadline = options.gateway(GatewayConfig("", new java.util.UUID(0, 0))).readDeadline
    val bound = (readDeadline * 6).max(Duration(30, SECONDS))
    val started = Serve.start(client, options, System.out, Serve.halt)
    val failure = Try(Await.ready(started, bound)) match
      case Failure(err) => Some(err)
      case Success(f) => f.value.get.failed.toOption
    failure match
      case Some(err) =>
        Console.err.println(s"Error: ${err.getMessage}")
        1
      case None =>
        // Every worker thread is a daemon thread: blocking here keeps the process alive
        Thread.currentThread.join()
        0
