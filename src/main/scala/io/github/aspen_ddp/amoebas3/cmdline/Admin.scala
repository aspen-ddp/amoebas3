package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.accounts.{AccountRemoval, Accounts, NoSuchAccount}
import io.github.aspen_ddp.amoebas3.bucket.{BucketGrants, BucketRegistry}
import io.github.aspen_ddp.amoebas3.credentials.AccessKeys
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayNames, GatewayRemoval, NoSuchGateway}
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.storage.{BucketAccess, CannedAcl, KeyPattern, Permission}
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator}
import io.github.aspen_ddp.aspen.cmdline.CommandSupport

import com.google.protobuf.InvalidProtocolBufferException

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.Try

/** The administrative commands of the `amoebas3` program, as functions over a client. Each answers the text to print;
  * what the user got wrong (an unknown service, account, key, bucket or allocator, an existing name, an account that
  * owns buckets, a gateway that runs or has work left, a grant to a bucket's owner) fails the
  * future with an exception whose message is printable. Only `createKey` ever shows a secret
  */
object Admin:

  /** Creates the service `name` and answers a line naming it and its id. `indexAllocator` and `dataAllocator` are
    * names or UUIDs of storage pools or allocation groups; the data allocator defaults to the index allocator
    */
  def createService(client: AspenClient,
                    name: String,
                    indexAllocator: String,
                    dataAllocator: Option[String]): Future[String] =
    given ExecutionContext = client.clientContext

    def find(nameOrUUID: String): Future[ObjectAllocator] =
      CommandSupport.allocatorId(client, nameOrUUID).flatMap(client.getAllocator)

    for
      index <- find(indexAllocator)
      data <- dataAllocator.fold(Future.successful(index))(find)
      service <- Service.create(client, name, index, data)
    yield
      s"Created service ${service.name} (${service.id})"

  /** The registered services, one line each (name, id), in name order */
  def listServices(client: AspenClient): Future[String] =
    given ExecutionContext = client.clientContext
    client.listRegisteredIds(Service.RegistryNamespace).map: services =>
      lines(services.map((name, id) => s"$name $id"))

  /** Creates the account `name` and answers a line naming it and its id */
  def createAccount(client: AspenClient, service: String, name: String): Future[String] =
    given ExecutionContext = client.clientContext
    accounts(client, service).flatMap(_.create(name)).map(a => s"Created account ${a.name} (${a.id})")

  /** The service's accounts, one line each (name, id, and `removing` if its removal has begun), in name order */
  def listAccounts(client: AspenClient, service: String): Future[String] =
    given ExecutionContext = client.clientContext
    accounts(client, service).flatMap(_.list()).map: found =>
      lines(found.map(a => s"${a.name} ${a.id}${if a.removing then " removing" else ""}"))

  /** Gives the account of the name or id `account` the name `newName` */
  def renameAccount(client: AspenClient, service: String, account: String, newName: String): Future[String] =
    given ExecutionContext = client.clientContext
    for
      accounts <- accounts(client, service)
      found <- accounts.find(account)
      _ <- accounts.rename(found.id, newName)
    yield
      s"Renamed account ${found.name} to $newName"

  /** Removes the account of the name or id `account`, with its keys. Fails for one that owns buckets, naming them. An
    * interrupted removal is finished, or undone, by calling this again
    */
  def removeAccount(client: AspenClient, service: String, account: String): Future[String] =
    given ExecutionContext = client.clientContext
    for
      loaded <- Service.load(client, service)
      accounts = new Accounts(loaded)
      found <- accounts.find(account)
      _ <- new AccountRemoval(loaded, accounts).run(found.id)
    yield
      s"Removed account ${found.name}"

  /** Adds a key of the account of the name or id `account`, with generated credentials; answers its id and secret, the
    * only place a command shows a secret
    */
  def createKey(client: AspenClient, service: String, account: String): Future[String] =
    given ExecutionContext = client.clientContext
    for
      loaded <- Service.load(client, service)
      found <- new Accounts(loaded).find(account)
      credentials <- new AccessKeys(loaded).create(found.id)
    yield
      s"Access key id: ${credentials.accessKeyId}\nSecret access key: ${credentials.secretAccessKey}"

  /** Adds the key `id` with the given secret to the account of the name or id `account` */
  def addKey(client: AspenClient, service: String, account: String, id: String, secret: String): Future[String] =
    given ExecutionContext = client.clientContext
    for
      loaded <- Service.load(client, service)
      found <- new Accounts(loaded).find(account)
      _ <- new AccessKeys(loaded).add(found.id, id, secret)
    yield
      s"Added access key $id"

  /** Enables or disables the key `id` */
  def setKeyEnabled(client: AspenClient, service: String, id: String, enabled: Boolean): Future[String] =
    given ExecutionContext = client.clientContext
    keys(client, service).flatMap(_.setEnabled(id, enabled)).map: _ =>
      s"Access key $id is ${if enabled then "enabled" else "disabled"}"

  /** Removes the key `id` */
  def removeKey(client: AspenClient, service: String, id: String): Future[String] =
    given ExecutionContext = client.clientContext
    keys(client, service).flatMap(_.remove(id)).map(_ => s"Removed access key $id")

  /** The service's keys, one line each (id, account, enabled or disabled), in id order. The account is shown by name,
    * or by id if no account of that id is found. Never a secret
    */
  def listKeys(client: AspenClient, service: String): Future[String] =
    given ExecutionContext = client.clientContext
    for
      loaded <- Service.load(client, service)
      found <- new AccessKeys(loaded).list()
      // After the keys: an account is there before its keys are
      names <- accountNames(loaded)
    yield
      lines(found.map: k =>
        val account = names.getOrElse(k.account, k.account.toString)
        s"${k.id} $account ${if k.enabled then "enabled" else "disabled"}")

  /** Gives the account of the name or id `account` exactly `rights` (at least one) in the bucket `bucket`, and answers
    * what it may do there
    */
  def grant(client: AspenClient, service: String, bucket: String, account: String, rights: Set[Permission])
  : Future[String] =
    given ExecutionContext = client.clientContext
    for
      loaded <- Service.load(client, service)
      found <- new Accounts(loaded).find(account)
      _ <- new BucketGrants(loaded).set(bucket, found.id, rights)
    yield
      s"${found.name} may ${named(rights, " and ")} $bucket"

  /** Revokes what the account of the name or id `account` was granted in the bucket `bucket`, if anything. The id may
    * be that of an account that is removed, or whose record is damaged
    */
  def revoke(client: AspenClient, service: String, bucket: String, account: String): Future[String] =
    given ExecutionContext = client.clientContext
    for
      loaded <- Service.load(client, service)
      (id, name) <- new Accounts(loaded).find(account).map(a => (a.id, a.name)).recover:
        case err @ (_: NoSuchAccount | _: InvalidProtocolBufferException) =>
          (AccountId.parse(account).getOrElse(throw err), account)
      _ <- new BucketGrants(loaded).set(bucket, id, Set.empty)
    yield
      s"$name has no grant on $bucket"

  /** Who has access to the bucket `bucket`, one line each: its owner's name and `owner`, then each account granted
    * rights and `read`, `write` or `read-write`, in name order, then what the bucket's policy gives `(everyone)`, or
    * `(everyone, blocked)` while it is suspended, which no account can be named, then what the bucket's ACL gives, and
    * whether the ACLs of objects, which are not looked at, may give more. An account that is not found is shown by its
    * id
    */
  def listGrants(client: AspenClient, service: String, bucket: String): Future[String] =
    given ExecutionContext = client.clientContext
    for
      loaded <- Service.load(client, service)
      access <- new BucketGrants(loaded).list(bucket)
      names <- accountNames(loaded)
    yield
      def name(id: AccountId): String = names.getOrElse(id, id.toString)
      val granted = access.grants.toList.map((id, rights) => name(id) -> named(rights, "-")).sorted
      val accounts = s"${name(access.owner)} owner" :: granted.map((account, rights) => s"$account $rights")
      lines(accounts ::: everyone(access) ::: byAcl(access))

  /** The service's gateways, one line each: its name or `-`, its id, the age of its stamp in seconds by `clock` or
    * `never`, the name (or else the id) of its caretaker or `-`, the length of its cleanup queues in all and the number of
    * rewrites waiting. None of them need run in this process
    */
  def listGateways(client: AspenClient, service: String, clock: () => Long = () => System.currentTimeMillis())
  : Future[String] =
    given ExecutionContext = client.clientContext
    for
      loaded <- Service.load(client, service)
      summaries <- Gateway.describe(loaded, clock)
    yield
      lines(summaries.map: g =>
        val age = g.stampAgeMillis.fold("never")(millis => s"${millis / 1000}s")
        s"${g.name.getOrElse("-")} ${g.id} $age ${g.caretaker.getOrElse("-")} ${g.queueLength} ${g.waitingRewrites}")

  /** Retires for good the gateway of the name or id `gateway`, which must not run and must have no work left
    * (`GatewayRemoval`); this process stamps it every `stampInterval` meanwhile. Takes several stamp intervals.
    * `gateway` is taken as an id only if no gateway has it as its name, which may be the id of another gateway
    */
  def removeGateway(client: AspenClient, service: String, gateway: String, stampInterval: FiniteDuration = 5.seconds)
  : Future[String] =
    given ExecutionContext = client.clientContext
    for
      loaded <- Service.load(client, service)
      id <- gatewayId(loaded, gateway)
      answer <- removeGateway(new GatewayRemoval(loaded, id, stampInterval), gateway)
    yield
      answer

  /** Runs `removal`, of the gateway that the user named `gateway` */
  private[cmdline] def removeGateway(removal: GatewayRemoval, gateway: String)(using ExecutionContext)
  : Future[String] =
    removal.run().map: _ =>
      val left =
        if removal.mayHaveLeft then
          ". Not all of its storage could be freed: some small objects may be left behind"
        else
          ""
      s"Removed gateway $gateway$left"

  /** The id of the gateway of the name `gateway`, or if there is none, of the id `gateway`. Fails NoSuchGateway */
  private def gatewayId(service: Service, gateway: String): Future[UUID] =
    given ExecutionContext = service.client.clientContext
    GatewayNames.lookup(service, gateway).flatMap:
      case Some(id) => Future.successful(id)
      case None =>
        Try(UUID.fromString(gateway)).toOption match
          case Some(id) => Gateway.registration(service, id).map(_.fold(throw NoSuchGateway(gateway))(_ => id))
          case None => Future.failed(NoSuchGateway(gateway))

  /** Removes the bucket `bucket`, whose registry record is so damaged that its objects or their old versions cannot be
    * reached, or that it has no owner, with everything in it. Fails for any other bucket
    */
  def deleteDamagedBucket(client: AspenClient, service: String, bucket: String): Future[String] =
    given ExecutionContext = client.clientContext
    for
      loaded <- Service.load(client, service)
      _ <- new BucketRegistry(loaded).removeDamaged(bucket)
    yield
      s"Removed bucket $bucket with everything in it: its objects, their old versions and its unfinished uploads are " +
        "lost, those that could still be read too, and the space they took is never reclaimed"

  private def accounts(client: AspenClient, service: String): Future[Accounts] =
    given ExecutionContext = client.clientContext
    Service.load(client, service).map(new Accounts(_))

  /** The name of each account of `service` */
  private def accountNames(service: Service): Future[Map[AccountId, String]] =
    given ExecutionContext = service.client.clientContext
    new Accounts(service).list().map(_.map(a => a.id -> a.name).toMap)

  /** `rights` in words, `and` between two */
  private def named(rights: Set[Permission], and: String): String =
    val words = List(Permission.Read -> "read", Permission.Write -> "write")
    words.collect { case (right, word) if rights(right) => word }.mkString(and)

  /** What the bucket's policy gives everyone, one line each. While the bucket's public access block suspends it, each
    * starts `(everyone, blocked)`: at the start, where no pattern can imitate it
    */
  private def everyone(access: BucketAccess): List[String] =
    def shown(pattern: KeyPattern): String =
      if pattern.prefix then
        s"${escaped(pattern.text)}*"
      else
        escaped(pattern.text)
    val rules = access.publicRules
    val listing =
      if rules.listAll then
        Vector("list")
      else
        rules.listPrefixes.map(p => s"list ${shown(p)}")
    val reading = rules.read.map(p => s"read ${shown(p)}") ++
      rules.readTags.map(p => s"read-tags ${shown(p)}") ++
      rules.readAttributes.map(p => s"read-attributes ${shown(p)}")
    val rights = reading ++ listing ++ Option.when(rules.location)("location")
    val who = if access.block.exists(_.restrictPublicBuckets) then "(everyone, blocked)" else "(everyone)"
    rights.map(right => s"$who $right").toList

  /** What the bucket's ACL gives, starting as `everyone`'s lines do while the block ignores ACLs, then that object ACLs
    * are in force, if they are. Nothing while ACLs are off
    */
  private def byAcl(access: BucketAccess): List[String] =
    val ignored = access.block.exists(_.ignorePublicAcls)
    val listers = access.acl match
      case CannedAcl.Private => None
      case CannedAcl.PublicRead => Some("everyone")
      case CannedAcl.AuthenticatedRead => Some("every account")
    if access.aclsEnabled then
      listers.map(who => s"($who${if ignored then ", blocked" else ""}) list, by ACL").toList :::
        Option.when(!ignored)("object ACLs are in force: single objects may be public").toList
    else
      Nil

  /** `text`, which a bucket's owner chose, made safe to show: it can neither forge nor hide a line in the
    * administrator's terminal. Control and format characters, line and paragraph separators and unpaired surrogates are
    * `\uXXXX` for each UTF-16 unit, and a backslash is doubled
    */
  private[cmdline] def escaped(text: String): String =
    // An unpaired surrogate is a code point of its own here
    text.codePoints().toArray.map: codePoint =>
      val chars = Character.toString(codePoint)
      Character.getType(codePoint).toByte match
        case Character.CONTROL | Character.FORMAT | Character.LINE_SEPARATOR | Character.PARAGRAPH_SEPARATOR |
            Character.SURROGATE =>
          chars.map(unit => f"\\u${unit.toInt}%04x").mkString
        case _ if codePoint == '\\' => "\\\\"
        case _ => chars
    .mkString

  private def keys(client: AspenClient, service: String): Future[AccessKeys] =
    given ExecutionContext = client.clientContext
    Service.load(client, service).map(new AccessKeys(_))

  private def lines(ls: List[String]): String = ls.mkString("\n")
