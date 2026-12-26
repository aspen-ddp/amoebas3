package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.accounts.Accounts
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.credentials.AccessKeys
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator}
import io.github.aspen_ddp.aspen.cmdline.CommandSupport

import scala.concurrent.{ExecutionContext, Future}

/** The administrative commands of the `amoebas3` program, as functions over a client. Each answers the text to print;
  * what the user got wrong (an unknown service, account, key or allocator, an existing name) fails the future with an
  * exception whose message is printable. Only `createKey` ever shows a secret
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

  /** The service's keys, one line each (id, enabled or disabled), in id order. Never a secret */
  def listKeys(client: AspenClient, service: String): Future[String] =
    given ExecutionContext = client.clientContext
    keys(client, service).flatMap(_.list()).map: found =>
      lines(found.map(k => s"${k.id} ${if k.enabled then "enabled" else "disabled"}"))

  /** The service's gateways, one line each: its name or `-`, its id, the age of its stamp in seconds by `clock` or
    * `never`, the length of its cleanup queue and the number of rewrites waiting. None of them need run in this process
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
        s"${g.name.getOrElse("-")} ${g.id} $age ${g.queueLength} ${g.waitingRewrites}")

  /** Removes the bucket `bucket`, whose registry record is so damaged that its objects cannot be reached, with
    * everything in it. Fails for any other bucket
    */
  def deleteDamagedBucket(client: AspenClient, service: String, bucket: String): Future[String] =
    given ExecutionContext = client.clientContext
    for
      loaded <- Service.load(client, service)
      _ <- new BucketRegistry(loaded).removeDamaged(bucket)
    yield
      s"Removed bucket $bucket. What it held is lost, and its space is not reclaimed"

  private def keys(client: AspenClient, service: String): Future[AccessKeys] =
    given ExecutionContext = client.clientContext
    Service.load(client, service).map(new AccessKeys(_))

  private def lines(ls: List[String]): String = ls.mkString("\n")
