package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.aspen.client.AspenClient

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration

/** The name is not 1 to 64 characters of ASCII letters, digits, '.', '_' and '-' */
case class InvalidGatewayName(name: String, why: String)
  extends Exception(s"Invalid gateway name \"$name\": $why")

/** The name was registered by another process between its lookup and this start's registration of it: look it up
  * again, it is now registered
  */
case class GatewayNameTaken(name: String) extends Exception(s"The gateway name $name was registered meanwhile")

/** Gateway names: a service's gateways registered by name in Aspen's name registry, one namespace per service
  * (`namespace`), name -> gateway id. A gateway's first start registers its name in the transaction that registers the
  * gateway (`Gateway.start` with `GatewayConfig.gatewayName`); every later start of the name finds the same id
  */
object GatewayNames:
  private val MaxLength = 64

  /** The name registry's namespace of the gateway names of the service `serviceId` */
  def namespace(serviceId: UUID): String = s"amoebas3-gateways/$serviceId"

  /** `name` if it is 1 to 64 characters of ASCII letters, digits, '.', '_' and '-'; otherwise why not */
  def validate(name: String): Either[String, String] =
    if name.isEmpty then Left("it is empty")
    else if name.length > MaxLength then Left(s"it is longer than $MaxLength characters")
    else if !name.forall(allowed) then Left("only ASCII letters, digits, '.', '_' and '-' are allowed")
    else Right(name)

  private def allowed(c: Char): Boolean =
    (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-'

  /** `name`, or InvalidGatewayName */
  private def validated(name: String): Future[String] =
    validate(name) match
      case Right(n) => Future.successful(n)
      case Left(why) => Future.failed(InvalidGatewayName(name, why))

  /** The id registered under `name` in `service`. A miss is confirmed by a settled read (Aspen's registry), so it is
    * not a registration that committed before this call
    */
  def lookup(service: Service, name: String): Future[Option[UUID]] =
    given ExecutionContext = service.client.clientContext
    validated(name).flatMap: n =>
      service.client.getRegisteredId(namespace(service.id), n).map(Some(_)).recover:
        case _: NoSuchElementException => None

  /** Every gateway name of `service`, with its id, in name order */
  def list(service: Service): Future[List[(String, UUID)]] =
    service.client.listRegisteredIds(namespace(service.id))

  /** The gateway id of `name` in the service `serviceName`: the registered id and true, or a new random id and false
    * when the name is not registered yet. The caller starts the gateway with `gatewayId = id` and
    * `gatewayName = Some(name)`, which registers a new id with the gateway; on GatewayNameTaken it resolves the name
    * again, now registered. Fails InvalidGatewayName before any read. `readDeadline` bounds each settled read of the
    * service's metadata
    */
  def resolveName(client: AspenClient,
                  serviceName: String,
                  name: String,
                  readDeadline: FiniteDuration = Service.DefaultReadDeadline): Future[(UUID, Boolean)] =
    given ExecutionContext = client.clientContext
    for
      n <- validated(name)
      service <- Service.load(client, serviceName, readDeadline)
      found <- lookup(service, n)
    yield
      found match
        case Some(id) => (id, true)
        case None => (UUID.randomUUID(), false)
