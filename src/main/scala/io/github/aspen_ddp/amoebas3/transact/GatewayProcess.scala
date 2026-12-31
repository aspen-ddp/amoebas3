package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.credentials.{AccessKeys, AspenCredentialProvider}
import io.github.aspen_ddp.amoebas3.gateway.{BackgroundWork, Caretaker, Gateway, GatewayConfig, GatewayNameTaken,
  GatewayNames, GatewayRemoved, GatewayRunning, Liveness, StampRole}
import io.github.aspen_ddp.amoebas3.lifecycle.LifecycleScheduler
import io.github.aspen_ddp.asyncs3.netty.{NettyServer, NettyServerConfig}
import io.github.aspen_ddp.asyncs3.s3.{S3Config, S3Handler}
import io.github.aspen_ddp.aspen.client.AspenClient

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.DurationInt
import scala.util.Try
import scala.util.control.NonFatal

/** An S3 listener on `host:port`. `baseDomains`, as `BaseDomains.validate` returns them, are those under which a
  * hostname may name the bucket
  */
final case class ListenerOptions(host: String = "0.0.0.0",
                                 port: Int = 9000,
                                 region: String = "us-east-1",
                                 publicEndpoint: Option[String] = None,
                                 baseDomains: Seq[String] = Nil)

/** What a `GatewayProcess` runs: the gateway `gatewayName` of the service `serviceName`, and with `listener` an S3
  * listener. `gateway` applies settings (durations, counts, the stamp interval) to the gateway's configuration. With
  * `force`, the gateway's stamp is taken at once, over a process that may still run it. Every running process needs a
  * gateway name of its own
  */
final case class GatewayOptions(serviceName: String,
                                gatewayName: String,
                                force: Boolean = false,
                                listener: Option[ListenerOptions] = None,
                                gateway: GatewayConfig => GatewayConfig = identity)

/** A process that is a gateway of a service, with or without an S3 listener. `liveness` completes when this process's
  * first stamp commits, and fails, once `exit` was called, GatewayRunning when another process runs the gateway and
  * GatewayRemoved when the gateway was removed. `settled` completes once the settle period is over and the gateway's
  * tasks, cleanup drainer and repacker have started, and its `caretaker`, which looks after the service's gateways that
  * are down, and the scheduler of its lifecycle runs
  */
final class GatewayProcess private[amoebas3] (private[amoebas3] val gateway: Gateway,
                                              private[amoebas3] val buckets: BucketRegistry,
                                              private[amoebas3] val credentials: AspenCredentialProvider,
                                              private[amoebas3] val backend: AspenBackend,
                                              private[amoebas3] val server: Option[NettyServer],
                                              val liveness: Future[Unit],
                                              private[amoebas3] val caretaker: Future[Caretaker])
                                             (using ExecutionContext):
  val settled: Future[Unit] = caretaker.map(_ => ())

  private val combined = new Combined(gateway, buckets, backend.objects)

  private val reruns = new Reruns(gateway.service.client)

  /** The port the listener is bound to */
  def port: Option[Int] = server.map(_.port)

  /** A session of the account that the access key `accessKeyId` belongs to. The secret is not asked for, as this
    * process can read every one: the id must come from the application's configuration, never from its users. The key
    * is looked up at each use, so an unknown one fails only then
    */
  def as(accessKeyId: String): S3Session = new S3Session(credentials, accessKeyId, combined, backend, reruns)

object GatewayProcess:
  /** Ends the process at once (crash-only), `message` logged as an error first: the `exit` of `start` unless another is
    * given
    */
  val halt: String => Unit = message =>
    scribe.error(message)
    System.out.flush()
    System.err.flush()
    Runtime.getRuntime.halt(3)

  /** Starts a gateway process: resolves the gateway's name, starts the gateway and, if `options` asks for one, binds
    * its S3 listener. Then, in the background, its `Liveness` takes the stamp (watching it first, unless
    * `options.force` or a caretaker holds it) and, after the settle period, starts the gateway's background work
    * (`BackgroundWork`): that work, which could harm another process running the gateway, starts only there, and with
    * it the `Caretaker` of the service's gateways that are down and the `LifecycleScheduler`. `exit` is how the
    * process ends when it must stop, as when the stamp is lost, so an `exit` of the caller's own must end the process.
    * A failure before the stamp is to be taken, the listener's bind among them, fails the future, the gateway, if
    * started, stopped: nothing was stamped, and no background work ran. After that, a stamp that cannot be taken
    * (other than a refusal, which exits itself) or background work that fails to start calls `exit` too
    */
  def start(client: AspenClient, options: GatewayOptions, exit: String => Unit = halt): Future[GatewayProcess] =
    given ExecutionContext = client.clientContext
    def startGateway(config: GatewayConfig): Future[Gateway] =
      Gateway.start(client, config, resume = false).map: gateway =>
        lifecycleDayWarning(gateway).foreach(scribe.warn(_))
        gateway
    start(client, options, exit, startGateway, BackgroundWork.start, _ => ())

  /** What to warn of as `gateway` starts, if its lifecycle day is not one day. `start` and `serve` each log it */
  private[amoebas3] def lifecycleDayWarning(gateway: Gateway): Option[String] =
    Option.when(gateway.config.lifecycleDay != 1.day):
      s"Gateway ${gateway.id} takes a day of a lifecycle rule to last ${gateway.config.lifecycleDay}, not one day: " +
        "objects are deleted at other times than their rules say, far too soon if it is shorter. This is for tests only"

  /** `start`, the gateway started by `startGateway` (a test seam: another process's start of a gateway) and its
    * background work by `background`. `listening` is called once the listener, if there is one, is bound, before the
    * stamp is taken. It does not log `lifecycleDayWarning`: its callers do
    */
  private[amoebas3] def start(client: AspenClient,
                              options: GatewayOptions,
                              exit: String => Unit,
                              startGateway: GatewayConfig => Future[Gateway],
                              background: (Gateway, BucketRegistry) => Unit,
                              listening: NettyServer => Unit): Future[GatewayProcess] =
    given ExecutionContext = client.clientContext
    def configOf(id: UUID): GatewayConfig =
      options.gateway(GatewayConfig(options.serviceName, id, gatewayName = Some(options.gatewayName)))
    val readDeadline = configOf(new UUID(0, 0)).readDeadline

    // A first registration lost to another process's leaves the name registered: resolved again, it is loaded
    def startNamed(again: Boolean): Future[Gateway] =
      GatewayNames.resolveName(client, options.serviceName, options.gatewayName, readDeadline)
        .flatMap((id, _) => startGateway(configOf(id)))
        .recoverWith:
          case _: GatewayNameTaken if again => startNamed(again = false)

    startNamed(again = true).flatMap: gateway =>
      val bound = Try:
        val buckets = new BucketRegistry(gateway.service)
        val credentials = new AspenCredentialProvider(new AccessKeys(gateway.service),
          gateway.config.credentialCacheTtl)
        val backend = new AspenBackend(gateway, buckets)
        val server = options.listener.map: l =>
          val handler = new S3Handler(S3Config(l.region, l.publicEndpoint, l.baseDomains), credentials, backend)
          NettyServer.start(handler, NettyServerConfig(l.host, l.port))
        (buckets, credentials, backend, server)
      bound.failed.foreach(_ => gateway.stop())
      Future.fromTry(bound).map: (buckets, credentials, backend, server) =>
        try
          server.foreach(listening)
          val settled = Promise[Caretaker]()
          val liveness = new Liveness(gateway, StampRole.Own(options.force), exit).start: () =>
            settled.complete(Try:
              background(gateway, buckets)
              val caretaker = Caretaker.start(gateway)
              LifecycleScheduler.start(gateway, buckets)
              caretaker)
          watch(gateway, liveness, settled.future, exit)
          GatewayProcess(gateway, buckets, credentials, backend, server, liveness, settled.future)
        catch case NonFatal(err) =>
          server.foreach(_.close())
          gateway.stop()
          throw err

  /** Has a process that cannot hold the stamp, or could not start its background work, exit: it would serve on with
    * neither. A refusal (GatewayRunning, GatewayRemoved) has called `exit` already
    */
  private def watch(gateway: Gateway, liveness: Future[Unit], settled: Future[Caretaker], exit: String => Unit)
                   (using ExecutionContext): Unit =
    liveness.failed.foreach:
      case _: GatewayRunning | _: GatewayRemoved =>
      case err => exit(s"Gateway ${gateway.id} could not take its liveness stamp, so it exits: $err")
    settled.failed.foreach: err =>
      exit(s"Gateway ${gateway.id} could not start its background work (tasks, cleanup, repack), so it exits: $err")
