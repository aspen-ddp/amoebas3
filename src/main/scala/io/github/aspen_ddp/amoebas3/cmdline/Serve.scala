package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.credentials.{AccessKeys, AspenCredentialProvider}
import io.github.aspen_ddp.amoebas3.gateway.{BackgroundWork, Caretaker, Gateway, GatewayConfig, GatewayNameTaken,
  GatewayNames, GatewayRemoved, GatewayRunning, Liveness, StampRole}
import io.github.aspen_ddp.amoebas3.lifecycle.LifecycleScheduler
import io.github.aspen_ddp.asyncs3.netty.{NettyServer, NettyServerConfig}
import io.github.aspen_ddp.asyncs3.s3.{S3Config, S3Handler}
import io.github.aspen_ddp.aspen.client.AspenClient

import java.io.PrintStream
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.DurationInt
import scala.util.Try
import scala.util.control.NonFatal

/** What `serve` runs: the gateway `gatewayName` of the service `serviceName`, its S3 listener on `host:port`.
  * `gateway` applies the command line's settings (durations, counts, the stamp interval) to the gateway's
  * configuration. `baseDomains`, as `BaseDomains.validate` returns them, are those under which a hostname may name
  * the bucket. With `force`, the gateway's stamp is taken at once, over a process that may still run it
  */
final case class ServeOptions(serviceName: String,
                              gatewayName: String,
                              host: String = "0.0.0.0",
                              port: Int = 9000,
                              region: String = "us-east-1",
                              publicEndpoint: Option[String] = None,
                              baseDomains: Seq[String] = Nil,
                              force: Boolean = false,
                              gateway: GatewayConfig => GatewayConfig = identity)

/** A started `serve`: its gateway and listener. `liveness` completes when this process's first stamp commits, and
  * fails, once `exit` was called, GatewayRunning when another process runs the gateway and GatewayRemoved when the
  * gateway was removed. `settled` completes once the settle period is over and the gateway's tasks, cleanup drainer and
  * repacker have started, and its `caretaker`, which looks after the service's gateways that are down, and the
  * scheduler of its lifecycle runs
  */
final class Serving(val gateway: Gateway,
                    val server: NettyServer,
                    val liveness: Future[Unit],
                    val caretaker: Future[Caretaker])(using ExecutionContext):
  val settled: Future[Unit] = caretaker.map(_ => ())

object Serve:
  /** Starts `serve`: resolves the gateway's name, starts the gateway, binds its S3 listener and prints
    * `listening on host:port` (the bound port) to `out`. Then, in the background, its `Liveness` takes the stamp
    * (watching it first, unless `options.force` or a caretaker holds it) and, after the settle period, starts the
    * gateway's background work (`BackgroundWork`): that work, which could harm another process running the gateway,
    * starts only there, and with it the `Caretaker` of the service's gateways that are down and the
    * `LifecycleScheduler`. `exit` is how the process ends when it must stop (`halt` in production). A failure before
    * the listener binds fails the future, the gateway, if started, stopped: nothing was stamped, and no background work
    * ran. Once it listens, a stamp that cannot be taken (other than a refusal, which exits itself) or background work
    * that fails to start calls `exit` too
    */
  def start(client: AspenClient, options: ServeOptions, out: PrintStream, exit: String => Unit): Future[Serving] =
    start(client, options, out, exit, config => Gateway.start(client, config, resume = false))

  /** `start`, the gateway started by `startGateway` (a test seam: another process's start of a gateway) and its
    * background work by `background`
    */
  private[amoebas3] def start(client: AspenClient,
                              options: ServeOptions,
                              out: PrintStream,
                              exit: String => Unit,
                              startGateway: GatewayConfig => Future[Gateway],
                              background: (Gateway, BucketRegistry) => Unit = BackgroundWork.start): Future[Serving] =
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
      if gateway.config.lifecycleDay != 1.day then
        scribe.warn(s"Gateway ${gateway.id} takes a day of a lifecycle rule to last ${gateway.config.lifecycleDay}, " +
          "not one day: objects are deleted at other times than their rules say, far too soon if it is shorter. This " +
          "is for tests only")
      val bound = Try:
        val buckets = new BucketRegistry(gateway.service)
        val credentials = new AspenCredentialProvider(new AccessKeys(gateway.service),
          gateway.config.credentialCacheTtl)
        val handler = new S3Handler(S3Config(options.region, options.publicEndpoint, options.baseDomains), credentials,
          new AspenBackend(gateway, buckets))
        (buckets, NettyServer.start(handler, NettyServerConfig(options.host, options.port)))
      bound.failed.foreach(_ => gateway.stop())
      Future.fromTry(bound).map: (buckets, server) =>
        try
          out.println(s"listening on ${options.host}:${server.port}")
          out.flush()
          val settled = Promise[Caretaker]()
          val liveness = new Liveness(gateway, StampRole.Own(options.force), exit).start: () =>
            settled.complete(Try:
              background(gateway, buckets)
              val caretaker = Caretaker.start(gateway)
              LifecycleScheduler.start(gateway, buckets)
              caretaker)
          watch(gateway, liveness, settled.future, exit)
          Serving(gateway, server, liveness, settled.future)
        catch case NonFatal(err) =>
          server.close()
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

  /** Ends the process at once (crash-only), `message` logged as an error first: the `exit` of `start` in production */
  val halt: String => Unit = message =>
    scribe.error(message)
    System.out.flush()
    System.err.flush()
    Runtime.getRuntime.halt(3)
