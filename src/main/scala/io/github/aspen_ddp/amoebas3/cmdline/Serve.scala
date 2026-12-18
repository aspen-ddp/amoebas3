package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.backend.AspenBackend
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.cleanup.CleanupDrainer
import io.github.aspen_ddp.amoebas3.credentials.{AccessKeys, AspenCredentialProvider}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, GatewayConfig, GatewayNameTaken, GatewayNames, Liveness}
import io.github.aspen_ddp.asyncs3.netty.{NettyServer, NettyServerConfig}
import io.github.aspen_ddp.asyncs3.s3.{S3Config, S3Handler}
import io.github.aspen_ddp.aspen.client.AspenClient

import java.io.PrintStream
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.Try

/** What `serve` runs: the gateway `gatewayName` of the service `serviceName`, its S3 listener on `host:port`.
  * `gateway` applies the command line's settings (durations, counts, the stamp interval) to the gateway's
  * configuration. With `force`, the gateway's stamp is taken at once, over a process that may still run it
  */
final case class ServeOptions(serviceName: String,
                              gatewayName: String,
                              host: String = "0.0.0.0",
                              port: Int = 9000,
                              region: String = "us-east-1",
                              publicEndpoint: Option[String] = None,
                              force: Boolean = false,
                              gateway: GatewayConfig => GatewayConfig = identity)

/** A started `serve`: its gateway and listener. `liveness` completes when this process's first stamp commits, and
  * fails GatewayRunning (once `exit` was called) when another process runs the gateway. `settled` completes once the
  * settle period is over and the gateway's tasks and cleanup drainer have started
  */
final class Serving(val gateway: Gateway,
                    val server: NettyServer,
                    val liveness: Future[Unit],
                    val settled: Future[Unit])

object Serve:
  /** Starts `serve`: resolves the gateway's name, starts the gateway, binds its S3 listener and prints
    * `listening on host:port` (the bound port) to `out`. Then, in the background, its `Liveness` takes the stamp
    * (watching it first, unless `options.force`) and, after the settle period, starts the gateway's tasks and its
    * cleanup drainer (whose loop runs the in-flight sweep): the only background work, which could harm another
    * process running the gateway, starts only there. `exit` is how the process ends when it must stop (`halt` in
    * production). A failure before the listener binds fails the future, the gateway, if started, stopped: nothing was
    * stamped, and no background work ran
    */
  def start(client: AspenClient, options: ServeOptions, out: PrintStream, exit: String => Unit): Future[Serving] =
    start(client, options, out, exit, config => Gateway.start(client, config, resume = false))

  /** `start`, the gateway started by `startGateway` (a test seam: another process's start of a gateway) */
  private[amoebas3] def start(client: AspenClient,
                              options: ServeOptions,
                              out: PrintStream,
                              exit: String => Unit,
                              startGateway: GatewayConfig => Future[Gateway]): Future[Serving] =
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
        val handler = new S3Handler(S3Config(options.region, options.publicEndpoint), credentials,
          new AspenBackend(gateway, buckets))
        (buckets, NettyServer.start(handler, NettyServerConfig(options.host, options.port)))
      bound.failed.foreach(_ => gateway.stop())
      Future.fromTry(bound).map: (buckets, server) =>
        out.println(s"listening on ${options.host}:${server.port}")
        out.flush()
        val settled = Promise[Unit]()
        val liveness = new Liveness(gateway, options.force, exit).start: () =>
          settled.complete(Try:
            gateway.executor.resumeTasks()
            CleanupDrainer.start(gateway, buckets)
            ())
        Serving(gateway, server, liveness, settled.future)

  /** Ends the process at once (crash-only), `message` logged as an error first: the `exit` of `start` in production */
  val halt: String => Unit = message =>
    scribe.error(message)
    System.out.flush()
    System.err.flush()
    Runtime.getRuntime.halt(3)
