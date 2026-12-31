package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.gateway.{BackgroundWork, Caretaker, Gateway, GatewayConfig}
import io.github.aspen_ddp.amoebas3.transact.{GatewayOptions, GatewayProcess, ListenerOptions}
import io.github.aspen_ddp.asyncs3.netty.NettyServer
import io.github.aspen_ddp.aspen.client.AspenClient

import java.io.PrintStream
import scala.concurrent.{ExecutionContext, Future}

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

/** A started `serve`: its gateway and listener. `liveness`, `settled` and `caretaker` are those of its
  * `GatewayProcess`
  */
final class Serving(val gateway: Gateway,
                    val server: NettyServer,
                    val liveness: Future[Unit],
                    val caretaker: Future[Caretaker])(using ExecutionContext):
  val settled: Future[Unit] = caretaker.map(_ => ())

object Serve:
  /** Starts `serve`: a `GatewayProcess` with a listener, which prints `listening on host:port` (the bound port) to
    * `out` once it is bound, before the stamp is taken. `exit` is how the process ends when it must stop (`halt` in
    * production), and `GatewayProcess.start` says when that is, and what a failed start leaves behind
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
    val listener = ListenerOptions(options.host, options.port, options.region, options.publicEndpoint,
      options.baseDomains)
    val process = GatewayOptions(options.serviceName, options.gatewayName, options.force, Some(listener),
      options.gateway)
    def listening(server: NettyServer): Unit =
      out.println(s"listening on ${options.host}:${server.port}")
      out.flush()
    def started(config: GatewayConfig): Future[Gateway] =
      startGateway(config).map: gateway =>
        GatewayProcess.lifecycleDayWarning(gateway).foreach(scribe.warn(_))
        gateway
    GatewayProcess.start(client, process, exit, started, background, listening).map: p =>
      // A process with a listener has a server
      Serving(p.gateway, p.server.get, p.liveness, p.caretaker)

  /** `GatewayProcess.halt`: the `exit` of `start` in production */
  val halt: String => Unit = GatewayProcess.halt
