package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.gateway.GatewayConfig
import io.github.aspen_ddp.asyncs3.storage.Permission
import io.github.aspen_ddp.aspen.cmdline.{ClientArgs, ProgramArgs}

import scala.concurrent.duration.*

/** `bench`'s options. `gateways` is None when not given: `all` then runs the two-gateway patterns at 1 and at 2.
  * Without `cleanupParallelism` the bench's gateways have the default one
  */
case class BenchOptions(gateways: Option[Int] = None,
                        concurrency: List[Int] = List(1, 2, 4, 8, 16, 32, 64),
                        duration: FiniteDuration = 30.seconds,
                        warmup: FiniteDuration = 5.seconds,
                        repeat: Int = 3,
                        keys: Int = 20000,
                        out: String = "target/bench",
                        cleanupParallelism: Option[Int] = None)

/** The options of every `amoebas3` command. `gateway` accumulates `serve`'s settings of the gateway's configuration */
case class AmoebaS3Args(mode: String = "",
                        client: ClientArgs = ClientArgs(),
                        service: String = "",
                        gatewayName: String = "",
                        account: String = "",
                        newName: String = "",
                        keyId: String = "",
                        bucket: String = "",
                        rights: Set[Permission] = Set.empty,
                        secret: String = "",
                        allocator: String = "",
                        dataAllocator: Option[String] = None,
                        host: String = "0.0.0.0",
                        port: Int = 9000,
                        region: String = "us-east-1",
                        publicEndpoint: Option[String] = None,
                        baseDomains: Seq[String] = Nil,
                        force: Boolean = false,
                        benchPattern: String = "",
                        bench: BenchOptions = BenchOptions(),
                        gateway: GatewayConfig => GatewayConfig = identity) extends ProgramArgs[AmoebaS3Args]:
  def withMode(mode: String): AmoebaS3Args = copy(mode = mode)
  def withClient(client: ClientArgs): AmoebaS3Args = copy(client = client)

  /** What `serve` runs, from these options */
  def serveOptions: ServeOptions =
    ServeOptions(service, gatewayName, host, port, region, publicEndpoint, baseDomains, force, gateway)
