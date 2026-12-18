package io.github.aspen_ddp.amoebas3.cmdline

import io.github.aspen_ddp.amoebas3.gateway.GatewayConfig
import io.github.aspen_ddp.aspen.cmdline.{ClientArgs, ProgramArgs}

/** The options of every `amoebas3` command. `gateway` accumulates `serve`'s settings of the gateway's configuration */
case class AmoebaS3Args(mode: String = "",
                        client: ClientArgs = ClientArgs(),
                        service: String = "",
                        gatewayName: String = "",
                        keyId: String = "",
                        secret: String = "",
                        allocator: String = "",
                        dataAllocator: Option[String] = None,
                        host: String = "0.0.0.0",
                        port: Int = 9000,
                        region: String = "us-east-1",
                        publicEndpoint: Option[String] = None,
                        force: Boolean = false,
                        gateway: GatewayConfig => GatewayConfig = identity) extends ProgramArgs[AmoebaS3Args]:
  def withMode(mode: String): AmoebaS3Args = copy(mode = mode)
  def withClient(client: ClientArgs): AmoebaS3Args = copy(client = client)

  /** What `serve` runs, from these options */
  def serveOptions: ServeOptions =
    ServeOptions(service, gatewayName, host, port, region, publicEndpoint, force, gateway)
