package io.github.aspen_ddp.amoebas3.gateway

import java.util.UUID
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** A gateway's configuration.
  *
  * @param serviceName the service the gateway serves
  * @param gatewayId the gateway's identity. Two processes must never run with the same one: they would share one
  *                  cleanup queue and task executor. Gateway.start refuses a second start within a process and a
  *                  racing first registration, but cannot tell when another process runs a registered gateway
  * @param readDeadline how long each settled read of metadata waits before failing ReadTimeout
  * @param credentialCacheTtl how long a looked-up access key is cached, which bounds how long a disabled or removed
  *                           key keeps working on this gateway
  */
final case class GatewayConfig(serviceName: String,
                               gatewayId: UUID,
                               readDeadline: FiniteDuration = 10.seconds,
                               credentialCacheTtl: FiniteDuration = 10.seconds)
