package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.codec.GatewayStamp
import io.github.aspen_ddp.aspen.common.objects.{Insert, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.google.protobuf.ByteString

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration

object StampFixtures:
  /** Writes a stamp of another process (a new id) with `interval` over the gateway's current stamp, or none.
    * Answers the stamp key's new revision
    */
  def foreignStamp(gateway: Gateway, interval: FiniteDuration): Future[ObjectRevision] =
    val client = gateway.service.client
    given ExecutionContext = client.clientContext
    Liveness.read(gateway.service, gateway.stateObject).flatMap: found =>
      client.transact: tx =>
        val stamp = GatewayStamp(ByteString.copyFrom(uuid2byte(UUID.randomUUID())), interval.toMillis,
          System.currentTimeMillis())
        val required = found match
          case Some((_, revision)) => KeyValueUpdate.KeyRevision(Gateway.StampKey, revision)
          case None =>
            tx.replaySafe("a stamp key, once written, is never deleted")
            KeyValueUpdate.DoesNotExist(Gateway.StampKey)
        tx.update(gateway.stateObject, None, None, List(required), List(Insert(Gateway.StampKey, stamp.toByteArray)))
        Future.successful(tx.revision)
