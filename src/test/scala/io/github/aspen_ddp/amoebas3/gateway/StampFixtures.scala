package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.codec.GatewayStamp
import io.github.aspen_ddp.aspen.common.objects.{Delete, Insert, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.google.protobuf.ByteString

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration

object StampFixtures:
  /** Writes a stamp of another process (a new id) with `interval` over the gateway's current stamp, or none: the
    * gateway's own, or that of the gateway `caretaker`, whose process looks after it. Answers the stamp key's new
    * revision
    */
  def foreignStamp(gateway: Gateway, interval: FiniteDuration,
                   caretaker: Option[UUID] = None): Future[ObjectRevision] =
    val client = gateway.service.client
    given ExecutionContext = client.clientContext
    Liveness.read(gateway.service, gateway.stateObject).flatMap: found =>
      client.transact: tx =>
        val stamp = GatewayStamp(ByteString.copyFrom(uuid2byte(UUID.randomUUID())), interval.toMillis,
          System.currentTimeMillis(), caretaker.fold(ByteString.EMPTY)(id => ByteString.copyFrom(uuid2byte(id))))
        val required = found match
          case Some((_, revision)) => KeyValueUpdate.KeyRevision(Gateway.StampKey, revision)
          case None =>
            tx.replaySafe("no test deletes a stamp key while this may be replayed")
            KeyValueUpdate.DoesNotExist(Gateway.StampKey)
        tx.update(gateway.stateObject, None, None, List(required), List(Insert(Gateway.StampKey, stamp.toByteArray)))
        Future.successful(tx.revision)

  /** Overwrites the gateway's stamp, which must exist, with bytes that do not parse */
  def damageStamp(gateway: Gateway): Future[Unit] =
    val client = gateway.service.client
    given ExecutionContext = client.clientContext
    client.settledReader.read(gateway.stateObject).flatMap: kvos =>
      val required = KeyValueUpdate.KeyRevision(Gateway.StampKey, kvos.contents(Gateway.StampKey).revision)
      client.transact: tx =>
        tx.update(gateway.stateObject, None, None, List(required),
          List(Insert(Gateway.StampKey, Array[Byte](-1, -1))))
        Future.unit

  /** Deletes the id key of the gateway's state object, as its removal does. Its other keys stay */
  def removeId(gateway: Gateway): Future[Unit] =
    val client = gateway.service.client
    given ExecutionContext = client.clientContext
    client.settledReader.read(gateway.stateObject).flatMap: kvos =>
      val required = KeyValueUpdate.KeyRevision(Gateway.IdKey, kvos.contents(Gateway.IdKey).revision)
      client.transact: tx =>
        tx.update(gateway.stateObject, None, None, List(required), List(Delete(Gateway.IdKey)))
        Future.unit

  /** Deletes the gateway's state object. Reads prove it deleted once the transaction is complete */
  def deleteStateObject(gateway: Gateway): Future[Unit] =
    val client = gateway.service.client
    given ExecutionContext = client.clientContext
    client.settledReader.read(gateway.stateObject).flatMap: state =>
      client.transact: tx =>
        tx.setRefcount(state.pointer, state.refcount, state.refcount.decrement())
        Future.unit
