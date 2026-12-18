package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.codec.CleanupEntry
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject}
import io.github.aspen_ddp.aspen.common.objects.ObjectPointer

import java.nio.ByteBuffer
import scala.concurrent.{ExecutionContext, Future}

/** What the cleanup suites share */
trait CleanupFixtures:

  /** Whether reading `p` proves it freed */
  def provenDeleted(client: AspenClient, p: ObjectPointer): Future[Boolean] =
    given ExecutionContext = client.clientContext
    client.readMetadata(p).map(_ => false).recover:
      case err: InvalidObject => err.provesDeletion

  /** `gateway`'s cleanup queue: its entries with their due times, in queue order */
  def queued(gateway: Gateway)(using ExecutionContext): Future[List[(Long, CleanupEntry)]] =
    gateway.cleanupQueue().foldLeft(List.empty[(Long, CleanupEntry)]): (acc, contents) =>
      acc ++ contents.map((k, vs) => (ByteBuffer.wrap(k.bytes).getLong, CleanupEntry.parseFrom(vs.value.bytes)))
