package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.RootInfo
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer

import scala.concurrent.{ExecutionContext, Future}

/** For suites outside `cleanup`: handlers that wait for `afterRootRead` once they read a root object, and for
  * `beforeFinish` once a last transaction's own writes are staged, where a test races other writes
  */
class RacingHandlers(gateway: Gateway, buckets: BucketRegistry,
                     afterRootRead: () => Future[Unit] = () => Future.unit,
                     beforeFinish: () => Future[Unit] = () => Future.unit)
    extends CleanupHandlers(gateway, buckets):
  private given ExecutionContext = gateway.service.client.clientContext

  override private[cleanup] def readRoot(rootObject: KeyValueObjectPointer): Future[RootInfo] =
    super.readRoot(rootObject).flatMap(info => afterRootRead().map(_ => info))

  override def prepareFinish(finish: Finish)(using Transaction): Future[Unit] =
    beforeFinish().flatMap(_ => super.prepareFinish(finish))
