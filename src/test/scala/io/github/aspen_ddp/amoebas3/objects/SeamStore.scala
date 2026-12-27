package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** For suites outside `objects`: a SmallTreeStore whose writes wait for `beforeIndexWrite` before each stages its index
  * entry, and whose PUTs, copies and changes of an entry wait for `prepared` once an attempt is staged, before its
  * transaction is sent, and the first two for `beforeRecognition` before a retry reads what an attempt of unknown
  * outcome did
  */
class SeamStore(gateway: Gateway, buckets: BucketRegistry, segment: Int, nodeSize: Int)
    extends SmallTreeStore(gateway, buckets, segment, nodeSize):
  private given ExecutionContext = gateway.service.client.clientContext

  @volatile var beforeIndexWrite: () => Future[Any] = () => Future.unit
  @volatile var prepared: () => Future[Any] = () => Future.unit
  @volatile var beforeRecognition: () => Future[Any] = () => Future.unit

  override private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)
                                            (using Transaction): Future[Option[ValueState]] =
    beforeIndexWrite().flatMap(_ => super.indexWrite(name, record, insert))
  override private[objects] def putPrepared(): Future[Unit] = prepared().map(_ => ())
  override private[objects] def copyPrepared(): Future[Unit] = prepared().map(_ => ())
  override private[objects] def changePrepared(): Future[Unit] = prepared().map(_ => ())
  override private[objects] def recognisedPut(name: String, record: BucketRecord, key: String, writeId: UUID,
                                              required: Option[ObjectRevision])
      : Future[ObjectStore.PutRecognition] =
    beforeRecognition().flatMap(_ => super.recognisedPut(name, record, key, writeId, required))
