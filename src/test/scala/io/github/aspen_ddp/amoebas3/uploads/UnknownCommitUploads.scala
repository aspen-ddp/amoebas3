package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.{ObjectStore, StagedRoot}
import io.github.aspen_ddp.asyncs3.storage.{CompleteUploadRequest, ObjectInfo}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.Value

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** For suites outside `uploads`: Uploads whose Complete, of an object that is not assembled, makes two attempts that
  * end `unknown` and are never sent. Before the second is looked for, the first one's commit is made up, as far as the
  * recognition reads it: the upload record ended at its time
  */
class UnknownCommitUploads(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore, unknown: () => Throwable)
    extends Uploads(gateway, buckets, objects):
  private given ExecutionContext = gateway.service.client.clientContext

  /** What each attempt would have answered, the latest first */
  @volatile var answers: List[ObjectInfo] = Nil
  @volatile private var endAsFirst: () => Future[Unit] = () => Future.unit

  override private[uploads] def commitComplete(r: CompleteUploadRequest, live: BucketRecord,
                                               read: Uploads.CompleteRead, endId: UUID, writeId: UUID,
                                               layout: Uploads.Layout, now: Long)
                                              (using tx: Transaction): Future[StagedRoot.Staged[ObjectInfo]] =
    super.commitComplete(r, live, read, endId, writeId, layout, now).map: staged =>
      if answers.isEmpty then
        endAsFirst = () =>
          gateway.service.client.transact: ending =>
            given Transaction = ending
            val ended = UploadRecords.ended(endId, now, completed = true, read.parts.keySet)
            buckets.uploadsTree(r.bucket, live, settled = false).prepareUpdates(
              List(TKVLInsert(UploadKeys.uploadKey(r.key, read.id), Value(ended.toByteArray),
                requiredRevision = Some(read.uploadRevision))), Nil)
      answers = staged.result :: answers
      tx.abort(unknown())
      staged

  override private[uploads] def completePrepared(): Future[Unit] =
    if answers.size == 2 then endAsFirst() else Future.unit
