package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.ObjectStore
import io.github.aspen_ddp.asyncs3.storage.{CompleteUploadRequest, ObjectInfo}
import io.github.aspen_ddp.aspen.client.Transaction

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** For suites outside `uploads`: Uploads whose Completes wait for `beforeCommit` inside their commit's transaction,
  * once an assembly's tree is built and before anything of the commit is staged, where a test holds an assembly
  */
class HeldCommitUploads(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore,
                        beforeCommit: () => Future[Unit])
    extends Uploads(gateway, buckets, objects):
  private given ExecutionContext = gateway.service.client.clientContext

  override private[uploads] def commitComplete(r: CompleteUploadRequest, live: BucketRecord,
                                               read: Uploads.CompleteRead, endId: UUID, writeId: UUID,
                                               layout: Uploads.Layout, now: Long)
                                              (using Transaction): Future[(ObjectInfo, List[(CleanupEntry, Long)])] =
    beforeCommit().flatMap(_ => super.commitComplete(r, live, read, endId, writeId, layout, now))
