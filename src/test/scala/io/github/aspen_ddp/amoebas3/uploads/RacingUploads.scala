package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.ObjectStore

import scala.concurrent.Future

/** For suites outside `uploads`: Uploads whose Completes wait for `beforeCommit` between their read of the parts and
  * their commit, where a test races other writes
  */
class RacingUploads(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore, beforeCommit: () => Future[Unit])
    extends Uploads(gateway, buckets, objects):
  override private[uploads] def completeRead(): Future[Unit] = beforeCommit()
