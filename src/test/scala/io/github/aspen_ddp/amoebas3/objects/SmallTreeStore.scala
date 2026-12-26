package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.gateway.Gateway

import scala.concurrent.Future

/** For suites outside `objects`: an ObjectStore of `segment`-byte segments in trees of `nodeSize`-byte nodes, so a
  * small object makes a tree of several tiers
  */
class SmallTreeStore(gateway: Gateway, buckets: BucketRegistry, segment: Int, nodeSize: Int)
    extends ObjectStore(gateway, buckets):
  override def segmentSize(record: BucketRecord): Future[Int] = Future.successful(segment)
  override private[amoebas3] def segmentTreeNodeSize: Int = nodeSize
