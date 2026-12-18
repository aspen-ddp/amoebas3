package io.github.aspen_ddp.amoebas3.objects

import com.google.protobuf.InvalidProtocolBufferException
import io.github.aspen_ddp.amoebas3.codec.StagingState
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, ObjectReader}
import io.github.aspen_ddp.aspen.client.tkvl.{DataObjectTKVL, KVObjectRootManager, NodeAllocator, TierCache, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer}

import java.nio.ByteBuffer

/** The layout of a root object: the KV object that keeps a segmented object's tree of segments (and, while its
  * upload is in progress, the upload's staging state)
  */
object RootObjects:
  /** The encoded Root of the tree of segments */
  val TreeKey: Key = Key(1)

  /** Present only while the upload is in progress: a `StagingState` */
  val StagingKey: Key = Key(2)

  /** A segment's place in the tree: its byte offset, 8 bytes big-endian, so keys sort as offsets do */
  def offsetKey(offset: Long): Key =
    Key(ByteBuffer.allocate(8).putLong(offset).array())

  def offsetOf(key: Key): Long =
    if key.bytes.length != 8 then
      throw new IllegalStateException(s"A segment key has ${key.bytes.length} bytes, not 8")
    ByteBuffer.wrap(key.bytes).getLong

  /** Node allocation for a tree of segments: nodes from `allocator`, of `preferredNodeSize` or the most it allows */
  def nodeAllocator(client: AspenClient, allocator: ObjectAllocator, preferredNodeSize: Int): NodeAllocator =
    val nodeSize = NodeAllocator.fittingNodeSize(preferredNodeSize,
      NodeAllocator.nodeSizeLimit(allocator, TreeKind.DataObjects))
    new NodeAllocator(client, List(allocator.allocatorId -> nodeSize))

  /** The tree of segments kept in `rootObject` */
  def tree(client: AspenClient, rootObject: KeyValueObjectPointer, readWith: Option[ObjectReader]): DataObjectTKVL =
    new DataObjectTKVL(client, new KVObjectRootManager(client, TreeKey, rootObject, TierCache.default(), readWith))

  /** Anything that does not parse is `IllegalStateException`: a damaged or newer value is never "absent" */
  def parseStaging(bytes: Array[Byte]): StagingState =
    try StagingState.parseFrom(bytes)
    catch case e: InvalidProtocolBufferException =>
      throw new IllegalStateException("A staging state does not parse", e)
