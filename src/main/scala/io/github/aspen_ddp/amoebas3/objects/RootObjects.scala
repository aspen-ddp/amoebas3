package io.github.aspen_ddp.amoebas3.objects

import com.google.protobuf.InvalidProtocolBufferException
import io.github.aspen_ddp.amoebas3.codec.{RootCount, RootLayout, StagingState}
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, ObjectReader, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{DataObjectTKVL, KVObjectRootManager, NodeAllocator, Root, TierCache,
  TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, KeyValueObjectPointer, ObjectRevision,
  Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision

import java.nio.ByteBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** What a root object says of its object besides the tree of segments: the references to it (`count`, held at
  * `countRevision`), how the tree cuts the content (`segmentSize` and `uniform`, as `RootLayout` defines them) and
  * the part table of a completed multipart object
  */
private[amoebas3] final case class RootInfo(count: Long, countRevision: ObjectRevision, segmentSize: Int,
                                            uniform: Boolean, partTable: Option[DataObjectPointer])

/** The layout of a root object: the KV object that keeps a segmented object's tree of segments, the count of the
  * references to it, how the tree cuts the content, a multipart object's part table and, while its upload is in
  * progress, the upload's staging state
  */
object RootObjects:
  /** The encoded Root of the tree of segments */
  val TreeKey: Key = Key(1)

  /** Present only while the upload is in progress: a `StagingState` */
  val StagingKey: Key = Key(2)

  /** A `RootCount`: under a key of its own, so that a change of it collides with no write of the tree's root */
  val CountKey: Key = Key(3)

  /** A `RootLayout`, written once, at the allocation */
  val LayoutKey: Key = Key(4)

  /** Present only for a completed multipart object, written by its Complete's commit: the encoded DataObjectPointer
    * of its part table (`PartTables`)
    */
  val PartTableKey: Key = Key(5)

  /** The contents of a new root object, of count 1, whose upload `staging` describes: `root` heads its tree of
    * segments, which is laid out as `segmentSize` and `uniform` say (`RootLayout`)
    */
  def initial(root: Root, staging: StagingState, segmentSize: Int, uniform: Boolean): Map[Key, Value] =
    Map(
      TreeKey -> Value(root.encode()),
      StagingKey -> Value(staging.toByteArray),
      CountKey -> Value(RootCount(1).toByteArray),
      LayoutKey -> Value(RootLayout(segmentSize, uniform).toByteArray))

  /** What `rootObject` holds besides its tree and its staging state, from one read through `reader`, whose failures
    * it fails with. A count or a layout that is missing or does not parse, a count or a segment size below 1, and a
    * part table's pointer that does not decode are `IllegalStateException`
    */
  def read(client: AspenClient, rootObject: KeyValueObjectPointer, reader: ObjectReader): Future[RootInfo] =
    given ExecutionContext = client.clientContext
    def damaged(what: String, cause: Throwable = null) =
      new IllegalStateException(s"Root object ${rootObject.id} $what", cause)
    def parsed[T](what: String, bytes: Array[Byte])(parse: Array[Byte] => T): T =
      try parse(bytes)
      catch case NonFatal(e) => throw damaged(s"has a $what that does not parse", e)
    reader.read(rootObject).map: kvos =>
      def held(what: String, key: Key) = kvos.contents.getOrElse(key, throw damaged(s"has no $what"))
      val countState = held("count", CountKey)
      val count = parsed("count", countState.value.bytes)(RootCount.parseFrom).count
      if count < 1 then
        throw damaged(s"has the count $count")
      val layout = parsed("layout", held("layout", LayoutKey).value.bytes)(RootLayout.parseFrom)
      if layout.segmentSize < 1 then
        throw damaged(s"has the segment size ${layout.segmentSize}")
      val partTable = kvos.contents.get(PartTableKey).map: vs =>
        parsed("part table pointer", vs.value.bytes)(DataObjectPointer(_))
      RootInfo(count, countState.revision, layout.segmentSize, layout.uniform, partTable)

  /** Stages the count of `rootObject`, read as `root`, changed by `delta`: under the count key's revision as read (a
    * pin), so any other change of the count since aborts the transaction
    */
  def prepareChangeCount(rootObject: KeyValueObjectPointer, root: RootInfo, delta: Int)(using tx: Transaction): Unit =
    tx.update(rootObject, None, None, List(KeyRevision(CountKey, root.countRevision)),
      List(Insert(CountKey, RootCount(root.count + delta).toByteArray)))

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
