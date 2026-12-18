package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, IndexValue, StagingState, TreeData}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, InFlightEntries}
import io.github.aspen_ddp.amoebas3.tree.HostEntryGone
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{ObjectInfo, PutObjectRequest}
import io.github.aspen_ddp.aspen.client.{ObjectAllocator, ObjectAllocatorId, StopRetrying, Transaction,
  TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, KeyNotAtRevision, Root, TKVLInsert, TreeKind}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Delete, KeyAlreadyExists,
  KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.google.protobuf.ByteString

import java.nio.ByteBuffer
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

object Staging:
  /** Reads a body in segments of exact sizes, carrying the bytes of a buffer past a segment's end into the next. One
    * read at a time: a segment's read starts only once the previous one completed
    */
  private final class SegmentReader(body: ByteStream)(using ExecutionContext):
    private var leftover: Option[ByteBuffer] = None

    /** The next `size` bytes; IncompleteBody if the body ends first */
    def read(size: Int): Future[Array[Byte]] =
      val out = new Array[Byte](size)
      def fill(at: Int): Future[Array[Byte]] =
        if at == size then
          Future.successful(out)
        else
          leftover match
            case Some(buffer) =>
              val n = math.min(buffer.remaining(), size - at)
              buffer.get(out, at, n)
              if !buffer.hasRemaining then
                leftover = None
              fill(at + n)
            case None =>
              body.read().flatMap:
                case None => Future.failed(S3Error.IncompleteBody())
                case Some(buffer) =>
                  leftover = Some(buffer)
                  fill(at)
      fill(0)

    /** Succeeds if the body holds no more bytes, else IncompleteBody */
    def end(): Future[Unit] =
      if leftover.isDefined then
        Future.failed(S3Error.IncompleteBody())
      else
        body.read().map:
          case None => ()
          case Some(_) => throw S3Error.IncompleteBody()

/** The PUT of an object larger than one segment (`request.length > segmentSize`), staged across transactions into
  * `n = ceil(length / segmentSize)` segments, one per transaction, whose pointers go into a DataObjectTKVL kept in a
  * root object of the object's own (`RootObjects`). Segments `0 .. n-2` are full, from the bucket's data allocator;
  * the last holds the rest, from `FinalSegmentAllocator`.
  *
  *  1. **Start**: segment 0, the tree's root holding it, the root object (Tree and Staging keys, from the bucket's
  *     index allocator) and the in-flight entry naming the root object at the write id, under DoesNotExist and
  *     replay safe (the in-flight tree removes keys only through tombstones)
  *  1. **Steps**: segments 1 to `n - 2`, each allocated and set into the tree under DoesNotExist. The tree has one
  *     writer, and its node writes require the node's revision (the pin)
  *  1. **Commit**: the bucket held live, failing NoSuchBucket if it is not the incarnation the upload started in;
  *     the last segment set into the tree; the index entry (`tree` data) written as A3's PUT writes it; the Staging
  *     key deleted under its revision (the pin, and the root object's only write); the in-flight entry replaced by a
  *     committed tombstone under its revision; and one `prepareQueueAll` of the tombstone's purge and the replaced
  *     entry's data
  *
  * A segment's bytes are read from the body before its transaction starts, so a slow client never holds one open,
  * and the next segment's read starts when a transaction is issued: at most two segments are held, one in a
  * transaction and one read ahead. The body is cancelled on every failure.
  *
  * Every transaction retries aborts, collisions and the requirement failures of a race as A3's PUT does. Recognising
  * an attempt that ended TransactionOutcomeUnknown is not done yet: such an outcome fails the request InternalError,
  * and nothing cleans up what the staging left
  */
private[objects] final class Staging(store: ObjectStore,
                                     gateway: Gateway,
                                     buckets: BucketRegistry,
                                     record: BucketRecord,
                                     request: PutObjectRequest,
                                     writeId: UUID,
                                     segmentSize: Int):
  import Staging.*

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  private val name = request.bucket
  private val count: Int = ((request.length + segmentSize - 1) / segmentSize).toInt
  private val lastOffset: Long = (count - 1).toLong * segmentSize
  private val inFlightKey = InFlightEntries.key(writeId)

  private def sizeOf(segment: Int): Int =
    if segment < count - 1 then segmentSize
    else (request.length - lastOffset).toInt

  private def offsetOf(segment: Int): Long = segment.toLong * segmentSize

  private def indexAllocator: Future[ObjectAllocator] =
    client.getAllocator(ObjectAllocatorId(record.indexAllocator.toByteArray))

  def run(): Future[ObjectInfo] =
    val reader = SegmentReader(request.body)
    val stored =
      for
        first <- reader.read(sizeOf(0))
        (rootObject, second) <- start(first).zip(reader.read(sizeOf(1)))
        last <- stage(reader, rootObject, 1, second)
        _ <- reader.end()
        digests <- request.digests
        _ =
          if digests.length != request.length then
            throw S3Error.IncompleteBody()
        info <- commit(rootObject, last, digests)
      yield
        info
    stored.recoverWith:
      case err =>
        // Task 4: a failure after the start commits tombstones the in-flight entry and queues FreeObject
        request.body.cancel()
        Future.failed(err)

  /** Stages segments `segment` to `count - 2`, `bytes` holding the first of them, and answers the last segment's
    * bytes. Each step's transaction is issued with the next segment's read
    */
  private def stage(reader: SegmentReader, rootObject: KeyValueObjectPointer, segment: Int,
                    bytes: Array[Byte]): Future[Array[Byte]] =
    if segment == count - 1 then
      Future.successful(bytes)
    else
      step(rootObject, segment, bytes).zip(reader.read(sizeOf(segment + 1))).flatMap: (_, next) =>
        stage(reader, rootObject, segment + 1, next)

  /** The start's transaction: segment 0, the tree, the root object and the in-flight entry. Answers the root object */
  private def start(bytes: Array[Byte]): Future[KeyValueObjectPointer] =
    val staging = StagingState(
      bucket = name,
      creationId = record.creationId,
      key = request.key,
      writeId = ByteString.copyFrom(uuid2byte(writeId)),
      gatewayId = ByteString.copyFrom(uuid2byte(gateway.id)),
      startedMillis = System.currentTimeMillis())
    retried: () =>
      client.transact: tx =>
        given Transaction = tx
        for
          data <- store.dataAllocator(record)
          index <- indexAllocator
          segment <- data.allocateDataObject(DataBuffer(bytes))
          nodes = RootObjects.nodeAllocator(client, index, store.segmentTreeNodeSize)
          root <- Root.create(client, ByteArrayKeyOrdering, nodes,
            Map(RootObjects.offsetKey(0) -> Value(segment.toArray)), TreeKind.DataObjects)
          rootObject <- index.allocateKeyValueObject(Map(
            RootObjects.TreeKey -> Value(root.encode()),
            RootObjects.StagingKey -> Value(staging.toByteArray)))
          _ = tx.replaySafe("tombstones: a key is absent only after its replay window closed")
          entry = Value(InFlightEntries.objectUpload(rootObject).toByteArray)
          _ <- gateway.inFlight(settled = false)
            .prepareUpdates(List(TKVLInsert(inFlightKey, entry, requireDoesNotExist = true)), Nil)
        yield
          rootObject
    .map: rootObject =>
      store.staged(0)
      rootObject

  /** A staging step's transaction: the segment's allocation and its insert into the tree */
  private def step(rootObject: KeyValueObjectPointer, segment: Int, bytes: Array[Byte]): Future[Unit] =
    val offset = offsetOf(segment)
    retried: () =>
      client.transact: tx =>
        given Transaction = tx
        for
          data <- store.dataAllocator(record)
          pointer <- data.allocateDataObject(DataBuffer(bytes))
          _ <- RootObjects.tree(client, rootObject, None)
            .set(RootObjects.offsetKey(offset), Value(pointer.toArray), requireDoesNotExist = true)
        yield ()
    .map(_ => store.staged(offset))

  /** The commit's transaction, after settled reads of the revisions it requires: the Staging key's and the in-flight
    * entry's
    */
  private def commit(rootObject: KeyValueObjectPointer, bytes: Array[Byte], digests: BodyDigests): Future[ObjectInfo] =
    val key = IndexEntries.indexKey(request.key)
    val tree = TreeData(ByteString.copyFrom(rootObject.toArray), segmentSize, uniform = true)

    def attempt(stagingRevision: ObjectRevision, inFlightRevision: ObjectRevision): Future[ObjectInfo] =
      client.transact: tx =>
        given Transaction = tx
        buckets.prepareGuardLive(name).flatMap: live =>
          // The bucket the upload started in is gone if the name now holds another incarnation: its allocators and
          // the root object staged into it are not the new bucket's
          val sameBucket =
            if Buckets.creationId(live) != Buckets.creationId(record) then
              Future.failed(S3Error.NoSuchBucket(name))
            else
              Future.unit
          val written =
            for
              _ <- sameBucket
              held <- buckets.indexTree(name, live).get(key)
              replaced = held.map(vs => IndexEntries.parse(vs.value.bytes))
              data <- store.dataAllocator(live)
              finalSegment <- SameAllocator(data).allocatorFor(bytes.length)
              pointer <- finalSegment.allocateDataObject(DataBuffer(bytes))
              _ <- RootObjects.tree(client, rootObject, None)
                .set(RootObjects.offsetKey(lastOffset), Value(pointer.toArray), requireDoesNotExist = true)
              now = System.currentTimeMillis()
              entry = IndexEntries.objectEntry(request.key, request.length, digests, request.owner, request.metadata,
                writeId, now, IndexValue.ObjectEntry.Data.Tree(tree))
              value = Value(IndexValue().withEntry(entry).toByteArray)
              // No replaySafe for an absent key: the Staging key's delete pins the transaction
              insert = held match
                case Some(vs) => TKVLInsert(key, value, requiredRevision = Some(vs.revision))
                case None => TKVLInsert(key, value, requireDoesNotExist = true)
              _ <- store.indexWrite(name, live, insert)
              _ = tx.update(rootObject, None, None, List(KeyRevision(RootObjects.StagingKey, stagingRevision)),
                List(Delete(RootObjects.StagingKey)))
              tombstone = Value(InFlightEntries.tombstone(now, committed = true).toByteArray)
              finished = TKVLInsert(inFlightKey, tombstone, requiredRevision = Some(inFlightRevision))
              _ <- gateway.inFlight(settled = false).prepareUpdates(List(finished), Nil)
              purge = InFlightEntries.purge(gateway.id, writeId) -> (now + IndexEntries.TombstonePurgeDelay.toMillis)
              freed = replaced.flatMap(store.dataCleanupOf)
                .map(_ -> (now + gateway.config.dataGracePeriod.toMillis))
              _ <- gateway.prepareQueueAll(purge :: freed.toList)
            yield
              IndexEntries.info(request.key, entry)
          written.recoverWith:
            case _: HostEntryGone =>
              buckets.whyGone(name, Buckets.creationId(live)).flatMap: why =>
                Future.failed(why.getOrElse(ObjectStore.StaleWritePath()))

    for
      stagingRevision <- client.settledReaderBy(gateway.service.readDeadline.fromNow).read(rootObject).map:
        _.contents.get(RootObjects.StagingKey).map(_.revision).getOrElse:
          throw new IllegalStateException(s"Root object ${rootObject.id} of a staging upload holds no Staging key")
      inFlightRevision <- gateway.inFlight().get(inFlightKey).map:
        _.map(_.revision).getOrElse:
          throw new IllegalStateException(s"The in-flight entry of upload $writeId is gone before its commit")
      info <- retried(() => attempt(stagingRevision, inFlightRevision))
    yield
      store.staged(lastOffset)
      info

  /** `attempt` until it succeeds. Aborts try again; so do the failures of a write that found a key or the tree changed
    * since its read, a collision creating a tree's first node, and a live bucket's tree found gone (a stale read), as
    * an abort would. Anything else ends the PUT
    */
  private def retried[T](attempt: () => Future[T]): Future[T] =
    // Whether an attempt ended TransactionOutcomeUnknown: it may have committed
    @volatile var mayHaveCommitted = false

    def onFailure(err: Throwable): Future[Unit] = err match
      case _: TransactionOutcomeUnknown =>
        mayHaveCommitted = true
        Future.unit
      case _: TransactionAborted | _: ObjectStore.StaleWritePath => Future.unit
      case _: KeyAlreadyExists | _: KeyNotAtRevision | _: InitialNodeAlreadyExists => Future.unit
      case _ => Future.failed(StopRetrying(err))

    client.retryStrategy.retryUntilSuccessful(onFailure):
      if mayHaveCommitted then
        // Task 4: recognise the attempt's commit (the in-flight entry, the tree's key, the Staging key)
        Future.failed(S3Error.InternalError())
      else
        attempt()
