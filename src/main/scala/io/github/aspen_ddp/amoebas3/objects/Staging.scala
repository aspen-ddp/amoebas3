package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, StagingState, TreeData}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, InFlightEntries}
import io.github.aspen_ddp.asyncs3.body.BodyDigests
import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.{ObjectAllocator, ObjectAllocatorId, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{Root, TreeKind}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, KeyValueObjectPointer, Value}

import com.google.protobuf.ByteString

import java.nio.ByteBuffer
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** What a staged upload (`Staging`) stores: a large PUT's object, or a large part of a multipart upload. Staging does
  * everything but the commit's own write, which the target stages into the commit's transaction
  */
private[amoebas3] trait StagingTarget[T]:
  /** The root object's staging state, but for the write id, the gateway id and the start time, which Staging fills */
  def stagingState: StagingState

  /** Whether the body's digests, whose length is already checked, are acceptable: the failure fails the upload */
  def check(digests: BodyDigests): Either[S3Error, Unit]

  /** Stages the target's writes into the commit's transaction, once Staging held `live` (the incarnation the upload
    * started in) and set the last segment into the tree `tree` describes: the object's index entry or the part's
    * record, with whatever requirements pin them. Answers what the request answers and the cleanups to queue, which
    * Staging queues in the transaction's one `prepareQueueAll` with the in-flight tombstone's purge. Neither the
    * bucket guard nor a queue is the target's. `now` is the commit's time
    */
  def prepareCommit(live: BucketRecord, tree: TreeData, digests: BodyDigests, now: Long)
                   (using Transaction): Future[(T, List[(CleanupEntry, Long)])]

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

/** The upload of an object or a part larger than one segment (`length > segmentSize`), staged across transactions into
  * `n = ceil(length / segmentSize)` segments, one per transaction, whose pointers go into a DataObjectTKVL kept in a
  * root object of the object's own (`RootObjects`). Segments `0 .. n-2` are full, from the bucket's data allocator;
  * the last holds the rest, from `FinalSegmentAllocator`.
  *
  *  1. **Start**: segment 0, the tree's root holding it, the root object (Tree and Staging keys, from the bucket's
  *     index allocator) and the in-flight entry naming the root object at the write id, under DoesNotExist and
  *     replay safe (the in-flight tree removes keys only through tombstones)
  *  1. **Steps**: segments 1 to `n - 2`, each allocated and set into the tree under DoesNotExist. The tree has one
  *     writer, and its node writes require the node's revision (the pin)
  *  1. **Commit**, once the body ended, its digests are of `length` bytes and `target` accepts them: the bucket held
  *     live, failing NoSuchBucket if it is not the incarnation the upload started in; the last segment set into the
  *     tree; the target's writes (`StagingTarget.prepareCommit`: a PUT's index entry, a part's record); the Staging
  *     key deleted under its revision (the pin, and the root object's only write); the in-flight entry replaced by a
  *     committed tombstone under its revision; and one `prepareQueueAll` of the tombstone's purge and the target's
  *     cleanups
  *
  * A segment's bytes are read from the body before its transaction starts, so a slow client never holds one open,
  * and the next segment's read starts when a transaction is issued: at most two segments are held, one in a
  * transaction and one read ahead. The body is cancelled on every failure.
  *
  * Every transaction retries aborts, collisions and the requirement failures of a race as A3's PUT does, and after
  * TransactionOutcomeUnknown or KeyAlreadyExists (an insert finding the upload's own key) first recognises whether an
  * attempt committed (`WriteRetries.retried`): the start by a settled read of the in-flight entry (this upload's,
  * naming the root object to use), a step by a settled read of its offset in the tree, the commit by
  * `ObjectStore.stagingCommitted` (the Staging key gone). The commit recognised answers what its attempt's target
  * answered, even if the key or the part was overwritten since. A commit whose recognition read fails ends the
  * request ServiceUnavailable, with no cleanup: it may have committed, and A7 finds the Staging key. So does a commit
  * that finds the write retired by the in-flight sweep (`StagedRoot.Retired`), which queued its cleanup. The
  * in-flight entry, the commit's own writes and the failure transaction are `StagedRoot`'s.
  *
  * Any other failure once the start committed runs the failure transaction (`fail`) before the request fails with it.
  * A failure is acted on only once every transaction already issued has settled, since the start's outcome decides
  * whether there is anything to clean: a body read failing while a transaction is in flight waits for it. A start
  * that failed has nothing to clean; one whose recognition read failed may have committed, and its in-flight entry
  * is left to A7
  */
private[amoebas3] final class Staging[T](store: ObjectStore,
                                         gateway: Gateway,
                                         buckets: BucketRegistry,
                                         record: BucketRecord,
                                         body: ByteStream,
                                         length: Long,
                                         digests: Future[BodyDigests],
                                         writeId: UUID,
                                         segmentSize: Int,
                                         target: StagingTarget[T]):
  import Staging.*

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  private val staging = target.stagingState
  private val name = staging.bucket
  private val count: Int = ((length + segmentSize - 1) / segmentSize).toInt
  private val lastOffset: Long = (count - 1).toLong * segmentSize
  private val roots = StagedRoot(store, gateway, writeId)

  /** The root object, once the start committed: what a failure cleans up */
  @volatile private var started: Option[KeyValueObjectPointer] = None

  private def sizeOf(segment: Int): Int =
    if segment < count - 1 then segmentSize
    else (length - lastOffset).toInt

  private def offsetOf(segment: Int): Long = segment.toLong * segmentSize

  private def indexAllocator: Future[ObjectAllocator] =
    client.getAllocator(ObjectAllocatorId(record.indexAllocator.toByteArray))

  /** The upload, run as a live write of the gateway (`Gateway.trackingWrite`) until it ends, its failure transaction
    * included
    */
  def run(): Future[T] = gateway.trackingWrite(writeId)(upload())

  private def upload(): Future[T] =
    val reader = SegmentReader(body)
    val stored =
      for
        first <- reader.read(sizeOf(0))
        (rootObject, second) <- alongside(start(first), reader.read(sizeOf(1)))
        last <- stage(reader, rootObject, 1, second)
        _ <- reader.end()
        received <- digests
        _ =
          if received.length != length then
            throw S3Error.IncompleteBody()
        _ = target.check(received).fold(err => throw err, identity)
        result <- commit(rootObject, last, received)
      yield
        result
    stored.recoverWith:
      case StagedRoot.CommitOutcomeUnreadable(_) | StagedRoot.Retired(_) =>
        body.cancel()
        Future.failed(S3Error.ServiceUnavailable())
      case err => fail(err)

  /** The transaction's result and the read's. A read that fails first is answered only once the transaction
    * settled; a failed transaction is answered at once (the failure cancels the body and so the read)
    */
  private def alongside[A, B](transaction: Future[A], read: Future[B]): Future[(A, B)] =
    transaction.flatMap(a => read.map(a -> _))

  /** Cancels the body and, if the start committed, runs the failure transaction (`StagedRoot.abandon`) queuing
    * FreeObject of the root object, due at once. Never called once the commit may have committed. Fails with `cause`
    * whatever the transaction's outcome: one that cannot commit leaves the in-flight entry to A7
    */
  private def fail(cause: Throwable): Future[Nothing] =
    body.cancel()
    val cleaned = started match
      case None => Future.unit
      case Some(rootObject) =>
        roots.abandon(CleanupEntry(CleanupEntry.Entry.FreeObject(
          CleanupEntry.FreeObject(ByteString.copyFrom(rootObject.toArray)))))
    cleaned.transformWith(_ => Future.failed(cause))

  /** Stages segments `segment` to `count - 2`, `bytes` holding the first of them, and answers the last segment's
    * bytes. Each step's transaction is issued with the next segment's read
    */
  private def stage(reader: SegmentReader, rootObject: KeyValueObjectPointer, segment: Int,
                    bytes: Array[Byte]): Future[Array[Byte]] =
    if segment == count - 1 then
      Future.successful(bytes)
    else
      alongside(step(rootObject, segment, bytes), reader.read(sizeOf(segment + 1))).flatMap: (_, next) =>
        stage(reader, rootObject, segment + 1, next)

  /** The start's transaction: segment 0, the tree, the root object and the in-flight entry. Answers the root object */
  private def start(bytes: Array[Byte]): Future[KeyValueObjectPointer] =
    val state = roots.state(staging)
    WriteRetries.retried(client, "staging.start")(() => roots.startedRoot()): () =>
      client.transact: tx =>
        given Transaction = tx
        for
          data <- store.dataAllocator(record)
          index <- indexAllocator
          segment <- data.allocateDataObject(DataBuffer(bytes))
          root <- Root.create(client, ByteArrayKeyOrdering, roots.nodeAllocator(index),
            Map(RootObjects.offsetKey(0) -> Value(segment.toArray)), TreeKind.DataObjects)
          rootObject <- index.allocateKeyValueObject(Map(
            RootObjects.TreeKey -> Value(root.encode()),
            RootObjects.StagingKey -> Value(state.toByteArray)))
          _ <- roots.prepareStart(InFlightEntries.objectUpload(rootObject))
        yield
          rootObject
    .map: rootObject =>
      started = Some(rootObject)
      store.staged(0)
      rootObject

  /** A staging step's transaction: the segment's allocation and its insert into the tree */
  private def step(rootObject: KeyValueObjectPointer, segment: Int, bytes: Array[Byte]): Future[Unit] =
    val offset = offsetOf(segment)
    val recognise = () => roots.tree(rootObject, settled = true).get(RootObjects.offsetKey(offset)).map(_.map(_ => ()))
    WriteRetries.retried(client, "staging.step")(recognise): () =>
      client.transact: tx =>
        given Transaction = tx
        for
          data <- store.dataAllocator(record)
          pointer <- data.allocateDataObject(DataBuffer(bytes))
          _ <- RootObjects.tree(client, rootObject, None)
            .set(RootObjects.offsetKey(offset), Value(pointer.toArray), requireDoesNotExist = true)
        yield ()
    .map(_ => store.staged(offset))

  /** The commit (`StagedRoot.commit`): the bucket held live, the last segment set into the tree and the target's
    * writes
    */
  private def commit(rootObject: KeyValueObjectPointer, bytes: Array[Byte], digests: BodyDigests): Future[T] =
    val tree = TreeData(ByteString.copyFrom(rootObject.toArray), segmentSize, uniform = true)
    roots.commit(rootObject): now =>
      buckets.prepareGuardLive(name).flatMap: live =>
        // The bucket the upload started in is gone if the name now holds another incarnation: its allocators and
        // the root object staged into it are not the new bucket's
        if Buckets.creationId(live) != Buckets.creationId(record) then
          Future.failed(S3Error.NoSuchBucket(name))
        else
          buckets.answeringGone(name, live):
            for
              data <- store.dataAllocator(live)
              finalSegment <- SameAllocator(data).allocatorFor(bytes.length)
              pointer <- finalSegment.allocateDataObject(DataBuffer(bytes))
              _ <- RootObjects.tree(client, rootObject, None)
                .set(RootObjects.offsetKey(lastOffset), Value(pointer.toArray), requireDoesNotExist = true)
              committed <- target.prepareCommit(live, tree, digests, now)
            yield
              committed
    .map: result =>
      store.staged(lastOffset)
      result
