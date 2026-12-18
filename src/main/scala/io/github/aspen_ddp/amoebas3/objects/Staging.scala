package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{BucketRegistry, Buckets}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, InFlightEntry, IndexValue, StagingState,
  TreeData}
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
import scala.util.{Failure, Success}

object Staging:
  /** The commit's outcome could not be established: it may have committed, so nothing may be cleaned up */
  private final case class CommitOutcomeUnreadable(cause: Throwable)
    extends Exception("The outcome of a large PUT's commit could not be read", cause)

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
  * Every transaction retries aborts, collisions and the requirement failures of a race as A3's PUT does, and after
  * TransactionOutcomeUnknown or KeyAlreadyExists (an insert finding the upload's own key) first recognises whether an
  * attempt committed (`retried`): the start by a settled read
  * of the in-flight entry (this upload's, naming the root object to use), a step by a settled read of its offset in
  * the tree, the commit by `ObjectStore.stagingCommitted` (the Staging key gone). The commit recognised answers the
  * info its attempt computed, even if the key was overwritten since. A commit whose recognition read fails ends the
  * request ServiceUnavailable, with no cleanup: it may have committed, and A7 finds the Staging key.
  *
  * Any other failure once the start committed runs the failure transaction (`fail`) before the request fails with it.
  * A failure is acted on only once every transaction already issued has settled, since the start's outcome decides
  * whether there is anything to clean: a body read failing while a transaction is in flight waits for it. A start
  * that failed has nothing to clean; one whose recognition read failed may have committed, and its in-flight entry
  * is left to A7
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

  /** The root object, once the start committed: what a failure cleans up */
  @volatile private var started: Option[KeyValueObjectPointer] = None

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
        (rootObject, second) <- alongside(start(first), reader.read(sizeOf(1)))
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
      case CommitOutcomeUnreadable(_) =>
        request.body.cancel()
        Future.failed(S3Error.ServiceUnavailable())
      case err => fail(err)

  /** The transaction's result and the read's. A read that fails first is answered only once the transaction
    * settled; a failed transaction is answered at once (the failure cancels the body and so the read)
    */
  private def alongside[A, B](transaction: Future[A], read: Future[B]): Future[(A, B)] =
    transaction.flatMap(a => read.map(a -> _))

  /** Cancels the body and, if the start committed, runs the failure transaction: the in-flight entry tombstoned
    * (`committed = false`) under its revision as read (settled; the pin, which a commit's tombstone would fail), its
    * purge queued, and FreeObject of the root object queued due at once (no reader can have seen it). Never called
    * once the commit may have committed. Fails with `cause` whatever the transaction's outcome: one that cannot
    * commit leaves the in-flight entry to A7. Its own Unknown is recognised by the failure's tombstone
    */
  private def fail(cause: Throwable): Future[Nothing] =
    request.body.cancel()
    val cleaned = started match
      case None => Future.unit
      case Some(rootObject) =>
        def held(): Future[Option[(InFlightEntry, ObjectRevision)]] =
          gateway.inFlight().get(inFlightKey).map(_.map(vs => InFlightEntries.parse(vs.value.bytes) -> vs.revision))
        def failedTombstone(entry: InFlightEntry): Boolean = entry.value.tombstone.exists(!_.committed)
        val recognise = () => held().map(_.collect { case (entry, _) if failedTombstone(entry) => () })
        retried(recognise): () =>
          held().flatMap:
            case Some((InFlightEntry(InFlightEntry.Value.Object(_), _), revision)) =>
              client.transact: tx =>
                given Transaction = tx
                val now = System.currentTimeMillis()
                val tombstone = Value(InFlightEntries.tombstone(now, committed = false).toByteArray)
                val freeObject = CleanupEntry(CleanupEntry.Entry.FreeObject(
                  CleanupEntry.FreeObject(ByteString.copyFrom(rootObject.toArray))))
                for
                  _ <- gateway.inFlight(settled = false)
                    .prepareUpdates(List(TKVLInsert(inFlightKey, tombstone, requiredRevision = Some(revision))), Nil)
                  _ <- gateway.prepareQueueAll(List(
                    InFlightEntries.purge(gateway.id, writeId) -> (now + IndexEntries.TombstonePurgeDelay.toMillis),
                    freeObject -> now))
                yield ()
            case other =>
              Future.failed(new IllegalStateException(s"The in-flight entry of failed upload $writeId is $other"))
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
    val staging = StagingState(
      bucket = name,
      creationId = record.creationId,
      key = request.key,
      writeId = ByteString.copyFrom(uuid2byte(writeId)),
      gatewayId = ByteString.copyFrom(uuid2byte(gateway.id)),
      startedMillis = System.currentTimeMillis())
    // This upload's in-flight entry names the root object of the start that committed
    val recognise = () =>
      gateway.inFlight().get(inFlightKey).map:
        _.map(vs => InFlightEntries.parse(vs.value.bytes).value) match
          case None => None
          case Some(InFlightEntry.Value.Object(upload)) => Some(KeyValueObjectPointer(upload.rootObject.toByteArray))
          case Some(other) =>
            throw new IllegalStateException(s"The in-flight entry of upload $writeId is $other before its start")
    retried(recognise): () =>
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
      started = Some(rootObject)
      store.staged(0)
      rootObject

  /** A staging step's transaction: the segment's allocation and its insert into the tree */
  private def step(rootObject: KeyValueObjectPointer, segment: Int, bytes: Array[Byte]): Future[Unit] =
    val offset = offsetOf(segment)
    val recognise = () =>
      RootObjects.tree(client, rootObject, Some(client.settledReaderBy(store.readDeadline.fromNow)))
        .get(RootObjects.offsetKey(offset)).map(_.map(_ => ()))
    retried(recognise): () =>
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
    // The info of the latest attempt's entry: what a commit recognised answers
    @volatile var attempted: Option[ObjectInfo] = None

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
              info = IndexEntries.info(request.key, entry)
              _ = attempted = Some(info)
            yield
              info
          written.recoverWith:
            case _: HostEntryGone =>
              buckets.whyGone(name, Buckets.creationId(live)).flatMap: why =>
                Future.failed(why.getOrElse(ObjectStore.StaleWritePath()))

    for
      stagingRevision <- client.settledReaderBy(store.readDeadline.fromNow).read(rootObject).map:
        _.contents.get(RootObjects.StagingKey).map(_.revision).getOrElse:
          throw new IllegalStateException(s"Root object ${rootObject.id} of a staging upload holds no Staging key")
      inFlightRevision <- gateway.inFlight().get(inFlightKey).map:
        _.map(_.revision).getOrElse:
          throw new IllegalStateException(s"The in-flight entry of upload $writeId is gone before its commit")
      recognise = () =>
        store.stagingCommitted(rootObject, stagingRevision).transform:
          case Success(true) =>
            attempted match
              case Some(info) => Success(Some(info))
              case None =>
                Failure(CommitOutcomeUnreadable(new IllegalStateException("A commit committed with no attempt")))
          case Success(false) => Success(None)
          case Failure(err) => Failure(CommitOutcomeUnreadable(err))
      info <- retried(recognise)(() => attempt(stagingRevision, inFlightRevision))
    yield
      store.staged(lastOffset)
      info

  /** `attempt` until it succeeds. Aborts try again; so do the failures of a write that found the tree changed since
    * its read, a collision creating a tree's first node, and a live bucket's tree found gone (a stale read), as an
    * abort would. After TransactionOutcomeUnknown or KeyAlreadyExists (which may be the attempt's own write),
    * `recognise` comes first: the result of the attempt that committed, or `None` if it did not, and `attempt` runs
    * again. Anything else, a failure of `recognise` included, ends the PUT
    */
  private def retried[T](recognise: () => Future[Option[T]])(attempt: () => Future[T]): Future[T] =
    // Whether an attempt since the last recognition ended TransactionOutcomeUnknown: it may have committed
    @volatile var mayHaveCommitted = false

    def onFailure(err: Throwable): Future[Unit] = err match
      case _: TransactionOutcomeUnknown =>
        mayHaveCommitted = true
        Future.unit
      // A key found where an insert required none may be the attempt's own write, as a replay after an Unknown
      // outcome finds it: an upload's keys have this one writer, so recognition decides
      case _: KeyAlreadyExists =>
        mayHaveCommitted = true
        Future.unit
      case _: TransactionAborted | _: ObjectStore.StaleWritePath => Future.unit
      case _: KeyNotAtRevision | _: InitialNodeAlreadyExists => Future.unit
      case _ => Future.failed(StopRetrying(err))

    client.retryStrategy.retryUntilSuccessful(onFailure):
      if mayHaveCommitted then
        recognise().flatMap:
          case Some(result) => Future.successful(result)
          case None =>
            mayHaveCommitted = false
            attempt()
      else
        attempt()
