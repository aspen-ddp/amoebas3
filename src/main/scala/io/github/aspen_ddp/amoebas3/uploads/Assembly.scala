package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, CleanupEntry, PartRecord, StagingState, TreeData}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, InFlightEntries}
import io.github.aspen_ddp.amoebas3.objects.{RootObjects, StagedRoot, WriteRetries}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.ObjectInfo
import io.github.aspen_ddp.aspen.client.{ObjectAllocatorId, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{Root, TKVLInsert, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyValueObjectPointer, Value}

import com.google.protobuf.ByteString

import java.util.UUID
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** CompleteMultipartUpload's build of the object's tree of segments from its listed parts' own segments: a staged
  * write (`StagedRoot`) that stores no data. `parts` are the listed parts' records, each with its object offset; the
  * tree is keyed by object offset, each part's segments at its offset plus their own offsets in the part (a part's
  * one `segment` at 0, a staged part's from the keys of its tree). A part's pointers are read as the build reaches
  * them (a settled walk of its tree, each read with its own deadline), at most `uploads.assemblyBatch` at a time.
  *
  *  1. **Start**: one transaction allocating the root object (Tree and Staging keys, the Staging state naming the
  *     upload, from the bucket's index allocator), the tree's root holding the first batch of pointers, and the
  *     in-flight entry of kind `Assembly` at `writeId` (DoesNotExist, replay safe)
  *  1. **Steps**: each further batch set into the tree under DoesNotExist, one transaction each. The tree has one
  *     writer, and its node writes require the node's revision (the pin)
  *  1. **Commit**: `StagedRoot.commit`, around the caller's writes (Complete's commit)
  *
  * Retries as `Staging`'s: the start recognised by the in-flight entry, a step by its first offset in the tree, the
  * commit by the Staging key gone. The tree is `uniform` when every listed part but the last is a multiple of the
  * bucket's segment size.
  *
  * Any failure once the start committed, the commit known not to have, runs the failure transaction
  * (`StagedRoot.abandon`) queuing `FreeTree` of the root object, due at once: its nodes and the root object, never
  * the segments, which are still the parts'. The request then fails with the original error. A commit whose
  * outcome cannot be read fails ServiceUnavailable with no cleanup, leaving the in-flight entry to A7; so does one
  * that finds the assembly retired by the in-flight sweep (`StagedRoot.Retired`), which queued its cleanup
  */
private[uploads] final class Assembly(uploads: Uploads,
                                      gateway: Gateway,
                                      name: String,
                                      key: String,
                                      record: BucketRecord,
                                      parts: Vector[(Long, PartRecord)],
                                      writeId: UUID,
                                      uploadId: UUID):
  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  private val roots = StagedRoot(uploads.objects, gateway, writeId)

  /** The root object, once the start committed: what a failure cleans up */
  @volatile private var started: Option[KeyValueObjectPointer] = None

  /** Builds the tree and commits it with `commit`'s writes, staged into the commit's transaction given the tree and
    * the commit's time: they answer the object's info and the cleanups to queue in the transaction's one
    * `prepareQueueAll`
    */
  def run(commit: (TreeData, Long) => Transaction ?=> Future[(ObjectInfo, List[(CleanupEntry, Long)])])
      : Future[ObjectInfo] =
    gateway.trackingWrite(writeId)(build(commit))

  /** `run`'s build, a live write of the gateway (`Gateway.trackingWrite`) until it ends, its failure transaction
    * included
    */
  private def build(commit: (TreeData, Long) => Transaction ?=> Future[(ObjectInfo, List[(CleanupEntry, Long)])])
      : Future[ObjectInfo] =
    val pointers = Pointers(uploads.assemblyBatch)
    val built =
      for
        segmentSize <- uploads.objects.segmentSize(record)
        first <- pointers.next()
        rootObject <- start(first)
        _ <- steps(rootObject, pointers)
        uniform = parts.dropRight(1).forall(_._2.size % segmentSize == 0)
        tree = TreeData(ByteString.copyFrom(rootObject.toArray), segmentSize, uniform)
        info <- roots.commit(rootObject)(now => commit(tree, now))
      yield
        info
    built.recoverWith:
      case StagedRoot.CommitOutcomeUnreadable(_) | StagedRoot.Retired(_) =>
        Future.failed(S3Error.ServiceUnavailable())
      case err => fail(err)

  /** If the start committed, the failure transaction queuing FreeTree of the root object; then fails with `cause`,
    * whatever the transaction's outcome
    */
  private def fail(cause: Throwable): Future[Nothing] =
    val cleaned = started match
      case None => Future.unit
      case Some(rootObject) =>
        roots.abandon(CleanupEntry(CleanupEntry.Entry.FreeTree(
          CleanupEntry.FreeTree(ByteString.copyFrom(rootObject.toArray)))))
    cleaned.transformWith(_ => Future.failed(cause))

  /** The start's transaction: the root object, the tree holding `first` and the in-flight entry. Answers the root
    * object
    */
  private def start(first: Vector[(Long, Value)]): Future[KeyValueObjectPointer] =
    val state = roots.state(StagingState(bucket = name, creationId = record.creationId, key = key,
      uploadId = UploadKeys.render(uploadId)))
    WriteRetries.retried(client, "assembly.start")(() => roots.startedRoot()): () =>
      client.transact: tx =>
        given Transaction = tx
        for
          index <- client.getAllocator(ObjectAllocatorId(record.indexAllocator.toByteArray))
          root <- Root.create(client, ByteArrayKeyOrdering, roots.nodeAllocator(index),
            first.map((offset, pointer) => RootObjects.offsetKey(offset) -> pointer).toMap, TreeKind.DataObjects)
          rootObject <- index.allocateKeyValueObject(Map(
            RootObjects.TreeKey -> Value(root.encode()),
            RootObjects.StagingKey -> Value(state.toByteArray)))
          _ <- roots.prepareStart(InFlightEntries.assembly(rootObject))
        yield
          rootObject
    .map: rootObject =>
      started = Some(rootObject)
      rootObject

  /** The steps, one per batch, until the parts' pointers run out */
  private def steps(rootObject: KeyValueObjectPointer, pointers: Pointers): Future[Unit] =
    pointers.next().flatMap: batch =>
      if batch.isEmpty then
        Future.unit
      else
        step(rootObject, batch).flatMap(_ => steps(rootObject, pointers))

  /** A step's transaction: `batch` set into the tree, each under DoesNotExist. Recognised by its first offset */
  private def step(rootObject: KeyValueObjectPointer, batch: Vector[(Long, Value)]): Future[Unit] =
    val first = RootObjects.offsetKey(batch.head._1)
    val recognise = () => roots.tree(rootObject, settled = true).get(first).map(_.map(_ => ()))
    WriteRetries.retried(client, "assembly.step")(recognise): () =>
      client.transact: tx =>
        given Transaction = tx
        val inserts = batch.toList.map: (offset, pointer) =>
          TKVLInsert(RootObjects.offsetKey(offset), pointer, requireDoesNotExist = true)
        roots.tree(rootObject, settled = false).prepareUpdates(inserts, Nil)

  /** The listed parts' segment pointers in object order, `batch` at a time, each with its object offset. Read only
    * as the build asks for them: a staged part's tree is walked from where the previous batch ended. Used by one
    * build at a time, each call once the previous one completed
    */
  private final class Pointers(batch: Int):
    // The part the next pointer comes from, and the offset within it to read a staged part's tree from
    private var part = 0
    private var from = 0L

    /** The next batch; empty once every part's pointers were given */
    def next(): Future[Vector[(Long, Value)]] =
      val found = ArrayBuffer.empty[(Long, Value)]
      def fill(): Future[Vector[(Long, Value)]] =
        if found.size >= batch || part >= parts.size then
          Future.successful(found.toVector)
        else
          val (at, record) = parts(part)
          record.data match
            case PartRecord.Data.Segment(pointer) =>
              found += at -> Value(pointer.toByteArray)
              part += 1
              fill()
            case PartRecord.Data.Tree(rootObject) =>
              val wanted = batch - found.size
              walk(KeyValueObjectPointer(rootObject.toByteArray), record.size, wanted).flatMap: segments =>
                found ++= segments.map((offset, pointer) => (at + offset) -> pointer)
                if segments.size < wanted then
                  part += 1
                  from = 0
                else
                  from = segments.last._1 + 1
                fill()
            case PartRecord.Data.Empty =>
              part += 1
              fill()
      fill()

    /** Up to `wanted` segments of the staged part whose tree is in `rootObject`, from `from`: (offset in the part,
      * pointer), from a settled walk. A key that is not an offset within the part's `size` is IllegalStateException
      */
    private def walk(rootObject: KeyValueObjectPointer, size: Long,
                     wanted: Int): Future[Vector[(Long, Value)]] =
      val segments = ArrayBuffer.empty[(Long, Value)]
      // The walk logs and skips a callback's failure, so the callback keeps it for after the walk
      @volatile var unreadable: Option[Throwable] = None
      def visit(key: Key, pointer: Value): Future[Unit] =
        Try(RootObjects.offsetOf(key)) match
          case Success(offset) if offset >= 0 && offset < size => segments += offset -> pointer
          case Success(offset) =>
            unreadable = Some(new IllegalStateException(
              s"A segment of part tree ${rootObject.id} is at $offset, beyond the part's $size bytes"))
          case Failure(err) => unreadable = Some(err)
        Future.unit
      RootObjects.tree(client, rootObject, Some(roots.walkReader))
        .foreachFrom(RootObjects.offsetKey(from), visit, () => segments.size >= wanted || unreadable.isDefined)
        .map: _ =>
          unreadable.foreach(err => throw err)
          segments.toVector
