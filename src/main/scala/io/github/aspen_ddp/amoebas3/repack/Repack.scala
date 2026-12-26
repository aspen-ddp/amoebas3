package io.github.aspen_ddp.amoebas3.repack

import io.github.aspen_ddp.amoebas3.cleanup.QueueEntry
import io.github.aspen_ddp.amoebas3.codec.{CleanupEntry, RepackEntry}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.{ObjectStore, Rewrite, RootInfo, RootObjects, SameAllocator, SegmentReader,
  TreeSlot, WriteRetries}
import io.github.aspen_ddp.amoebas3.tree.PerReadSettledReader
import io.github.aspen_ddp.aspen.client.{InvalidObject, ObjectAllocatorId, ObjectReader, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{DataObjectTKVL, Root, TreeKind}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Insert, Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.DoesNotExist

import com.google.protobuf.ByteString

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}
import scala.util.control.{NoStackTrace, NonFatal}

private[amoebas3] object Repack:
  /** How a rewrite ended */
  enum Outcome:
    /** The object's data is in full segments: `after` of them, where the replaced tree had `before` */
    case Rewritten(before: Int, after: Int)

    /** Nothing is left to do: the rewrite was cancelled, or another process finished it */
    case Gone

  /** The waiting list entry is no longer as the rewrite read it */
  private case object Cancelled extends Exception("The rewrite's entry has left the waiting list")
    with NoStackTrace

  /** At or above every segment key, as an offset is below 2^63 */
  private val HighestKey = Key(Array.fill[Byte](8)(-1))

  /** What a waiting list entry says: the root object, the object's size, and the allocators of its bucket. Anything
    * that does not parse is `IllegalStateException`
    */
  private final case class Work(rootObject: KeyValueObjectPointer, size: Long, index: ObjectAllocatorId,
                                data: ObjectAllocatorId)

  private object Work:
    def parse(bytes: Array[Byte]): Work =
      try
        val entry = RepackEntry.parseFrom(bytes)
        Work(KeyValueObjectPointer(entry.rootObject.toByteArray), entry.size,
          ObjectAllocatorId(entry.indexAllocator.toByteArray), ObjectAllocatorId(entry.dataAllocator.toByteArray))
      catch case NonFatal(e) => throw new IllegalStateException("A waiting list entry does not parse", e)

/** The rewrite of objects whose data wastes slots into full segments, one waiting list entry at a time.
  *
  *  1. **Steps**: the live tree's bytes, read through the stream that serves downloads, go into new segments of the
  *     object's segment size, the last holding the rest. One transaction each allocates a segment and puts its pointer
  *     under its offset, which it requires absent, in the tree of the root object's second slot; the first creates
  *     that tree. Later ones are pinned by the tree's node; the first is replay safe
  *  1. **Switch**: one transaction makes the second slot the live one, removes the rewrite key and the waiting list
  *     entry, each under its revision (pins), and queues `FreeReplacedTree`, due after the gateway's
  *     `dataGracePeriod`, which takes over the reference the entry held. The count does not change
  *
  * Steps are made in offset order, so the second tree's highest key tells where a rewrite that was interrupted, at any
  * point, goes on. Every transaction requires the waiting list entry unchanged: once a `FreeObject` cancelled the
  * rewrite, removing the entry, nothing more is written, and what the second slot holds is freed with the object. Two
  * processes may rewrite one entry at once: each segment is written, and the switch made, by one of them.
  *
  * Until the switch the object is as it was; a rewrite that fails leaves the entry, to be run again. It holds the
  * segment being written and what its source stream reads ahead of it
  */
private[amoebas3] class Repack(gateway: Gateway, store: ObjectStore):
  import Repack.*

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** Rewrites the object `entry`, of the gateway's waiting list, names. Fails if the data cannot be read or written, or
    * the entry does not parse; `Gone` instead if the entry has left the list
    */
  def run(entry: QueueEntry): Future[Outcome] =
    Future.delegate(rewrite(entry, Work.parse(entry.bytes))).recoverWith: err =>
      isListed(entry).transform:
        case Success(false) => Success(Outcome.Gone)
        case _ => Failure(err)

  /** Called once the transaction that writes the segment at `offset` is staged, before it is sent. A seam: tests stop
    * the rewrite, or race it, here
    */
  private[repack] def stepPrepared(offset: Long): Future[Unit] = Future.unit

  /** Called once the switch is staged, before it is sent. A seam, as `stepPrepared` */
  private[repack] def switchPrepared(): Future[Unit] = Future.unit

  private def rewrite(entry: QueueEntry, work: Work): Future[Outcome] =
    isListed(entry).flatMap: listed =>
      if !listed then
        Future.successful(Outcome.Gone)
      else
        readRoot(work).map(Some(_))
          .recover:
            case err: InvalidObject if err.provesDeletion => None
          .flatMap:
            case None => remove(entry).map(_ => Outcome.Gone)
            // The switch committed, and removed the entry with it
            case Some(root) if root.live == TreeSlot.Second => Future.successful(Outcome.Gone)
            case Some(root) => rewrite(entry, work, root)

  private def rewrite(entry: QueueEntry, work: Work, root: RootInfo): Future[Outcome] =
    // Without it the rewrite was cancelled since the entry was read, which `run` finds
    val held = root.rewrite.getOrElse:
      throw new IllegalStateException(s"Root object ${work.rootObject.id} waits to be rewritten without a rewrite key")
    for
      from <- resumeOffset(work, root)
      _ <- copy(entry, work, root, from)
      before <- segmentsIn(work, TreeSlot.First)
      after <- segmentsIn(work, TreeSlot.Second)
      _ <- switch(entry, work, root, held)
    yield
      Outcome.Rewritten(before, after)

  /** Whether `entry` is in the waiting list as it was read, by a settled read */
  private def isListed(entry: QueueEntry): Future[Boolean] =
    gateway.waiting().get(entry.key).map(_.exists(_.revision == entry.revision))

  /** Fails `Cancelled` unless `isListed(entry)`: what each attempt of a transaction asks first, as a requirement of the
    * entry that can never hold again would be retried without end
    */
  private def requireListed(entry: QueueEntry): Future[Unit] =
    isListed(entry).map: listed =>
      if !listed then
        throw Cancelled

  /** Removes the entry of an object that is gone */
  private def remove(entry: QueueEntry): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      prepareRemove(entry)

  /** Stages the removal of `entry` from the waiting list, under its revision (a pin) */
  private def prepareRemove(entry: QueueEntry)(using Transaction): Future[Unit] =
    gateway.waiting(settled = false).prepareUpdates(Nil, Nil, deletesAtRevision = List(entry.key -> entry.revision))

  private def settledReader: ObjectReader = client.settledReaderBy(gateway.service.readDeadline.fromNow)

  private def readRoot(work: Work): Future[RootInfo] = RootObjects.read(client, work.rootObject, settledReader)

  /** The new tree, which the first step creates: read settled, or for writes with the client */
  private def newTree(work: Work, settled: Boolean): DataObjectTKVL =
    RootObjects.tree(client, work.rootObject, Option.when(settled)(settledReader), TreeSlot.Second)

  /** The offset of the first segment not yet written: only the last segment is short, so it is a segment after the
    * highest one written
    */
  private def resumeOffset(work: Work, root: RootInfo): Future[Long] =
    if !root.hasSecond then
      Future.successful(0L)
    else
      newTree(work, settled = true).getContainingNode(HighestKey).map: node =>
        node.flatMap(_.entries.lastOption) match
          case Some((key, _)) => RootObjects.offsetOf(key) + root.segmentSize
          case None =>
            throw new IllegalStateException(s"The second tree of root object ${work.rootObject.id} is empty")

  /** Writes the object's bytes from `from` on into the new tree, one segment after the other */
  private def copy(entry: QueueEntry, work: Work, root: RootInfo, from: Long): Future[Unit] =
    if from >= work.size then
      Future.unit
    else
      val stream = store.segmentStream(work.rootObject, root, work.size, from, work.size - 1)
      val reader = SegmentReader(stream)
      def copyFrom(offset: Long): Future[Unit] =
        if offset >= work.size then
          Future.unit
        else
          val length = math.min(root.segmentSize.toLong, work.size - offset).toInt
          // The next segment is read only once this one is written: one is held at a time
          reader.read(length)
            .flatMap(bytes => step(entry, work, offset, bytes))
            .flatMap(_ => copyFrom(offset + length))
      copyFrom(from).andThen:
        case Failure(_) => stream.cancel()

  /** Writes `bytes` as the new tree's segment at `offset`, unless another process did */
  private def step(entry: QueueEntry, work: Work, offset: Long, bytes: Array[Byte]): Future[Unit] =
    def isWritten: Future[Boolean] =
      // The transaction that creates the tree writes its first segment
      if offset == 0 then readRoot(work).map(_.hasSecond)
      else newTree(work, settled = true).get(RootObjects.offsetKey(offset)).map(_.isDefined)

    WriteRetries.retried(client, "repack.step")(() => isWritten.map(Option.when(_)(()))): () =>
      for
        _ <- requireListed(entry)
        written <- isWritten
        _ <- if written then Future.unit else write(entry, work, offset, bytes)
      yield ()

  /** A step's transaction */
  private def write(entry: QueueEntry, work: Work, offset: Long, bytes: Array[Byte]): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      for
        data <- client.getAllocator(work.data)
        allocator <-
          if offset + bytes.length == work.size then SameAllocator(data).allocatorFor(bytes.length)
          else Future.successful(data)
        segment <- allocator.allocateDataObject(DataBuffer(bytes))
        pointer = Value(segment.toArray)
        _ <-
          if offset == 0 then prepareNewTree(work, pointer)
          else newTree(work, settled = false).set(RootObjects.offsetKey(offset), pointer, requireDoesNotExist = true)
        _ <- gateway.waiting(settled = false).prepareGuardKeys(List(entry.key -> entry.revision), Nil)
        _ <- stepPrepared(offset)
      yield ()

  /** Stages the new tree, holding the first segment, into the root object's second slot */
  private def prepareNewTree(work: Work, first: Value)(using tx: Transaction): Future[Unit] =
    tx.replaySafe("the second slot, once written, is never removed")
    for
      index <- client.getAllocator(work.index)
      tree <- Root.create(client, ByteArrayKeyOrdering,
        RootObjects.nodeAllocator(client, index, store.segmentTreeNodeSize),
        Map(RootObjects.offsetKey(0) -> first), TreeKind.DataObjects)
    yield
      tx.update(work.rootObject, None, None, List(DoesNotExist(RootObjects.SecondTreeKey)),
        List(Insert(RootObjects.SecondTreeKey, tree.encode())))

  /** How many segments the tree in `slot` has, by a settled walk, each read with its own deadline */
  private def segmentsIn(work: Work, slot: TreeSlot): Future[Int] =
    RootObjects.tree(client, work.rootObject, Some(PerReadSettledReader(client, gateway.service.readDeadline)), slot)
      .foldLeft(0)((n, segments) => n + segments.size)

  /** The switch, `root` and `rewrite` being the root object and its rewrite key as read at the start: only the switch
    * and a cancel, which both remove the entry, change them
    */
  private def switch(entry: QueueEntry, work: Work, root: RootInfo, rewrite: Rewrite): Future[Unit] =
    def isSwitched: Future[Boolean] = readRoot(work).map(_.live == TreeSlot.Second)
    WriteRetries.retried(client, "repack.switch")(() => isSwitched.map(Option.when(_)(()))): () =>
      requireListed(entry).flatMap: _ =>
        client.transact: tx =>
          given Transaction = tx
          RootObjects.prepareSwitch(work.rootObject, root, rewrite)
          val free = CleanupEntry(CleanupEntry.Entry.FreeReplacedTree(
            CleanupEntry.FreeReplacedTree(ByteString.copyFrom(work.rootObject.toArray))))
          for
            _ <- prepareRemove(entry)
            _ <- gateway.prepareQueue(free, System.currentTimeMillis() + gateway.config.dataGracePeriod.toMillis)
            _ <- switchPrepared()
          yield ()
