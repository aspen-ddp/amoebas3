package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.aspen.client.tkvl.DataObjectTKVL
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, Value}

import java.nio.ByteBuffer
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}

private[objects] object SegmentStream:
  /** A segment's place in its object: its offset and size */
  final case class Span(offset: Long, bytes: Int)

  /** Where the segments of a tree lie. `openTree` opens the tree of segments (settled) that maps each segment's offset
    * to its pointer; it is called for each segment's lookup, so that each has a read deadline of its own and a
    * download slower than one deadline is served whole
    */
  sealed trait Layout:
    /** The segment holding byte `at`: its span, and its pointer. A segment the tree lacks fails the pointer, or the
      * span where the span takes the lookup, with `IllegalStateException`
      */
    def locate(at: Long): (Future[Span], Future[DataObjectPointer])

  /** Every segment but the object's last holds `segmentSize` bytes: a segment's span is arithmetic, known before its
    * lookup, so the next segment's lookup does not wait for this one's
    */
  final class Uniform(openTree: () => DataObjectTKVL, segmentSize: Int, objectSize: Long)
                     (using ExecutionContext) extends Layout:
    def locate(at: Long): (Future[Span], Future[DataObjectPointer]) =
      val offset = (at / segmentSize) * segmentSize
      val span = Span(offset, math.min(segmentSize.toLong, objectSize - offset).toInt)
      val pointer = Future.delegate(openTree().get(RootObjects.offsetKey(offset))).map:
        case None => throw new IllegalStateException(s"The tree of segments has no segment at offset $offset")
        case Some(value) => DataObjectPointer(value.bytes)
      (Future.successful(span), pointer)

  /** Segments of any size: the segment holding `at` is the tree's greatest key at or below it, and its size the gap
    * to the next key (to `objectSize` for the last), so a segment's span takes its lookup
    */
  final class NonUniform(openTree: () => DataObjectTKVL, objectSize: Long)(using ExecutionContext) extends Layout:
    def locate(at: Long): (Future[Span], Future[DataObjectPointer]) =
      val located = Future.delegate:
        val tree = openTree()
        tree.getContainingNode(RootObjects.offsetKey(at)).flatMap: node =>
          val entries = node.fold(List.empty[(Key, Value)])(_.entries).map((k, v) => RootObjects.offsetOf(k) -> v)
          val (atOrBelow, above) = entries.partition(_._1 <= at)
          atOrBelow.lastOption match
            case None => Future.failed(new IllegalStateException(s"The tree of segments has no segment holding $at"))
            case Some((offset, value)) =>
              val end = above.headOption match
                case Some((next, _)) => Future.successful(next)
                case None if node.exists(_.link.isEmpty) => Future.successful(objectSize)
                case None => following(tree, offset)
              end.map: end =>
                if end <= at || end - offset > Int.MaxValue then
                  throw new IllegalStateException(s"The segment at offset $offset ends at $end, not past $at")
                (Span(offset, (end - offset).toInt), DataObjectPointer(value.bytes))
      (located.map(_._1), located.map(_._2))

    /** The offset of the first key above `offset`, the object's size when there is none: a walk to the right */
    private def following(tree: DataObjectTKVL, offset: Long): Future[Long] =
      @volatile var found: Option[Key] = None
      def visit(key: Key, value: Value): Future[Unit] =
        found = Some(key)
        Future.unit
      tree.foreachFrom(RootObjects.offsetKey(offset + 1), visit, () => found.isDefined)
        .map(_ => found.fold(objectSize)(RootObjects.offsetOf))

  /** The fetch of one segment's part of the range: the byte it starts at (None: past the range), and its bytes */
  private final case class Fetch(at: Future[Option[Long]], buffer: Future[Option[ByteBuffer]])

/** The bytes `first` to `last` (inclusive) of a segmented object laid out as `initial` says, one buffer per segment,
  * the first and last cut to the range.
  *
  * Reads one segment ahead: when a segment is handed out the next one's lookup and read are issued, so at most two
  * segments are buffered; just after a change of trees (below) the read-ahead dropped may still be in flight beside the
  * new ones. Where the layout needs a segment's lookup to find the next segment, the next lookup follows it. A segment
  * missing from the tree, or of another size than the layout gives it, is an `IllegalStateException`.
  *
  * The object's data may be rewritten into another tree, and the one in use freed. So when the lookup or the read of
  * the segment to hand out fails, `moved` is asked, once for each such failure: a layout it answers is where the
  * stream goes on, at the first byte not yet handed out, wherever in a segment that falls. With `None`, or if `moved`
  * itself fails (its error is then suppressed in the original one), the original failure fails `read()`, and every
  * `read()` after. `moved` must not answer the layout in use again, which would be tried without end.
  *
  * A `read()` issued before the previous one completed fails `IllegalStateException`, without ending the stream; one
  * pending at `cancel()` fails `StreamAborted`. Once cancelled, no further lookup or segment read is issued, and
  * `moved` is not asked
  */
private[objects] final class SegmentStream(store: ObjectStore, initial: SegmentStream.Layout, first: Long, last: Long,
                                           moved: () => Future[Option[SegmentStream.Layout]])
                                          (using ExecutionContext) extends ByteStream:
  import SegmentStream.{Fetch, Span}

  private var layout = initial
  // The start of the next segment to read ahead (None: past the range), and the fetches issued and not yet handed
  // out, in order (None: the end)
  private var next: Future[Option[Long]] = Future.successful(Some(first))
  private var pending = Vector.empty[Fetch]
  // The read the consumer waits for, until it completes
  private var current: Option[Promise[Option[ByteBuffer]]] = None
  private var cancelled = false
  private var failure: Option[Throwable] = None

  def read(): Future[Option[ByteBuffer]] = synchronized:
    if cancelled then
      Future.failed(StreamAborted("Stream cancelled"))
    else if failure.isDefined then
      Future.failed(failure.get)
    else if current.isDefined then
      Future.failed(new IllegalStateException("A read was issued before the previous one completed"))
    else
      val result = Promise[Option[ByteBuffer]]()
      current = Some(result)
      handOutNext(result)
      result.future

  def cancel(): Unit = synchronized:
    cancelled = true
    pending = Vector.empty
    current.foreach(_.tryFailure(StreamAborted("Stream cancelled")))

  /** Reads ahead and completes `result`, the current read, with the first pending fetch. Called under the lock */
  private def handOutNext(result: Promise[Option[ByteBuffer]]): Unit =
    while pending.size < 2 && !next.value.contains(Success(None)) do
      pending = pending :+ fetch()
    pending.headOption match
      case None => complete(result, Success(None))
      case Some(head) =>
        pending = pending.tail
        head.buffer.onComplete:
          case Failure(err) => goOn(result, head, err)
          case outcome => complete(result, outcome)

  private def complete(result: Promise[Option[ByteBuffer]], outcome: Try[Option[ByteBuffer]]): Unit =
    synchronized:
      current = None
      outcome.failed.foreach(err => failure = Some(err))
    result.tryComplete(outcome)

  /** After `failed`, the fetch `result` waits for, failed with `err`: fetches again from where it started in the
    * layout `moved` answers, what was read ahead dropped, or fails `result` with `err`
    */
  private def goOn(result: Promise[Option[ByteBuffer]], failed: Fetch, err: Throwable): Unit =
    unlessCancelled(moved()).onComplete:
      case Success(Some(other)) =>
        synchronized:
          // Cancelled, `cancel()` has failed `result`
          if !cancelled then
            layout = other
            next = failed.at
            pending = Vector.empty
            handOutNext(result)
      case Success(None) => complete(result, Failure(err))
      case Failure(asking) =>
        // An exception cannot suppress itself
        if asking ne err then
          err.addSuppressed(asking)
        complete(result, Failure(err))

  /** The part in the range of the segment after the last one fetched (None past the range), advancing `next`. Never
    * throws: `read()` hands out its failure. Called under the lock
    */
  private def fetch(): Fetch =
    val start = next
    val from = layout
    val located = start.flatMap:
      case None => Future.successful(None)
      case Some(at) => unlessCancelled(Future.successful(Some((at, from.locate(at)))))
    next = located.flatMap:
      case None => Future.successful(None)
      case Some((_, (span, _))) => span.map(s => Some(s.offset + s.bytes).filter(_ <= last))
    val buffer = located.flatMap:
      case None => Future.successful(None)
      case Some((at, (span, pointer))) =>
        for
          s <- span
          p <- pointer
          bytes <- unlessCancelled(cut(s, p, at))
        yield Some(bytes)
    Fetch(start, buffer)

  /** The bytes of the segment `pointer`, which lies at `span`, from byte `at` of the object to the range's end */
  private def cut(span: Span, pointer: DataObjectPointer, at: Long): Future[ByteBuffer] =
    val from = (at - span.offset).toInt
    val until = (math.min(last, span.offset + span.bytes - 1) - span.offset).toInt + 1
    store.readSegment(pointer, from, until - from, span.bytes)

  private def unlessCancelled[T](f: => Future[T]): Future[T] =
    if synchronized(cancelled) then Future.failed(StreamAborted("Stream cancelled")) else Future.delegate(f)
