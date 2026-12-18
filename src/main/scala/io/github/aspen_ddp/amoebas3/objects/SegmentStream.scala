package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.asyncs3.http.{ByteStream, StreamAborted}
import io.github.aspen_ddp.aspen.client.tkvl.DataObjectTKVL
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

import java.nio.ByteBuffer
import scala.concurrent.{ExecutionContext, Future, Promise}

/** The bytes `first` to `last` (inclusive) of a segmented object of `objectSize` bytes, one buffer per segment, the
  * first and last cut to the range. `openTree` opens the tree of segments (settled) that maps each segment's offset to
  * its pointer; it is called for each segment's lookup, so that each has a read deadline of its own and a download
  * slower than one deadline is served whole. Every segment but the object's last holds `segmentSize` bytes.
  *
  * Reads one segment ahead: when a segment is handed out the next one's lookup and read are issued, so at most two
  * segments are buffered. A segment missing from the tree, or of another size than the object's layout gives it, fails
  * `read()` with `IllegalStateException`, and so does every `read()` after. A `read()` issued before the previous
  * one completed fails `IllegalStateException`, without ending the stream; one pending at `cancel()` fails
  * `StreamAborted`
  */
private[objects] final class SegmentStream(store: ObjectStore, openTree: () => DataObjectTKVL, segmentSize: Int,
                                           objectSize: Long, first: Long, last: Long)
                                          (using ExecutionContext) extends ByteStream:
  private val lastOffset = (last / segmentSize) * segmentSize

  // The offset of the next segment to read ahead, and the reads issued and not yet handed out, in order
  private var nextOffset = (first / segmentSize) * segmentSize
  private var pending = Vector.empty[Future[ByteBuffer]]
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
      while pending.size < 2 && nextOffset <= lastOffset do
        pending = pending :+ fetch(nextOffset)
        nextOffset += segmentSize
      pending.headOption match
        case None => Future.successful(None)
        case Some(buffer) =>
          pending = pending.tail
          val result = Promise[Option[ByteBuffer]]()
          current = Some(result)
          buffer.onComplete: outcome =>
            synchronized:
              if current.contains(result) then
                current = None
              outcome.failed.foreach(err => if failure.isEmpty then failure = Some(err))
            result.tryComplete(outcome.map(Some(_)))
          result.future

  def cancel(): Unit = synchronized:
    cancelled = true
    pending = Vector.empty
    current.foreach(_.tryFailure(StreamAborted("Stream cancelled")))

  /** The part of the segment at `offset` that lies in the range. Never throws: `read()` hands out its failure */
  private def fetch(offset: Long): Future[ByteBuffer] =
    Future.delegate:
      val bytes = math.min(segmentSize.toLong, objectSize - offset).toInt
      val from = (math.max(first, offset) - offset).toInt
      val until = (math.min(last, offset + bytes - 1) - offset).toInt + 1
      openTree().get(RootObjects.offsetKey(offset)).flatMap:
        case None =>
          Future.failed(new IllegalStateException(s"The tree of segments has no segment at offset $offset"))
        case Some(value) => store.readSegment(DataObjectPointer(value.bytes), from, until - from, bytes)
