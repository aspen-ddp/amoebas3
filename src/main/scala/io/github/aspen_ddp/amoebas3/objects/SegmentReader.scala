package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.asyncs3.http.ByteStream
import io.github.aspen_ddp.asyncs3.s3.S3Error

import java.nio.ByteBuffer
import scala.concurrent.{ExecutionContext, Future}

/** Reads a body in segments of exact sizes, carrying the bytes of a buffer past a segment's end into the next. One
  * read at a time: a segment's read starts only once the previous one completed
  */
private[amoebas3] final class SegmentReader(body: ByteStream)(using ExecutionContext):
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
