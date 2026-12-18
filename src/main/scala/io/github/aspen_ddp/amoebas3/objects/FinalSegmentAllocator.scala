package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.aspen.client.ObjectAllocator

import scala.concurrent.Future

/** Chooses the allocator of an object's final segment (A1): the only segment of an object of one segment, the last
  * of a larger one
  */
trait FinalSegmentAllocator:
  /** The allocator for a final segment of `bytes` bytes */
  def allocatorFor(bytes: Int): Future[ObjectAllocator]

/** Every final segment from `allocator`, whatever its size */
final class SameAllocator(allocator: ObjectAllocator) extends FinalSegmentAllocator:
  def allocatorFor(bytes: Int): Future[ObjectAllocator] = Future.successful(allocator)
