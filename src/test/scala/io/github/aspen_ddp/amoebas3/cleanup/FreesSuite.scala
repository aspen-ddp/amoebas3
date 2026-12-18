package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.aspen.PinAudit
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.ObjectPointer
import io.github.aspen_ddp.aspen.common.transaction.RefcountUpdate

import scala.concurrent.Future

class FreesSuite extends AmoebaS3Suite with CleanupFixtures:

  private val Allocation = "test: allocation of objects nothing refers to"

  private def allocate(n: Int): Future[List[ObjectPointer]] =
    for
      service <- newService()
      allocator <- client.getAllocator(service.dataAllocatorId)
      pointers <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe(Allocation)
        Future.traverse((0 until n).toList)(_ => allocator.allocateDataObject())
    yield pointers

  /** The transactions the audit saw that set the refcount to 0 of any of `pointers` */
  private def freeing(audit: PinAudit, pointers: Seq[ObjectPointer]) =
    audit.builtExceptMarks.filter: b =>
      b.description.requirements.exists:
        case r: RefcountUpdate if r.newRefcount.count == 0 => pointers.exists(_.id == r.objectPointer.id)
        case _ => false

  private def allProvenDeleted(pointers: Seq[ObjectPointer]): Future[Boolean] =
    Future.traverse(pointers)(provenDeleted(client, _)).map(_.forall(identity))

  atest("free deletes a data object and a KV object"):
    audited: _ =>
      for
        service <- newService()
        data <- client.getAllocator(service.dataAllocatorId)
        kv <- service.indexAllocator
        pointers <- client.transact: tx =>
          given Transaction = tx
          tx.replaySafe(Allocation)
          for
            d <- data.allocateDataObject()
            k <- kv.allocateKeyValueObject()
          yield List[ObjectPointer](d, k)
        before <- allProvenDeleted(pointers)
        _ <- Frees.free(client, pointers)
        after <- allProvenDeleted(pointers)
      yield
        before shouldBe false
        after shouldBe true

  atest("free of an object already freed does nothing"):
    audited: audit =>
      for
        pointers <- allocate(1)
        _ <- Frees.free(client, pointers)
        _ <- Frees.free(client, pointers)
        freed = freeing(audit, pointers).size
        _ <- Frees.free(client, pointers)
        deleted <- allProvenDeleted(pointers)
      yield
        freed shouldBe 1
        freeing(audit, pointers).size shouldBe freed
        deleted shouldBe true

  atest("free batches"):
    audited: audit =>
      for
        pointers <- allocate(70)
        _ <- Frees.free(client, pointers, batch = 32)
        deleted <- allProvenDeleted(pointers)
      yield
        freeing(audit, pointers).size shouldBe 3
        deleted shouldBe true

  atest("two frees of one object at once both succeed"):
    audited: _ =>
      for
        pointers <- allocate(1)
        _ <- Future.sequence(List(Frees.free(client, pointers), Frees.free(client, pointers)))
        deleted <- allProvenDeleted(pointers)
      yield deleted shouldBe true
