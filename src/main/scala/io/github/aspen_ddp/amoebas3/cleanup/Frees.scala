package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.aspen.client.{AbortAfterCommit, AspenClient, InvalidObject, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{ObjectPointer, ObjectRefcount}

import scala.concurrent.{ExecutionContext, Future}

/** The idempotent free of Aspen objects: the building block of the cleanup handlers */
private[amoebas3] object Frees:
  /** How many objects one free transaction holds: one refcount update each, well within the transaction size limits */
  val Batch: Int = 32

  /** Reads each of `pointers`' metadata and stages, in the transaction, the setting of its refcount to 0 under the
    * refcount as read. An object whose read fails `InvalidObject(provesDeletion = true)` is already freed and stages
    * nothing; any other read failure fails the future. Answers how many objects it staged. A pointer repeated is
    * staged once
    */
  def prepareFree(client: AspenClient, pointers: Seq[ObjectPointer])(using tx: Transaction): Future[Int] =
    given ExecutionContext = client.clientContext
    val distinct = pointers.distinctBy(_.id).toList
    Future.traverse(distinct): p =>
      client.readMetadata(p).map(Some(_)).recover:
        case err: InvalidObject if err.provesDeletion => None
    .map: states =>
      val live = states.flatten
      live.foreach: state =>
        tx.setRefcount(state.pointer, state.refcount, ObjectRefcount(state.refcount.updateSerial + 1, 0))
      live.size

  /** Frees `pointers`, `batch` of them to a transaction, each batch committed only if it staged something. A batch
    * that collides (another free, or another change of an object's refcount) or whose outcome is unknown is read and
    * tried again, as an object it freed reads as freed. Any other failure (a read failing without proof of deletion,
    * a timeout) is not retried: it fails the future, and the batches before it stay freed
    */
  def free(client: AspenClient, pointers: Seq[ObjectPointer], batch: Int = Batch): Future[Unit] =
    given ExecutionContext = client.clientContext
    pointers.grouped(batch).foldLeft(Future.unit): (done, group) =>
      done.flatMap: _ =>
        client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("frees.free")(StopRetrying.unlessCollision)):
          val tx = client.newTransaction()
          prepareFree(client, group)(using tx).flatMap: staged =>
            if staged == 0 then
              tx.abort(new IllegalStateException("nothing to free"))
              Future.unit
            else
              tx.commit().map(_ => ())
          .recoverWith: err =>
            // Once commit has begun the transaction cannot abort; the failure stays the commit's own
            try tx.abort(err) catch case _: AbortAfterCommit => ()
            Future.failed(err)
