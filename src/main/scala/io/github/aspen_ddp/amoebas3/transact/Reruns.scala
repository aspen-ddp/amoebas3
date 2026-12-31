package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.aspen.client.{AbortAfterCommit, AspenClient, ConflictingRequirements,
  ExponentialBackoffRetryStrategy, StopRetrying, Transaction, TransactionAborted}

import scala.concurrent.duration.{Deadline, DurationInt, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future}

private[amoebas3] object Reruns:
  /** The longest wait before an attempt, in milliseconds. Not a minute, as the client's own strategy has it: most
    * conflicts are found by `prepare`, before Aspen has a transaction to abort, after which alone its waits stay short
    */
  private val MaxWaitMillis = 256

/** Runs a block, each time in a new transaction, until one commits, or fails otherwise than by a conflict, or `limit`
  * has passed: no attempt begins after that. A conflict is a commit that aborts, or an S3Conflict. No attempt follows
  * one whose transaction may have committed
  */
private[amoebas3] final class Reruns(client: AspenClient, limit: FiniteDuration = 10.seconds):
  private given ExecutionContext = client.clientContext

  private val strategy = new ExponentialBackoffRetryStrategy(client, backoffLimit = Reruns.MaxWaitMillis)

  /** What `body` answers in the attempt that commits, or the failure of the last attempt */
  def transact[T](body: Transaction => Future[T]): Future[T] =
    val deadline = limit.fromNow
    @volatile var last = Option.empty[Throwable]

    def failed(failure: Throwable): Future[Unit] =
      if deadline.isOverdue() || !isConflict(failure) then
        throw StopRetrying(failure)
      last = Some(failure)
      Future.unit

    strategy.retryUntilSuccessful(failed):
      last match
        // It passed during the wait
        case Some(failure) if deadline.isOverdue() => Future.failed(StopRetrying(failure))
        case _ => attempt(body)

  private def isConflict(failure: Throwable): Boolean =
    failure.isInstanceOf[TransactionAborted] || S3Conflict.matches(failure)

  /** One transaction. Fails with a StopRetrying for a failure of `body` once the commit had begun, as a `body` may
    * begin it itself, whatever failure it is
    */
  private def attempt[T](body: Transaction => Future[T]): Future[T] =
    val tx = client.newTransaction()
    Future.delegate(body(tx)).recoverWith:
      case failure =>
        // The reason of an earlier abort stays the transaction's, but it is the block's failure that is judged
        try
          tx.abort(failure)
          Future.failed(failure)
        catch case _: AbortAfterCommit => Future.failed(StopRetrying(failure))
    .flatMap: result =>
      tx.commit().map(_ => result).recoverWith:
        // Two guards, or a guard and an update, by reads of different times, found only as they are put together
        case err: ConflictingRequirements => Future.failed(S3Conflict(err))
