package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.StaleWritePath
import io.github.aspen_ddp.aspen.client.{AspenClient, StopRetrying, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, KeyNotAtRevision}
import io.github.aspen_ddp.aspen.common.objects.KeyAlreadyExists

import scala.concurrent.{ExecutionContext, Future}

/** The retry of a write whose keys only its request writes (the staging of a large PUT, an upload's transactions),
  * or, with `ownKeys = false`, one whose key other requests may write too (an UploadPart: a part number uploaded
  * again)
  */
private[amoebas3] object WriteRetries:
  /** `attempt` until it succeeds, under `client`'s retry strategy. Aborts try again; so do the failures of a write that
    * found its key or tree changed since its read, a collision creating a tree's first node, and a live bucket's tree
    * found gone (StaleWritePath, a stale read), as an abort would. After TransactionOutcomeUnknown or KeyAlreadyExists
    * (which may be the attempt's own insert, replayed: its keys have this one writer), `recognise` comes first: the
    * result of the attempt that committed, or `None` if it did not, and `attempt` runs again. Anything else, a failure
    * of `recognise` included, ends the request. With `ownKeys = false` a KeyAlreadyExists is another writer's insert
    * and tries again as an abort would, recognising only if an attempt ended Unknown
    */
  def retried[T](client: AspenClient, ownKeys: Boolean = true)(recognise: () => Future[Option[T]])
                (attempt: () => Future[T]): Future[T] =
    given ExecutionContext = client.clientContext
    // Whether an attempt since the last recognition may have committed
    @volatile var mayHaveCommitted = false

    def onFailure(err: Throwable): Future[Unit] = err match
      case _: TransactionOutcomeUnknown =>
        mayHaveCommitted = true
        Future.unit
      case _: KeyAlreadyExists =>
        if ownKeys then
          mayHaveCommitted = true
        Future.unit
      case _: TransactionAborted | _: StaleWritePath => Future.unit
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
