package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, StaleWritePath}
import io.github.aspen_ddp.aspen.client.{AspenClient, StopRetrying, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, KeyNotAtRevision}
import io.github.aspen_ddp.aspen.common.objects.KeyAlreadyExists

import scala.concurrent.{ExecutionContext, Future}

/** The retry of a write whose keys only its request writes (the staging of a large PUT, an upload's transactions), or
  * whose every writer writes the same content there (repack: two processes may rewrite one object)
  */
private[amoebas3] object WriteRetries:
  /** `attempt` until it succeeds, under `client`'s retry strategy. Aborts try again; so do the failures of a write that
    * found its key or tree changed since its read, a collision creating a tree's first node, a live bucket's tree
    * found gone (StaleWritePath, a stale read), and a bucket's record read before its versioning was set (StaleRecord),
    * as an abort would. After TransactionOutcomeUnknown or KeyAlreadyExists (which may be the attempt's own insert,
    * replayed), `recognise` comes first: the result of the write that committed, or `None` if none did, and `attempt`
    * runs again. Where the keys have one writer, that write is an attempt of this call. Where they have several, as a
    * repack step's offset in the new tree or its switch, it may be another process's: `recognise` must accept
    * either's, so either's must do for the caller, and what this call's own attempt allocated must not matter. Anything
    * else, a failure of `recognise` included, ends the request: a refusal (AccessDenied, of a bucket recreated
    * meanwhile) as ServiceUnavailable if an attempt ever ended so, as what `recognise` reads of a bucket deleted since
    * does not prove that it did not commit
    */
  def retried[T](client: AspenClient, site: String)(recognise: () => Future[Option[T]])
                (attempt: () => Future[T]): Future[T] =
    given ExecutionContext = client.clientContext
    // Whether an attempt since the last recognition may have committed
    @volatile var mayHaveCommitted = false
    // Whether any attempt may have: never cleared
    @volatile var everUncertain = false

    def onFailure(err: Throwable): Future[Unit] = err match
      case _: TransactionOutcomeUnknown | _: KeyAlreadyExists =>
        mayHaveCommitted = true
        everUncertain = true
        Future.unit
      case _: TransactionAborted | _: StaleWritePath => Future.unit
      case _: KeyNotAtRevision | _: InitialNodeAlreadyExists | _: VersionPlan.StaleRecord => Future.unit
      case _ => Future.failed(StopRetrying(err))

    AccessCheck.unlessUncertain(everUncertain):
      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting(site)(onFailure)):
        if mayHaveCommitted then
          recognise().flatMap:
            case Some(result) => Future.successful(result)
            case None =>
              mayHaveCommitted = false
              attempt()
        else
          attempt()
