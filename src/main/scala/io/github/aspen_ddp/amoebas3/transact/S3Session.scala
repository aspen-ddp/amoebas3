package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.asyncs3.auth.CredentialProvider
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.Transaction

import java.time.Instant
import scala.concurrent.{ExecutionContext, Future}

/** What an application does to S3 objects as the account of one access key (`GatewayProcess.as`). `combined` stages it.
  * An application may have any number of sessions, and use one from any thread
  */
final class S3Session private[amoebas3] (credentials: CredentialProvider, accessKeyId: String, combined: Combined):

  /** Judges `changes`, all on the objects as they were before the transaction, and stages them in it, to commit with
    * whatever else the application stages, or not at all. Answers one result for each, in order, which hold once the
    * transaction committed.
    *
    * There are 1 to 100 changes, a key is written by one of them at most, and a transaction has one `prepare`. The
    * caller must wait for the future before it commits: a commit begun earlier may store a part of the changes, which
    * can only be logged. It must begin within a minute, or the transaction is aborted (`CommitTooLate`). What changed
    * by then of all that was judged aborts the commit, but for the rights of the account. A transaction whose changes
    * write nothing needs a pin of the application's.
    *
    * The sources of all copies and moves that are of one segment are read into memory at once, up to 100 of them, and
    * held until the transaction ended.
    *
    * Any failure has aborted the transaction: `ChangeRefused` for a change that a rule refuses, `S3Conflict` if
    * something changed meanwhile, so that the block may run again, InvalidAccessKeyId for a key that is unknown or
    * disabled, InvalidRequest if there are no changes, IllegalStateException for a second `prepare`, and anything else
    * as it came. The futures run on the client's context
    */
  def prepare(changes: Change*)(using tx: Transaction): Future[Vector[ChangeResult]] =
    given ExecutionContext = tx.client.clientContext
    // A caller's array or buffer may change later
    val asked = changes.toVector

    def refusal(index: Int, error: S3Error): Throwable =
      asked.lift(index).fold(error)(new ChangeRefused(index, _, error))

    def steps(): Future[Vector[Step]] =
      credentials.lookup(accessKeyId).map:
        case None => throw S3Error.InvalidAccessKeyId(accessKeyId)
        case Some(key) =>
          Step.of(asked, key.account, Instant.now()) match
            case Left((index, error)) => throw refusal(index, error)
            case Right(steps) => steps

    combined.prepare(() => steps(), refusal).map(prepared => resultsOf(asked, prepared.results))

  /** The results of `changes`, by those of their steps, in order: a `Move` has two */
  private def resultsOf(changes: Vector[Change], results: Vector[Combined.StepResult]): Vector[ChangeResult] =
    val left = results.iterator.map(resultOf)
    changes.map:
      case _: Move =>
        (left.next(), left.next()) match
          case (ChangeResult.Written(info), ChangeResult.Deleted(source)) => ChangeResult.Moved(info, source)
          case other => throw new IllegalStateException(s"A move is answered as $other")
      case _ => left.next()

  private def resultOf(result: Combined.StepResult): ChangeResult = result match
    case Combined.StepResult.Written(info) => ChangeResult.Written(info)
    case Combined.StepResult.Deleted(result) => ChangeResult.Deleted(result)
    case Combined.StepResult.Found(info) => ChangeResult.Found(info)
