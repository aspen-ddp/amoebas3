package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.asyncs3.s3.S3Error

import scala.annotation.tailrec
import scala.concurrent.duration.FiniteDuration

/** A rule refuses `change`, the change `index` (from 0) of a `prepare`, with the error that the HTTP request would be
  * answered. The transaction is aborted. It would be refused again
  */
final class ChangeRefused(val index: Int, val change: Change, val error: S3Error)
  extends Exception(s"Change $index (${ChangeRefused.shown(change)}) is refused: ${error.code}: ${error.getMessage}",
    error)

object ChangeRefused:
  /** What a message says of `change`: not its content */
  private def shown(change: Change): String = change match
    case Put(bucket, key, _, _, _, _, _, _) => s"Put of $bucket/$key"
    case Copy((from, source), (to, key), _, _, _, _, _, _) => s"Copy of $from/$source to $to/$key"
    case Move((from, source), (to, key), _, _, _, _, _) => s"Move of $from/$source to $to/$key"
    case Delete(bucket, key, _, _, _) => s"Delete of $bucket/$key"
    case Require(bucket, key, requirement) => s"Require of $bucket/$key, $requirement"

/** Something that `prepare` read changed before it was done, as an abort of the commit would tell. The transaction is
  * aborted, and its block may be run again
  */
final class S3Conflict(cause: Throwable)
  extends Exception(s"What the changes go by has changed meanwhile: $cause", cause)

object S3Conflict:
  /** Whether `failure` is an S3Conflict, or was caused by one */
  def matches(failure: Throwable): Boolean =
    @tailrec def among(err: Throwable, seen: List[Throwable]): Boolean =
      if err == null || seen.exists(_ eq err) then false
      else if err.isInstanceOf[S3Conflict] then true
      else among(err.getCause, err :: seen)
    among(failure, Nil)

/** The commit did not start within `limit` of `prepare`, by when what that went by is out of date. The transaction is
  * aborted
  */
final class CommitTooLate(limit: FiniteDuration)
  extends Exception(s"The transaction was not committed within $limit of its S3 changes being prepared")
