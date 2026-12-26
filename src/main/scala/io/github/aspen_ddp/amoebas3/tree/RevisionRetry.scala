package io.github.aspen_ddp.amoebas3.tree

import io.github.aspen_ddp.aspen.client.{StopRetrying, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import scala.concurrent.Future

/** What one call's retry of a change of an existing entry, each attempt pinned by the revision it read the entry at,
  * may still do once an attempt ended TransactionOutcomeUnknown. Each attempt reads the entry (settled), and
  *
  * 1. succeeds if it finds the entry as the call leaves it
  * 2. else fails if `isOvertaken`: the uncertain attempt may have committed and the entry been changed again since, and
  *    writing once more could undo that change, which came after this call's
  * 3. else says what it requires (`requiring`), and writes. The uncertain attempt has not committed, though it still
  *    may: of the two, which require one revision, only one can
  */
private[amoebas3] final class RevisionRetry:
  // What the latest attempt requires
  @volatile private var required: Option[ObjectRevision] = None
  // What an attempt that ended TransactionOutcomeUnknown required. Never cleared: the attempt may commit as long as the
  // entry is at this revision, and later attempts, which are made only then, require the same
  @volatile private var uncertain: Option[ObjectRevision] = None

  /** Whether an attempt ended TransactionOutcomeUnknown */
  def mayHaveCommitted: Boolean = uncertain.isDefined

  /** Whether an attempt may have committed, and the entry, now at `revision`, was changed since that attempt read it */
  def isOvertaken(revision: ObjectRevision): Boolean = uncertain.exists(_ != revision)

  /** The attempt about to be made requires the entry at `revision` */
  def requiring(revision: ObjectRevision): Unit =
    required = Some(revision)

  /** `StopRetrying.unlessCollision`, remembering an attempt whose outcome is unknown */
  def onFailure(err: Throwable): Future[Unit] =
    if err.isInstanceOf[TransactionOutcomeUnknown] then
      uncertain = required
    StopRetrying.unlessCollision(err)
