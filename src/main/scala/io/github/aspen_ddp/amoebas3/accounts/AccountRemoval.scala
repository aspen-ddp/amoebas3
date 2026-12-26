package io.github.aspen_ddp.amoebas3.accounts

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.bucket.BucketRegistry
import io.github.aspen_ddp.amoebas3.codec.AccountRecord
import io.github.aspen_ddp.amoebas3.credentials.AccessKeys
import io.github.aspen_ddp.amoebas3.service.Service
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.PutRequirement
import io.github.aspen_ddp.aspen.common.objects.{ObjectRevision, Value}

import scala.concurrent.{ExecutionContext, Future}

/** Removes accounts of a service that own no bucket, with their keys.
  *
  * 1. The account's record is marked as being removed, or a mark found there is adopted. Adding a key or a bucket
  *    guards the record as live (`Accounts.prepareGuardLive`), so none is added once the mark committed, and what was
  *    added before is there to be read
  * 2. The bucket registry is scanned. If the account owns a bucket, the mark is taken back
  * 3. Else its keys are deleted, one by one, then its two entries together
  *
  * What a scan found holds only while the mark it was made under stands. So the revision of the mark is read before the
  * scan, and every later write requires or guards it: once another removal took the mark back, this one writes nothing
  * more, even if the account was marked again since, but starts over. The process may stop at any point: the mark
  * stays, and the next removal adopts it
  */
class AccountRemoval(service: Service, accounts: Accounts):

  def this(service: Service) = this(service, new Accounts(service))

  private given ExecutionContext = service.client.clientContext

  /** A mark, at the revision it was read at */
  private case class Mark(id: AccountId, record: AccountRecord, revision: ObjectRevision)

  /** The mark is no longer at the revision this removal read: it was taken back, or the account is gone */
  private case class MarkLost() extends Exception("The account's removal was taken back, or finished, by another one")

  /** Removes the account `id`. Fails NoSuchAccount, or AccountOwnsBuckets with the account live. Succeeds if another
    * removal finishes it meanwhile
    */
  def run(id: AccountId): Future[Unit] =
    accounts.read(id).flatMap:
      case None => Future.failed(NoSuchAccount(id.toString))
      case Some(_) => remove(id)

  /** Called after the mark (1), the scan (2) and the deletion of the keys (3): a seam for tests */
  private[accounts] def step(n: Int): Future[Unit] = Future.unit

  /** `run`, once the account was seen: ids are never used again, so one that is gone was removed */
  private def remove(id: AccountId): Future[Unit] =
    mark(id).flatMap:
      case None => Future.unit
      case Some(mark) =>
        val removed =
          for
            _ <- step(1)
            owned <- new BucketRegistry(service).list(id)
            _ <- step(2)
            _ <-
              if owned.nonEmpty then
                unmark(mark, owned.map(_.name))
              else
                removeMarked(mark)
          yield ()
        // Each round takes another removal that took the mark back, and so ended
        removed.recoverWith:
          case MarkLost() => remove(id)

  private def removeMarked(mark: Mark): Future[Unit] =
    for
      _ <- new AccessKeys(service, accounts).removeAll(mark.id, prepareGuardMark(mark))
      _ <- step(3)
      _ <- removeEntries(mark)
    yield ()

  private def retrying[T](site: String)(attempt: => Future[T]): Future[T] =
    service.client.retryStrategy.retryUntilSuccessful(
      RetryCounters.counting(site)(Accounts.retried(StopRetrying.unlessCollision)))(attempt)

  /** Marks the account, unless it is marked, and reads the mark: its revision is what the removal goes on under. None
    * if there is no account. Pinned by the record's revision as read
    */
  private def mark(id: AccountId): Future[Option[Mark]] =
    retrying("accounts.mark"):
      accounts.read(id).flatMap:
        case None => Future.successful(true)
        case Some((record, _)) if record.removing => Future.successful(true)
        case Some((record, revision)) =>
          accounts.transact:
            accounts.writeTree.set(Accounts.recordKey(id), Value(record.withRemoving(true).toByteArray),
              PutRequirement.AtRevision(revision))
          .map(_ => true)
    .flatMap: _ =>
      accounts.read(id).flatMap:
        case None => Future.successful(None)
        case Some((record, revision)) if record.removing => Future.successful(Some(Mark(id, record, revision)))
        // Taken back by another removal since
        case Some(_) => mark(id)

  /** Makes the account live again and fails AccountOwnsBuckets. If the mark is no longer there, it was taken back by
    * this call's own attempt or another removal: a mark there now is another's. An account that is gone was removed by
    * another removal, after the buckets were deleted: that is success. Pinned by the mark's revision
    */
  private def unmark(mark: Mark, buckets: Vector[String]): Future[Unit] =
    retrying("accounts.unmark"):
      accounts.read(mark.id).flatMap:
        case None => Future.successful(false)
        case Some((_, revision)) if revision != mark.revision => Future.successful(true)
        case Some((record, revision)) =>
          accounts.transact:
            accounts.writeTree.set(Accounts.recordKey(mark.id), Value(record.withRemoving(false).toByteArray),
              PutRequirement.AtRevision(revision))
          .map(_ => true)
    .flatMap: live =>
      if live then
        Future.failed(AccountOwnsBuckets(mark.record.name, buckets))
      else
        Future.unit

  /** Guards the mark, at its revision, until the transaction commits. Fails MarkLost if it is no longer there */
  private def prepareGuardMark(mark: Mark)(using Transaction): Future[Unit] =
    accounts.read(mark.id).flatMap:
      case Some((_, revision)) if revision == mark.revision => accounts.prepareGuardAt(mark.id, revision)
      case _ => Future.failed(MarkLost())

  /** Deletes the account's record, at the mark's revision, which is the pin, with the entry of its name. An account
    * that is gone is removed, by this call's own attempt or another removal
    */
  private def removeEntries(mark: Mark): Future[Unit] =
    retrying("accounts.remove"):
      accounts.read(mark.id).flatMap:
        case None => Future.unit
        case Some((_, revision)) if revision != mark.revision => Future.failed(MarkLost())
        case Some((record, revision)) =>
          accounts.nameEntry(mark.id, record).flatMap: name =>
            accounts.transact:
              accounts.writeTree.prepareUpdates(Nil, Nil,
                deletesAtRevision = (Accounts.recordKey(mark.id) -> revision) :: name)
