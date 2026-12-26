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
  * 3. Else the mark is rewritten to say so (`no_buckets`). Such a mark is never taken back: no bucket can be created
  *    while it stands, so the account owns none, and a removal that finds it does not scan
  * 4. The account's keys are deleted, one by one, then its two entries together
  *
  * What a scan found holds only while the mark it was made under stands. So the revision of the mark is read before the
  * scan, and taking it back and rewriting it both require that revision. Of two removals that found different things
  * under one mark, one wins, and the other starts over. So an account is live again with all its keys, or it goes: no
  * key is deleted before the mark can no longer be taken back. The process may stop at any point: the mark stays, and
  * the next removal adopts it
  */
class AccountRemoval(service: Service, accounts: Accounts):

  def this(service: Service) = this(service, new Accounts(service))

  private given ExecutionContext = service.client.clientContext

  /** A mark, at the revision it was read at */
  private case class Mark(id: AccountId, record: AccountRecord, revision: ObjectRevision)

  /** The mark is no longer at the revision this removal read: another one took it back, rewrote it or removed the
    * account
    */
  private case class MarkLost() extends Exception("Another removal of the account changed its mark")

  /** Removes the account `id`. Fails NoSuchAccount, or AccountOwnsBuckets with the account live. Succeeds if another
    * removal finishes it meanwhile
    */
  def run(id: AccountId): Future[Unit] =
    accounts.read(id).flatMap:
      case None => Future.failed(NoSuchAccount(id.toString))
      case Some(_) => remove(id)

  /** Called after the mark (1), the scan (2), the mark's rewrite (3) and the deletion of the keys (4): a seam for
    * tests. A removal that adopts a rewritten mark goes from 1 to 4
    */
  private[accounts] def step(n: Int): Future[Unit] = Future.unit

  /** `run`, once the account was seen: ids are never used again, so one that is gone was removed */
  private def remove(id: AccountId): Future[Unit] =
    mark(id).flatMap:
      case None => Future.unit
      case Some(mark) =>
        val removed =
          for
            _ <- step(1)
            _ <-
              if mark.record.noBuckets then
                removeMarked(mark)
              else
                scan(mark)
          yield ()
        // Each round takes another removal that changed the mark
        removed.recoverWith:
          case MarkLost() => remove(id)

  /** Goes on by whether the account owns a bucket */
  private def scan(mark: Mark): Future[Unit] =
    for
      owned <- new BucketRegistry(service).list(mark.id)
      _ <- step(2)
      _ <-
        if owned.nonEmpty then
          unmark(mark, owned.map(_.name))
        else
          for
            settled <- markNoBuckets(mark)
            _ <- step(3)
            _ <- removeMarked(settled)
          yield ()
    yield ()

  /** Deletes the keys and the account under `mark`, which says that the account owns no bucket */
  private def removeMarked(mark: Mark): Future[Unit] =
    for
      _ <- new AccessKeys(service, accounts).removeAll(mark.id, prepareGuardMark(mark))
      _ <- step(4)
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

  /** Rewrites the mark to say that the account owns no bucket, and reads it. One found saying so was rewritten by this
    * call's own attempt or another removal, and holds as well. Fails MarkLost if `mark` is no longer there. Pinned by
    * its revision
    */
  private def markNoBuckets(mark: Mark): Future[Mark] =
    retrying("accounts.markNoBuckets"):
      accounts.read(mark.id).flatMap:
        case Some((record, revision)) if record.noBuckets =>
          Future.successful(Some(Mark(mark.id, record, revision)))
        case Some((record, revision)) if revision == mark.revision =>
          accounts.transact:
            accounts.writeTree.set(Accounts.recordKey(mark.id), Value(record.withNoBuckets(true).toByteArray),
              PutRequirement.AtRevision(revision))
          .map(_ => None)
        case _ => Future.failed(MarkLost())
    .flatMap:
      case Some(settled) => Future.successful(settled)
      case None => markNoBuckets(mark)

  /** Makes the account live again and fails AccountOwnsBuckets. An account found live was made so by this call's own
    * attempt or another removal. Fails MarkLost if there is another mark, or no account: what this removal found no
    * longer counts. Pinned by the mark's revision
    */
  private def unmark(mark: Mark, buckets: Vector[String]): Future[Unit] =
    retrying("accounts.unmark"):
      accounts.read(mark.id).flatMap:
        case Some((record, _)) if !record.removing => Future.unit
        case Some((record, revision)) if revision == mark.revision =>
          accounts.transact:
            accounts.writeTree.set(Accounts.recordKey(mark.id), Value(record.withRemoving(false).toByteArray),
              PutRequirement.AtRevision(revision))
        case _ => Future.failed(MarkLost())
    .flatMap(_ => Future.failed(AccountOwnsBuckets(mark.record.name, buckets)))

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
