package io.github.aspen_ddp.amoebas3.accounts

import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.codec.AccountRecord
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDescription, TransactionId}

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.FiniteDuration

/** What the suites of accounts share */
trait AccountFixtures:
  this: AmoebaS3Suite =>

  /** An Unknown outcome for a transaction never sent */
  protected def unknown(): TransactionOutcomeUnknown =
    TransactionOutcomeUnknown(TransactionDescription(TransactionId(UUID.randomUUID()), HLCTimestamp.now, radicle, 0,
      Nil, Nil, primaryObjectIDA = Replication(3, 2), poolIDAMap = Map.empty))

  /** Accounts of `service` whose first `count` writes fail Unknown, never sent, after `beforeFailure` */
  protected class UnsentAccounts(service: Service, count: Int = 1,
                                 beforeFailure: () => Future[Any] = () => Future.unit) extends Accounts(service):
    val prepares = new AtomicInteger
    override private[accounts] def prepared(): Future[Unit] =
      if prepares.incrementAndGet() <= count then
        beforeFailure().flatMap(_ => Future.failed(unknown()))
      else
        Future.unit

  /** Accounts of `service` that run `atRead(n)` before the n-th read of a record, and `atPrepare(n)` once the n-th
    * transaction of their writes is prepared, before it commits
    */
  protected class SeamAccounts(service: Service,
                               atPrepare: PartialFunction[Int, Future[Any]] = PartialFunction.empty,
                               atRead: PartialFunction[Int, Future[Any]] = PartialFunction.empty)
    extends Accounts(service):
    val prepares = new AtomicInteger
    val reads = new AtomicInteger
    override private[accounts] def prepared(): Future[Unit] =
      atPrepare.applyOrElse(prepares.incrementAndGet(), _ => Future.unit).map(_ => ())
    override private[accounts] def read(id: AccountId): Future[Option[(AccountRecord, ObjectRevision)]] =
      atRead.applyOrElse(reads.incrementAndGet(), _ => Future.unit).flatMap(_ => super.read(id))

  /** Accounts of `service` that run `between` once the first guard of an account is staged, before its transaction
    * commits
    */
  protected class RacedAccounts(service: Service, between: () => Future[Any]) extends Accounts(service):
    val guards = new AtomicInteger
    override def prepareGuardLive(id: AccountId)(using Transaction): Future[Unit] =
      super.prepareGuardLive(id).flatMap: _ =>
        if guards.incrementAndGet() == 1 then between().map(_ => ()) else Future.unit

  /** A removal that waits `delay` after each of its steps */
  protected class SlowRemoval(service: Service, delay: FiniteDuration) extends AccountRemoval(service):
    override private[accounts] def step(n: Int): Future[Unit] = client.after(delay)

  /** Marks the account as a removal does, and leaves it so */
  protected def mark(service: Service, id: AccountId): Future[Unit] =
    val interrupted = new AccountRemoval(service):
      override private[accounts] def step(n: Int): Future[Unit] = Future.failed(Interrupted(n))
    recoverToExceptionIf[Interrupted](interrupted.run(id)).map(_ => ())

  /** How many entries the accounts tree holds: two for each account */
  protected def entries(service: Service): Future[Int] =
    service.tree(ServiceTree.Accounts).foldLeft(0)((n, contents) => n + contents.size)

/** A removal stopped after its step `n` */
case class Interrupted(n: Int) extends Exception
