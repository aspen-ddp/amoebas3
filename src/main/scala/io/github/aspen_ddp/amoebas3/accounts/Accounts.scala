package io.github.aspen_ddp.amoebas3.accounts

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.codec.AccountRecord
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.amoebas3.tree.FirstNodeRace
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAbsent, KeyNotAtRevision, TieredKeyValueList, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists, ObjectRevision, Value}

import com.google.protobuf.ByteString

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try}

/** An account of a service. `removing`: its removal has begun, and until it ends no key or bucket is made for it */
case class Account(id: AccountId, name: String, createdMillis: Long, removing: Boolean)

/** No account can have this name */
case class BadAccountName(name: String) extends Exception(s"\"$name\" cannot be an account's name: a name is " +
  "1 to 64 ASCII letters, digits, '.', '_' and '-', and does not have the form of an account id")

/** Another account has the name */
case class AccountExists(name: String) extends Exception(s"An account named $name already exists")

/** No account has this name or id */
case class NoSuchAccount(nameOrId: String) extends Exception(s"No account $nameOrId")

/** The account's removal has begun */
case class AccountBeingRemoved(name: String)
  extends Exception(s"Account $name is being removed. If its removal was interrupted, remove it again")

/** The account cannot be removed while it owns `buckets` */
case class AccountOwnsBuckets(name: String, buckets: Vector[String])
  extends Exception(s"Account $name owns buckets: ${buckets.mkString(", ")}")

/** The rename ended TransactionOutcomeUnknown, and the account's record was changed since: it may have been made, and
  * the account then renamed by another
  */
case class RenameOutcomeUnknown(id: AccountId)
  extends Exception(s"It is not known whether account $id was renamed as asked: the outcome of the change is unknown, " +
    "and the account was changed meanwhile. Check its name with account-list")

object Accounts:
  // The two kinds of entries of the accounts tree, by the first byte of their keys
  private val ById: Byte = 1
  private val ByName: Byte = 2

  private val MaxNameLength = 64

  /** The key of an account's record */
  private[accounts] def recordKey(id: AccountId): Key = Key(ById +: id.bytes)

  /** The key of the entry that leads from an account's name to its id */
  private[accounts] def nameKey(name: String): Key = Key(ByName +: name.getBytes(UTF_8))

  private def allowed(c: Char): Boolean =
    (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-'

  /** Fails BadAccountName unless an account may have the name `name` */
  private def validate(name: String): Future[Unit] =
    val valid = name.nonEmpty && name.length <= MaxNameLength && name.forall(allowed) && AccountId.parse(name).isEmpty
    if valid then
      Future.unit
    else
      Future.failed(BadAccountName(name))

  /** `onFailure`, with what a changed account, or a stale read of one, fails a transaction with tried again too, and
    * the race for a tree's first node (`FirstNodeRace`)
    */
  private[amoebas3] def retried(onFailure: Throwable => Future[Unit]): Throwable => Future[Unit] =
    case _: KeyNotAtRevision | _: KeyNotAbsent => Future.unit
    case err => FirstNodeRace.retried(onFailure)(err)

/** The accounts of a service, in its accounts tree: each has a record under its id, and an entry under its name that
  * leads to the id, written and deleted together. Changes of accounts are rare. `AccountRemoval` removes them.
  *
  * Every decision is made on settled reads
  */
class Accounts(service: Service):
  import Accounts.*

  private val client = service.client

  private given ExecutionContext = client.clientContext

  /** The accounts tree for a transaction's writes */
  private[accounts] def writeTree: TieredKeyValueList = service.tree(ServiceTree.Accounts, settled = false)

  /** Creates the account `name` with a new id. Fails BadAccountName or AccountExists */
  def create(name: String): Future[Account] = create(name, AccountId.random())

  /** `create` with the id `id`, which no account may have had.
    *
    * Neither insert is a pin, and the two may share a node, so `prepareSetPinned` cannot make them. The transaction is
    * pinned by the service's root object: it rewrites the tree's root there when it makes the tree's first node, and
    * otherwise bumps the object's version. This serializes creates. A retry after TransactionOutcomeUnknown accepts a
    * record under this call's id as its own commit
    */
  private[amoebas3] def create(name: String, id: AccountId): Future[Account] =
    val account = Account(id, name, System.currentTimeMillis(), removing = false)
    val record = AccountRecord(name = name, createdMillis = account.createdMillis)
    val retry = StopRetrying.collisionRetry()

    def attempt(): Future[Unit] =
      transact: tx ?=>
        for
          root <- client.read(service.root)
          _ <- writeTree.prepareUpdates(List(
            TKVLInsert(recordKey(id), Value(record.toByteArray), requireDoesNotExist = true),
            TKVLInsert(nameKey(name), Value(id.bytes), requireDoesNotExist = true)), Nil)
        yield
          if !tx.updates(service.root) then
            tx.bumpVersion(service.root, root.revision)
      .recoverWith:
        case _: KeyAlreadyExists =>
          read(id).flatMap:
            case Some(_) if retry.mayHaveCommitted => Future.unit
            case Some(_) => Future.failed(AccountExists(name))
            case None => nameHeld(name, id)

    validate(name).flatMap: _ =>
      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("accounts.create")(retried(retry.onFailure))):
        if retry.mayHaveCommitted then
          read(id).flatMap:
            case Some(_) => Future.unit
            case None => attempt()
        else
          attempt()
    .map(_ => account)

  /** The account of the name or id `nameOrId`. Fails NoSuchAccount */
  def find(nameOrId: String): Future[Account] =
    val id = AccountId.parse(nameOrId) match
      case Some(id) => Future.successful(Some(id))
      case None => readName(nameOrId).map(_.map(_._1))
    id.flatMap:
      case None => Future.failed(NoSuchAccount(nameOrId))
      case Some(id) =>
        read(id).map:
          case None => throw NoSuchAccount(nameOrId)
          case Some((record, _)) => account(id, record)

  /** Every account, in name order. A record that does not parse is logged and left out */
  def list(): Future[List[Account]] =
    val found = new ConcurrentLinkedQueue[Account]()
    service.tree(ServiceTree.Accounts, deadlinePerRead = true)
      .foreachInRange(Key(Array(ById)), Key(Array(ByName)), (_, key, vs) =>
        val id = AccountIds.decode(ByteString.copyFrom(key.bytes.drop(1)), "an account's record")
        Try(AccountRecord.parseFrom(vs.value.bytes)) match
          case Success(record) => found.add(account(id, record))
          case Failure(err) => scribe.error(s"The record of account $id is damaged, and left out of listings: $err")
        Future.unit)
      .map(_ => found.asScala.toList.sortBy(_.name))

  /** Gives the account `id` the name `newName`, freeing the one it has. Fails BadAccountName, NoSuchAccount,
    * AccountExists, AccountBeingRemoved or RenameOutcomeUnknown.
    *
    * Pinned by the record's revision as read. An account that has the name already is left alone, which is also how a
    * retry recognises its own commit.
    *
    * Once an attempt ended TransactionOutcomeUnknown, a later one that finds another name tries again only while the
    * record is at the revision that attempt required: it has not committed then, and only one of the two can. Anything
    * else is RenameOutcomeUnknown, as writing again could undo a rename made after this one
    */
  def rename(id: AccountId, newName: String): Future[Unit] =
    // The revision of the record that the latest attempt requires
    @volatile var required: Option[ObjectRevision] = None
    // What an attempt that ended TransactionOutcomeUnknown required. Never cleared: the attempt may commit as long as
    // the record is at this revision, and later attempts, which are made only then, require the same
    @volatile var uncertain: Option[ObjectRevision] = None

    def onFailure(err: Throwable): Future[Unit] =
      if err.isInstanceOf[TransactionOutcomeUnknown] then
        uncertain = required
      StopRetrying.unlessCollision(err)

    validate(newName).flatMap: _ =>
      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("accounts.rename")(retried(onFailure))):
        read(id).flatMap:
          case None => Future.failed(NoSuchAccount(id.toString))
          case Some((record, _)) if record.name == newName => Future.unit
          case Some((_, revision)) if uncertain.exists(_ != revision) => Future.failed(RenameOutcomeUnknown(id))
          case Some((record, _)) if record.removing => Future.failed(AccountBeingRemoved(record.name))
          case Some((record, revision)) =>
            required = Some(revision)
            for
              old <- nameEntry(id, record)
              _ <- transact:
                writeTree.prepareUpdates(List(
                  TKVLInsert(recordKey(id), Value(record.withName(newName).toByteArray),
                    requiredRevision = Some(revision)),
                  TKVLInsert(nameKey(newName), Value(id.bytes), requireDoesNotExist = true)), Nil,
                  deletesAtRevision = old)
              .recoverWith:
                case _: KeyAlreadyExists => nameHeld(newName, id)
            yield ()

  /** Holds the account `id` live until the transaction commits: a shared guard on its record at the revision read, so
    * what is made for one account at once does not collide, and a removal marking the account before the commit aborts
    * the transaction, as any change of the record does. Fails NoSuchAccount or AccountBeingRemoved. Not a pin. A
    * caller retries what `Accounts.retried` does
    */
  def prepareGuardLive(id: AccountId)(using Transaction): Future[Unit] =
    read(id).flatMap:
      case None => Future.failed(NoSuchAccount(id.toString))
      case Some((record, _)) if record.removing => Future.failed(AccountBeingRemoved(record.name))
      case Some((_, revision)) => prepareGuardAt(id, revision)

  /** Holds the account's record at `revision` until the transaction commits. Shared, and not a pin */
  private[accounts] def prepareGuardAt(id: AccountId, revision: ObjectRevision)(using Transaction): Future[Unit] =
    writeTree.prepareGuardKeys(List(recordKey(id) -> revision), Nil)

  /** The account's record and its revision */
  private[accounts] def read(id: AccountId): Future[Option[(AccountRecord, ObjectRevision)]] =
    service.tree(ServiceTree.Accounts).get(recordKey(id)).map:
      _.map(vs => (AccountRecord.parseFrom(vs.value.bytes), vs.revision))

  /** The entry of the name that `record`, the account `id`'s, holds, at its revision, to be deleted with or by a
    * change of the record. Nothing if the entry is not there, or leads to another account: it is damaged, and stays
    */
  private[accounts] def nameEntry(id: AccountId, record: AccountRecord): Future[List[(Key, ObjectRevision)]] =
    readName(record.name).map: found =>
      found.collect { case (holder, revision) if holder == id => nameKey(record.name) -> revision }.toList

  /** One transaction of the accounts' writes */
  private[accounts] def transact(prepare: Transaction ?=> Future[Unit]): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      prepare.flatMap(_ => prepared())

  /** Called when a transaction of `transact` is prepared, before it is committed: a seam for tests */
  private[accounts] def prepared(): Future[Unit] = Future.unit

  /** The id the name `name` leads to, and the entry's revision */
  private def readName(name: String): Future[Option[(AccountId, ObjectRevision)]] =
    service.tree(ServiceTree.Accounts).get(nameKey(name)).map:
      _.map(vs => (AccountIds.decode(ByteString.copyFrom(vs.value.bytes), s"the account name $name"), vs.revision))

  /** The failure of an attempt to give `id` the name `name`, which an ordinary read found held: AccountExists if a
    * settled one finds that another account has it, else one that is tried again
    */
  private def nameHeld(name: String, id: AccountId): Future[Nothing] =
    readName(name).flatMap:
      case Some((holder, _)) if holder != id => Future.failed(AccountExists(name))
      case _ => Future.failed(KeyNotAbsent(nameKey(name)))

  private def account(id: AccountId, record: AccountRecord): Account =
    Account(id, record.name, record.createdMillis, record.removing)
