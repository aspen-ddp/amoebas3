package io.github.aspen_ddp.amoebas3.credentials

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.accounts.{AccountIds, Accounts}
import io.github.aspen_ddp.amoebas3.codec.AccessKeyRecord
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.amoebas3.tree.RevisionRetry
import io.github.aspen_ddp.asyncs3.auth.{AccountId, Credentials}
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.PutRequirement
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists, ObjectRevision, Value}

import java.nio.charset.StandardCharsets.UTF_8
import java.security.SecureRandom
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** An access key with this id exists already */
case class AccessKeyExists(id: String) extends Exception(s"Access key $id already exists")

/** No access key has this id */
case class NoSuchAccessKey(id: String) extends Exception(s"No access key $id")

/** The change ended TransactionOutcomeUnknown, and what is found now does not tell whether it was made: the key was
  * changed since, or is absent after an add
  */
case class KeyOutcomeUnknown(id: String)
  extends Exception(s"It is not known whether access key $id was changed as asked: the outcome of the change is " +
    "unknown, and what is found now does not tell. Check the key with key-list")

/** What a listing shows of a key: never its secret. `account` is `AccountIds.Unknown` if the record's is malformed */
case class KeySummary(id: String, account: AccountId, enabled: Boolean)

object AccessKeys:
  private val IdAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
  private val SecretAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
  val IdLength = 20
  val SecretLength = 40

  private val random = new SecureRandom()

  /** The account the key `id` belongs to: `AccountIds.Unknown`, logged, if the record's is malformed */
  private[credentials] def account(id: String, record: AccessKeyRecord): AccountId =
    AccountIds.decode(record.accountId, s"access key $id")

  private def randomString(alphabet: String, length: Int): String =
    String(Array.fill(length)(alphabet.charAt(random.nextInt(alphabet.length))))

/** The access keys of a service, in its access-key tree under the key id (UTF-8). Key changes are rare, so every write
  * is pinned by the revision of what it changes: an add by that of the node it inserts into, the others by that of
  * the record as read. A replay of any of them after a later change fails.
  *
  * Each operation builds its tree when it runs: a settled tree's read deadline starts when it is built
  */
class AccessKeys(service: Service, accounts: Accounts):
  import AccessKeys.*

  def this(service: Service) = this(service, new Accounts(service))

  private given ExecutionContext = service.client.clientContext

  private def keyOf(id: String): Key = Key(id.getBytes(UTF_8))

  /** Adds a new key of `account`, with a generated id and secret. Fails as `add` does */
  def create(account: AccountId): Future[Credentials] =
    val credentials = Credentials(randomString(IdAlphabet, IdLength), randomString(SecretAlphabet, SecretLength),
      account)
    add(account, credentials.accessKeyId, credentials.secretAccessKey).map(_ => credentials)

  /** Adds an active key of `account`, failing AccessKeyExists if the id is taken, NoSuchAccount if there is no such
    * account and AccountBeingRemoved while it is being removed. The account is guarded as live
    * (`Accounts.prepareGuardLive`), so that a removal finds every key of it.
    *
    * Pinned by the revision of the node the insert goes into (`prepareSetPinned`), which keeps a replay from bringing
    * back a key removed since.
    *
    * After TransactionOutcomeUnknown a record holding this call's account and secret is its own commit. If there is no
    * key, nothing is tried again, and the call fails KeyOutcomeUnknown: the attempt may have committed and the key been
    * removed since, which leaves no trace, or it may still commit. The node's revision cannot rule that out: another
    * attempt would read the node anew, and require the revision it then has
    */
  def add(account: AccountId, id: String, secret: String): Future[Unit] =
    val record = AccessKeyRecord(secret = secret, createdMillis = System.currentTimeMillis(), disabled = false,
      accountId = AccountIds.encode(account))

    def attempt(): Future[Unit] = service.client.transact: tx =>
      given Transaction = tx
      for
        _ <- accounts.prepareGuardLive(account)
        _ <- service.tree(ServiceTree.AccessKeys, settled = false)
          .prepareSetPinned(keyOf(id), Value(record.toByteArray), PutRequirement.MustNotExist)
          .recover:
            case _: KeyAlreadyExists => throw AccessKeyExists(id)
        _ <- prepared()
      yield ()

    val retry = StopRetrying.collisionRetry()
    val onFailure = RetryCounters.counting("keys.add")(Accounts.retried(retry.onFailure))
    service.client.retryStrategy.retryUntilSuccessful(onFailure):
      if retry.mayHaveCommitted then
        get(id).flatMap:
          case Some(r) if r.secret == secret && r.accountId == record.accountId => Future.unit
          case Some(_) => Future.failed(AccessKeyExists(id))
          case None => Future.failed(KeyOutcomeUnknown(id))
      else
        attempt()

  /** Enables or disables a key, failing NoSuchAccessKey if there is none. A key already in the state is left alone,
    * which is also how a retry recognises its own commit. Pinned by the record's revision as read. Once an attempt
    * ended TransactionOutcomeUnknown, a later one goes by the rule of `RevisionRetry`: another state in a record
    * changed since is KeyOutcomeUnknown
    */
  def setEnabled(id: String, enabled: Boolean): Future[Unit] =
    val retry = new RevisionRetry
    val onFailure = RetryCounters.counting("keys.update")(Accounts.retried(retry.onFailure))
    service.client.retryStrategy.retryUntilSuccessful(onFailure):
      readForWrite(id).flatMap:
        case None => Future.failed(NoSuchAccessKey(id))
        case Some((record, revision)) =>
          if record.disabled == !enabled then
            Future.unit
          else if retry.isOvertaken(revision) then
            Future.failed(KeyOutcomeUnknown(id))
          else
            retry.requiring(revision)
            service.client.transact: tx =>
              given Transaction = tx
              for
                _ <- service.tree(ServiceTree.AccessKeys, settled = false).set(keyOf(id),
                  Value(record.copy(disabled = !enabled).toByteArray), PutRequirement.AtRevision(revision))
                _ <- prepared()
              yield ()

  /** Removes a key, failing NoSuchAccessKey if there is none, except in a retry after TransactionOutcomeUnknown, where
    * an absent key is this call's own commit, and one changed since KeyOutcomeUnknown (`RevisionRetry`): it may be
    * another key, added after that commit. A record that does not parse is removed too. Pinned by the record's revision
    * as read
    */
  def remove(id: String): Future[Unit] =
    val retry = new RevisionRetry
    val onFailure = RetryCounters.counting("keys.remove")(Accounts.retried(retry.onFailure))
    service.client.retryStrategy.retryUntilSuccessful(onFailure):
      read(id).flatMap:
        case None if retry.mayHaveCommitted => Future.unit
        case None => Future.failed(NoSuchAccessKey(id))
        case Some(vs) if retry.isOvertaken(vs.revision) => Future.failed(KeyOutcomeUnknown(id))
        case Some(vs) =>
          retry.requiring(vs.revision)
          service.client.transact: tx =>
            given Transaction = tx
            for
              _ <- service.tree(ServiceTree.AccessKeys, settled = false)
                .prepareUpdates(Nil, Nil, deletesAtRevision = List(keyOf(id) -> vs.revision))
              _ <- prepared()
            yield ()

  /** Removes every key of `account`, for its removal. `guard` is staged in each transaction, and ends the removal with
    * its failure, unless `Accounts.retried` tries that again. A key that is gone, or is another account's by now, is
    * left alone, which is also how a retry recognises its own commit. Pinned by each record's revision as read
    */
  private[amoebas3] def removeAll(account: AccountId, guard: Transaction ?=> Future[Unit]): Future[Unit] =
    def removeOne(id: String): Future[Unit] =
      val onFailure = RetryCounters.counting("keys.remove")(Accounts.retried(StopRetrying.unlessCollision))
      service.client.retryStrategy.retryUntilSuccessful(onFailure):
        readForWrite(id).flatMap:
          case Some((record, revision)) if record.accountId == AccountIds.encode(account) =>
            service.client.transact: tx =>
              given Transaction = tx
              for
                _ <- guard
                _ <- service.tree(ServiceTree.AccessKeys, settled = false)
                  .prepareUpdates(Nil, Nil, deletesAtRevision = List(keyOf(id) -> revision))
              yield ()
          case _ => Future.unit
    list().flatMap: keys =>
      keys.filter(_.account == account).foldLeft(Future.unit): (prior, key) =>
        prior.flatMap(_ => removeOne(key.id))

  /** Every key, in id order, from a settled walk of the tree. A record that does not parse is logged and left out */
  def list(): Future[List[KeySummary]] =
    val found = new ConcurrentLinkedQueue[KeySummary]()
    service.tree(ServiceTree.AccessKeys, deadlinePerRead = true).foreach: (_, key, vs) =>
      val id = new String(key.bytes, UTF_8)
      Try(AccessKeyRecord.parseFrom(vs.value.bytes)) match
        case Success(record) =>
          found.add(KeySummary(id, AccessKeys.account(id, record), enabled = !record.disabled))
        case Failure(err) =>
          scribe.error(s"The record of access key $id is damaged, and left out of listings " +
            s"(key-remove removes it): $err")
      Future.unit
    .map(_ => found.toArray(Array.empty[KeySummary]).toList)

  /** The key's record, from a settled read */
  def get(id: String): Future[Option[AccessKeyRecord]] =
    read(id).map(_.map(vs => AccessKeyRecord.parseFrom(vs.value.bytes)))

  /** Called when a change of one key is prepared, before its transaction commits: a seam for tests */
  private[credentials] def prepared(): Future[Unit] = Future.unit

  /** The key's entry, from a settled read. A seam: tests run code before it */
  private[credentials] def read(id: String): Future[Option[ValueState]] =
    service.tree(ServiceTree.AccessKeys).get(keyOf(id))

  /** The record and its revision, from a settled read: the writer decides on it even where it writes nothing (a key
    * already in the wanted state, an absent one), and no requirement would catch a stale read there. The revision
    * pins the write that follows
    */
  private def readForWrite(id: String): Future[Option[(AccessKeyRecord, ObjectRevision)]] =
    read(id).map:
      _.map(vs => (AccessKeyRecord.parseFrom(vs.value.bytes), vs.revision))
