package io.github.aspen_ddp.amoebas3.credentials

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.codec.AccessKeyRecord
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.amoebas3.tree.FirstNodeRace
import io.github.aspen_ddp.asyncs3.auth.Credentials
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.PutRequirement
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists, ObjectRevision, Value}

import java.nio.charset.StandardCharsets.UTF_8
import java.security.SecureRandom
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.{ExecutionContext, Future}

/** An access key with this id exists already */
case class AccessKeyExists(id: String) extends Exception(s"Access key $id already exists")

/** No access key has this id */
case class NoSuchAccessKey(id: String) extends Exception(s"No access key $id")

object AccessKeys:
  private val IdAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
  private val SecretAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
  val IdLength = 20
  val SecretLength = 40

  private val random = new SecureRandom()

  private def randomString(alphabet: String, length: Int): String =
    String(Array.fill(length)(alphabet.charAt(random.nextInt(alphabet.length))))

/** The access keys of a service, in its access-key tree under the key id (UTF-8). Key changes are rare, so every write
  * is pinned by the revision of what it changes: an add by that of the node it inserts into, the others by that of
  * the record as read. A replay of any of them after a later change fails.
  *
  * Each operation builds its tree when it runs: a settled tree's read deadline starts when it is built
  */
class AccessKeys(service: Service):
  import AccessKeys.*

  private given ExecutionContext = service.client.clientContext

  private def keyOf(id: String): Key = Key(id.getBytes(UTF_8))

  /** Adds a new key with generated credentials */
  def create(): Future[Credentials] =
    val credentials = Credentials(randomString(IdAlphabet, IdLength), randomString(SecretAlphabet, SecretLength))
    add(credentials.accessKeyId, credentials.secretAccessKey).map(_ => credentials)

  /** Adds an active key, failing AccessKeyExists if the id is taken.
    *
    * Pinned by the revision of the node the insert goes into (`prepareSetPinned`), which keeps a replay from bringing
    * back a key removed since. A retry after TransactionOutcomeUnknown accepts a record holding this call's secret as
    * its own commit.
    */
  def add(id: String, secret: String): Future[Unit] =
    val record = AccessKeyRecord(secret = secret, createdMillis = System.currentTimeMillis(), disabled = false)

    def attempt(): Future[Unit] = service.client.transact: tx =>
      given Transaction = tx
      service.tree(ServiceTree.AccessKeys, settled = false)
        .prepareSetPinned(keyOf(id), Value(record.toByteArray), PutRequirement.MustNotExist)
        .recover:
          case _: KeyAlreadyExists => throw AccessKeyExists(id)

    val retry = StopRetrying.collisionRetry()
    val onFailure = RetryCounters.counting("keys.add")(FirstNodeRace.retried(retry.onFailure))
    service.client.retryStrategy.retryUntilSuccessful(onFailure):
      if retry.mayHaveCommitted then
        recognisedAdd(id, secret).flatMap:
          case true => Future.unit
          case false => attempt()
      else
        attempt()

  /** Whether the key `id` holds `secret`: the post-state of an add of them */
  private[credentials] def recognisedAdd(id: String, secret: String): Future[Boolean] =
    get(id).map(_.exists(_.secret == secret))

  /** Enables or disables a key, failing NoSuchAccessKey if there is none. A key already in the state is left alone,
    * which is also how a retry recognises its own commit. Pinned by the record's revision as read
    */
  def setEnabled(id: String, enabled: Boolean): Future[Unit] =
    val retry = StopRetrying.collisionRetry()
    service.client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("keys.update")(retry.onFailure)):
      readForWrite(id).flatMap:
        case None => Future.failed(NoSuchAccessKey(id))
        case Some((record, revision)) =>
          if record.disabled == !enabled then
            Future.unit
          else
            service.client.transact: tx =>
              given Transaction = tx
              service.tree(ServiceTree.AccessKeys, settled = false).set(keyOf(id),
                Value(record.copy(disabled = !enabled).toByteArray), PutRequirement.AtRevision(revision))

  /** Removes a key, failing NoSuchAccessKey if there is none, except in a retry after TransactionOutcomeUnknown, where
    * an absent key is this call's own commit. Pinned by the record's revision as read
    */
  def remove(id: String): Future[Unit] =
    val retry = StopRetrying.collisionRetry()
    service.client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("keys.remove")(retry.onFailure)):
      readForWrite(id).flatMap:
        case None =>
          if retry.mayHaveCommitted then Future.unit else Future.failed(NoSuchAccessKey(id))
        case Some((_, revision)) =>
          service.client.transact: tx =>
            given Transaction = tx
            service.tree(ServiceTree.AccessKeys, settled = false)
              .prepareUpdates(Nil, Nil, deletesAtRevision = List(keyOf(id) -> revision))

  /** Every key's id and whether it is enabled, in id order, from a settled walk of the tree. No secret leaves it */
  def list(): Future[List[(String, Boolean)]] =
    val found = new ConcurrentLinkedQueue[(String, Boolean)]()
    service.tree(ServiceTree.AccessKeys, deadlinePerRead = true).foreach: (_, key, vs) =>
      found.add((new String(key.bytes, UTF_8), !AccessKeyRecord.parseFrom(vs.value.bytes).disabled))
      Future.unit
    .map(_ => found.toArray(Array.empty[(String, Boolean)]).toList)

  /** The key's record, from a settled read */
  def get(id: String): Future[Option[AccessKeyRecord]] =
    service.tree(ServiceTree.AccessKeys).get(keyOf(id)).map(_.map(vs => AccessKeyRecord.parseFrom(vs.value.bytes)))

  /** The record and its revision, from a settled read: the writer decides on it even where it writes nothing (a key
    * already in the wanted state, an absent one), and no requirement would catch a stale read there. The revision
    * pins the write that follows
    */
  private def readForWrite(id: String): Future[Option[(AccessKeyRecord, ObjectRevision)]] =
    service.tree(ServiceTree.AccessKeys).get(keyOf(id)).map:
      _.map(vs => (AccessKeyRecord.parseFrom(vs.value.bytes), vs.revision))
