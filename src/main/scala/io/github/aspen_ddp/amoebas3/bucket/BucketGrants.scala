package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.accounts.{AccountIds, Accounts}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.storage.{BucketAccess, Permission}
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{ObjectRevision, Value}

import com.google.protobuf.ByteString

import scala.concurrent.{ExecutionContext, Future}

/** The account owns the bucket, and so has every right to it */
case class GrantToOwner(bucket: String)
  extends Exception(s"The account owns bucket $bucket: it has every right there, which no grant changes")

/** The bucket's record has no room for another grant */
case class TooManyGrants(bucket: String)
  extends Exception(s"Bucket $bucket has no room for the grant: a bucket takes at most ${BucketGrants.MaxGrants} " +
    "grants, and fewer if the service's metadata pool or allocation group takes only small objects")

/** The bucket's deletion has begun */
case class BucketBeingDeleted(bucket: String) extends Exception(s"Bucket $bucket is being deleted")

/** The bucket's state cannot be read, so nothing can tell that it is not being deleted. DeleteBucket marks over such a
  * state, and `bucket-delete-damaged` refuses the bucket: its owner can empty and delete it
  */
case class BucketStateDamaged(bucket: String)
  extends Exception(s"The state of bucket $bucket is damaged or lost, so its grants cannot be changed. " +
    "Its owner can still empty and delete it over S3")

/** The change ended TransactionOutcomeUnknown, and the bucket's record was changed since: it may have been made, and
  * then changed by another
  */
case class GrantOutcomeUnknown(bucket: String)
  extends Exception(s"It is not known whether the grants of bucket $bucket were changed as asked: the outcome of the " +
    "change is unknown, and the bucket was changed meanwhile. Check them with grant-list")

object BucketGrants:
  /** The most grants a bucket takes. Fewer where the service's trees have small nodes (`BucketGrants.set`) */
  val MaxGrants = 100

/** The rights that accounts have in buckets they do not own, in the buckets' records. Requests read them there
  * (`Buckets.access`), so a change decides every request that starts after it. For an administrator: nothing here is
  * checked against a caller
  */
class BucketGrants(service: Service):
  import BucketGrants.*

  private val client = service.client
  private val buckets = new BucketRegistry(service)

  private given ExecutionContext = client.clientContext

  /** Gives `account` exactly `rights` in `bucket`, in place of those it has; none revokes them. Whether there is such
    * an account is the caller's to find out. Fails NoBucketRecord, GrantToOwner, BucketBeingDeleted,
    * BucketStateDamaged, GrantOutcomeUnknown, or TooManyGrants if a grant added or enlarged leaves the bucket with more
    * than `MaxGrants`, or a record larger than half a node of the bucket registry.
    *
    * One transaction guards the bucket's state live and rewrites the record at the revision read (settled), its pin. A
    * root split of the bucket's trees, or another grant, rewrites the same record: the later one tries again on what
    * the other wrote. A bucket recreated under the name while this runs is another one, and is not changed:
    * NoBucketRecord.
    *
    * Once an attempt ended TransactionOutcomeUnknown, every later one is judged by what it reads: the rights as wanted
    * are success; the record still at the revision that attempt required, that it has not committed, and trying again
    * is safe, as both require that revision and only one can commit; anything else is GrantOutcomeUnknown, as writing
    * again could undo a change made after this one. A root split alone can cause it
    *
    * Grants whose account id is malformed give nothing, and nobody could revoke them: a change drops them
    */
  def set(bucket: String, account: AccountId, rights: Set[Permission]): Future[Unit] =
    // The revision of the record that the latest attempt requires
    @volatile var required: Option[ObjectRevision] = None
    // What an attempt that ended TransactionOutcomeUnknown required. Never cleared: the attempt may commit as long as
    // the record is at this revision, and later attempts, which are made only then, require the same
    @volatile var uncertain: Option[ObjectRevision] = None
    // The creation id of the bucket the first attempt found
    @volatile var incarnation: Option[ByteString] = None

    def onFailure(err: Throwable): Future[Unit] =
      if err.isInstanceOf[TransactionOutcomeUnknown] then
        uncertain = required
      StopRetrying.unlessCollision(err)

    client.retryStrategy.retryUntilSuccessful(
        RetryCounters.counting("bucket.grant")(Accounts.retried(onFailure))):
      read(bucket).flatMap:
        case Some((record, revision)) if incarnation.forall(_ == record.creationId) =>
          incarnation = Some(record.creationId)
          val access = Buckets.access(bucket, record)
          if access.owner == account then
            Future.failed(GrantToOwner(bucket))
          else if uncertain.isDefined && access.grants.getOrElse(account, Set.empty) == rights then
            Future.unit
          else if uncertain.exists(_ != revision) then
            Future.failed(GrantOutcomeUnknown(bucket))
          else
            required = Some(revision)
            rewrite(bucket, record, revision, account, rights)
        case _ =>
          Future.failed(NoBucketRecord(bucket))

  /** Who has access to `bucket`, to be shown: a malformed owner is `AccountIds.Unknown`. Fails NoBucketRecord */
  def list(bucket: String): Future[BucketAccess] =
    buckets.getUnchecked(bucket).map:
      case None => throw NoBucketRecord(bucket)
      case Some(record) =>
        val access = Buckets.access(bucket, record)
        BucketAccess(Buckets.owner(bucket, record), access.grants.filter((_, rights) => rights.nonEmpty))

  /** Called when a change is prepared, before its transaction commits: a seam for tests */
  private[bucket] def prepared(): Future[Unit] = Future.unit

  /** The bucket's record and its revision, from a settled read. A seam: tests run code before it */
  private[bucket] def read(bucket: String): Future[Option[(BucketRecord, ObjectRevision)]] =
    buckets.recordRead(bucket)
    service.tree(ServiceTree.Buckets).get(Buckets.registryKey(bucket)).map:
      _.map(vs => (BucketRecord.parseFrom(vs.value.bytes), vs.revision))

  /** The transaction of `set`, on the record as read at `revision` */
  private def rewrite(bucket: String, record: BucketRecord, revision: ObjectRevision, account: AccountId,
                      rights: Set[Permission]): Future[Unit] =
    val id = AccountIds.encode(account)
    val (sound, malformed) = record.grants.partition(g => AccountIds.isKnown(g.accountId))
    val grant = Option.when(rights.nonEmpty):
      BucketRecord.Grant(id, read = rights(Permission.Read), write = rights(Permission.Write))
    val others = sound.filter(_.accountId != id)
    val changed = record.withGrants(others ++ grant)
    val adds = grant.isDefined && others.size == sound.size

    for
      _ <-
        if adds || changed.serializedSize > record.serializedSize then
          checkRoom(bucket, changed)
        else
          Future.unit
      _ <- client.transact: tx =>
        given Transaction = tx
        for
          _ <- prepareGuardLive(bucket, record)
          _ <- service.tree(ServiceTree.Buckets, settled = false).prepareUpdates(List(TKVLInsert(
            Buckets.registryKey(bucket), Value(changed.toByteArray), requiredRevision = Some(revision))), Nil)
          _ <- prepared()
        yield ()
    yield
      if malformed.nonEmpty then
        scribe.warn(s"Dropped ${malformed.size} grants on bucket $bucket whose account ids are malformed")

  /** Holds the bucket live until the transaction commits */
  private def prepareGuardLive(bucket: String, record: BucketRecord)(using Transaction): Future[Unit] =
    buckets.readStateAt(record).map: (state, at) =>
      if Buckets.isDamaged(state) then
        throw BucketStateDamaged(bucket)
      else if state.state.isDeleting then
        throw BucketBeingDeleted(bucket)
      else
        Buckets.prepareGuardStateAt(record, at)

  /** Fails TooManyGrants if `record` has too many grants, or is too large */
  private def checkRoom(bucket: String, record: BucketRecord): Future[Unit] =
    service.tree(ServiceTree.Buckets, settled = false).rootManager.getMaxNodeSize(0).map: nodeSize =>
      if record.grants.size > MaxGrants || record.serializedSize > nodeSize / 2 then
        throw TooManyGrants(bucket)
