package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.accounts.{AccountIds, Accounts}
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{BucketAccess, Permission}
import io.github.aspen_ddp.aspen.client.{StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{ObjectRevision, Value}

import com.google.protobuf.ByteString

import scala.concurrent.{ExecutionContext, Future}

/** The account owns the bucket, and so has every right to it */
case class GrantToOwner(bucket: String)
  extends Exception(s"The account owns bucket $bucket: it has every right there, which no grant changes")

/** The bucket's record has no room for another grant */
case class TooManyGrants(bucket: String)
  extends Exception(s"Bucket $bucket has no room for the grant: a bucket takes at most ${BucketGrants.MaxGrants}")

/** The bucket's deletion has begun */
case class BucketBeingDeleted(bucket: String) extends Exception(s"Bucket $bucket is being deleted")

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
    * an account is the caller's to find out. Fails NoBucketRecord, GrantToOwner, BucketBeingDeleted, or TooManyGrants
    * if the bucket would have more than `MaxGrants`, or a record larger than half a node of the bucket registry.
    *
    * One transaction guards the bucket's state live and rewrites the record at the revision read (settled), its pin. A
    * root split of the bucket's trees, or another grant, rewrites the same record: the later one tries again on what
    * the other wrote. A retry after TransactionOutcomeUnknown is done if it finds the rights as wanted. A bucket
    * recreated under the name while this runs is another one, and is not changed: NoBucketRecord.
    *
    * Grants whose account id is malformed give nothing, and nobody could revoke them: a change drops them
    */
  def set(bucket: String, account: AccountId, rights: Set[Permission]): Future[Unit] =
    val retry = StopRetrying.collisionRetry()
    // The creation id of the bucket the first attempt found
    @volatile var incarnation: Option[ByteString] = None

    client.retryStrategy.retryUntilSuccessful(
        RetryCounters.counting("bucket.grant")(Accounts.retried(retry.onFailure))):
      read(bucket).flatMap:
        case Some((record, revision)) if incarnation.forall(_ == record.creationId) =>
          incarnation = Some(record.creationId)
          val access = Buckets.access(bucket, record)
          if access.owner == account then
            Future.failed(GrantToOwner(bucket))
          else if retry.mayHaveCommitted && access.grants.getOrElse(account, Set.empty) == rights then
            Future.unit
          else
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

  /** The bucket's record and its revision, from a settled read */
  private def read(bucket: String): Future[Option[(BucketRecord, ObjectRevision)]] =
    service.tree(ServiceTree.Buckets).get(Buckets.registryKey(bucket)).map:
      _.map(vs => (BucketRecord.parseFrom(vs.value.bytes), vs.revision))

  /** The transaction of `set`, on the record as read at `revision` */
  private def rewrite(bucket: String, record: BucketRecord, revision: ObjectRevision, account: AccountId,
                      rights: Set[Permission]): Future[Unit] =
    val id = AccountIds.encode(account)
    val (sound, malformed) = record.grants.partition(g => AccountIds.isKnown(g.accountId))
    val grant = Option.when(rights.nonEmpty):
      BucketRecord.Grant(id, read = rights(Permission.Read), write = rights(Permission.Write))
    val changed = record.withGrants(sound.filter(_.accountId != id) ++ grant)

    for
      _ <-
        if grant.isEmpty then
          Future.unit
        else
          checkRoom(bucket, changed)
      _ <- client.transact: tx =>
        given Transaction = tx
        for
          _ <- buckets.guardLive(bucket, record).recover:
            case _: S3Error.OperationAborted => throw BucketBeingDeleted(bucket)
          _ <- service.tree(ServiceTree.Buckets, settled = false).prepareUpdates(List(TKVLInsert(
            Buckets.registryKey(bucket), Value(changed.toByteArray), requiredRevision = Some(revision))), Nil)
          _ <- prepared()
        yield ()
    yield
      if malformed.nonEmpty then
        scribe.warn(s"Dropped ${malformed.size} grants on bucket $bucket whose account ids are malformed")

  /** Fails TooManyGrants if `record` has too many grants, or is too large */
  private def checkRoom(bucket: String, record: BucketRecord): Future[Unit] =
    service.tree(ServiceTree.Buckets, settled = false).rootManager.getMaxNodeSize(0).map: nodeSize =>
      if record.grants.size > MaxGrants || record.serializedSize > nodeSize / 2 then
        throw TooManyGrants(bucket)
