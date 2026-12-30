package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.accounts.{AccountBeingRemoved, AccountIds, Accounts, NoSuchAccount}
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, BucketState, Versioning}
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.service.{Service, ServiceTree}
import io.github.aspen_ddp.amoebas3.tree.{EntryRootManager, HostEntryGone, PerReadSettledReader, RootField}
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{Authorize, BucketAccess, BucketInfo, CannedAcl,
  ObjectLockConfiguration, ObjectOwnership, PublicAccessBlock}
import io.github.aspen_ddp.aspen.client.{InvalidObject, StopRetrying, Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{PutRequirement, Root, TierCache, TieredKeyValueList, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyAlreadyExists, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.SharedKeyGuard
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import com.github.blemale.scaffeine.{Cache, Scaffeine}
import com.google.protobuf.ByteString

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** A write found its bucket's tree gone while the bucket is live: its ordinary read of the record was stale, and it
  * may try again
  */
private[amoebas3] final case class StaleWritePath() extends Exception("A write path read its bucket's record stale")

/** The root of the bucket's versions tree does not decode (`Buckets.lacksVersions`), so nobody can tell which old
  * versions there are. It ends a request, which no retry would help
  */
case class VersionsUnreadable(name: String)
  extends IllegalStateException(s"The old versions of bucket $name cannot be reached: the root of its versions tree " +
    "is damaged")

/** The registry holds nothing under this name */
case class NoBucketRecord(name: String) extends Exception(s"No bucket $name")

/** The bucket's record leads to its objects and their versions and names its owner, who can empty and delete the bucket
  * over S3
  */
case class BucketNotDamaged(name: String)
  extends Exception(s"The record of bucket $name is not damaged: its owner can empty and delete the bucket over S3")

/** The buckets of a service, in its bucket registry under their names (UTF-8). A bucket's record holds the roots of
  * its index and uploads trees, kept there by EntryRootManager, the pointer of its state object, whose state key
  * says whether it is live or being deleted, and that of its settings object (`BucketSetting`).
  *
  * A bucket exists while its registry key does: get and list ignore the state. Content writes guard the state key
  * (`prepareGuardLive`), which DeleteBucket rewrites before it removes the record.
  *
  * A request takes a record only through its `AccessCheck` (`get`, `getRevised`, `prepareGuardLive`), so none uses a
  * bucket it was not checked against; background work, and an administrator's `BucketGrants`, read it unchecked
  * (`getUnchecked`, `withLifecycle`).
  *
  * Every settled tree is built by the operation that uses it: its read deadline starts when it is built
  */
class BucketRegistry(service: Service, accounts: Accounts):
  import Buckets.*

  def this(service: Service) = this(service, new Accounts(service))

  private val client = service.client

  private given ExecutionContext = client.clientContext

  /** Thrown by a create attempt that found the name taken: the caller then reads whose it is */
  private case class NameTaken() extends Exception

  /** Whether `account` owns the bucket `name`. Nobody owns one whose owner is malformed */
  private def isOwnedBy(name: String, record: BucketRecord, account: AccountId): Boolean =
    val owner = Buckets.owner(name, record)
    owner != AccountIds.Unknown && owner == account

  /** Creates the bucket `name` owned by `owner`, in one transaction: its state object (live), its settings object
    * (every setting's key, empty: not set, and the run key, empty too), its record, with three empty trees whose nodes
    * will come from the service's index allocator, under the name. Its Object Ownership is `ownership`, its ACL
    * private; it has no policy and no lifecycle rules, and all of its public access block is on. With `objectLock` it
    * has Object Lock on, without a default retention, and versioning `Enabled`, else its versioning was never set.
    * Fails AccessDenied if there is no account `owner` or it is being removed, BucketAlreadyOwnedByYou if `owner` has a
    * bucket of the name, which stays as it is, BucketAlreadyExists if another owner has, or the owner on record is
    * malformed, and, for a bucket with Object Lock, InvalidRequest if the nodes of its versions tree would be too small
    * (`BucketVersioning.checkRoom`).
    *
    * The owner's account is guarded as live (`Accounts.prepareGuardLive`), so that a removal finds every bucket of it.
    * Pinned by the record's insert, which requires the revision of the registry node it goes into
    * (`prepareSetPinned`): bucket creates are rare. After TransactionOutcomeUnknown nothing is written again: a record
    * holding this call's creation id is its own commit, another's is judged as above, and with none the call fails
    * ServiceUnavailable. The attempt may have committed and the bucket been deleted since; made again, it would come
    * back, under the creation id of the deleted one.
    */
  def create(name: String, owner: AccountId,
             ownership: ObjectOwnership = ObjectOwnership.BucketOwnerEnforced,
             objectLock: Boolean = false): Future[BucketInfo] =
    val creationId = UUID.randomUUID()

    val retry = StopRetrying.collisionRetry()

    def attempt(): Future[BucketInfo] = client.transact: tx =>
      given Transaction = tx
      for
        _ <- accounts.prepareGuardLive(owner).recover:
          case _: NoSuchAccount | _: AccountBeingRemoved => throw S3Error.AccessDenied()
        allocator <- service.indexAllocator
        nodes = Service.treeNodeAllocator(client, allocator)
        indexRoot <- Root.create(client, ByteArrayKeyOrdering, nodes)
        uploadsRoot <- Root.create(client, ByteArrayKeyOrdering, nodes)
        versionsRoot <- Root.create(client, ByteArrayKeyOrdering,
          Service.treeNodeAllocator(client, allocator, Service.VersionsNodeSize))
        state <- allocator.allocateKeyValueObject(
          Map(StateKey -> Value(BucketState().withLive(BucketState.Live()).toByteArray)))
        settings <- allocator.allocateKeyValueObject(BucketSettings.initialContent)
        record = BucketRecord(
          owner = AccountIds.encode(owner),
          createdMillis = System.currentTimeMillis(),
          creationId = ByteString.copyFrom(uuid2byte(creationId)),
          indexAllocator = ByteString.copyFrom(service.indexAllocatorId.toArray),
          dataAllocator = ByteString.copyFrom(service.dataAllocatorId.toArray),
          indexRoot = ByteString.copyFrom(indexRoot.encode()),
          uploadsRoot = ByteString.copyFrom(uploadsRoot.encode()),
          stateObject = ByteString.copyFrom(state.toArray),
          settingsObject = ByteString.copyFrom(settings.toArray),
          publicAccessBlock = Some(PublicAccessRecords.encode(PublicAccessBlock.All)),
          acl = AclRecords.encode(CannedAcl.Private),
          ownership = AclRecords.encode(Some(ownership)),
          versionsRoot = ByteString.copyFrom(versionsRoot.encode()),
          versioning = if objectLock then Versioning.VERSIONING_ENABLED else Versioning.VERSIONING_NEVER,
          objectLock = Option.when(objectLock)(BucketLocks.encode(ObjectLockConfiguration())))
        _ <- service.tree(ServiceTree.Buckets, settled = false)
          .prepareSetPinned(registryKey(name), Value(record.toByteArray), PutRequirement.MustNotExist)
          .recover:
            case _: KeyAlreadyExists => throw NameTaken()
        // Only now: a bucket that is there already stays as it is, whether versions have room or not
        _ <- if objectLock then BucketVersioning.checkRoom(client, name, record) else Future.unit
      yield
        info(name, record)

    val onFailure = RetryCounters.counting("bucket.create")(Accounts.retried(retry.onFailure))
    client.retryStrategy.retryUntilSuccessful(onFailure):
      if retry.mayHaveCommitted then
        getUnchecked(name).map:
          case Some(record) if Buckets.creationId(record) == creationId => info(name, record)
          case Some(_) => throw NameTaken()
          case None => throw S3Error.ServiceUnavailable()
      else
        attempt()
    .recoverWith:
      case NameTaken() =>
        getUnchecked(name).flatMap:
          case Some(record) if Buckets.creationId(record) == creationId => Future.successful(info(name, record))
          case Some(record) if isOwnedBy(name, record, owner) => Future.failed(S3Error.BucketAlreadyOwnedByYou(name))
          case Some(_) => Future.failed(S3Error.BucketAlreadyExists(name))
          case None if retry.mayHaveCommitted => Future.failed(S3Error.ServiceUnavailable())
          // Deleted since the attempt found it: the name is free again. Unbounded in principle, but each round needs
          // another request to create the name and a DeleteBucket to finish in between
          case None => create(name, owner, ownership, objectLock)

  /** Deletes the bucket `name` if it holds no object, which only a tombstone may remain of. Fails NoSuchBucket if
    * there is no bucket of the name, `authorize`'s refusal before anything else of it is looked at, BucketNotEmpty if
    * it holds an object, and OperationAborted while another request deletes it, unless that deletion runs in `gateway`.
    * Each attempt checks the incarnation it marks; one refused after a mark that may have committed is
    * ServiceUnavailable.
    *
    * One transaction marks the bucket deleting, rewriting its state key under its `KeyRevision` (a pin; a bucket
    * without a state object goes unmarked, as no content write into it can commit), guards that `gateway` is still
    * registered (`Gateway.prepareGuardRegistered`: of a removed one this fails GatewayRemoved, not retried, and the
    * bucket stays as it was), and enrolls a BucketDeletionTask in `gateway`'s executor, which does the rest; the call
    * completes with the task, or fails ServiceUnavailable once it has waited `deleteBucketWait`, leaving the task
    * running. The mark comes before any step removes the record: the bucket guard covers only the state key. A mark
    * reported TransactionOutcomeUnknown is settled by the executor, which re-reads the task object and runs the task if
    * the transaction enrolled it, and otherwise fails the task's future as the commit failed, which retries the mark.
    * If that re-read fails, the retry may find this request's own mark: the task is enrolled and runs when the gateway
    * next resumes its tasks, and the request fails ServiceUnavailable.
    *
    * A retry of a request answered ServiceUnavailable finds either the mark of a deletion running in `gateway`, and
    * waits for it as the request did, or no record: it succeeds if `gateway` deleted the bucket within
    * `deletedBucketMemory` (`Gateway.owedDeletion`) and `authorize` allows it there. Any other request finding no
    * record fails NoSuchBucket, as on S3: a second DeleteBucket, and the retry of one whose success the client did not
    * hear
    */
  def delete(name: String, gateway: Gateway, authorize: Authorize): Future[Unit] =
    delete(name, gateway, authorize, UUID.randomUUID())

  /** `delete`, marking the bucket with `requestId` */
  private[bucket] def delete(name: String, gateway: Gateway, authorize: Authorize, requestId: UUID): Future[Unit] =
    val check = new AccessCheck(authorize)
    // The access of the bucket the latest attempt found
    @volatile var found: Option[BucketAccess] = None
    // Whether an attempt's mark ended TransactionOutcomeUnknown
    @volatile var mayHaveCommitted = false

    /** The task's completion, once the mark committed */
    def mark(reread: Boolean): Future[Future[Option[AnyRef]]] =
      get(name, check).transformWith:
        case Failure(_: S3Error.NoSuchBucket) if gateway.owedDeletion(name).exists(authorize(_).isRight) =>
          Future.successful(Future.successful(None))
        case Failure(err) => Future.failed(err)
        case Success(record) =>
          found = Some(Buckets.access(name, record))
          readStateAt(record).flatMap: (state, at) =>
            state.state match
              // A damaged or lost state must not keep the bucket from being deleted: marked over, at its revision, or
              // not at all without a state object, when the task's enrollment alone pins the transaction. If another
              // deletion's mark was damaged, both tasks run: one that finds neither its own mark nor a damaged state
              // leaves the bucket alone (`BucketDeletionTask`), and the record's revision lets only one remove it
              case _ if state.state.isLive || Buckets.isDamaged(state) =>
                val tx = client.newTransaction()
                given Transaction = tx
                prepareSetStateAt(record, BucketDeletionTask.deleting(requestId), at)
                // A removed gateway runs no task: the mark would leave the bucket deleting for ever
                val prepared = Future.delegate(gateway.prepareGuardRegistered())
                  .flatMap(_ => BucketDeletionTask.prepare(gateway, name, record, requestId))
                prepared.failed.foreach(err => tx.abort(err))
                // Tracked before the commit: another request may read the mark as soon as it commits, before this
                // client hears of it and the executor creates the task (which tracks it again). A request that joins
                // it gets the task's outcome. If the mark could not be settled (an unknown outcome whose follow-up
                // read failed), this request ends ServiceUnavailable on its own mark, while a joiner's wait fails, it
                // tries again, finds the mark not running here and, after its re-read, answers OperationAborted
                gateway.trackDeletion(requestId, prepared.flatten)
                for
                  completion <- prepared
                  _ <- tx.commit().recover:
                    case _: TransactionOutcomeUnknown => mayHaveCommitted = true
                yield
                  completion
              // This request's own mark: an attempt reported TransactionOutcomeUnknown whose follow-up read of the
              // task object failed, so its task's future failed as if the commit had. The task is enrolled and runs
              // when the gateway next resumes its tasks; this request cannot wait for it
              case BucketState.State.Deleting(_) if state == BucketDeletionTask.deleting(requestId) =>
                Future.failed(S3Error.ServiceUnavailable())
              // Another request's mark: its deletion runs here, or in another gateway or nowhere yet. A request of
              // this gateway tracks its deletion before its mark commits, so a mark read is never one of this
              // gateway's not yet tracked. The task may have completed since the read: it remembers the name before
              // it leaves the gateway's running deletions, so a remembered name means the deletion succeeded, and
              // otherwise one re-read decides
              case BucketState.State.Deleting(deleting) =>
                gateway.deletionRunning(byte2uuid(deleting.requestId.toByteArray)) match
                  case Some(completion) => Future.successful(completion)
                  case None =>
                    if gateway.recentlyDeleted(name) then Future.successful(Future.successful(None))
                    else if !reread then mark(reread = true)
                    else Future.failed(S3Error.OperationAborted())
              case _ =>
                Future.failed(new IllegalStateException(s"The state of bucket $name is of no known kind"))

    val outcome =
      client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("bucket.delete")(StopRetrying.unlessCollision)):
        mark(reread = false).flatMap(completion => gateway.within(completion, gateway.config.deleteBucketWait))
      .flatMap:
        case Some(refused: Throwable) => Future.failed(refused)
        case _ => Future.unit
      .andThen:
        case Failure(_: S3Error.ServiceUnavailable) => found.foreach(gateway.rememberUnanswered(name, _))
    AccessCheck.unlessUncertain(mayHaveCommitted)(outcome)

  /** The record of the bucket `name`, from a settled read, once `check` passed it: a request's way to a bucket. Fails
    * NoSuchBucket if there is none, and with the check's refusal
    */
  def get(name: String, check: AccessCheck): Future[BucketRecord] = getRevised(name, check).map(_._1)

  /** `get`, with the record's revision: for a request that changes the record (`prepareRewrite`) */
  def getRevised(name: String, check: AccessCheck): Future[(BucketRecord, ObjectRevision)] =
    readRecord(name).map:
      case None => throw S3Error.NoSuchBucket(name)
      case Some((record, revision)) =>
        check(name, record)
        (record, revision)

  /** Called with a bucket's name at each settled read of its record. A seam: tests count them */
  private[amoebas3] def recordRead(name: String): Unit = ()

  /** The record of the bucket `name`, from a settled read, unchecked: for background work and an
    * administrator's grants, never for a request (`UncheckedReadsSuite`)
    */
  def getUnchecked(name: String): Future[Option[BucketRecord]] = readRecord(name).map(_.map(_._1))

  /** The record of the bucket `name` and its revision, from a settled read */
  private def readRecord(name: String): Future[Option[(BucketRecord, ObjectRevision)]] =
    recordRead(name)
    service.tree(ServiceTree.Buckets).get(registryKey(name)).map:
      _.map(vs => (BucketRecord.parseFrom(vs.value.bytes), vs.revision))

  /** Writes `record` in place of the record of the bucket `name`, requiring that one at `revision`: a pin, and any
    * other change of the record aborts the transaction
    */
  def prepareRewrite(name: String, record: BucketRecord, revision: ObjectRevision)(using Transaction): Future[Unit] =
    service.tree(ServiceTree.Buckets, settled = false).prepareUpdates(
      List(TKVLInsert(registryKey(name), Value(record.toByteArray), requiredRevision = Some(revision))), Nil)

  /** Whether the registry has room for `record`: half a node, which its grants and its policy's rules share */
  private[bucket] def fitsRecord(record: BucketRecord): Future[Boolean] =
    service.tree(ServiceTree.Buckets, settled = false).rootManager.getMaxNodeSize(0).map: nodeSize =>
      record.serializedSize <= nodeSize / 2

  /** The buckets `owner` owns, in name order, from a settled scan of the registry. A record that does not parse, or
    * whose owner is malformed, belongs to nobody known: it is logged and left out, and must not fail the listing of
    * every owner
    */
  def list(owner: AccountId): Future[Vector[BucketInfo]] =
    scan: (name, record) =>
      Option.when(isOwnedBy(name, record, owner))(info(name, record))

  /** Every bucket whose record names lifecycle rules, in name order, with that record, from a settled scan of the
    * registry: for the runs of those rules, never for a request. A record that does not parse is logged and left out
    */
  private[amoebas3] def withLifecycle(): Future[Vector[(String, BucketRecord)]] =
    scan: (name, record) =>
      Option.when(!record.lifecycleId.isEmpty)((name, record))

  /** What `f` takes of the buckets, in name order, from a settled scan of the registry. A record that does not parse is
    * logged and left out
    */
  private def scan[A](f: (String, BucketRecord) => Option[A]): Future[Vector[A]] =
    val taken = ArrayBuffer.empty[A]
    service.tree(ServiceTree.Buckets, deadlinePerRead = true).foreach: (_, key, vs) =>
      val name = new String(key.bytes, UTF_8)
      Try(BucketRecord.parseFrom(vs.value.bytes)) match
        case Success(record) => taken ++= f(name, record)
        case Failure(err) =>
          scribe.error(s"The record of bucket $name is damaged, and left out of listings " +
            s"(bucket-delete-damaged removes it): $err")
      Future.unit
    .map(_ => taken.toVector)

  /** Removes the bucket `name`, whose record is damaged (`Buckets.isDamagedRecord`), from the registry, whatever it
    * holds: its record no longer says where its trees are, or whose it is, so that nobody may delete it. All of its
    * objects are lost, those that can still be read included (by accounts granted access, or the current ones where
    * only the old versions are out of reach), and so are its unfinished uploads. Nothing is freed: their space leaks.
    * For an administrator only. Fails NoBucketRecord if there is no such name, BucketNotDamaged if the record leads to
    * its objects and names its owner.
    *
    * Pinned by the record's revision, so a record replaced since it was judged is not removed. A deletion task of the
    * bucket still enrolled finds no record of its bucket, and ends
    */
  def removeDamaged(name: String): Future[Unit] =
    val key = registryKey(name)
    val retry = StopRetrying.collisionRetry()
    client.retryStrategy.retryUntilSuccessful(RetryCounters.counting("bucket.removeDamaged")(retry.onFailure)):
      recordRead(name)
      service.tree(ServiceTree.Buckets).get(key).flatMap:
        // An attempt reported TransactionOutcomeUnknown removed it
        case None if retry.mayHaveCommitted => Future.unit
        case None => Future.failed(NoBucketRecord(name))
        case Some(vs) if !Buckets.isDamagedRecord(vs.value, client) => Future.failed(BucketNotDamaged(name))
        case Some(vs) =>
          client.transact: tx =>
            given Transaction = tx
            service.tree(ServiceTree.Buckets, settled = false)
              .prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> vs.revision))
          .map: _ =>
            scribe.warn(s"Removed bucket $name, whose record was damaged: what it held is lost")

  /** Why a write into the trees of the bucket `name` of `creationId` found its tree gone (HostEntryGone), from a
    * settled re-read of the record: NoSuchBucket if there is no record or one of another creation, OperationAborted
    * while the bucket is being deleted. `None` if the bucket is live: the write path's ordinary read of the record was
    * stale (as one straight after CreateBucket can be), and the write may try again
    */
  def whyGone(name: String, creationId: UUID): Future[Option[S3Error]] =
    getUnchecked(name).flatMap:
      case Some(record) if Buckets.creationId(record) == creationId =>
        readState(record).map: (state, _) =>
          if state.state.isDeleting then Some(S3Error.OperationAborted())
          else if state.state.isLive then None
          else throw new IllegalStateException(s"The state object of bucket $name holds no state")
      case _ => Future.successful(Some(S3Error.NoSuchBucket(name)))

  /** `write` into the trees of the bucket `name` that `record` describes, a tree found gone (HostEntryGone)
    * answered by `whyGone`: NoSuchBucket or OperationAborted, or StaleWritePath if the bucket is live
    */
  def answeringGone[T](name: String, record: BucketRecord)(write: => Future[T]): Future[T] =
    Future.delegate(write).recoverWith:
      case _: HostEntryGone =>
        whyGone(name, creationId(record)).flatMap: why =>
          Future.failed(why.getOrElse(StaleWritePath()))

  /** The bucket's object index. Settled, its reads (the record's included) go through
    * `settledReaderBy(readDeadline.fromNow)`, one deadline for them all, or with `deadlinePerRead` through a
    * `PerReadSettledReader`, each read waiting up to `readDeadline` (for walks, which read many nodes); write paths
    * take `settled = false`. The tree is the one `record` owns:
    * once the bucket is deleted or its name reused, it reads as empty and fails every write with HostEntryGone
    */
  def indexTree(name: String, record: BucketRecord, settled: Boolean = true,
                deadlinePerRead: Boolean = false): TieredKeyValueList =
    hostedTree(name, record, RootField.BucketIndex, settled, deadlinePerRead)

  /** The bucket's multipart uploads, as `indexTree` */
  def uploadsTree(name: String, record: BucketRecord, settled: Boolean = true,
                  deadlinePerRead: Boolean = false): TieredKeyValueList =
    hostedTree(name, record, RootField.BucketUploads, settled, deadlinePerRead)

  /** The bucket's archived versions, as `indexTree`: every version of a key but the current one, under
    * `VersionId.treeKey`. Throws VersionsUnreadable, logged, if the tree's root is damaged, as the tree would read as
    * empty: its versions would seem to be gone, and the deletion of a current one would bring none back
    */
  def versionsTree(name: String, record: BucketRecord, settled: Boolean = true,
                   deadlinePerRead: Boolean = false): TieredKeyValueList =
    if lacksVersions(record) then
      val err = VersionsUnreadable(name)
      scribe.error(err.getMessage)
      throw err
    hostedTree(name, record, RootField.BucketVersions, settled, deadlinePerRead)

  /** `Buckets.lacksVersions` */
  def lacksVersions(record: BucketRecord): Boolean = Buckets.lacksVersions(record, client)

  /** The tier caches of write-path trees, one per bucket incarnation and tree: a recreated bucket has a new creation
    * id, so it never meets its predecessor's nodes
    */
  private val writeTierCaches: Cache[(String, UUID, RootField), TierCache] =
    Scaffeine().maximumSize(BucketRegistry.WriteTierCaches).build[(String, UUID, RootField), TierCache]()

  /** The tier cache that write-path trees of `field` of the bucket `name` that `record` describes share */
  private[bucket] def writeTierCache(name: String, record: BucketRecord, field: RootField): TierCache =
    writeTierCaches.get((name, creationId(record), field), _ => TierCache.default())

  private def hostedTree(name: String, record: BucketRecord, field: RootField, settled: Boolean,
                         deadlinePerRead: Boolean = false): TieredKeyValueList =
    val host = service.tree(ServiceTree.Buckets, settled, deadlinePerRead).rootManager
    val readWith =
      if !settled then None
      else if deadlinePerRead then Some(new PerReadSettledReader(client, service.readDeadline))
      else Some(client.settledReaderBy(service.readDeadline.fromNow))
    new TieredKeyValueList(client,
      new EntryRootManager(client, host, registryKey(name), field, creationId(record),
        if settled then TierCache.default() else writeTierCache(name, record, field), readWith))

  /** The bucket's state and the state key's revision, from a settled read. A value that does not parse is a state
    * without a case (`Buckets.isDamaged`). Fails IllegalStateException for a state that is lost
    */
  def readState(record: BucketRecord): Future[(BucketState, ObjectRevision)] =
    readStateAt(record).map:
      case (state, StateAt.Held(revision)) => (state, revision)
      case (_, lost) =>
        throw new IllegalStateException(s"The state of the bucket created as ${creationId(record)} is lost: $lost")

  /** `readState` for a deletion, which a lost state must not stop: that is a state without a case, with what was found
    * in its place. A state object that cannot be read, but is not proven deleted, fails
    */
  private[bucket] def readStateAt(record: BucketRecord): Future[(BucketState, StateAt)] =
    val found = Try(stateObject(record)) match
      case Failure(_) => Future.successful((BucketState(), StateAt.NoObject))
      case Success(pointer) =>
        client.settledReaderBy(service.readDeadline.fromNow).read(pointer).map: kvos =>
          kvos.contents.get(StateKey) match
            case Some(vs) => (Buckets.parseState(record, vs.value.bytes), StateAt.Held(vs.revision))
            case None => (BucketState(), StateAt.NoKey(kvos.revision))
        .recover:
          case err: InvalidObject if err.provesDeletion => (BucketState(), StateAt.NoObject)
    found.map: (state, at) =>
      at match
        case StateAt.Held(_) => ()
        case lost => scribe.error(s"The state of the bucket created as ${creationId(record)} is lost: $lost")
      (state, at)

  /** Holds the bucket live until `tx` commits: a shared guard on its state key at the revision read (settled), so
    * concurrent content writes do not collide, and a DeleteBucket marking the bucket before the commit aborts `tx`.
    * Fails NoSuchBucket if there is no bucket of the name, with `check`'s refusal, and OperationAborted while it is
    * being deleted. Not a pin. The record is the bucket's, for the trees the write goes on to use
    */
  def prepareGuardLive(name: String, check: AccessCheck)(using Transaction): Future[BucketRecord] =
    get(name, check).flatMap(guardLive(name, _))

  /** `prepareGuardLive` of the bucket `record` describes, which the request was checked against: NoSuchBucket if the
    * name now holds another incarnation. The record is as read now
    */
  def prepareGuardSame(name: String, record: BucketRecord)(using Transaction): Future[BucketRecord] =
    getUnchecked(name).flatMap:
      case Some(now) if creationId(now) == creationId(record) => guardLive(name, now)
      case _ => Future.failed(S3Error.NoSuchBucket(name))

  /** The guard of `prepareGuardLive` on the bucket `record` describes */
  private def guardLive(name: String, record: BucketRecord)(using tx: Transaction): Future[BucketRecord] =
    readState(record).map: (state, revision) =>
      state.state match
        case BucketState.State.Live(_) =>
          tx.guardKeys(stateObject(record), None, List(SharedKeyGuard.Item.Present(StateKey, revision)))
          record
        case BucketState.State.Deleting(_) =>
          throw S3Error.OperationAborted()
        case BucketState.State.Empty =>
          throw new IllegalStateException(s"The state object of bucket $name holds no state")

object BucketRegistry:
  /** The write-path tier caches kept, the least recently used evicted */
  private val WriteTierCaches = 256
