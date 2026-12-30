package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.RetryCounters
import io.github.aspen_ddp.amoebas3.codec.{CleanupEntry, InFlightEntry, RootRewrite, StagingState}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, InFlightEntries}
import io.github.aspen_ddp.amoebas3.tree.PerReadSettledReader
import io.github.aspen_ddp.aspen.client.{ObjectAllocator, ObjectReader, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{DataObjectTKVL, NodeAllocator, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Delete, Insert, Key, KeyValueObjectPointer,
  ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{DoesNotExist, KeyRevision}
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import com.google.protobuf.ByteString

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

object StagedRoot:
  /** The commit's outcome could not be established: it may have committed, so nothing may be cleaned up */
  final case class CommitOutcomeUnreadable(cause: Throwable)
    extends Exception("The outcome of a staged write's commit could not be read", cause)

  /** The in-flight entry of the write `writeId` was a tombstone when its commit first read it, or changed since, and
    * the commit did not commit: the in-flight sweep retired the write, so it can never commit
    */
  final case class Retired(writeId: UUID)
    extends Exception(s"Staged write $writeId was retired by the in-flight sweep before its commit")

  /** What the caller of `commit` staged into its transaction: the `result` the commit answers, the `cleanups` it
    * queues, each with its due time, the `partTable` a multipart object's root object is to name, and the `rewrite` it
    * is to name: the waiting list's object, and the key of the entry the caller staged there
    */
  final case class Staged[T](result: T, cleanups: List[(CleanupEntry, Long)],
                             partTable: Option[DataObjectPointer] = None,
                             rewrite: Option[(KeyValueObjectPointer, Key)] = None)

/** What a tree built across transactions in a root object of its own (`RootObjects`) shares, whether it stores
  * segments (`Staging`: a large PUT or part) or names segments other records own (a multipart upload's assembly):
  * the in-flight entry at `writeId` naming the root object from the start until a tombstone replaces it, the commit
  * that deletes the root object's Staging key, and the failure transaction.
  *
  * Only this write's request writes the in-flight key and the Staging key, so their reads recognise its own
  * transactions: the start by the in-flight entry (naming the root object to use), the commit by the Staging key gone
  * (`ObjectStore.stagingCommitted`), the failure by its tombstone
  */
private[amoebas3] final class StagedRoot(store: ObjectStore, gateway: Gateway, writeId: UUID):
  import StagedRoot.*

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  private val inFlightKey = InFlightEntries.key(writeId)

  /** `staging` with the write id, the gateway id and the start time filled in */
  def state(staging: StagingState): StagingState =
    staging.copy(
      writeId = ByteString.copyFrom(uuid2byte(writeId)),
      gatewayId = ByteString.copyFrom(uuid2byte(gateway.id)),
      startedMillis = System.currentTimeMillis())

  /** The node allocation of the tree, nodes from the bucket's index allocator `index` */
  def nodeAllocator(index: ObjectAllocator): NodeAllocator =
    RootObjects.nodeAllocator(client, index, store.segmentTreeNodeSize)

  /** The tree kept in `rootObject`: read settled, one deadline for all its reads, or for writes unsettled */
  def tree(rootObject: KeyValueObjectPointer, settled: Boolean): DataObjectTKVL =
    RootObjects.tree(client, rootObject, Option.when(settled)(client.settledReaderBy(store.readDeadline.fromNow)))

  /** A settled reader giving each read its own deadline, for walks of trees */
  def walkReader: ObjectReader = PerReadSettledReader(client, store.readDeadline)

  /** Stages the start's in-flight entry (`entry`, naming the root object) at the write id: DoesNotExist, replay safe
    * as the in-flight tree removes keys only through tombstones
    */
  def prepareStart(entry: InFlightEntry)(using tx: Transaction): Future[Unit] =
    tx.replaySafe("tombstones: a key is absent only after its replay window closed")
    gateway.inFlight(settled = false)
      .prepareUpdates(List(TKVLInsert(inFlightKey, Value(entry.toByteArray), requireDoesNotExist = true)), Nil)

  /** The start's recognition, a settled read of the in-flight entry: the root object it names, of either kind (only
    * this write writes the key); `None` if absent. A tombstone is `IllegalStateException`: nothing ends a write before
    * its start is known
    */
  def startedRoot(): Future[Option[KeyValueObjectPointer]] =
    gateway.inFlight().get(inFlightKey).map:
      _.map(vs => rootObjectOf(InFlightEntries.parse(vs.value.bytes)))

  private def rootObjectOf(entry: InFlightEntry): KeyValueObjectPointer = entry.value match
    case InFlightEntry.Value.Object(upload) => KeyValueObjectPointer(upload.rootObject.toByteArray)
    case InFlightEntry.Value.Assembly(assembly) => KeyValueObjectPointer(assembly.rootObject.toByteArray)
    case other => throw new IllegalStateException(s"The in-flight entry of write $writeId is $other before its start")

  /** The commit: settled reads of the revisions it requires (the Staging key's and the in-flight entry's), then one
    * transaction, retried as `WriteRetries` says, holding `stage`'s writes (given the commit's time; it answers what
    * it staged, `Staged`), the root object's only write (the Staging key deleted under its revision, the pin, and the
    * part table's pointer and the rewrite, if `stage` answered them, inserted under DoesNotExist), the
    * in-flight entry replaced by a committed tombstone under its revision, and one `prepareQueueAll` of the
    * tombstone's purge and `stage`'s cleanups.
    *
    * Recognised by the Staging key gone, answering what the attempt that committed staged: with several attempts, the
    * one whose time the in-flight tombstone has, or the latest if that was purged. A recognition read that
    * fails is `CommitOutcomeUnreadable`: the commit may have committed, so nothing may be cleaned up. Each attempt
    * after the first first reads the in-flight entry (settled): at another revision, the in-flight sweep retired the
    * write (nothing else writes the key before the commit), which fails `Retired`. So does a tombstone found by the
    * read before the first attempt: no attempt of this commit ran yet, so the sweep wrote it
    */
  def commit[T](rootObject: KeyValueObjectPointer)
               (stage: Long => Transaction ?=> Future[Staged[T]]): Future[T] =
    // What each attempt staged, by its time, the latest first: what a commit recognised answers. No two are alike, as
    // each makes a version of its own
    @volatile var attempted: List[(Long, T)] = Nil

    // Whether an attempt was made: a later one checks the in-flight entry first
    @volatile var tried = false

    def attempt(stagingRevision: ObjectRevision, inFlightRevision: ObjectRevision): Future[T] =
      val current = if tried then held(inFlightRevision) else Future.unit
      tried = true
      current.flatMap(_ => transact(stagingRevision, inFlightRevision))

    def held(inFlightRevision: ObjectRevision): Future[Unit] =
      gateway.inFlight().get(inFlightKey).map: vs =>
        if !vs.exists(_.revision == inFlightRevision) then
          throw Retired(writeId)

    def transact(stagingRevision: ObjectRevision, inFlightRevision: ObjectRevision): Future[T] =
      client.transact: tx =>
        given Transaction = tx
        // Later than the attempts before it, even if the clock steps back
        val now = attempted.headOption.fold(System.currentTimeMillis())((last, _) =>
          math.max(System.currentTimeMillis(), last + 1))
        for
          Staged(result, cleanups, partTable, rewrite) <- stage(now)
          inserts = partTable.map(p => Insert(RootObjects.PartTableKey, p.toArray)).toList :::
            rewrite.map((list, key) => Insert(RootObjects.RewriteKey, RootRewrite(
              ByteString.copyFrom(list.toArray), ByteString.copyFrom(key.bytes)).toByteArray)).toList
          _ = tx.update(rootObject, None, None,
            KeyRevision(RootObjects.StagingKey, stagingRevision) :: inserts.map(i => DoesNotExist(i.key)),
            Delete(RootObjects.StagingKey) :: inserts)
          tombstone = Value(InFlightEntries.tombstone(now, committed = true).toByteArray)
          finished = TKVLInsert(inFlightKey, tombstone, requiredRevision = Some(inFlightRevision))
          _ <- gateway.inFlight(settled = false).prepareUpdates(List(finished), Nil)
          purge = InFlightEntries.purge(gateway.id, writeId) -> (now + IndexEntries.TombstonePurgeDelay.toMillis)
          _ <- gateway.prepareQueueAll(purge :: cleanups)
          _ = attempted = (now, result) :: attempted
        yield
          result

    // The result of the attempt that committed: any of them may be, if several ended with an unknown outcome
    def committed(): Future[T] = attempted match
      case Nil => Future.failed(new IllegalStateException("A commit committed with no attempt"))
      case (_, only) :: Nil => Future.successful(only)
      case attempts @ (_, last) :: _ =>
        gateway.inFlight().get(inFlightKey).map: held =>
          val finished = held.flatMap(vs => InFlightEntries.parse(vs.value.bytes).value.tombstone).map(_.finishedMillis)
          attempts.find((now, _) => finished.contains(now)).fold(last)(_._2)

    for
      stagingRevision <- client.settledReaderBy(store.readDeadline.fromNow).read(rootObject).map:
        _.contents.get(RootObjects.StagingKey).map(_.revision).getOrElse:
          throw new IllegalStateException(s"Root object ${rootObject.id} of a staged write holds no Staging key")
      // No attempt of this commit has run, so a tombstone is not its own: the sweep retired the write
      inFlightRevision <- gateway.inFlight().get(inFlightKey).map:
        case Some(vs) if InFlightEntries.parse(vs.value.bytes).value.isTombstone => throw Retired(writeId)
        case Some(vs) => vs.revision
        case None =>
          throw new IllegalStateException(s"The in-flight entry of write $writeId is gone before its commit")
      recognise = () =>
        store.stagingCommitted(rootObject, stagingRevision).flatMap: isCommitted =>
          if isCommitted then committed().map(Some(_)) else Future.successful(None)
        .recoverWith:
          case err => Future.failed(CommitOutcomeUnreadable(err))
      result <- WriteRetries.retried(client, "staged.commit")(recognise)(
        () => attempt(stagingRevision, inFlightRevision))
    yield
      result

  /** The failure transaction, once the start committed and the commit is known not to have: the in-flight entry
    * (of either kind) tombstoned (`committed = false`) under its revision as read (settled; the pin, which a commit's
    * tombstone would fail), its purge queued, and `freed` queued due at once (no reader can have seen the root
    * object). Retried as `WriteRetries` says, recognised by the failure's tombstone. Fails if it cannot commit, which
    * leaves the in-flight entry to A7
    */
  def abandon(freed: CleanupEntry): Future[Unit] =
    def held(): Future[Option[(InFlightEntry, ObjectRevision)]] =
      gateway.inFlight().get(inFlightKey).map(_.map(vs => InFlightEntries.parse(vs.value.bytes) -> vs.revision))
    def failedTombstone(entry: InFlightEntry): Boolean = entry.value.tombstone.exists(!_.committed)
    val recognise = () => held().map(_.collect { case (entry, _) if failedTombstone(entry) => () })
    WriteRetries.retried(client, "staged.fail")(recognise): () =>
      held().flatMap:
        case Some((entry, revision)) if entry.value.isObject || entry.value.isAssembly =>
          client.transact: tx =>
            given Transaction = tx
            val now = System.currentTimeMillis()
            val tombstone = Value(InFlightEntries.tombstone(now, committed = false).toByteArray)
            for
              _ <- store.failurePrepared()
              _ <- gateway.inFlight(settled = false)
                .prepareUpdates(List(TKVLInsert(inFlightKey, tombstone, requiredRevision = Some(revision))), Nil)
              _ <- gateway.prepareQueueAll(List(
                InFlightEntries.purge(gateway.id, writeId) -> (now + IndexEntries.TombstonePurgeDelay.toMillis),
                freed -> now))
            yield ()
        case other =>
          Future.failed(new IllegalStateException(s"The in-flight entry of failed write $writeId is $other"))
