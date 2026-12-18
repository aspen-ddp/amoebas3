package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.codec.{CleanupEntry, InFlightEntry}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, InFlightEntries, Liveness}
import io.github.aspen_ddp.amoebas3.objects.IndexEntries
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.SharedKeyGuard
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import java.util.UUID
import scala.collection.mutable.ListBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** The retirement of the in-flight entries of `gateway` that no running request owns: the staging of large PUTs,
  * staged parts and assemblies whose request ended without tombstoning it (its failure transaction could not commit,
  * or its commit's outcome could not be read) or ran before the gateway's restart.
  *
  * A live entry whose write id `live` holds (by default the gateway's `liveWrites`) belongs to a running request,
  * which adds its write id before its start transaction and removes it only once it has no transaction left: so the
  * set read after the entry is exact, and needs no minimum age.
  */
final class InFlightSweep(gateway: Gateway, live: () => collection.Set[UUID]):
  def this(gateway: Gateway) = this(gateway, () => gateway.liveWrites)

  private val client = gateway.service.client

  private given ExecutionContext = client.clientContext

  /** A settled walk of the in-flight tree, each read with its own deadline; then, for each live entry (an
    * `ObjectUpload` or an `Assembly`) whose write id is not live, one transaction: the entry replaced by a failure
    * tombstone (`committed = false`) under its revision as read (the pin), and one `prepareQueueAll` of the
    * tombstone's purge, due `TombstonePurgeDelay` later, and, due at once (no reader can have seen uncommitted
    * staging), `FreeObject` of an `ObjectUpload`'s root object or `FreeTree` of an `Assembly`'s (its segments are
    * the parts'). Answers how many entries it retired.
    *
    * A `KeyNotAtRevision` means the request's own commit or failure transaction changed the entry first: not an
    * error. Any other failure, and an entry that does not parse, is logged and the entry left for the next sweep. A
    * tombstone is passed over: its purge was queued with it. Fails only if the walk does.
    *
    * Once this process stamps (`Gateway.stampGuard`), each retirement also requires the stamp key at the revision it
    * last wrote. One that fails because another process wrote the stamp (taken over: the entries may be that
    * process's running writes) is logged at warn, and the sweep retires nothing more
    */
  def sweepOnce(): Future[Int] =
    val found = ListBuffer.empty[(Key, ObjectRevision, Array[Byte])]
    gateway.inFlight(deadlinePerRead = true).foreach: (_, key, vs) =>
      found.synchronized(found += ((key, vs.revision, vs.value.bytes)))
      Future.unit
    .flatMap: _ =>
      val entries = found.synchronized(found.toList)
      // Once a retirement finds the stamp taken over, the sweep retires nothing more
      entries.foldLeft(Future.successful((0, false))): (swept, entry) =>
        swept.flatMap:
          case (n, true) => Future.successful((n, true))
          case (n, false) =>
            retire.tupled(entry).map:
              case Outcome.Retired => (n + 1, false)
              case Outcome.Left => (n, false)
              case Outcome.TakenOver => (n, true)
      .map(_._1)

  /** Retires the entry at `key`, at `revision` and holding `bytes`, if it is live and no running request owns it.
    * Never fails
    */
  private def retire(key: Key, revision: ObjectRevision, bytes: Array[Byte]): Future[Outcome] =
    val parsed = Try:
      if key.bytes.length != 16 then
        throw new IllegalStateException(s"An in-flight key has ${key.bytes.length} bytes, not 16")
      (byte2uuid(key.bytes), InFlightEntries.parse(bytes))
    parsed match
      case Failure(err) =>
        scribe.error(s"The in-flight entry ${keyText(key)} of gateway ${gateway.id} does not parse: $err", err)
        Future.successful(Outcome.Left)
      case Success((writeId, entry)) =>
        freed(entry) match
          case Some(free) if !live().contains(writeId) =>
            val guard = gateway.stampGuard
            tombstone(writeId, key, revision, free, guard).transformWith:
              case Success(_) =>
                scribe.info(s"Retired the abandoned in-flight entry of write $writeId of gateway ${gateway.id}")
                Future.successful(Outcome.Retired)
              case Failure(_: KeyNotAtRevision) => Future.successful(Outcome.Left)
              case Failure(err) =>
                guard.fold(Future.successful(false))(stampMoved).map: moved =>
                  if moved then
                    scribe.warn(s"The in-flight sweep of gateway ${gateway.id} retires nothing: another process " +
                      s"took over the gateway's stamp, so write $writeId may be that process's: $err")
                    Outcome.TakenOver
                  else
                    scribe.warn(s"The in-flight sweep of gateway ${gateway.id} could not retire write $writeId; " +
                      s"the next sweep tries again: $err", err)
                    Outcome.Left
          case _ => Future.successful(Outcome.Left)

  /** What a retired `entry` queues to free its staging, due at once; `None` for a tombstone */
  private def freed(entry: InFlightEntry): Option[CleanupEntry] = entry.value match
    case InFlightEntry.Value.Object(upload) =>
      Some(CleanupEntry(CleanupEntry.Entry.FreeObject(CleanupEntry.FreeObject(upload.rootObject))))
    case InFlightEntry.Value.Assembly(assembly) =>
      Some(CleanupEntry(CleanupEntry.Entry.FreeTree(CleanupEntry.FreeTree(assembly.rootObject))))
    case _ => None

  /** Whether the stamp key is no longer at `guard`'s revision, nor at the one this process wrote since: another
    * process wrote it. A read that fails answers false
    */
  private def stampMoved(guard: SharedKeyGuard.Item): Future[Boolean] =
    Liveness.read(gateway.service, gateway.stateObject)
      .map: found =>
        val ours = Set(Some(guard), gateway.stampGuard).flatten.collect:
          case SharedKeyGuard.Item.Present(_, r) => r
        !found.exists((_, r) => ours.contains(r))
      .recover(_ => false)

  /** The retirement's transaction, pinned by the tombstone's revision requirement, which the queue inserts ride on.
    * With `guard` (this process's stamp, `Gateway.stampGuard`), it also requires the stamp key at the revision this
    * process last wrote, so a process another has taken over retires nothing: the other's writes are not in its
    * `liveWrites`
    */
  private def tombstone(writeId: UUID, key: Key, revision: ObjectRevision, free: CleanupEntry,
                        guard: Option[SharedKeyGuard.Item]): Future[Unit] =
    client.transact: tx =>
      given Transaction = tx
      guard.foreach(g => tx.guardKeys(gateway.stateObject, None, List(g)))
      val now = System.currentTimeMillis()
      val failed = Value(InFlightEntries.tombstone(now, committed = false).toByteArray)
      for
        _ <- gateway.inFlight(settled = false)
          .prepareUpdates(List(TKVLInsert(key, failed, requiredRevision = Some(revision))), Nil)
        _ <- gateway.prepareQueueAll(List(
          InFlightEntries.purge(gateway.id, writeId) -> (now + IndexEntries.TombstonePurgeDelay.toMillis),
          free -> now))
      yield ()

  /** What became of an entry: retired; left (live, a tombstone, or a retirement that failed); or left because
    * another process took over the gateway's stamp
    */
  private enum Outcome:
    case Retired, Left, TakenOver

  private def keyText(key: Key): String = key.bytes.map(b => f"${b & 0xFF}%02x").mkString
