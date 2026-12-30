package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.{AccessCheck, BucketRegistry}
import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.*
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{TieredKeyValueList, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.Future
import scala.jdk.CollectionConverters.*

/** What the suites of DeleteObjects in buckets that keep versions share */
trait BatchDeleteFixtures extends VersionFixtures:
  import ObjectStore.UncertainDelete

  protected type Answer = Either[S3Error, DeleteResult]

  protected def shown(version: Stored): String = Versions.shownId(version.value)

  protected def removed(id: Option[String], marker: Boolean = false): Answer = Right(DeleteResult(id, marker))

  protected def mention(key: String, id: Option[String] = None, condition: Option[DeleteCondition] = None) =
    ObjectIdentifier(key, id, condition)

  /** A store whose DeleteObjects a test sees and disturbs, besides what it can of other requests: `beforeRun` before
    * each read of the index of a batch, `atBatch` once one is staged, both given its number, from 1, and `atAside` as
    * a mention goes to the single delete
    */
  protected class Batches(f: Fixture, registry: Option[BucketRegistry] = None)
      extends VersionSeams(f.gateway, registry.getOrElse(f.buckets)):
    @volatile var beforeRun: Int => Future[Any] = _ => Future.unit
    @volatile var atBatch: Int => Future[Any] = _ => Future.unit
    @volatile var atAside: Int => Future[Any] = _ => Future.unit
    private val runs = new AtomicInteger
    private val singles = new ConcurrentLinkedQueue[(ObjectIdentifier, Option[UncertainDelete])]

    private val bulk = new SeamDelete(f, (n, _) => atBatch(n), registry, Some(this)):
      override private[objects] def read(tree: TieredKeyValueList, keys: Seq[Key]) =
        beforeRun(runs.incrementAndGet()).flatMap(_ => super.read(tree, keys))

    override private[objects] def bulkDelete: BulkDelete = bulk

    /** How often the keys of a batch were read, each run of neighbours by itself */
    def reads: Int = runs.get

    /** The keys of each batch staged */
    def batches: List[Seq[String]] = bulk.attempts

    /** The mentions that went to the single delete, with the attempts of unknown outcome that it went on from */
    def aside: List[(ObjectIdentifier, Option[UncertainDelete])] = singles.asScala.toList

    override private[objects] def delete(request: DeleteObjectRequest, deleteId: UUID, check: AccessCheck,
                                         uncertain: Option[UncertainDelete]): Future[DeleteResult] =
      singles.add((ObjectIdentifier(request.key, request.versionId, request.condition), uncertain))
      atAside(singles.size).flatMap(_ => super.delete(request, deleteId, check, uncertain))

  protected def deleteMany(store: ObjectStore, ids: Seq[ObjectIdentifier],
                           authorize: ObjectIdentifier => Authorize = _ => Authorize.Always,
                           bypass: BypassGovernance = _ => false): Future[Vector[Answer]] =
    store.deleteMany(DeleteObjectsRequest(authorize, Bucket, ids.toVector, bypass)).map: results =>
      results.map(_._1) shouldBe ids.toVector
      results.map(_._2)

  /** `change` the first time, then nothing */
  protected def once(change: => Future[Any]): Int => Future[Any] =
    val done = new AtomicBoolean
    _ => if done.compareAndSet(false, true) then change else Future.unit

  /** `change` once a batch was read `reads` times, a key at a time, before any of its keys is read again */
  protected def readingAgain(store: Batches, reads: Int)(change: => Future[Any]): Unit =
    lazy val changed = change
    store.beforeRun = n => if n > reads then changed else Future.unit

  /** Gives `key`, which has a version, `n` more under it, older ones, whose content is that of its current one, each
    * with the lock that `lock` gives for its place among them, from 0, the oldest
    */
  protected def fill(f: Fixture, key: String, n: Int, lock: Int => ObjectLock = _ => ObjectLock.None): Future[Unit] =
    for
      top <- f.versionsOf(key).map(_.head)
      copies = Vector.tabulate(n): i =>
        val id = VersionId(i + 1L, i.toLong)
        val locked = top.value.withEntry(EntryLocks.set(top.entry, lock(i)))
        val value = Versions.archived(Versions.current(locked, id, isNull = false, None, 0), 1)
        TKVLInsert(VersionId.treeKey(key, id), Value(value.toByteArray), requireDoesNotExist = true)
      _ <- each(copies.grouped(100).toSeq): some =>
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test: versions that never were")
          f.buckets.versionsTree(Bucket, f.record, settled = false).prepareUpdates(some.toList, Nil)
    yield ()
