package io.github.aspen_ddp.amoebas3

import io.github.aspen_ddp.amoebas3.bucket.StaleWritePath
import io.github.aspen_ddp.amoebas3.objects.VersionPlan.StaleRecord
import io.github.aspen_ddp.aspen.client.{TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, KeyNotAtRevision}
import io.github.aspen_ddp.aspen.common.objects.KeyAlreadyExists

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.LongAdder
import scala.concurrent.Future
import scala.jdk.CollectionConverters.*

/** Process-wide counts of the failures that make a write site try again, per site and kind of failure. They only
  * observe: a counted handler returns what it did before. A benchmark reads them with `snapshot` and `delta` to see
  * which sites' transactions collide.
  *
  * Sites: `object.put`, `object.copy`, `object.acl`, `object.tags`, `object.delete` (also the keys that a batch of a
  * DeleteObjects set aside), `object.deleteMany` (those batches), `object.bulkDelete` (those of lifecycle runs),
  * `staging.start`, `staging.step`, `staged.commit`, `staged.fail`, `upload.create`, `upload.complete`,
  * `upload.abort`, `upload.part`, `assembly.start`, `assembly.step`, `bucket.create`, `bucket.delete`,
  * `bucket.removeDamaged`, `bucket.grant`, `bucket.setting`, `bucket.policy`, `bucket.block`,
  * `bucket.acl`, `bucket.ownership`, `bucket.lifecycle`, `lifecycle.claim`, `lifecycle.save`, `lifecycle.abort`,
  * `lifecycle.finish`,
  * `frees.free`, `gateway.register`, `gateway.remove`, `service.create`, `keys.add`, `keys.update`, `keys.remove`,
  * `accounts.create`, `accounts.rename`, `accounts.mark`, `accounts.markNoBuckets`, `accounts.unmark`,
  * `accounts.remove`;
  * `drain.step` (a failure of a cleanup handler, each aborted try and HandlerOverdue included); `purge.split` (a purge's
  * transaction over all its keys that failed, so that they are purged in smaller groups); `stamp.retry` (a stamp's 25
  * ms retry, KeyChanged); `stamp.exit` (an exit because the stamp cannot be held, Other); `caretaker.exit` (the
  * same of another gateway's stamp, held as its caretaker, Other)
  */
object RetryCounters:
  enum Kind:
    case Aborted, Unknown, KeyChanged, Other

  private val counters = new ConcurrentHashMap[(String, Kind), LongAdder]()

  def kindOf(err: Throwable): Kind = err match
    case _: TransactionAborted => Kind.Aborted
    case _: TransactionOutcomeUnknown => Kind.Unknown
    case _: KeyNotAtRevision | _: KeyAlreadyExists | _: InitialNodeAlreadyExists => Kind.KeyChanged
    case _: StaleWritePath | _: StaleRecord => Kind.KeyChanged
    case _ => Kind.Other

  def count(site: String, err: Throwable): Unit = count(site, kindOf(err))

  def count(site: String, kind: Kind): Unit =
    counters.computeIfAbsent((site, kind), _ => new LongAdder()).increment()

  /** Wraps a retryUntilSuccessful failure handler: counts the failure, then delegates */
  def counting(site: String)(onFailure: Throwable => Future[Unit]): Throwable => Future[Unit] =
    err =>
      count(site, err)
      onFailure(err)

  def snapshot(): Map[(String, Kind), Long] =
    counters.asScala.iterator.map((k, v) => k -> v.sum()).toMap

  /** What `after` holds beyond `before`, the entries that grew */
  def delta(before: Map[(String, Kind), Long], after: Map[(String, Kind), Long]): Map[(String, Kind), Long] =
    after.flatMap: (k, v) =>
      val d = v - before.getOrElse(k, 0L)
      if d != 0 then Some(k -> d) else None
