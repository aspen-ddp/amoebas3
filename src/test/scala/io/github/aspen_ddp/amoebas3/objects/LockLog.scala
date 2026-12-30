package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.asyncs3.storage.{LegalHold, ObjectLock, ObjectRetention, RetentionMode}

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try}

/** What the requests that a lock may refuse, and those that change one, were answered. Their order is counted, as the
  * clock may stand still between two
  */
final class LockLog(wrong: ConcurrentLinkedQueue[String]):
  import LockLog.*

  private val order = new AtomicLong
  private val asking, acknowledged, weakening = new ConcurrentLinkedQueue[Attempt]
  val refused = new AtomicInteger

  /** Notes a request before it is sent */
  def begin(version: (String, String), weakens: Option[Weakening], sets: ObjectLock): Attempt =
    val attempt = new Attempt(version, weakens, sets, order.incrementAndGet())
    if sets != ObjectLock.None then asking.add(attempt)
    if weakens.isDefined then weakening.add(attempt)
    attempt

  /** Notes what it was answered */
  def end(attempt: Attempt, answer: Try[Any]): Unit = answer match
    case Success(_) =>
      attempt.ended = order.incrementAndGet()
      if attempt.sets != ObjectLock.None then acknowledged.add(attempt)
    case Failure(_: (S3Error.InternalError | S3Error.ServiceUnavailable)) => ()
    case Failure(err) =>
      attempt.ended = 0
      if err.isInstanceOf[S3Error.AccessDenied] then
        refused.incrementAndGet()
        if !mayBeRefused(attempt) then wrong.add(s"${attempt.version} refused a request that no lock explains")

  def request[A](version: (String, String), weakens: Option[Weakening], sets: ObjectLock = ObjectLock.None)
                (send: => Future[A])(using ExecutionContext): Future[A] =
    val attempt = begin(version, weakens, sets)
    send.andThen(end(attempt, _))

  /** Notes a version made with `lock`, before others can know of it */
  def madeWith(key: String, id: Option[String], lock: ObjectLock): Unit =
    end(begin(key -> id.get, None, lock), Success(()))

  /** Whether a lock may refuse `attempt`: a change of the retention only another retention, a delete a hold too, and a
    * change of the hold none. It is one that another request set, or may have
    */
  private def mayBeRefused(attempt: Attempt): Boolean =
    attempt.sets.hold.isEmpty && asking.asScala.exists: other =>
      (other ne attempt) && other.version == attempt.version && other.ended != 0 &&
        (other.sets.retention.isDefined ||
          (attempt.sets.retention.isEmpty && other.sets.hold.contains(LegalHold.On)))

  /** Whether a request was to give `version` any lock */
  def wasAsked(version: (String, String)): Boolean = asking.asScala.exists(_.version == version)

  def size: Int = acknowledged.size

  /** Whether the retention or hold that `lock` set may since have been weakened: by another request that was done, or
    * may have been, after it was sent
    */
  private def mayBeWeakened(lock: Attempt, how: Weakening): Boolean =
    weakening.asScala.exists: other =>
      (other ne lock) && other.version == lock.version && other.weakens.contains(how) && other.ended >= lock.sent

  /** The retentions acknowledged that nothing but time may have ended */
  private def retentions: List[(Attempt, ObjectRetention)] =
    for
      lock <- acknowledged.asScala.toList
      retention <- lock.sets.retention
      if retention.mode == RetentionMode.Compliance || !mayBeWeakened(lock, Weakening.Bypass)
    yield (lock, retention)

  /** The holds acknowledged that nobody may have lifted */
  private def holds: List[Attempt] =
    acknowledged.asScala.toList.filter: lock =>
      lock.sets.hold.contains(LegalHold.On) && !mayBeWeakened(lock, Weakening.Lift)

  /** How many locks must be there at `now` */
  def inForce(now: Long): Int = retentions.count(_._2.until.toEpochMilli > now) + holds.size

  /** The locks that were not kept, by those of the versions stored, read before `now`, and by the times at which
    * versions were known to be removed.
    *
    * It does not notice a version removed too early by a request of unknown outcome if its retention ends before `now`:
    * nobody knows when it went
    */
  def broken(stored: Map[(String, String), ObjectLock], removed: Map[(String, String), Long], now: Long)
      : List[String] =
    val ended = retentions.collect:
      case (lock, retention) if removed.get(lock.version).exists(_ < retention.until.toEpochMilli) =>
        s"${lock.version} was removed before the end of $retention"
    val weaker = retentions.collect:
      case (lock, retention) if retention.until.toEpochMilli > now && !stored.get(lock.version).exists(
          _.retention.exists(r => r.mode == retention.mode && !r.until.isBefore(retention.until))) =>
        s"${lock.version} has ${stored.get(lock.version)}, not $retention"
    val lifted = holds.collect:
      case lock if !stored.get(lock.version).exists(_.hold.contains(LegalHold.On)) =>
        s"${lock.version} has ${stored.get(lock.version)}, not its hold"
    ended ++ weaker ++ lifted

object LockLog:
  /** How a request may weaken a lock, or end what it protects */
  enum Weakening:
    /** It bypasses governance */
    case Bypass
    /** It lifts the hold */
    case Lift

  /** A request about `version`, sent at `sent`, that is to set `sets` of its lock. `ended` is when it was answered to
    * be done, 0 if it was refused, and the end of time while it may or may not have happened
    */
  final class Attempt(val version: (String, String), val weakens: Option[Weakening], val sets: ObjectLock,
                      val sent: Long):
    @volatile var ended: Long = Long.MaxValue
