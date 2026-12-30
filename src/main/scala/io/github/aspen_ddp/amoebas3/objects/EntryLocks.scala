package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.bucket.BucketLocks
import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.amoebas3.codec.IndexValue.ObjectEntry
import io.github.aspen_ddp.asyncs3.storage.{LegalHold, ObjectLock, ObjectLockRules, ObjectRetention, RetentionMode}

import scalapb.{GeneratedMessage, UnknownFieldSet}

import java.time.Instant

/** The lock of a version as its entry holds it. What cannot be read counts as locked. Who reads it for a request logs
  * that (`logDamage`)
  */
private[amoebas3] object EntryLocks:
  /** The end of a retention that cannot be read */
  val NoEnd: Instant = Instant.parse("9999-12-31T23:59:59Z")

  /** The lock of `entry` */
  def of(entry: ObjectEntry): ObjectLock = decode(entry.retentionMode, entry.retainUntilMillis, entry.legalHold)

  /** The lock that three fields hold, of an entry or an upload's record. A retention whose mode is not known, or a mode
    * or a date without the other, is compliance until `NoEnd`, and a hold that is not known is on
    */
  def decode(mode: codec.RetentionMode, untilMillis: Long, hold: codec.LegalHold): ObjectLock =
    def until(mode: RetentionMode) = Some(ObjectRetention(mode, Instant.ofEpochMilli(untilMillis)))
    val retention = mode match
      case _ if !isReadable(mode, untilMillis) => Some(ObjectRetention(RetentionMode.Compliance, NoEnd))
      case codec.RetentionMode.RETENTION_GOVERNANCE => until(RetentionMode.Governance)
      case codec.RetentionMode.RETENTION_COMPLIANCE => until(RetentionMode.Compliance)
      case _ => None
    val held = hold match
      case codec.LegalHold.HOLD_UNSET => None
      case codec.LegalHold.HOLD_ON | codec.LegalHold.Unrecognized(_) => Some(LegalHold.On)
      case codec.LegalHold.HOLD_OFF => Some(LegalHold.Off)
    ObjectLock(retention, held)

  /** Whether the retention of `entry`, or that it has none, can be read */
  def isRetentionReadable(entry: ObjectEntry): Boolean = isReadable(entry.retentionMode, entry.retainUntilMillis)

  /** Whether the two make a retention, or none */
  private def isReadable(mode: codec.RetentionMode, untilMillis: Long): Boolean = mode match
    case codec.RetentionMode.RETENTION_NONE => untilMillis == 0
    case codec.RetentionMode.RETENTION_GOVERNANCE | codec.RetentionMode.RETENTION_COMPLIANCE => untilMillis > 0
    case codec.RetentionMode.Unrecognized(_) => false

  /** Logs, as an error, what of the lock of `entry` cannot be read, if anything. `what` the entry is of */
  def logDamage(entry: ObjectEntry, what: => String): Unit =
    logDamage(entry.retentionMode, entry.retainUntilMillis, entry.legalHold, what)

  /** The same of the lock that `decode` is given */
  def logDamage(mode: codec.RetentionMode, untilMillis: Long, hold: codec.LegalHold, what: => String): Unit =
    if !isReadable(mode, untilMillis) then
      scribe.error(s"The retention of $what is damaged, and taken as compliance without an end: mode " +
        s"${mode.value} until $untilMillis")
    hold match
      case codec.LegalHold.Unrecognized(value) =>
        scribe.error(s"The legal hold of $what is damaged, and taken as on: $value is none")
      case _ => ()

  /** Whether `message`, a whole value of an index or a whole upload record, has fields that are not known, itself or in
    * any message within it. One of them may be the lock's: its tag is damaged, or the length of a message is, which
    * then took it in, or left it to the one around it
    */
  def mayHideOne(message: GeneratedMessage): Boolean =
    // A message is a case class of its fields, those not known the last
    def isIn(part: Any): Boolean = part match
      case unknown: UnknownFieldSet => unknown.asMap.nonEmpty
      case parts: Iterable[?] => parts.exists(isIn)
      case fields: Product => fields.productIterator.exists(isIn)
      case _ => false
    isIn(message)

  /** `entry`, a new version in the bucket that `record` describes, with the lock it gets: what the write asked for,
    * else the bucket's default retention, counted from the entry's time. Fails as `BucketLocks.of` if that is needed
    * and damaged
    */
  def onWrite(entry: ObjectEntry, asked: ObjectLock, record: BucketRecord): ObjectEntry =
    val settings = if asked.retention.isDefined then None else BucketLocks.of(record)
    set(entry, ObjectLockRules.onWrite(asked, settings, Instant.ofEpochMilli(entry.lastModifiedMillis)))

  /** `entry` with `lock` in place of the one it has */
  def set(entry: ObjectEntry, lock: ObjectLock): ObjectEntry =
    val (mode, untilMillis, hold) = encode(lock)
    entry.copy(retentionMode = mode, retainUntilMillis = untilMillis, legalHold = hold)

  /** `entry` with the retention `retention`, its hold as it is stored */
  def setRetention(entry: ObjectEntry, retention: ObjectRetention): ObjectEntry =
    val (mode, untilMillis, _) = encode(ObjectLock(retention = Some(retention)))
    entry.copy(retentionMode = mode, retainUntilMillis = untilMillis)

  /** `entry` with the legal hold `hold`, its retention as it is stored */
  def setHold(entry: ObjectEntry, hold: LegalHold): ObjectEntry =
    entry.copy(legalHold = encode(ObjectLock(hold = Some(hold)))._3)

  /** The three fields that hold `lock`: what `decode` reads */
  def encode(lock: ObjectLock): (codec.RetentionMode, Long, codec.LegalHold) =
    val mode = lock.retention.map(_.mode) match
      case None => codec.RetentionMode.RETENTION_NONE
      case Some(RetentionMode.Governance) => codec.RetentionMode.RETENTION_GOVERNANCE
      case Some(RetentionMode.Compliance) => codec.RetentionMode.RETENTION_COMPLIANCE
    val hold = lock.hold match
      case None => codec.LegalHold.HOLD_UNSET
      case Some(LegalHold.On) => codec.LegalHold.HOLD_ON
      case Some(LegalHold.Off) => codec.LegalHold.HOLD_OFF
    (mode, lock.retention.fold(0L)(_.until.toEpochMilli), hold)

  /** `entry` with a lock that takes as many bytes as any can */
  def atFullLength(entry: ObjectEntry): ObjectEntry =
    entry.copy(retentionMode = codec.RetentionMode.RETENTION_COMPLIANCE, retainUntilMillis = Long.MaxValue,
      legalHold = codec.LegalHold.HOLD_ON)
