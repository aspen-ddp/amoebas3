package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.IndexValue.ObjectEntry
import io.github.aspen_ddp.asyncs3.storage.{LegalHold, ObjectLock, ObjectRetention, RetentionMode}

import java.time.Instant

/** The lock of a version as its entry holds it. What cannot be read counts as locked, and is logged as an error */
private[amoebas3] object EntryLocks:
  /** The end of a retention that cannot be read */
  val NoEnd: Instant = Instant.parse("9999-12-31T23:59:59Z")

  /** The lock of `entry`, `what` it is. A retention whose mode is not known, or a mode or a date without the other, is
    * compliance until `NoEnd`, and a hold that is not known is on
    */
  def of(entry: ObjectEntry, what: => String): ObjectLock =
    def unreadable(): Option[ObjectRetention] =
      scribe.error(s"The retention of $what is damaged, and taken as compliance without an end: mode " +
        s"${entry.retentionMode.value} until ${entry.retainUntilMillis}")
      Some(ObjectRetention(RetentionMode.Compliance, NoEnd))

    def until(mode: RetentionMode): Option[ObjectRetention] =
      if entry.retainUntilMillis > 0 then
        Some(ObjectRetention(mode, Instant.ofEpochMilli(entry.retainUntilMillis)))
      else
        unreadable()

    val retention = entry.retentionMode match
      case codec.RetentionMode.RETENTION_NONE => if entry.retainUntilMillis == 0 then None else unreadable()
      case codec.RetentionMode.RETENTION_GOVERNANCE => until(RetentionMode.Governance)
      case codec.RetentionMode.RETENTION_COMPLIANCE => until(RetentionMode.Compliance)
      case codec.RetentionMode.Unrecognized(_) => unreadable()
    val hold = entry.legalHold match
      case codec.LegalHold.HOLD_UNSET => None
      case codec.LegalHold.HOLD_ON => Some(LegalHold.On)
      case codec.LegalHold.HOLD_OFF => Some(LegalHold.Off)
      case codec.LegalHold.Unrecognized(value) =>
        scribe.error(s"The legal hold of $what is damaged, and taken as on: $value is none")
        Some(LegalHold.On)
    ObjectLock(retention, hold)

  /** `entry` with `lock` in place of the one it has */
  def set(entry: ObjectEntry, lock: ObjectLock): ObjectEntry =
    entry.copy(
      retentionMode = lock.retention.fold(codec.RetentionMode.RETENTION_NONE)(retention => encode(retention.mode)),
      retainUntilMillis = lock.retention.fold(0L)(_.until.toEpochMilli),
      legalHold = lock.hold match
        case None => codec.LegalHold.HOLD_UNSET
        case Some(LegalHold.On) => codec.LegalHold.HOLD_ON
        case Some(LegalHold.Off) => codec.LegalHold.HOLD_OFF)

  /** `entry` with a lock that takes as many bytes as any can */
  def atFullLength(entry: ObjectEntry): ObjectEntry =
    entry.copy(retentionMode = codec.RetentionMode.RETENTION_COMPLIANCE, retainUntilMillis = Long.MaxValue,
      legalHold = codec.LegalHold.HOLD_ON)

  private def encode(mode: RetentionMode): codec.RetentionMode = mode match
    case RetentionMode.Governance => codec.RetentionMode.RETENTION_GOVERNANCE
    case RetentionMode.Compliance => codec.RetentionMode.RETENTION_COMPLIANCE
