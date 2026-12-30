package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, ObjectLockSettings}
import io.github.aspen_ddp.asyncs3.storage.{DefaultRetention, ObjectLockConfiguration, RetentionMode, RetentionPeriod}

/** The Object Lock settings of a bucket as its record holds them */
private[amoebas3] object BucketLocks:

  /** Whether Object Lock is on, whatever can be read of its settings */
  def isOn(record: BucketRecord): Boolean = record.objectLock.isDefined

  /** The settings, `None` if Object Lock is off. Fails IllegalStateException, logged, if the default retention cannot
    * be read: a version must not go without the one it should get
    */
  def of(record: BucketRecord): Option[ObjectLockConfiguration] = record.objectLock.map: settings =>
    val period = (settings.defaultDays, settings.defaultYears) match
      case (0, 0) => None
      case (days, 0) if days > 0 => Some(RetentionPeriod.Days(days))
      case (0, years) if years > 0 => Some(RetentionPeriod.Years(years))
      case _ => damaged(record, settings)
    (settings.defaultMode, period) match
      case (codec.RetentionMode.RETENTION_NONE, None) => ObjectLockConfiguration()
      case (codec.RetentionMode.RETENTION_GOVERNANCE, Some(some)) => withDefault(RetentionMode.Governance, some)
      case (codec.RetentionMode.RETENTION_COMPLIANCE, Some(some)) => withDefault(RetentionMode.Compliance, some)
      case _ => damaged(record, settings)

  def encode(configuration: ObjectLockConfiguration): ObjectLockSettings =
    configuration.default.fold(ObjectLockSettings()): default =>
      val mode = default.mode match
        case RetentionMode.Governance => codec.RetentionMode.RETENTION_GOVERNANCE
        case RetentionMode.Compliance => codec.RetentionMode.RETENTION_COMPLIANCE
      default.period match
        case RetentionPeriod.Days(count) => ObjectLockSettings(mode, defaultDays = count)
        case RetentionPeriod.Years(count) => ObjectLockSettings(mode, defaultYears = count)

  private def withDefault(mode: RetentionMode, period: RetentionPeriod): ObjectLockConfiguration =
    ObjectLockConfiguration(Some(DefaultRetention(mode, period)))

  private def damaged(record: BucketRecord, settings: ObjectLockSettings): Nothing =
    val err = new IllegalStateException("The default retention of the bucket created as " +
      s"${Buckets.creationId(record)} is damaged: mode ${settings.defaultMode.value}, " +
      s"${settings.defaultDays} days, ${settings.defaultYears} years")
    scribe.error(err.getMessage)
    throw err
