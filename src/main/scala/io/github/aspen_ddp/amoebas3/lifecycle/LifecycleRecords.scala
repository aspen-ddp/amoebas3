package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.bucket.BucketSetting
import io.github.aspen_ddp.amoebas3.codec.{LifecycleSettings, Tag}
import io.github.aspen_ddp.asyncs3.storage.{LifecycleConfiguration, LifecycleExpiration, LifecycleFilter,
  LifecycleRule, NoncurrentExpiration}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState

import com.google.protobuf.ByteString
import scalapb.UnknownFieldSet

import java.time.Instant
import scala.util.control.NonFatal

/** The value of `BucketSetting.Lifecycle`: a LifecycleSettings, or the empty value, not set */
private[amoebas3] object LifecycleRecords:
  import LifecycleSettings.Rule

  /** A bucket's rules, and the id that the put which wrote them chose for them */
  final case class Stored(rulesId: ByteString, configuration: LifecycleConfiguration)

  /** The length of the id of rules */
  val IdBytes = 16

  /** The most newer noncurrent versions that a rule may keep, as in S3 */
  private val MostNewerVersions = 100

  def encode(stored: Stored): Array[Byte] =
    LifecycleSettings(stored.rulesId, stored.configuration.rules.map(encode)).toByteArray

  /** `None` for no bytes. Fails InvalidProtocolBufferException or IllegalStateException on damage, as rules that lost a
    * part could delete what the bucket's owner never named: bytes that do not parse, an id of another length, no rule,
    * a rule without its filter, a number of days below 1, a number of newer versions to keep that is not from 1 to
    * `MostNewerVersions`, and a field that is not known, in any message, as that may be a condition whose tag was
    * corrupted. A field that is gone without a trace is not found
    */
  def decode(bytes: Array[Byte]): Option[Stored] =
    Option.when(bytes.nonEmpty):
      val settings = LifecycleSettings.parseFrom(bytes)
      refuseUnknown(settings.unknownFields, "The settings of lifecycle rules")
      if settings.rulesId.size != IdBytes then
        throw new IllegalStateException(s"Lifecycle rules hold an id of ${settings.rulesId.size} bytes")
      if settings.rules.isEmpty then
        throw new IllegalStateException("Lifecycle rules hold an id, but no rule")
      Stored(settings.rulesId, LifecycleConfiguration(settings.rules.map(decode).toVector))

  /** The rules in the settings object `held`, `None` if they are not set. Fails as `decode` */
  def in(held: KeyValueObjectState): Option[Stored] =
    decode(held.contents.get(BucketSetting.Lifecycle.key).fold(Array.emptyByteArray)(_.value.bytes))

  /** The rules in the settings object `held` of `bucket`, `None` if they are not set. Fails as `decode`, logged */
  def read(bucket: String, held: KeyValueObjectState): Option[Stored] =
    try in(held)
    catch
      case NonFatal(err) =>
        logDamage(bucket, err)
        throw err

  /** Logs that the rules of `bucket` do not decode, for `err` */
  def logDamage(bucket: String, err: Throwable): Unit =
    scribe.error(s"The lifecycle rules of bucket $bucket are damaged, and not applied: nothing expires until they " +
      s"are put again: $err")

  private def refuseUnknown(fields: UnknownFieldSet, what: String): Unit =
    if fields.asMap.nonEmpty then
      throw new IllegalStateException(s"$what hold fields that are not known: ${fields.asMap.keys.mkString(", ")}")

  private def encode(rule: LifecycleRule): Rule =
    Rule(
      id = rule.id,
      enabled = rule.enabled,
      filter = Some(Rule.Filter(
        prefix = rule.filter.prefix,
        tags = rule.filter.tags.map(Tag(_, _)),
        sizeGreaterThan = rule.filter.sizeGreaterThan,
        sizeLessThan = rule.filter.sizeLessThan,
        inRule = rule.filter.inRule)),
      expiration = rule.expiration match
        case None => Rule.Expiration.Empty
        case Some(LifecycleExpiration.Days(days)) => Rule.Expiration.Days(days)
        case Some(LifecycleExpiration.Date(date)) => Rule.Expiration.DateMillis(date.toEpochMilli)
        case Some(LifecycleExpiration.ExpiredDeleteMarker(value)) => Rule.Expiration.ExpiredDeleteMarker(value),
      abortUploadsAfterDays = rule.abortUploadsAfterDays,
      noncurrentExpiration = rule.noncurrentExpiration.map(n => Rule.Noncurrent(n.days, n.newerVersions)))

  private def decode(rule: Rule): LifecycleRule =
    // A number that was lost reads as 0
    def atLeastOne(days: Int): Int =
      if days < 1 then
        throw new IllegalStateException(s"Lifecycle rule ${rule.id} holds $days days")
      days
    def newerVersions(kept: Int): Int =
      if kept < 1 || kept > MostNewerVersions then
        throw new IllegalStateException(s"Lifecycle rule ${rule.id} keeps $kept newer versions")
      kept
    // Always written: without it the rule would name every object
    val filter = rule.filter.getOrElse:
      throw new IllegalStateException(s"Lifecycle rule ${rule.id} holds no filter")
    // Every message within a rule
    (List(rule.unknownFields, filter.unknownFields) ++ filter.tags.map(_.unknownFields) ++
      rule.noncurrentExpiration.map(_.unknownFields))
      .foreach(refuseUnknown(_, s"The parts of lifecycle rule ${rule.id}"))
    LifecycleRule(
      id = rule.id,
      enabled = rule.enabled,
      filter = LifecycleFilter(
        prefix = filter.prefix,
        tags = filter.tags.map(tag => tag.key -> tag.value).toVector,
        sizeGreaterThan = filter.sizeGreaterThan,
        sizeLessThan = filter.sizeLessThan,
        inRule = filter.inRule),
      expiration = rule.expiration match
        case Rule.Expiration.Empty => None
        case Rule.Expiration.Days(days) => Some(LifecycleExpiration.Days(atLeastOne(days)))
        case Rule.Expiration.DateMillis(millis) => Some(LifecycleExpiration.Date(Instant.ofEpochMilli(millis)))
        case Rule.Expiration.ExpiredDeleteMarker(value) => Some(LifecycleExpiration.ExpiredDeleteMarker(value)),
      abortUploadsAfterDays = rule.abortUploadsAfterDays.map(atLeastOne),
      noncurrentExpiration =
        rule.noncurrentExpiration.map: n =>
          NoncurrentExpiration(atLeastOne(n.days), n.newerVersions.map(newerVersions)))
