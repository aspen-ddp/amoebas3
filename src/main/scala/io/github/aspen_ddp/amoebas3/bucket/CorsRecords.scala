package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.codec.CorsSettings
import io.github.aspen_ddp.asyncs3.storage.{CorsConfiguration, CorsRule}

/** The value of `BucketSetting.Cors`: a CorsSettings, whose encoding without rules is the empty value, not set */
private[amoebas3] object CorsRecords:

  def encode(c: CorsConfiguration): Array[Byte] =
    CorsSettings(c.rules.map(rule => CorsSettings.Rule(
      id = rule.id,
      allowedMethods = rule.allowedMethods,
      allowedOrigins = rule.allowedOrigins,
      allowedHeaders = rule.allowedHeaders,
      exposeHeaders = rule.exposeHeaders,
      maxAgeSeconds = rule.maxAgeSeconds))).toByteArray

  /** `None` without rules. Throws InvalidProtocolBufferException if `bytes` do not parse */
  def decode(bytes: Array[Byte]): Option[CorsConfiguration] =
    val rules = CorsSettings.parseFrom(bytes).rules.toVector.map(rule => CorsRule(
      allowedMethods = rule.allowedMethods.toVector,
      allowedOrigins = rule.allowedOrigins.toVector,
      allowedHeaders = rule.allowedHeaders.toVector,
      exposeHeaders = rule.exposeHeaders.toVector,
      maxAgeSeconds = rule.maxAgeSeconds,
      id = rule.id))
    Option.when(rules.nonEmpty)(CorsConfiguration(rules))
