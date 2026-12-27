package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.asyncs3.storage.{KeyPattern, PublicAccessBlock, PublicRules}

/** What a bucket's record holds of its public access: the rules of its policy, absent if they give nothing, and its
  * public access block, absent if it has none
  */
private[amoebas3] object PublicAccessRecords:

  def encode(rules: PublicRules): Option[codec.PublicRules] =
    Option.when(!rules.isEmpty):
      codec.PublicRules(
        read = rules.read.map(encode),
        listAll = rules.listAll,
        listPrefixes = rules.listPrefixes.map(encode),
        location = rules.location,
        readTags = rules.readTags.map(encode),
        readAttributes = rules.readAttributes.map(encode))

  def decode(rules: Option[codec.PublicRules]): PublicRules =
    rules.fold(PublicRules.None): r =>
      PublicRules(
        read = r.read.map(decode).toVector,
        listAll = r.listAll,
        listPrefixes = r.listPrefixes.map(decode).toVector,
        location = r.location,
        readTags = r.readTags.map(decode).toVector,
        readAttributes = r.readAttributes.map(decode).toVector)

  def encode(block: PublicAccessBlock): codec.PublicAccessBlock =
    codec.PublicAccessBlock(
      blockPublicAcls = block.blockPublicAcls,
      ignorePublicAcls = block.ignorePublicAcls,
      blockPublicPolicy = block.blockPublicPolicy,
      restrictPublicBuckets = block.restrictPublicBuckets)

  def decode(block: codec.PublicAccessBlock): PublicAccessBlock =
    PublicAccessBlock(
      blockPublicAcls = block.blockPublicAcls,
      ignorePublicAcls = block.ignorePublicAcls,
      blockPublicPolicy = block.blockPublicPolicy,
      restrictPublicBuckets = block.restrictPublicBuckets)

  private def encode(pattern: KeyPattern): codec.PublicRules.Pattern =
    codec.PublicRules.Pattern(pattern.text, pattern.prefix)

  private def decode(pattern: codec.PublicRules.Pattern): KeyPattern = KeyPattern(pattern.text, pattern.prefix)
