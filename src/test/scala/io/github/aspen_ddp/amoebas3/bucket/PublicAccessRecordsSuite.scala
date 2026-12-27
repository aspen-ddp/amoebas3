package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.codec
import io.github.aspen_ddp.asyncs3.storage.{KeyPattern, PublicAccessBlock, PublicRules}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class PublicAccessRecordsSuite extends AnyFunSuite, Matchers:

  private def stored(rules: PublicRules): PublicRules =
    PublicAccessRecords.decode(
      PublicAccessRecords.encode(rules).map(r => codec.PublicRules.parseFrom(r.toByteArray)))

  test("rules with every field come back"):
    val read = Vector(KeyPattern("photos/", true), KeyPattern("één", false), KeyPattern("", true))
    val prefixes = Vector(KeyPattern("", false), KeyPattern("photos/", true))
    val each = List(PublicRules(read = read), PublicRules(listAll = true), PublicRules(listPrefixes = prefixes),
      PublicRules(location = true), PublicRules(readTags = read), PublicRules(readAttributes = read),
      PublicRules(read, true, prefixes, true, read.take(1), read.drop(1)))
    each.map(stored) shouldBe each

  // A round trip does not see two fields swapped in both directions
  test("each rule is in its field"):
    val pattern = Vector(KeyPattern("photos/", true))
    val encoded = Seq(codec.PublicRules.Pattern(text = "photos/", prefix = true))
    PublicAccessRecords.encode(PublicRules(read = pattern)) shouldBe Some(codec.PublicRules(read = encoded))
    PublicAccessRecords.encode(PublicRules(listAll = true)) shouldBe Some(codec.PublicRules(listAll = true))
    PublicAccessRecords.encode(PublicRules(listPrefixes = pattern)) shouldBe
      Some(codec.PublicRules(listPrefixes = encoded))
    PublicAccessRecords.encode(PublicRules(location = true)) shouldBe Some(codec.PublicRules(location = true))
    PublicAccessRecords.encode(PublicRules(readTags = pattern)) shouldBe Some(codec.PublicRules(readTags = encoded))
    PublicAccessRecords.encode(PublicRules(readAttributes = pattern)) shouldBe
      Some(codec.PublicRules(readAttributes = encoded))

  test("each setting of a block is in its field"):
    PublicAccessRecords.encode(PublicAccessBlock(blockPublicAcls = true)) shouldBe
      codec.PublicAccessBlock(blockPublicAcls = true)
    PublicAccessRecords.encode(PublicAccessBlock(ignorePublicAcls = true)) shouldBe
      codec.PublicAccessBlock(ignorePublicAcls = true)
    PublicAccessRecords.encode(PublicAccessBlock(blockPublicPolicy = true)) shouldBe
      codec.PublicAccessBlock(blockPublicPolicy = true)
    PublicAccessRecords.encode(PublicAccessBlock(restrictPublicBuckets = true)) shouldBe
      codec.PublicAccessBlock(restrictPublicBuckets = true)

  test("empty rules are absent"):
    PublicAccessRecords.encode(PublicRules.None) shouldBe None
    stored(PublicRules.None) shouldBe PublicRules.None

  test("all 16 blocks come back"):
    val booleans = List(false, true)
    val blocks =
      for
        a <- booleans
        b <- booleans
        c <- booleans
        d <- booleans
      yield
        PublicAccessBlock(a, b, c, d)
    blocks.map: block =>
      PublicAccessRecords.decode(codec.PublicAccessBlock.parseFrom(PublicAccessRecords.encode(block).toByteArray))
    .shouldBe(blocks)
