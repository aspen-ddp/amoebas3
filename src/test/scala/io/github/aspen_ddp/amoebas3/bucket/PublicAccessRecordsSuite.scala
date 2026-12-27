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
      PublicRules(location = true), PublicRules(read, true, prefixes, true))
    each.map(stored) shouldBe each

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
