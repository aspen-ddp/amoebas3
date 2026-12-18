package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec.StagingState
import io.github.aspen_ddp.aspen.common.objects.ByteArrayKeyOrdering
import org.scalatest.funsuite.AnyFunSuite

class RootObjectsSuite extends AnyFunSuite:
  test("offsetKey sorts as the offsets do and round-trips"):
    val offsets = List(0L, 1L, 8L * 1024 * 1024, 5L * 1024 * 1024 * 1024, Long.MaxValue)
    val keys = offsets.map(RootObjects.offsetKey)
    assert(keys.forall(_.bytes.length == 8))
    assert(keys.sorted(using ByteArrayKeyOrdering) == keys)
    assert(keys.reverse.sorted(using ByteArrayKeyOrdering) == keys)
    assert(keys.map(RootObjects.offsetOf) == offsets)

  test("the root object's keys differ"):
    assert(RootObjects.TreeKey != RootObjects.StagingKey)

  test("parseStaging round-trips and refuses an unparsable value"):
    val state = StagingState(bucket = "b", key = "k", startedMillis = 5L)
    assert(RootObjects.parseStaging(state.toByteArray) == state)
    assertThrows[IllegalStateException](RootObjects.parseStaging(Array[Byte](0xFF.toByte, 0xFF.toByte, 0xFF.toByte)))
