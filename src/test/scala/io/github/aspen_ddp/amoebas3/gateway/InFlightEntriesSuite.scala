package io.github.aspen_ddp.amoebas3.gateway

import io.github.aspen_ddp.amoebas3.codec.{CleanupEntry, InFlightEntry}
import io.github.aspen_ddp.aspen.common.objects.{KeyValueObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.util.uuid2byte
import org.scalatest.funsuite.AnyFunSuite

import java.util.UUID

class InFlightEntriesSuite extends AnyFunSuite:
  test("InFlightEntries.parse refuses an unparsable value and one with no case"):
    assertThrows[IllegalStateException](InFlightEntries.parse(Array[Byte](0xFF.toByte, 0xFF.toByte, 0xFF.toByte)))
    assertThrows[IllegalStateException](InFlightEntries.parse(Array.emptyByteArray))

  test("an object upload and a tombstone parse back; the key is the write id; purge names both ids"):
    val root = new KeyValueObjectPointer(ObjectId(new UUID(1, 1)), PoolId(new UUID(2, 0)), new Array[Byte](40))
    InFlightEntries.parse(InFlightEntries.objectUpload(root).toByteArray).value match
      case InFlightEntry.Value.Object(u) => assert(KeyValueObjectPointer(u.rootObject.toByteArray) == root)
      case other => fail(s"not an upload: $other")
    InFlightEntries.parse(InFlightEntries.tombstone(42L, committed = true).toByteArray).value match
      case InFlightEntry.Value.Tombstone(t) => assert(t.finishedMillis == 42L && t.committed)
      case other => fail(s"not a tombstone: $other")
    val (g, w) = (UUID.randomUUID(), UUID.randomUUID())
    assert(InFlightEntries.key(w).bytes.toSeq == uuid2byte(w).toSeq)
    InFlightEntries.purge(g, w).entry match
      case CleanupEntry.Entry.PurgeInFlight(p) =>
        assert(p.gatewayId.toByteArray.toSeq == uuid2byte(g).toSeq)
        assert(p.writeId.toByteArray.toSeq == uuid2byte(w).toSeq)
      case other => fail(s"not a purge: $other")
