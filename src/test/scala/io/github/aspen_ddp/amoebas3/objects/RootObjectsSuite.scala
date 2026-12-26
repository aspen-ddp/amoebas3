package io.github.aspen_ddp.amoebas3.objects

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebas3.AmoebaS3Suite
import io.github.aspen_ddp.amoebas3.codec.{RootCount, RootLayout, RootRewrite, StagingState}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.client.tkvl.{Root, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, DataObjectPointer, Key, KeyValueObjectPointer,
  ObjectId, Value}

import org.scalatest.Inspectors.forAll

import java.util.UUID
import scala.concurrent.Future

class RootObjectsSuite extends AmoebaS3Suite:
  test("offsetKey sorts as the offsets do and round-trips"):
    val offsets = List(0L, 1L, 8L * 1024 * 1024, 5L * 1024 * 1024 * 1024, Long.MaxValue)
    val keys = offsets.map(RootObjects.offsetKey)
    assert(keys.forall(_.bytes.length == 8))
    assert(keys.sorted(using ByteArrayKeyOrdering) == keys)
    assert(keys.reverse.sorted(using ByteArrayKeyOrdering) == keys)
    assert(keys.map(RootObjects.offsetOf) == offsets)

  test("the root object's keys differ"):
    val keys = List(RootObjects.TreeKey, RootObjects.StagingKey, RootObjects.CountKey, RootObjects.LayoutKey,
      RootObjects.PartTableKey, RootObjects.SecondTreeKey, RootObjects.RewriteKey)
    assert(keys.distinct.size == keys.size)

  test("parseStaging round-trips and refuses an unparsable value"):
    val state = StagingState(bucket = "b", key = "k", startedMillis = 5L)
    assert(RootObjects.parseStaging(state.toByteArray) == state)
    assertThrows[IllegalStateException](RootObjects.parseStaging(Array[Byte](0xFF.toByte, 0xFF.toByte, 0xFF.toByte)))

  private val unparsable = Value(Array[Byte](0xFF.toByte, 0xFF.toByte, 0xFF.toByte))

  /** The contents of a new root object, changed by `change` and allocated as one that nothing names */
  private def allocated(uniform: Boolean = true, references: Int = 1)
                       (change: Map[Key, Value] => Map[Key, Value] = identity): Future[KeyValueObjectPointer] =
    for
      pool <- client.getStoragePool(radicle.poolId)
      allocator = new PoolObjectAllocator(client, pool)
      tree = new Root(0, ByteArrayKeyOrdering, None, RootObjects.nodeAllocator(client, allocator, 4096),
        TreeKind.DataObjects)
      contents = RootObjects.initial(tree, StagingState(bucket = "b", key = "k"), 4096, uniform, references)
      pointer <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: an object nothing names")
        allocator.allocateKeyValueObject(change(contents))
    yield
      pointer

  private def read(rootObject: KeyValueObjectPointer): Future[RootInfo] =
    RootObjects.read(client, rootObject, client.settledReader)

  atest("a new root object reads as of count 1, with its layout and no part table"):
    audited: _ =>
      for
        uniform <- allocated()()
        other <- allocated(uniform = false)()
        state <- client.settledReader.read(uniform)
        info <- read(uniform)
        otherInfo <- read(other)
      yield
        state.contents.keySet shouldBe
          Set(RootObjects.TreeKey, RootObjects.StagingKey, RootObjects.CountKey, RootObjects.LayoutKey)
        info shouldBe RootInfo(1, state.contents(RootObjects.CountKey).revision, 4096, true, None,
          state.contents(RootObjects.LayoutKey).revision, TreeSlot.First, false, None)
        info.live shouldBe TreeSlot.First
        info.hasSecond shouldBe false
        info.rewrite shouldBe None
        otherInfo.uniform shouldBe false

  atest("a root object allocated with two references reads as of count 2"):
    audited: _ =>
      for
        root <- allocated(references = 2)()
        info <- read(root)
      yield
        info.count shouldBe 2

  atest("a layout naming the second slot, a second tree and a rewrite are read as stored"):
    audited: _ =>
      val key = Key(Array[Byte](1, 2, 3))
      for
        list <- allocated()()
        root <- allocated()(contents => contents ++ Map(
          RootObjects.LayoutKey -> Value(RootLayout(4096, uniform = true, second = true).toByteArray),
          RootObjects.SecondTreeKey -> contents(RootObjects.TreeKey),
          RootObjects.RewriteKey -> Value(rewrite(list.toArray, key).toByteArray)))
        state <- client.settledReader.read(root)
        info <- read(root)
      yield
        info.live shouldBe TreeSlot.Second
        info.hasSecond shouldBe true
        info.layoutRevision shouldBe state.contents(RootObjects.LayoutKey).revision
        info.rewrite shouldBe Some(Rewrite(list, key, state.contents(RootObjects.RewriteKey).revision))

  private def rewrite(waitingList: Array[Byte], key: Key): RootRewrite =
    RootRewrite(ByteString.copyFrom(waitingList), ByteString.copyFrom(key.bytes))


  atest("a root object's count and part table are read as stored"):
    audited: _ =>
      val table = new DataObjectPointer(ObjectId(new UUID(5, 1)), radicle.poolId, new Array[Byte](40))
      for
        root <- allocated()(_ ++ Map(
          RootObjects.CountKey -> Value(RootCount(3).toByteArray),
          RootObjects.PartTableKey -> Value(table.toArray)))
        info <- read(root)
      yield
        info.count shouldBe 3
        info.partTable shouldBe Some(table)

  atest("a missing or damaged count, layout, part table or rewrite fails IllegalStateException"):
    audited: _ =>
      val damages = List[(String, Map[Key, Value] => Map[Key, Value])](
        "no count" -> (_ - RootObjects.CountKey),
        "an unparsable count" -> (_ + (RootObjects.CountKey -> unparsable)),
        "a count of 0" -> (_ + (RootObjects.CountKey -> Value(RootCount(0).toByteArray))),
        "a count below 0" -> (_ + (RootObjects.CountKey -> Value(RootCount(-1).toByteArray))),
        "no layout" -> (_ - RootObjects.LayoutKey),
        "an unparsable layout" -> (_ + (RootObjects.LayoutKey -> unparsable)),
        "a layout of no segment size" -> (_ + (RootObjects.LayoutKey -> Value(RootLayout().toByteArray))),
        "an unparsable part table" -> (_ + (RootObjects.PartTableKey -> unparsable)),
        "an unparsable rewrite" -> (_ + (RootObjects.RewriteKey -> unparsable)),
        "a rewrite whose pointer does not decode" -> (_ + (RootObjects.RewriteKey ->
          Value(rewrite(Array[Byte](1, 2, 3), Key(1)).toByteArray))))
      for
        failures <- Future.traverse(damages)((what, damage) =>
          allocated()(damage).flatMap(root => read(root).failed).map(what -> _))
      yield
        forAll(failures)((_, err) => err shouldBe a [IllegalStateException])
