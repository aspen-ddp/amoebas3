package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key}
import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID

class UploadKeysSuite extends AnyFunSuite:
  private val keys = Vector("a", "a\u0000", "a/b", "ab", "b", "", "\u0000", "a\u0000\u0000b")

  private def ids = Vector(new UUID(1L, -5L), new UUID(2L, 0L))

  private def compareBytes(a: Array[Byte], b: Array[Byte]): Int =
    java.util.Arrays.compareUnsigned(a, b)

  test("upload keys sort by object key bytes then upload id"):
    val all = for k <- keys; id <- ids yield (k, id)
    val expected = all.sortWith: (x, y) =>
      val c = compareBytes(x._1.getBytes(UTF_8), y._1.getBytes(UTF_8))
      if c != 0 then c < 0 else compareBytes(io.github.aspen_ddp.aspen.common.util.uuid2byte(x._2),
        io.github.aspen_ddp.aspen.common.util.uuid2byte(y._2)) < 0
    val sorted = all.sortBy((k, id) => UploadKeys.uploadKey(k, id))(using ByteArrayKeyOrdering)
    assert(sorted == expected)

  test("keyPrefix of a prefix is a byte prefix of the upload key of every key it prefixes"):
    for
      k <- keys
      i <- 0 to k.length
      id <- ids
    do
      val prefix = k.substring(0, i)
      val p = UploadKeys.keyPrefix(prefix.getBytes(UTF_8))
      val full = UploadKeys.uploadKey(k, id).bytes
      assert(full.startsWith(p), s"prefix '$prefix' of '$k'")
    // and a key that is not prefixed is not under it
    val p = UploadKeys.keyPrefix("a\u0000".getBytes(UTF_8))
    assert(!UploadKeys.uploadKey("a", ids.head).bytes.startsWith(p))
    assert(!UploadKeys.uploadKey("ab", ids.head).bytes.startsWith(p))

  test("uploadKeyParts inverts uploadKey"):
    for k <- keys :+ "pütöbject/𝄞"; id <- ids do
      assert(UploadKeys.uploadKeyParts(UploadKeys.uploadKey(k, id)) == (k, id))

  test("upload ids are 32 hex, parse back, refuse 31 chars, uppercase-free garbage and non-hex"):
    val id = UploadKeys.newUploadId()
    val s = UploadKeys.render(id)
    assert(s.length == 32 && s.forall("0123456789abcdef".contains(_)))
    assert(UploadKeys.parseId(s).contains(id))
    assert(id.version == 7 && id.variant == 2)
    assert(UploadKeys.parseId(s.drop(1)).isEmpty)
    assert(UploadKeys.parseId(s + "0").isEmpty)
    assert(UploadKeys.parseId("g" + s.drop(1)).isEmpty)
    assert(UploadKeys.parseId("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz").isEmpty)
    assert(UploadKeys.parseId("").isEmpty)
    assert(UploadKeys.parseId(s.take(8) + "-" + s.drop(9)).isEmpty)
    assert(UploadKeys.parseId("ABCDEF0123456789ABCDEF0123456789").isEmpty)

  test("ids issued 2 ms apart sort in issue order"):
    val base = 1_700_000_000_000L
    val issued = (0 until 200).map(i => UploadKeys.newUploadId(base + 2L * i))
    assert(issued.map(UploadKeys.render).sorted == issued.map(UploadKeys.render))
    assert(issued.map(UploadKeys.uploadKey("k", _)).sorted(using ByteArrayKeyOrdering) ==
      issued.map(UploadKeys.uploadKey("k", _)))

  test("part keys sort by part number within an upload and stay inside partsStart..partsEnd"):
    val id = ids.head
    val parts = Vector(1, 255, 256, 10000)
    val pk = parts.map(UploadKeys.partKey(id, _))
    assert(pk.sorted(using ByteArrayKeyOrdering) == pk)
    assert(pk.map(UploadKeys.partNumberOf) == parts)
    val ord = ByteArrayKeyOrdering
    for k <- pk do
      assert(ord.compare(UploadKeys.partsStart(id), k) < 0)
      assert(ord.compare(k, UploadKeys.partsEnd(id)) < 0)
    // another upload's parts, and upload records, are outside
    val other = new UUID(id.getMostSignificantBits, id.getLeastSignificantBits + 1)
    assert(ord.compare(UploadKeys.partKey(other, 1), UploadKeys.partsEnd(id)) > 0)
    assert(ord.compare(UploadKeys.partKey(id, 1), UploadKeys.UploadsEnd) > 0)
    assert(ord.compare(UploadKeys.uploadKey("\u00ff\u00ff", id), UploadKeys.UploadsEnd) < 0)
