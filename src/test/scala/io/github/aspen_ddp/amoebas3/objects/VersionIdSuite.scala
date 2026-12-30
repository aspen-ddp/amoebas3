package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.tree.EntryRoom
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key}

import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets.UTF_8

class VersionIdSuite extends AnyFunSuite:

  private val nul = "\u0000"

  /** Among them keys that are the start of others, and hold NULs, which the tree's keys escape */
  private val keys = List("a", s"a$nul", s"a$nul${nul}b", s"a${nul}b", "a/b", "ab", "é", nul, nul * 1024)

  private val ordinals = List(1L, 2L, Long.MaxValue)

  private val ids = for ordinal <- ordinals; random <- List(0L, 7L, -1L) yield VersionId(ordinal, random)

  private def startsWith(key: Key, start: Array[Byte]): Boolean = key.bytes.startsWith(start)

  test("an id is shown as 32 lowercase hex digits, and read back"):
    assert(VersionId(1, 0xABL).render == "000000000000000100000000000000ab")
    for id <- VersionId(-1, 3) :: ids do
      assert(id.render.matches("[0-9a-f]{32}"))
      assert(VersionId.parse(id.render).contains(id))
      assert(id.bytes.length == 16)
      assert(VersionId.of(id.bytes) == id)

  test("nothing else is an id"):
    val id = VersionId(1, 0xABL).render
    for other <- List("", "null", id.toUpperCase, id.drop(1), id + "0", id.dropRight(1) + "g", s" ${id.drop(1)}") do
      assert(VersionId.parse(other).isEmpty, other)

  test("the tree's keys sort by the object's key as in the index, then newest first"):
    val inOrder =
      for
        key <- keys.sortBy(IndexEntries.indexKey)(using ByteArrayKeyOrdering)
        ordinal <- ordinals.reverse
        // As unsigned numbers
        random <- List(0L, 7L, -1L)
      yield (key, VersionId(ordinal, random))
    val byTreeKey = inOrder.reverse.sortBy((key, id) => VersionId.treeKey(key, id))(using ByteArrayKeyOrdering)
    assert(byTreeKey == inOrder)
    assert(ids.sorted == ids.sortBy(VersionId.treeKey("a", _))(using ByteArrayKeyOrdering))

  test("a tree key gives back its parts"):
    for key <- keys; id <- ids do
      assert(VersionId.keyParts(VersionId.treeKey(key, id)) == (key, id))

  test("a key of another form is refused"):
    for bytes <- List(new Array[Byte](17), Array.fill[Byte](18)(1), "a".getBytes(UTF_8)) do
      assertThrows[IllegalArgumentException](VersionId.keyParts(Key(bytes)))

  test("the longest tree key is that of a key of NULs, and is what EntryRoom counts"):
    assert(VersionId.treeKey(nul * 1024, VersionId(1, 0)).bytes.length == 2066)
    assert(EntryRoom.VersionKeyBytes == 2066)

  test("keyStart begins the versions of its key alone, prefixStart those of every key with the prefix"):
    for key <- keys; other <- keys; id <- ids do
      val treeKey = VersionId.treeKey(other, id)
      assert(startsWith(treeKey, VersionId.keyStart(key)) == (key == other))
      assert(startsWith(treeKey, VersionId.prefixStart(key.getBytes(UTF_8))) == other.startsWith(key))

  test("keyEnd is past the versions of its key and those before it, and before those of the keys after it"):
    for key <- keys; other <- keys; id <- ids do
      val isBefore = ByteArrayKeyOrdering.compare(VersionId.treeKey(other, id), VersionId.keyEnd(key)) < 0
      val isAfter = ByteArrayKeyOrdering.compare(IndexEntries.indexKey(other), IndexEntries.indexKey(key)) > 0
      assert(isBefore == !isAfter, s"$other, $key")

  test("justNewer is the place next to an id"):
    val newer = Map(VersionId(5, 7) -> VersionId(5, 6), VersionId(5, 0) -> VersionId(6, -1),
      VersionId(5, -1) -> VersionId(5, -2))
    for (id, expected) <- newer do
      assert(id.justNewer == expected)
      assert(Ordering[VersionId].lt(expected, id))
