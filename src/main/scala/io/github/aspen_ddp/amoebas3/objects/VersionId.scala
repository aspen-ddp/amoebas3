package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.tree.KeyEscape
import io.github.aspen_ddp.aspen.common.objects.Key

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.HexFormat

/** Where a version is among those of its key: `ordinal` is greater the newer it is, and `random` tells it from any
  * other. Both count as unsigned. Ordered newest first
  */
final case class VersionId(ordinal: Long, random: Long):

  /** The id as clients see it: 32 lowercase hex digits. The null version is shown as `null` instead
    * (`Versions.shownId`)
    */
  def render: String = HexFormat.of().formatHex(bytes)

  /** The place just before this one, newest first: no id is between them */
  def justNewer: VersionId =
    if random != 0 then VersionId(ordinal, random - 1) else VersionId(ordinal + 1, -1)

  /** The ordinal, then the random number, big-endian: 16 bytes */
  def bytes: Array[Byte] = ByteBuffer.allocate(VersionId.Bytes).putLong(ordinal).putLong(random).array()

/** The ids of versions, and the key encoding of a bucket's versions tree (ByteArray ordering):
  * `esc(key) || 0x00 0x00 || ~ordinal (8) || random (8)`, with the escape of `KeyEscape`. So its keys sort as in the
  * index, and the versions of one key follow newest first
  */
object VersionId:
  private val Bytes = 16

  /** What a tree key has after the escaped key */
  private val TailBytes = 2 + Bytes

  given Ordering[VersionId] = (a, b) =>
    val byOrdinal = java.lang.Long.compareUnsigned(b.ordinal, a.ordinal)
    if byOrdinal != 0 then
      byOrdinal
    else
      java.lang.Long.compareUnsigned(a.random, b.random)

  /** The id `s` renders, or none when `s` is not exactly 32 lowercase hex digits */
  def parse(s: String): Option[VersionId] =
    if s.length == 2 * Bytes && s.forall(c => (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) then
      Some(of(HexFormat.of().parseHex(s)))
    else
      None

  /** The id whose `bytes` are `bytes` */
  def of(bytes: Array[Byte]): VersionId =
    require(bytes.length == Bytes, s"a version id of ${bytes.length} bytes")
    val buffer = ByteBuffer.wrap(bytes)
    VersionId(buffer.getLong(), buffer.getLong())

  /** The key of version `id` of the object key `key` in the versions tree */
  def treeKey(key: String, id: VersionId): Key = Key(keyStart(key) ++ VersionId(~id.ordinal, id.random).bytes)

  /** The object key and the version id of a key of the versions tree */
  def keyParts(k: Key): (String, VersionId) =
    val escaped = k.bytes.dropRight(TailBytes)
    val tail = k.bytes.drop(escaped.length)
    require(tail.length == TailBytes && tail(0) == 0 && tail(1) == 0, "not a key of a versions tree")
    val inverted = of(tail.drop(2))
    (new String(KeyEscape.unescape(escaped), UTF_8), VersionId(~inverted.ordinal, inverted.random))

  /** The start of every tree key of a version of `key`, and of no other: before them all */
  def keyStart(key: String): Array[Byte] = prefixStart(key.getBytes(UTF_8)) ++ Array[Byte](0, 0)

  /** Past every tree key of a version of `key`, and before those of any key after it */
  def keyEnd(key: String): Key = Key(prefixStart(key.getBytes(UTF_8)) ++ Array[Byte](0, 1))

  /** The start of every tree key of a version of an object key that starts with `prefixUtf8` */
  def prefixStart(prefixUtf8: Array[Byte]): Array[Byte] =
    val out = new ByteArrayOutputStream()
    KeyEscape.escape(prefixUtf8, out)
    out.toByteArray
