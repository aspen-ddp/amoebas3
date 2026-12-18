package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.SecureRandom
import java.util.{HexFormat, UUID}

/** The key encodings of a bucket's uploads tree (ByteArray ordering) and the ids of uploads.
  *
  * Two key spaces, by a first byte: upload records `0x01 || esc(key) || 0x00 0x00 || id(16)`, where `esc` doubles
  * every 0x00 as `0x00 0xFF` (so they sort by object key bytes, then id, and `esc(prefix)` is a byte prefix of
  * `esc(key)` whenever `prefix` is a prefix of `key`); part records `0x02 || id(16) || partNumber (4, big-endian)`
  */
object UploadKeys:
  private val Hex = HexFormat.of()
  private val random = new SecureRandom()
  private val UploadRecordTag: Byte = 0x01
  private val PartTag: Byte = 0x02

  /** A new upload id: a version 7 UUID (48-bit millisecond time, then random), so ids sort by issue time */
  def newUploadId(): UUID = newUploadId(System.currentTimeMillis())

  private[uploads] def newUploadId(millis: Long): UUID =
    val rand = new Array[Byte](10)
    random.nextBytes(rand)
    val bb = ByteBuffer.wrap(rand)
    val randA = bb.getShort() & 0x0FFFL
    val randB = bb.getLong() & 0x3FFFFFFFFFFFFFFFL
    new UUID(((millis & 0xFFFFFFFFFFFFL) << 16) | (7L << 12) | randA, 0x8000000000000000L | randB)

  /** The id as clients see it: 32 lowercase hex digits */
  def render(id: UUID): String = Hex.formatHex(uuid2byte(id))

  /** The id `s` renders, or none when `s` is not exactly 32 lowercase hex digits */
  def parseId(s: String): Option[UUID] =
    if s.length == 32 && s.forall(c => (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) then
      Some(byte2uuid(Hex.parseHex(s)))
    else
      None

  private def escape(bytes: Array[Byte], out: ByteArrayOutputStream): Unit =
    bytes.foreach: b =>
      out.write(b)
      if b == 0 then out.write(0xFF)

  /** The upload record of upload `id` of object key `key` */
  def uploadKey(key: String, id: UUID): Key =
    val out = new ByteArrayOutputStream()
    out.write(UploadRecordTag)
    escape(key.getBytes(UTF_8), out)
    out.write(0)
    out.write(0)
    out.write(uuid2byte(id))
    Key(out.toByteArray)

  /** The object key and upload id of an upload record's key */
  def uploadKeyParts(k: Key): (String, UUID) =
    val b = k.bytes
    require(b.length >= 19 && b(0) == UploadRecordTag, "not an upload record key")
    val id = byte2uuid(b.slice(b.length - 16, b.length))
    val escaped = b.slice(1, b.length - 18)
    val out = new ByteArrayOutputStream()
    var i = 0
    while i < escaped.length do
      out.write(escaped(i))
      i += (if escaped(i) == 0 then 2 else 1)
    (new String(out.toByteArray, UTF_8), id)

  /** The start of a walk, or a seek, over the upload records of the object keys starting with `prefixUtf8`: a byte
    * prefix of the upload key of every such object key (it has no terminator)
    */
  def keyPrefix(prefixUtf8: Array[Byte]): Array[Byte] =
    val out = new ByteArrayOutputStream()
    out.write(UploadRecordTag)
    escape(prefixUtf8, out)
    out.toByteArray

  /** Above every upload record, below every part record */
  val UploadsEnd: Key = Key(Array[Byte](PartTag))

  def partKey(id: UUID, part: Int): Key =
    Key(ByteBuffer.allocate(21).put(PartTag).put(uuid2byte(id)).putInt(part).array())

  /** At or below every part key of upload `id` (inclusive) */
  def partsStart(id: UUID): Key = Key(PartTag +: uuid2byte(id))

  /** Above every part key of upload `id` (exclusive) */
  def partsEnd(id: UUID): Key =
    Key(ByteBuffer.allocate(22).put(PartTag).put(uuid2byte(id)).putInt(-1).put(0.toByte).array())

  /** Whether `k` is a part record's key, rather than an upload record's */
  def isPartKey(k: Key): Boolean = k.bytes.nonEmpty && k.bytes(0) == PartTag

  def partNumberOf(k: Key): Int =
    require(k.bytes.length == 21 && k.bytes(0) == PartTag, "not a part record key")
    ByteBuffer.wrap(k.bytes, 17, 4).getInt
