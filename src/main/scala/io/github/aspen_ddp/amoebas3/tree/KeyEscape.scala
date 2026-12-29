package io.github.aspen_ddp.amoebas3.tree

import java.io.ByteArrayOutputStream

/** S3 keys at the start of a tree's keys (ByteArray ordering). Every 0x00 is doubled as `0x00 0xFF`, so that with
  * `0x00 0x00` after it an escaped key sorts among others as the key itself does, whatever follows, and
  * `escape(prefix)` is a byte prefix of `escape(key)` whenever `prefix` is one of `key`
  */
private[amoebas3] object KeyEscape:

  /** Writes `bytes`, escaped, to `out` */
  def escape(bytes: Array[Byte], out: ByteArrayOutputStream): Unit =
    bytes.foreach: b =>
      out.write(b)
      if b == 0 then out.write(0xFF)

  /** What `escape` wrote as `escaped` */
  def unescape(escaped: Array[Byte]): Array[Byte] =
    val out = new ByteArrayOutputStream()
    var i = 0
    while i < escaped.length do
      out.write(escaped(i))
      i += (if escaped(i) == 0 then 2 else 1)
    out.toByteArray
