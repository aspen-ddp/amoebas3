package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec.PartTable
import io.github.aspen_ddp.asyncs3.storage.{Checksum, PartInfo}

import com.google.protobuf.InvalidProtocolBufferException

/** The part table of a multipart object with a root object, which names it (`RootObjects.PartTableKey`): each part's
  * size and checksum, in order
  */
object PartTables:
  def encode(parts: Vector[PartInfo]): Array[Byte] =
    PartTable(parts.map(p => PartTable.Part(p.size, p.checksum.map(IndexEntries.checksumToProto)))).toByteArray

  /** Each part's size and checksum, in order; bytes that do not parse are `IllegalStateException` */
  def decode(bytes: Array[Byte]): Vector[(Long, Option[Checksum])] =
    val table =
      try PartTable.parseFrom(bytes)
      catch case e: InvalidProtocolBufferException =>
        throw new IllegalStateException("A part table does not parse", e)
    table.parts.map(p => (p.size, p.checksum.map(IndexEntries.checksumFromProto))).toVector
