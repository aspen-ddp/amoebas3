package io.github.aspen_ddp.amoebas3.gateway

import com.google.protobuf.{ByteString, InvalidProtocolBufferException}
import io.github.aspen_ddp.amoebas3.codec.{CleanupEntry, InFlightEntry}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer}
import io.github.aspen_ddp.aspen.common.util.uuid2byte

import java.util.UUID

/** The format of the values in a gateway's in-flight tree, which tracks content being written */
object InFlightEntries:
  /** An upload's place in the tree: its write id */
  def key(writeId: UUID): Key = Key(uuid2byte(writeId))

  def objectUpload(rootObject: KeyValueObjectPointer): InFlightEntry =
    InFlightEntry(InFlightEntry.Value.Object(InFlightEntry.ObjectUpload(ByteString.copyFrom(rootObject.toArray))))

  /** Marks a finished upload until its purge; `committed` tells the commit's tombstone from the failure's */
  def tombstone(millis: Long, committed: Boolean): InFlightEntry =
    InFlightEntry(InFlightEntry.Value.Tombstone(InFlightEntry.Tombstone(millis, committed)))

  /** A CompleteMultipartUpload's assembly, building its object tree in `rootObject` */
  def assembly(rootObject: KeyValueObjectPointer): InFlightEntry =
    InFlightEntry(InFlightEntry.Value.Assembly(InFlightEntry.Assembly(ByteString.copyFrom(rootObject.toArray))))

  /** Anything that does not parse, or sets no case, is `IllegalStateException`: a damaged or newer value is never
    * "absent"
    */
  def parse(bytes: Array[Byte]): InFlightEntry =
    val entry =
      try InFlightEntry.parseFrom(bytes)
      catch case e: InvalidProtocolBufferException =>
        throw new IllegalStateException("An in-flight entry does not parse", e)
    if entry.value.isEmpty then
      throw new IllegalStateException("An in-flight entry has no case set")
    entry

  /** The cleanup that removes the tombstone of `writeId` from `gatewayId`'s in-flight tree */
  def purge(gatewayId: UUID, writeId: UUID): CleanupEntry =
    CleanupEntry(CleanupEntry.Entry.PurgeInFlight(CleanupEntry.PurgeInFlight(
      ByteString.copyFrom(uuid2byte(gatewayId)), ByteString.copyFrom(uuid2byte(writeId)))))
