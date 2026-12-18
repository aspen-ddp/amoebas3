package io.github.aspen_ddp.amoebas3.tree

import io.github.aspen_ddp.amoebas3.codec.BucketRecord
import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.client.tkvl.Root
import io.github.aspen_ddp.aspen.common.objects.Value
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import com.google.protobuf.ByteString

import java.util.UUID
import scala.util.Try

/** Which tree root of a host entry's value an `EntryRootManager` keeps, and how to read and replace it. The id is
  * persisted in the root manager's encoding, so a field's id never changes. A2's fields are over `BucketRecord`, whose
  * owner id is its `creation_id`; A4 and A6 add theirs
  */
enum RootField(val id: Int):
  /** A bucket's object index */
  case BucketIndex extends RootField(1)
  /** A bucket's multipart uploads */
  case BucketUploads extends RootField(2)

  /** The owner id and the root this field holds in `value`. None when `value` holds no such root: a tombstone, or a
    * value that does not decode as this field's message with an owner id and a root (`BucketRecord` has no tombstone
    * form: anything else under its key, an index tombstone included, fails to decode)
    */
  def read(value: Value, client: AspenClient): Option[(UUID, Root)] = this match
    case BucketIndex | BucketUploads =>
      Try(BucketRecord.parseFrom(value.bytes)).toOption.flatMap: rec =>
        val root = if this == BucketIndex then rec.indexRoot else rec.uploadsRoot
        if rec.creationId.size != 16 || root.isEmpty then
          None
        else
          Try((byte2uuid(rec.creationId.toByteArray), Root(client, root.toByteArray))).toOption

  /** `value` with this field's root replaced by `root`, and everything else, the owner id included, unchanged.
    * `value` must be one `read` decodes
    */
  def write(value: Value, root: Root): Value = this match
    case BucketIndex | BucketUploads =>
      val rec = BucketRecord.parseFrom(value.bytes)
      val encoded = ByteString.copyFrom(root.encode())
      val updated = if this == BucketIndex then rec.withIndexRoot(encoded) else rec.withUploadsRoot(encoded)
      Value(updated.toByteArray)

object RootField:
  /** The field of `id`, if any */
  def fromId(id: Int): Option[RootField] = values.find(_.id == id)
