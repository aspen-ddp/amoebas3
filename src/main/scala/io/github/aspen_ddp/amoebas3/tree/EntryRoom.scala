package io.github.aspen_ddp.amoebas3.tree

import io.github.aspen_ddp.asyncs3.s3.S3Error
import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.client.tkvl.Root
import io.github.aspen_ddp.aspen.common.objects.Key

import com.google.protobuf.ByteString

import scala.util.Try

/** Whether an entry can stay in a tree whatever its neighbours. Aspen takes an entry that just fits its node, but such
  * a node may then be impossible to split: that fails the write of a neighbouring key, and goes on failing. So an entry
  * of a bucket's trees must fit a node of its own between the longest bounds
  */
private[amoebas3] object EntryRoom:
  /** The longest key of a bucket's index: an S3 key's */
  val IndexKeyBytes: Int = 1024

  /** The longest key of a bucket's uploads tree: an upload record's, which doubles each NUL of the S3 key and puts 19
    * bytes around it (`UploadKeys.uploadKey`)
    */
  val UploadKeyBytes: Int = 2 * IndexKeyBytes + 19

  /** The longest key of a bucket's versions tree: it doubles each NUL of the S3 key and puts 18 bytes after it
    * (`VersionId.treeKey`)
    */
  val VersionKeyBytes: Int = 2 * IndexKeyBytes + 18

  /** What a node's two bounds and its pointer to the next node, which repeats a bound, can take in a tree of keys of up
    * to `longestKey` bytes, and its own fields. Those, with the entry's revision, timestamp and lengths, are at most 76
    * bytes
    */
  def boundsBytes(longestKey: Int): Int = 3 * longestKey + 512

  /** The most bytes of key and value in a tree of `nodeSize`-byte nodes and keys of up to `longestKey` bytes. In small
    * nodes the bounds would leave too little for nearly any entry, so an entry of half a node is taken, which may still
    * block a split
    */
  def most(nodeSize: Int, longestKey: Int): Int = math.max(nodeSize - boundsBytes(longestKey), nodeSize / 2)

  /** InvalidRequest if `key` and `value` take more than `most`, and more than `replaced`, the value there now, did */
  def check(nodeSize: Int, longestKey: Int, key: Key, value: Array[Byte],
            replaced: Option[Array[Byte]]): Either[S3Error, Unit] =
    val size = key.bytes.length + value.length
    val limit = most(nodeSize, longestKey)
    if size <= limit || replaced.exists(_.length >= value.length) then
      Right(())
    else
      Left(S3Error.InvalidRequest(
        s"The object's key, headers, metadata, tags and small content are too large together: $size bytes, " +
          s"of at most $limit"))

  /** `check` in the tree whose encoded root is `root`, a field of the bucket's record. A root that does not decode
    * passes: the write itself then fails, as every use of the tree does
    */
  def checkIn(client: AspenClient, root: ByteString, longestKey: Int, key: Key, value: Array[Byte],
              replaced: Option[Array[Byte]]): Either[S3Error, Unit] =
    Try(Root(client, root.toByteArray).nodeAllocator.getMaxNodeSize(0)).toOption match
      case Some(nodeSize) => check(nodeSize, longestKey, key, value, replaced)
      case None => Right(())
