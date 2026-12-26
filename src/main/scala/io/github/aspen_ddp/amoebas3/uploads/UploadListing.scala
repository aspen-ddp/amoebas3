package io.github.aspen_ddp.amoebas3.uploads

import io.github.aspen_ddp.amoebas3.tree.TreeListing
import io.github.aspen_ddp.asyncs3.storage.{ListUploadsRequest, ListUploadsResult, Listed, Listing, UploadInfo}
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key}

import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** A page of ListMultipartUploads, read from a bucket's uploads tree: the library's pager decides what is listed,
  * this walks the upload records in key order (object key, then id) and offers it every live upload, once per
  * upload, leaving the ended ones out. Common prefixes are skipped as `IndexListing` skips them, by seeks on escaped
  * object keys (`UploadKeys.keyPrefix`)
  */
object UploadListing:

  /** The page of `r` from `tree`'s upload records. `tree` is settled by the caller. `walkStarted` is told the key
    * each walk of the tree starts at.
    *
    * With `afterUploadId` (and `afterKey`), the walk starts just past that upload, and the pager has no `after`;
    * without it, the pager's `after` is `afterKey`, past every upload of that key: as the in-memory backend. An
    * `afterUploadId` that is not an id is compared with ids as a string, as there too. A
    * damaged record is logged and left out: nothing can be said of its upload, and it does not keep the bucket
    */
  def page(tree: TieredKeyValueList, r: ListUploadsRequest, walkStarted: Array[Byte] => Unit)
          (using ExecutionContext): Future[ListUploadsResult] =
    val marker = r.afterKey.zip(r.afterUploadId)
    val pager = Listing.Pager[UploadInfo](r.prefix, r.delimiter, if marker.isEmpty then r.afterKey else None,
      math.max(r.maxUploads, 0))
    val fromPager = UploadKeys.keyPrefix(pager.startBytes)
    val start = marker.map(pastMarker).filter(m => compare(m, fromPager) > 0).getOrElse(fromPager)

    def read(key: Key, vs: ValueState): Option[(String, UploadInfo)] =
      val (objectKey, id) = UploadKeys.uploadKeyParts(key)
      // None for an ended upload: a tombstone
      Try(UploadRecords.parse(vs.value.bytes).value.live.map(UploadRecords.info(objectKey, id, _))) match
        case Success(live) =>
          live.filterNot(info => marker.exists((k, after) => k == objectKey && info.uploadId <= after))
            .map(objectKey -> _)
        case Failure(err) =>
          scribe.error(s"The record of upload $id of $objectKey is damaged and left out of a listing: $err")
          None

    TreeListing.page(tree, pager, start, UploadKeys.keyPrefix, Some(UploadKeys.UploadsEnd), read, walkStarted)
      .map: page =>
        val lastId =
          if !page.truncated then None
          else page.items.lastOption.collect { case Listed.Entry(_, u) => u.uploadId }
        ListUploadsResult(page.entries, page.commonPrefixes, page.truncated, page.nextAfter, lastId)

  /** Where a walk past the upload `after` of `key` starts: just past its record when `after` is an id; else at the
    * first upload of `key`, `read` leaving out those `after` is not before
    */
  private def pastMarker(key: String, after: String): Array[Byte] =
    UploadKeys.parseId(after) match
      case Some(id) => UploadKeys.uploadKey(key, id).bytes :+ 0.toByte
      case None => UploadKeys.keyPrefix(key.getBytes(UTF_8)) ++ Array[Byte](0, 0)

  private def compare(a: Array[Byte], b: Array[Byte]): Int = ByteArrayKeyOrdering.compare(Key(a), Key(b))
