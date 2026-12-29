package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec.IndexValue
import io.github.aspen_ddp.amoebas3.tree.TreeListing
import io.github.aspen_ddp.asyncs3.storage.{Listing, ListingPage}
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.Key

import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.{ExecutionContext, Future}

/** A page of a bucket's listing, read from its index tree: the library's pager decides what is listed, this walks
  * the tree in key order and offers it every object entry, leaving tombstones and delete markers out
  */
object IndexListing:

  /** The page `pager` builds from `tree`'s entries. `tree` is settled by the caller. `walkStarted` is told the key
    * each walk of the tree starts at. The first walk starts at `pager.startBytes`, past the group of `after` if it
    * falls in one. When the pager skips a common prefix and the node at hand ends inside it, the walk stops and a new
    * one starts past the prefix, so a prefix spanning many nodes costs one descent; one that ends inside the node is
    * walked through, its keys being in memory already (`TreeListing.page`). A damaged value is listed as an empty
    * object (`IndexEntries.parseOrDamaged`)
    */
  def page(tree: TieredKeyValueList, pager: Listing.Pager[IndexValue.ObjectEntry],
           walkStarted: Array[Byte] => Unit = _ => ())
          (using ExecutionContext): Future[ListingPage[IndexValue.ObjectEntry]] =
    TreeListing.page(tree, pager, pager.startBytes, identity, None, read, walkStarted)

  private def read(key: Key, vs: ValueState): Option[(String, IndexValue.ObjectEntry)] =
    val objectKey = new String(key.bytes, UTF_8)
    IndexEntries.parseOrDamaged(objectKey, vs.value.bytes) match
      case IndexValue(IndexValue.Value.Entry(entry), _) => Some(objectKey -> entry)
      case _ => None // a tombstone or a delete marker reads as absent
