package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec.IndexValue
import io.github.aspen_ddp.asyncs3.storage.{Listing, ListingPage}
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.common.objects.Key

import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** A page of a bucket's listing, read from its index tree: the library's pager decides what is listed, this walks
  * the tree in key order and offers it every object entry, leaving tombstones out
  */
object IndexListing:

  /** The page `pager` builds from `tree`'s entries. `tree` is settled by the caller. `walkStarted` is told the key
    * each walk of the tree starts at. Fails with the first value that does not parse: the walk swallows a failing
    * callback, so the callback records the failure and stops the walk instead of throwing
    */
  def page(tree: TieredKeyValueList, pager: Listing.Pager[IndexValue.ObjectEntry],
           walkStarted: Array[Byte] => Unit = _ => ())
          (using ExecutionContext): Future[ListingPage[IndexValue.ObjectEntry]] =
    if pager.done then
      Future.successful(pager.result)
    else
      var stop = false
      var failure: Option[Throwable] = None
      val from = pager.start.getBytes(UTF_8)
      walkStarted(from)
      tree.foreachFrom(Key(from), (_, key, vs) =>
        Try(IndexEntries.parse(vs.value.bytes)) match
          case Failure(err) =>
            failure = Some(err)
            stop = true
          case Success(IndexValue(IndexValue.Value.Entry(entry), _)) =>
            if pager.offer(new String(key.bytes, UTF_8), entry) == Listing.Step.Done then
              stop = true
          case Success(_) => () // a tombstone reads as absent
        Future.unit
      , () => stop).map: _ =>
        failure match
          case Some(err) => throw err
          case None => pager.result
