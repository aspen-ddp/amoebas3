package io.github.aspen_ddp.amoebas3.objects

import io.github.aspen_ddp.amoebas3.codec.IndexValue
import io.github.aspen_ddp.asyncs3.storage.{Listing, ListingPage}
import io.github.aspen_ddp.aspen.client.tkvl.{KeyValueListNode, TieredKeyValueList}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.Key

import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** A page of a bucket's listing, read from its index tree: the library's pager decides what is listed, this walks
  * the tree in key order and offers it every object entry, leaving tombstones out
  */
object IndexListing:

  /** The page `pager` builds from `tree`'s entries. `tree` is settled by the caller. `walkStarted` is told the key
    * each walk of the tree starts at. When the pager skips a common prefix and the node at hand ends inside it, the
    * walk stops and a new one starts past the prefix, so a prefix spanning many nodes costs one descent; one that
    * ends inside the node is walked through, its keys being in memory already. Fails with the first value that does
    * not parse: the walk swallows a failing callback, so the callback records the failure and stops the walk instead
    * of throwing
    */
  def page(tree: TieredKeyValueList, pager: Listing.Pager[IndexValue.ObjectEntry],
           walkStarted: Array[Byte] => Unit = _ => ())
          (using ExecutionContext): Future[ListingPage[IndexValue.ObjectEntry]] =
    var stop = false
    var seek: Option[Array[Byte]] = None
    var failure: Option[Throwable] = None

    def visit(node: KeyValueListNode, key: Key, vs: ValueState): Future[Unit] =
      Try(IndexEntries.parse(vs.value.bytes)) match
        case Failure(err) =>
          failure = Some(err)
          stop = true
        case Success(IndexValue(IndexValue.Value.Entry(entry), _)) =>
          pager.offer(new String(key.bytes, UTF_8), entry) match
            case Listing.Step.Continue => ()
            case Listing.Step.Done => stop = true
            case Listing.Step.SkipGroup(group) =>
              if endsInside(node, group) then
                seek = Some(Listing.successorBytes(group))
                stop = true
        case Success(_) => () // a tombstone reads as absent
      Future.unit

    def walk(from: Array[Byte]): Future[ListingPage[IndexValue.ObjectEntry]] =
      walkStarted(from)
      tree.foreachFrom(Key(from), visit, () => stop).flatMap: _ =>
        (failure, seek) match
          case (Some(err), _) => Future.failed(err)
          case (None, Some(next)) if !pager.done =>
            seek = None
            stop = false
            walk(next)
          case _ => Future.successful(pager.result)

    if pager.done then
      Future.successful(pager.result)
    else
      walk(pager.start.getBytes(UTF_8))

  /** Whether the greatest key `node` holds starts with `group`: every key after the one at hand is then inside it */
  private def endsInside(node: KeyValueListNode, group: String): Boolean =
    node.contents.keys.maxOption(using node.ordering).exists: last =>
      last.bytes.startsWith(group.getBytes(UTF_8))
