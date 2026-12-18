package io.github.aspen_ddp.amoebas3.tree

import io.github.aspen_ddp.asyncs3.storage.{Listing, ListingPage}
import io.github.aspen_ddp.aspen.client.tkvl.{KeyValueListNode, TieredKeyValueList}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key}

import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** A page of a listing read from a tree (ByteArray ordering) whose keys sort as the listed keys do: the library's
  * pager decides what is listed, this walks the tree in key order and offers it what each entry lists
  */
object TreeListing:

  /** The page `pager` builds from `tree`'s entries. `tree` is settled by the caller.
    *
    * The walk starts at `start` (tree key bytes) and ends at the first key at or past `end`, if any. `read` gives
    * what an entry lists, as its listed key and value, or none for an entry the listing leaves out; it throws for an
    * entry that does not parse. `encode` gives the tree key bytes every entry whose listed key starts with the given
    * UTF-8 starts with (the identity when tree keys are the listed keys' UTF-8), and must keep their order.
    * `walkStarted` is told the key each walk of the tree starts at.
    *
    * When the pager skips a common prefix and the node at hand ends inside it, the walk stops and a new one starts
    * past the prefix, so a prefix spanning many nodes costs one descent; one that ends inside the node is walked
    * through, its keys being in memory already. Fails with the first failure of `read`: the walk swallows a failing
    * callback, so the callback records the failure and stops the walk instead of throwing
    */
  def page[A](tree: TieredKeyValueList, pager: Listing.Pager[A], start: Array[Byte],
              encode: Array[Byte] => Array[Byte], end: Option[Key],
              read: (Key, ValueState) => Option[(String, A)],
              walkStarted: Array[Byte] => Unit)
             (using ExecutionContext): Future[ListingPage[A]] =
    var stop = false
    var seek: Option[Array[Byte]] = None
    var failure: Option[Throwable] = None
    // The greatest key of the node last asked about (the walk hands every key of a node with the same instance), and
    // the encoded UTF-8 of the group last asked about: each computed once, not once per key skipped
    var lastOf: Option[(KeyValueListNode, Option[Key])] = None
    var groupBytes: Option[(String, Array[Byte])] = None

    def greatest(node: KeyValueListNode): Option[Key] =
      lastOf match
        case Some((n, last)) if n eq node => last
        case _ =>
          val last = node.contents.keys.maxOption(using node.ordering)
          lastOf = Some((node, last))
          last

    def bytesOf(group: String): Array[Byte] =
      groupBytes match
        case Some((g, bytes)) if g == group => bytes
        case _ =>
          val bytes = encode(group.getBytes(UTF_8))
          groupBytes = Some((group, bytes))
          bytes

    // Whether the greatest key `node` holds is inside `group`: every key after the one at hand is then inside it
    def endsInside(node: KeyValueListNode, group: String): Boolean =
      greatest(node).exists(_.bytes.startsWith(bytesOf(group)))

    def visit(node: KeyValueListNode, key: Key, vs: ValueState): Future[Unit] =
      if end.exists(e => ByteArrayKeyOrdering.compare(key, e) >= 0) then
        stop = true
      else
        Try(read(key, vs)) match
          case Failure(err) =>
            failure = Some(err)
            stop = true
          case Success(Some((listed, value))) =>
            pager.offer(listed, value) match
              case Listing.Step.Continue => ()
              case Listing.Step.Done => stop = true
              case Listing.Step.SkipGroup(group) =>
                if endsInside(node, group) then
                  seek = Some(encode(Listing.successorBytes(group)))
                  stop = true
          case Success(None) => ()
      Future.unit

    def walk(from: Array[Byte]): Future[ListingPage[A]] =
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
      walk(start)
