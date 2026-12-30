package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.codec.{IndexValue, UploadRecord}
import io.github.aspen_ddp.amoebas3.objects.{BulkDelete, IndexEntries, VersionId, Versions}
import io.github.aspen_ddp.amoebas3.uploads.{UploadKeys, UploadRecords}
import io.github.aspen_ddp.asyncs3.storage.Listing
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{KeyValueListNode, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, ObjectRevision}

import java.nio.charset.StandardCharsets.UTF_8
import scala.collection.immutable.SortedSet
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** The walks of a lifecycle run over a bucket's versions tree, index and uploads tree, a page at a time, in key order.
  * Each page reads only what lies under the prefixes given, none of which is a prefix of another, in the order of their
  * UTF-8 (`LifecycleConfiguration.expiringPrefixes`). The trees are settled by the caller.
  *
  * A value that is damaged is logged and never an item, nor is one that holds no time, which reads as 1970: nothing may
  * be judged by a time, or by tags, that nobody wrote
  */
private[amoebas3] object LifecycleWalk:
  /** `items`: what may be judged, in order. `last`: the last key passed over, to go on after; that given if there was
    * none. `done`: no key is left. `passed`: how many keys were passed over, the items among them
    */
  final case class Page[A](items: Vector[A], last: Option[Key], done: Boolean, passed: Int)

  /** The current version of `key`: `value` is an object or a delete marker */
  final case class Current(key: String, value: IndexValue)

  /** An archived version and how many archived ones of its key are newer, counted up to `most` */
  final case class Noncurrent(key: String, id: VersionId, value: IndexValue, newer: Int)

  /** `prefixes` as the walks take them: in order, and none a prefix of another */
  def merged(prefixes: Vector[String]): Vector[String] =
    prefixes.distinct.sorted(using Listing.Utf8Order).foldLeft(Vector.empty[String]): (kept, prefix) =>
      if kept.lastOption.exists(prefix.startsWith) then kept else kept :+ prefix

  /** The next archived versions after `after` under the merged `prefixes`, at most `limit` passed over. They are in
    * the order of their keys, and of one key the newest first. A version that is no item, damaged or without the time
    * at which it stopped being current, counts as newer than those after it all the same.
    *
    * A page that begins within a key first reads up to `most` of the versions before it. Were some removed since the
    * page before, those that follow have a smaller `newer` than they had then, and may stay until the next run
    */
  def versions(tree: TieredKeyValueList, prefixes: Vector[String], after: Option[Key], limit: Int,
               most: Int): Future[Page[Noncurrent]] =
    given ExecutionContext = tree.client.clientContext
    passedOver(tree, after, most).flatMap: before =>
      // The key at hand, and how many of its versions were passed over, up to `most`
      @volatile var at = before
      page(tree, prefixes.map(prefix => VersionId.prefixStart(prefix.getBytes(UTF_8))), after, limit): (treeKey, vs) =>
        sound(s"The archived version under the key $treeKey"):
          val (key, id) = VersionId.keyParts(treeKey)
          val newer = at.filter(_._1 == key).fold(0)(_._2)
          at = Some((key, math.min(most, newer + 1)))
          val value = IndexEntries.parseSound(key, vs.value.bytes)
          if Versions.idOf(value) != id then
            throw new IllegalStateException(s"It holds the version ${Versions.idOf(value).render}")
          requireTime(Versions.noncurrentMillis(value))
          Some(Noncurrent(key, id, value, newer))

  /** The object key of `after`, a key of the versions tree, and how many of its archived versions there are up to it,
    * counted up to `most`. None if that need not be known
    */
  private def passedOver(tree: TieredKeyValueList, after: Option[Key], most: Int)
                        (using ExecutionContext): Future[Option[(String, Int)]] =
    val within =
      for
        last <- after
        if most > 0
        // A walk passes over a key that is damaged, too
        (key, _) <- Try(VersionId.keyParts(last)).toOption
      yield (last, key)
    within match
      case None => Future.successful(None)
      case Some((last, key)) =>
        @volatile var count = 0
        @volatile var past = false
        def visit(treeKey: Key): Future[Unit] =
          if ByteArrayKeyOrdering.compare(treeKey, last) > 0 then past = true else count += 1
          Future.unit
        tree.foreachFrom(Key(VersionId.keyStart(key)), (_, treeKey, _) => visit(treeKey), () => past || count >= most)
          .map(_ => Some((key, count)))

  /** Those of `keys`, in order, that have an archived version, damaged or not. Each leaf of the versions tree answers
    * for all the keys that lie before its end, so the reads are as many as the leaves that hold versions of `keys` or
    * follow one of them, and twice that at most
    */
  def withVersions(tree: TieredKeyValueList, keys: Vector[String]): Future[Set[String]] =
    given ExecutionContext = tree.client.clientContext

    def next(left: Vector[String], found: Set[String]): Future[Set[String]] =
      if left.isEmpty then
        Future.successful(found)
      else
        // The leaf of the first version at or after those of the first key left. Without one no key left has any
        @volatile var leaf: Option[KeyValueListNode] = None
        def visit(node: KeyValueListNode): Future[Unit] =
          leaf = Some(node)
          Future.unit
        tree.foreachFrom(Key(VersionId.keyStart(left.head)), (node, _, _) => visit(node), () => leaf.isDefined).flatMap:
          _ => leaf.fold(Future.successful(found)): node =>
            val held = SortedSet.from(node.contents.keys)(using ByteArrayKeyOrdering)
            // Whether the first version at or after `key`'s is one of its own. None if the leaf has none there
            def answer(key: String): Option[Boolean] =
              val start = VersionId.keyStart(key)
              held.minAfter(Key(start)).map(_.bytes.startsWith(start))
            val answers = left.iterator.map(key => key -> answer(key)).takeWhile(_._2.isDefined).toVector
            next(left.drop(answers.size), found ++ answers.collect { case (key, Some(true)) => key })

    next(keys, Set.empty)

  /** The next current versions after `after` under the merged `prefixes`, at most `limit` passed over: objects and
    * delete markers
    */
  def current(tree: TieredKeyValueList, prefixes: Vector[String], after: Option[Key], limit: Int)
      : Future[Page[Current]] =
    page(tree, prefixes.map(_.getBytes(UTF_8)), after, limit): (key, vs) =>
      val objectKey = new String(key.bytes, UTF_8)
      sound(s"The index entry of $objectKey"):
        val value = IndexEntries.parseSound(objectKey, vs.value.bytes)
        Option.unless(value.value.isTombstone):
          requireTime(value.value.marker.fold(value.getEntry.lastModifiedMillis)(_.createdMillis))
          Current(objectKey, value)

  /** The same of a bucket that never had versioning: the objects alone, as `BulkDelete.delete` takes them */
  def index(tree: TieredKeyValueList, prefixes: Vector[String], after: Option[Key], limit: Int)
      : Future[Page[BulkDelete.Item]] =
    page(tree, prefixes.map(_.getBytes(UTF_8)), after, limit): (key, vs) =>
      val objectKey = new String(key.bytes, UTF_8)
      sound(s"The index entry of $objectKey"):
        IndexEntries.parseSound(objectKey, vs.value.bytes).value.entry.map: entry =>
          requireTime(entry.lastModifiedMillis)
          BulkDelete.Item(objectKey, entry, vs.revision)

  /** The same of the upload records in `tree`: the live uploads among them, with their records' keys and revisions */
  def uploads(tree: TieredKeyValueList, prefixes: Vector[String], after: Option[Key], limit: Int)
      : Future[Page[(Key, UploadRecord.Live, ObjectRevision)]] =
    page(tree, prefixes.map(prefix => UploadKeys.keyPrefix(prefix.getBytes(UTF_8))), after, limit): (key, vs) =>
      sound(s"The upload record of the key $key"):
        UploadRecords.parse(vs.value.bytes).value.live.map: live =>
          val (objectKey, id) = UploadKeys.uploadKeyParts(key)
          // Fails for a record holding a part that cannot be read
          UploadRecords.info(objectKey, id, live)
          requireTime(live.initiatedMillis)
          (key, live, vs.revision)

  private def requireTime(millis: Long): Unit =
    if millis <= 0 then
      throw new IllegalStateException(s"It holds the time $millis")

  /** `item`, or none, logged, if it throws */
  private def sound[A](what: String)(item: => Option[A]): Option[A] =
    Try(item) match
      case Success(found) => found
      case Failure(err) =>
        scribe.error(s"$what is damaged: it never expires", err)
        None

  /** A page of the entries of `tree` whose keys begin with one of `starts` */
  private def page[A](tree: TieredKeyValueList, starts: Vector[Array[Byte]], after: Option[Key], limit: Int)
                     (item: (Key, ValueState) => Option[A]): Future[Page[A]] =
    given ExecutionContext = tree.client.clientContext
    val items = ArrayBuffer.empty[A]
    @volatile var passed = 0
    @volatile var last = after

    def walk(left: List[Array[Byte]]): Future[Page[A]] = left match
      case Nil => Future.successful(Page(items.toVector, last, done = true, passed))
      case start :: others =>
        @volatile var past = false
        def visit(key: Key, vs: ValueState): Future[Unit] =
          if !key.bytes.startsWith(start) then
            past = true
          else if !after.contains(key) then
            passed += 1
            last = Some(key)
            items ++= item(key, vs)
          Future.unit
        val from = after.filter(_.bytes.startsWith(start)).getOrElse(Key(start))
        tree.foreachFrom(from, (_, key, vs) => visit(key, vs), () => past || passed >= limit).flatMap: _ =>
          if passed >= limit then
            Future.successful(Page(items.toVector, last, done = false, passed))
          else
            walk(others)

    def isBefore(start: Array[Byte], key: Key): Boolean =
      ByteArrayKeyOrdering.compare(Key(start), key) < 0 && !key.bytes.startsWith(start)
    walk(starts.dropWhile(start => after.exists(isBefore(start, _))).toList)
