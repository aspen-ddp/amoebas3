package io.github.aspen_ddp.amoebas3.lifecycle

import io.github.aspen_ddp.amoebas3.codec.UploadRecord
import io.github.aspen_ddp.amoebas3.objects.{BulkDelete, IndexEntries}
import io.github.aspen_ddp.amoebas3.uploads.{UploadKeys, UploadRecords}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, ObjectRevision}

import java.nio.charset.StandardCharsets.UTF_8
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** The walks of a lifecycle run over a bucket's index and uploads tree, a page at a time, in key order. Each page reads
  * only what lies under the prefixes given, none of which is a prefix of another, in the order of their UTF-8
  * (`LifecycleConfiguration.expiringPrefixes`). The trees are settled by the caller.
  *
  * A value that is damaged is logged and never an item, nor is one that holds no time, which reads as 1970: nothing may
  * be judged by a time, or by tags, that nobody wrote
  */
private[amoebas3] object LifecycleWalk:
  /** `items`: what may be judged, in order. `last`: the last key passed over, to go on after; that given if there was
    * none. `done`: no key is left. `passed`: how many keys were passed over, the items among them
    */
  final case class Page[A](items: Vector[A], last: Option[Key], done: Boolean, passed: Int)

  /** The next entries after `after` under the merged `prefixes`, at most `limit` passed over: the objects among them */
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
