package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.codec.{CleanupEntry, RootCount}
import io.github.aspen_ddp.amoebas3.gateway.{Gateway, InFlightEntries}
import io.github.aspen_ddp.amoebas3.objects.RootObjects
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{ListNode, NodeEncoding, Root}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Delete, Insert, Key, KeyValueObjectPointer,
  ObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate

import java.util.UUID
import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Future}

/** A tree as `CleanupFixtures.walk` found it: its tier, every node of every tier, and its tier-0 entries.
  * `firstLeafEntries` is the number of entries in the leftmost tier-0 node */
case class Walked(tier: Int, nodes: List[ObjectPointer], entries: List[(Key, Value)],
                  firstLeafEntries: Int = 0):
  /** The segments a tree of segments' entries name */
  def segments: List[ObjectPointer] = entries.map((_, v) => ObjectPointer(v.bytes))

/** What the cleanup suites share */
trait CleanupFixtures:

  /** Whether reading `p` proves it freed */
  def provenDeleted(client: AspenClient, p: ObjectPointer): Future[Boolean] =
    given ExecutionContext = client.clientContext
    client.readMetadata(p).map(_ => false).recover:
      case err: InvalidObject => err.provesDeletion

  /** Writes `value` under `key` of `rootObject`, or deletes the key: under the key's revision, or its absence */
  def setKey(client: AspenClient, rootObject: KeyValueObjectPointer, key: Key,
             value: Option[Array[Byte]]): Future[Unit] =
    given ExecutionContext = client.clientContext
    client.settledReader.read(rootObject).map(_.contents.get(key)).flatMap: held =>
      client.transact: tx =>
        val requirement = held match
          case Some(vs) => KeyValueUpdate.KeyRevision(key, vs.revision)
          case None =>
            tx.replaySafe("test: a key written if absent")
            KeyValueUpdate.DoesNotExist(key)
        tx.update(rootObject, None, None, List(requirement), List(value.fold(Delete(key))(Insert(key, _))))
        Future.unit

  /** Sets the count of the references to `rootObject` */
  def setCount(client: AspenClient, rootObject: KeyValueObjectPointer, count: Long): Future[Unit] =
    setKey(client, rootObject, RootObjects.CountKey, Some(RootCount(count).toByteArray))

  /** The entries of every cleanup queue of `gateway`, each with its queue, as a handler is given it: by queue, then in
    * queue order
    */
  def allQueued(gateway: Gateway)(using ExecutionContext): Future[List[(Int, QueueEntry)]] =
    Future.traverse((0 until Gateway.CleanupQueues).toList): queue =>
      // By `foreach`, which goes on past a node a drain removes under it. It only logs a failure of its callback, so
      // the due times are read after it
      val entries = List.newBuilder[(Key, ValueState)]
      gateway.cleanupQueue(queue).foreach: (_, key, vs) =>
        entries += key -> vs
        Future.unit
      .map(_ => entries.result().map((k, vs) => queue -> QueueEntry(k, vs.revision, Gateway.dueOf(k), vs.value.bytes)))
    .map(_.flatten)

  /** The entries of `gateway`'s cleanup queues with their due times, in key order over all of them */
  def queued(gateway: Gateway)(using ExecutionContext): Future[List[(Long, CleanupEntry)]] =
    allQueued(gateway).map: entries =>
      entries.map(_._2).sortBy(_.key)(using ByteArrayKeyOrdering).map(q => (q.due, CleanupEntry.parseFrom(q.bytes)))

  /** Gives every cleanup queue of `gateway` its first node, for a test that counts what later transactions allocate, by
    * an entry due in a year
    */
  def createQueueNodes(gateway: Gateway)(using ExecutionContext): Future[Unit] =
    val entry = InFlightEntries.purge(gateway.id, UUID.randomUUID()) -> (System.currentTimeMillis() + 365.days.toMillis)
    Future.traverse((0 until Gateway.CleanupQueues).toList): queue =>
      gateway.service.client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test: a queue entry under a fresh random key")
        gateway.cleanupQueue(queue, settled = false).prepareUpdates(gateway.queueInserts(List(entry)), Nil)
    .map(_ => ())

  /** The end of an entry of `allQueued` */
  def remove(entry: (Int, QueueEntry)): Finish = Finish.Remove(entry._1, entry._2)

  /** The tree `root` heads. Walks each tier from its leftmost node along the links, so it finds every node once the
    * tree's splits are finalized
    */
  def walk(client: AspenClient, root: Root)(using ExecutionContext): Future[Walked] =
    val encoding = NodeEncoding(root.kind)
    def tierList(link: Option[(Key, ObjectPointer)], acc: List[ListNode]): Future[List[ListNode]] =
      link match
        case None => Future.successful(acc.reverse)
        case Some((minimum, pointer)) =>
          encoding.read(client, pointer, minimum, root.ordering, "test walk").flatMap: node =>
            tierList(node.link.map(l => (l.minimum, l.pointer)), node :: acc)
    def descend(tier: Int, leftmost: ObjectPointer, nodes: List[ObjectPointer]): Future[Walked] =
      tierList(Some((Key.AbsoluteMinimum, leftmost)), Nil).flatMap: list =>
        val all = nodes ++ list.map(_.pointer)
        if tier == 0 then
          Future.successful(Walked(root.tier, all, list.flatMap(_.entries), list.head.entries.size))
        else
          val first = list.head
          val down = first.get(Key.AbsoluteMinimum).getOrElse(first.entries.head._2)
          descend(tier - 1, ObjectPointer(down.bytes), all)
    root.orootObject match
      case None => Future.successful(Walked(root.tier, Nil, Nil))
      case Some(r) => descend(root.tier, r, Nil)

  /** The tree of segments in `rootObject` */
  def segmentTree(client: AspenClient, rootObject: KeyValueObjectPointer)(using ExecutionContext): Future[Walked] =
    client.read(rootObject).flatMap(s => walk(client, Root(client, s.contents(RootObjects.TreeKey).value.bytes)))

/** `CleanupFixtures` for a suite that defines names of its own that are in it */
object CleanupFixtures extends CleanupFixtures
