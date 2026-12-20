package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.codec.CleanupEntry
import io.github.aspen_ddp.amoebas3.gateway.Gateway
import io.github.aspen_ddp.amoebas3.objects.RootObjects
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject}
import io.github.aspen_ddp.aspen.client.tkvl.{ListNode, NodeEncoding, Root}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectPointer, Value}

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

  /** `gateway`'s cleanup queue: its entries with their due times, in queue order */
  def queued(gateway: Gateway)(using ExecutionContext): Future[List[(Long, CleanupEntry)]] =
    gateway.cleanupQueue().foldLeft(List.empty[(Long, CleanupEntry)]): (acc, contents) =>
      acc ++ contents.toList.map((k, vs) => (Gateway.dueOf(k), CleanupEntry.parseFrom(vs.value.bytes)))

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
