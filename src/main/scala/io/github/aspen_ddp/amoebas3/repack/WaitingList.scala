package io.github.aspen_ddp.amoebas3.repack

import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectReader}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TierCache, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer}

/** A gateway's waiting list: the objects whose data waits to be rewritten into full segments, each a `RepackEntry`
  * keyed as an entry of the cleanup queue is (`Gateway.newKeyDue`), and due two `dataGracePeriod`s after the object's
  * Complete. The `FreeObject` of an object deleted or overwritten within one falls due first, so it normally cancels
  * the rewrite before it begins; a drainer running late can let one begin, which costs only work and space. An entry
  * holds one reference to its root object.
  *
  * The list has a KV object of its own, which the gateway's state object names: Complete inserts into the cleanup
  * queue and the list in one transaction, and with both trees empty and rooted in one object it would update that
  * object twice, which Aspen refuses
  */
private[amoebas3] object WaitingList:
  /** The key of the list's object that holds the tree's encoded Root */
  val RootKey: Key = Key(1)

  /** The list kept in the object `list`, of whichever gateway, read through `readWith`, or for writes the client */
  def tree(client: AspenClient, list: KeyValueObjectPointer, readWith: Option[ObjectReader]): TieredKeyValueList =
    new TieredKeyValueList(client, new KVObjectRootManager(client, RootKey, list, TierCache.default(), readWith))
