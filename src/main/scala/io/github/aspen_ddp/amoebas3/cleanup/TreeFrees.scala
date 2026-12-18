package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.objects.RootObjects
import io.github.aspen_ddp.amoebas3.tree.RecordedRootManager
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{Root, TieredKeyValueList, WrongTreeKind}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, Value}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** The free of whole trees, through Aspen's `deleteTree`: every node of every tier, each entry handed to a callback
  * before it is removed. A deletion interrupted at any point is finished by running it again: a callback may then run
  * again for an entry whose removal did not commit, and nodes already deleted are skipped.
  *
  * Aspen's list deletions retry a callback's failure until it succeeds, unless it fails `StopRetrying`, which fails the
  * deletion. A callback of `freeRecordedTree` must not fail `StopRetrying`: a KV list's deletion
  * (`KeyValueListNode.deleteList`) never completes when one fails so for an entry past the list's first node.
  *
  * `deleteTree`'s last transaction, the root update, works over `RecordedRootManager`: it stages nothing, so it is
  * empty, and an empty transaction commits at once without being sent. No list deletion of our own is needed.
  */
private[amoebas3] object TreeFrees:

  /** Frees the tree of segments in `rootObject`: its nodes, and with `segments` the segment each entry names (each a
    * `Frees.free`). Does not free the root object, which the caller's last transaction does; once it is freed, its
    * tree reads as gone and this does nothing
    */
  def freeSegmentTree(client: AspenClient, rootObject: KeyValueObjectPointer, segments: Boolean): Future[Unit] =
    deleteSegmentTree(client, rootObject, Option.when(segments)((_, value) => freeSegment(client, value)))

  /** `freeSegmentTree` with `onEntry` as its callback: the seam of a test */
  private[cleanup] def deleteSegmentTree(client: AspenClient, rootObject: KeyValueObjectPointer,
                                         onEntry: Option[(Key, Value) => Future[Unit]]): Future[Unit] =
    given ExecutionContext = client.clientContext
    RootObjects.tree(client, rootObject, None).deleteTree(onEntry).recoverWith:
      // A freed root object's tree reads as a gone KV tree, which the DataObjects tree refuses as of the wrong kind
      case err: WrongTreeKind =>
        client.readMetadata(rootObject).transform:
          case Failure(gone: InvalidObject) if gone.provesDeletion => Success(())
          case _ => Failure(err)

  /** Frees the segment a tree of segments' entry names */
  private[cleanup] def freeSegment(client: AspenClient, value: Value): Future[Unit] =
    Frees.free(client, List(DataObjectPointer(value.bytes)))

  /** Frees the KV tree whose encoded root is `root`, recorded where the tree's live root no longer is (a deleted
    * bucket's index or uploads tree), handing each entry to `onEntry` first. Its root is read from `root` alone
    * (`RecordedRootManager`), so once its nodes are deleted it reads as empty and this does nothing
    */
  def freeRecordedTree(client: AspenClient, root: Array[Byte],
                       onEntry: (Key, ValueState) => Future[Unit]): Future[Unit] =
    val tree = new TieredKeyValueList(client, new RecordedRootManager(client, Root(client, root)))
    tree.deleteTree(Some(onEntry))
