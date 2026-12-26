package io.github.aspen_ddp.amoebas3.cleanup

import io.github.aspen_ddp.amoebas3.objects.{RootObjects, TreeSlot}
import io.github.aspen_ddp.amoebas3.tree.{PerReadSettledReader, RecordedRootManager}
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, StopRetrying}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{Root, TieredKeyValueList, WrongTreeKind}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, Value}

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success}

/** The free of whole trees, through Aspen's `deleteTree`: every node of every tier, each entry handed to a callback
  * before it is removed. A deletion interrupted at any point is finished by running it again: a callback may then run
  * again for an entry whose removal did not commit, and nodes already deleted are skipped.
  *
  * Aspen's list deletions retry a callback's failure, with backoff, until the callback succeeds; only a callback
  * failing `StopRetrying` fails the deletion. Both frees here turn every failure of their callback into a stop, so a
  * callback that fails (`Frees.free` has already retried collisions, a value does not parse) fails the call, to be run
  * again later. A node read that fails without proving the node deleted is retried by Aspen.
  *
  * `deleteTree`'s last transaction, the root update, works over `RecordedRootManager`: it stages nothing, so it is
  * empty, and an empty transaction commits at once without being sent. No list deletion of our own is needed.
  */
private[amoebas3] object TreeFrees:

  /** Frees the tree of segments in `slot` of `rootObject`, whose key must exist: its nodes, and with `segments` the
    * segment each entry names (each a `Frees.free`). Does not free the root object, which the caller's last
    * transaction does; once it is freed, its trees read as gone and this does nothing
    */
  def freeSegmentTree(client: AspenClient, rootObject: KeyValueObjectPointer, segments: Boolean,
                      slot: TreeSlot = TreeSlot.First): Future[Unit] =
    deleteSegmentTree(client, rootObject, slot, Option.when(segments)((_, value) => freeSegment(client, value)))

  /** `freeSegmentTree` with `onEntry` as its callback, any failure of which (a throw included) fails the call: the
    * seam of a test
    */
  private[cleanup] def deleteSegmentTree(client: AspenClient, rootObject: KeyValueObjectPointer, slot: TreeSlot,
                                         onEntry: Option[(Key, Value) => Future[Unit]]): Future[Unit] =
    given ExecutionContext = client.clientContext
    RootObjects.tree(client, rootObject, None, slot).deleteTree(onEntry.map(stopping)).recoverWith:
      // A freed root object's tree reads as a gone KV tree, which the DataObjects tree refuses as of the wrong kind
      case err: WrongTreeKind =>
        client.readMetadata(rootObject).transform:
          case Failure(gone: InvalidObject) if gone.provesDeletion => Success(())
          case Failure(readErr) => Failure(readErr)
          case Success(_) => Failure(err)

  /** Frees the segment a tree of segments' entry names */
  private[cleanup] def freeSegment(client: AspenClient, value: Value): Future[Unit] =
    Frees.free(client, List(DataObjectPointer(value.bytes)))

  /** Frees the KV tree whose encoded root is `root`, recorded where the tree's live root no longer is (a deleted
    * bucket's index or uploads tree), handing each entry to `onEntry` first. Its root is read from `root` alone
    * (`RecordedRootManager`), so once its nodes are deleted it reads as empty and this does nothing. Its nodes are
    * read settled, each read waiting up to `readTimeout`: a stale node could hand over an entry already removed, whose
    * data may since belong to something else
    */
  def freeRecordedTree(client: AspenClient, root: Array[Byte], readTimeout: FiniteDuration,
                       onEntry: (Key, ValueState) => Future[Unit]): Future[Unit] =
    given ExecutionContext = client.clientContext
    val tree = new TieredKeyValueList(client, new RecordedRootManager(client, Root(client, root),
      new PerReadSettledReader(client, readTimeout)))
    tree.deleteTree(Some(stopping(onEntry)))

  /** `onEntry` with any failure of it (a throw included) a `StopRetrying`, which ends Aspen's list deletion */
  private def stopping[V](onEntry: (Key, V) => Future[Unit])(using ExecutionContext): (Key, V) => Future[Unit] =
    (key, value) =>
      Future.delegate(onEntry(key, value)).recoverWith:
        case err: StopRetrying => Future.failed(err)
        case err => Future.failed(StopRetrying(err))
