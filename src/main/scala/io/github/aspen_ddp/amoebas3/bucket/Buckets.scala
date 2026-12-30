package io.github.aspen_ddp.amoebas3.bucket

import com.google.protobuf.InvalidProtocolBufferException
import io.github.aspen_ddp.amoebas3.accounts.AccountIds
import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, BucketState}
import io.github.aspen_ddp.amoebas3.tree.RootField
import io.github.aspen_ddp.asyncs3.auth.AccountId
import io.github.aspen_ddp.asyncs3.storage.{BucketAccess, BucketInfo, Permission}
import io.github.aspen_ddp.aspen.client.{AspenClient, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.Root
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{DoesNotExist, KeyRevision}
import io.github.aspen_ddp.aspen.common.transaction.SharedKeyGuard
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID
import scala.util.Try

/** Where a settled read found a bucket's state. The state object always holds the state key, unless it was damaged or
  * lost: the bucket then has no state (`Buckets.isDamaged`), which must not keep it from being deleted
  */
private[amoebas3] enum StateAt:
  /** Under the state key, at `revision` */
  case Held(revision: ObjectRevision)

  /** The state object, at `objectRevision`, does not hold the key */
  case NoKey(objectRevision: ObjectRevision)

  /** The state object is proven deleted. For good, as object ids are never reused: no content write, each of which
    * guards the state, can commit any more. Or the record's pointer of it does not decode: then no content write can
    * begin. (One that read the record before it was damaged may still commit: accepted, as it takes damage arriving
    * during that write and a deletion right after)
    */
  case NoObject

/** The bucket record's and the bucket state object's layout, and the record's pointer of the settings object */
object Buckets:
  /** The state object's one key, whose value is a BucketState */
  val StateKey: Key = Key(1)

  /** A bucket's key in the bucket registry: its name in UTF-8 */
  def registryKey(name: String): Key = Key(name.getBytes(UTF_8))

  /** The id that tells this bucket from another of the same name, created before or after it */
  def creationId(record: BucketRecord): UUID =
    // `byte2uuid` ignores further bytes, but the bucket's trees do not: they would read as empty, and a deletion would
    // free parts' segments that objects, or copies of them in other buckets, hold
    if record.creationId.size != 16 then
      throw new IllegalStateException(s"A bucket's record holds a creation id of ${record.creationId.size} bytes")
    byte2uuid(record.creationId.toByteArray)

  def stateObject(record: BucketRecord): KeyValueObjectPointer = KeyValueObjectPointer(record.stateObject.toByteArray)

  /** The pointer of the bucket's settings object, which holds a key for each `BucketSetting`, and
    * `BucketSettings.RunKey`
    */
  def settingsObject(record: BucketRecord): KeyValueObjectPointer =
    KeyValueObjectPointer(record.settingsObject.toByteArray)

  /** The account that owns the bucket `name`: `AccountIds.Unknown`, logged, if the record's is malformed */
  def owner(name: String, record: BucketRecord): AccountId =
    AccountIds.decode(record.owner, s"bucket $name's owner")

  /** Who has access to the bucket `name`. A malformed owner is replaced by an id made up here, which is nobody's:
    * `AccountIds.Unknown` would make an owner of a caller of that id. A grant whose account id is malformed is logged
    * and gives nothing; the grants of one account add up. The public rules and the ACL always come with the block,
    * which may suspend them, and the ACL with the ownership, which may turn it off. An ACL or ownership that is not
    * known is logged, and gives nothing (`AclRecords`)
    */
  def access(name: String, record: BucketRecord): BucketAccess =
    val recorded = owner(name, record)
    val holder =
      if recorded == AccountIds.Unknown then
        AccountId.random()
      else
        recorded
    val grants =
      for
        grant <- record.grants
        account = AccountIds.decode(grant.accountId, s"a grant on bucket $name")
        if account != AccountIds.Unknown
      yield
        account -> (Option.when(grant.read)(Permission.Read) ++ Option.when(grant.write)(Permission.Write)).toSet
    BucketAccess(holder, grants.groupMapReduce(_._1)(_._2)(_ ++ _),
      PublicAccessRecords.decode(record.publicRules), record.publicAccessBlock.map(PublicAccessRecords.decode),
      AclRecords.decode(record.acl, s"bucket $name"), AclRecords.decode(record.ownership, s"bucket $name"),
      objectLock = BucketLocks.isOn(record))

  /** What S3 reports of the bucket `name` */
  def info(name: String, record: BucketRecord): BucketInfo =
    BucketInfo(name, owner(name, record), Instant.ofEpochMilli(record.createdMillis))

  /** Whether the registry's value `value` no longer leads to the bucket's objects or their old versions, or names no
    * owner who could delete it: it does not parse, lacks a creation id or an index root that can be decoded, its owner
    * is malformed, or it `lacksVersions`. (A value of no bytes parses, as a record with nothing in it.) Only then may
    * `BucketRegistry.removeDamaged` remove the bucket. With any other field damaged the owner can still empty and
    * delete it
    */
  def isDamagedRecord(value: Value, client: AspenClient): Boolean =
    RootField.BucketIndex.read(value, client).isEmpty || {
      val record = BucketRecord.parseFrom(value.bytes)
      !AccountIds.isKnown(record.owner) || lacksVersions(record, client)
    }

  /** Whether the bucket `record` describes may have archived versions, and the root of the tree that holds them does
    * not decode: that must not be taken for a bucket without any. It costs no read. A bucket whose versioning was never
    * set has none, whatever its root is: that of one from before there were versions is empty. But with Object Lock on
    * it was set, whatever the record says
    */
  def lacksVersions(record: BucketRecord, client: AspenClient): Boolean =
    (!record.versioning.isVersioningNever || BucketLocks.isOn(record)) &&
      Try(Root(client, record.versionsRoot.toByteArray)).isFailure

  /** The state in the bytes `bytes`, logged and without a case if they do not parse */
  def parseState(record: BucketRecord, bytes: Array[Byte]): BucketState =
    try BucketState.parseFrom(bytes)
    catch case e: InvalidProtocolBufferException =>
      scribe.error(s"The state of the bucket created as ${creationId(record)} is damaged: $e")
      BucketState()

  /** Whether `state` says neither that the bucket is live nor which request deletes it. A DeleteBucket then marks the
    * bucket over it, and its task, if the bucket is not empty, makes it live again; content writes fail until then
    */
  def isDamaged(state: BucketState): Boolean = state.state match
    case BucketState.State.Live(_) => false
    case BucketState.State.Deleting(d) => d.requestId.size != 16
    case BucketState.State.Empty => true

  /** Rewrites the bucket's state to `state`, requiring the state key at `revision` (the revision read): a pin, and a
    * concurrent change of the state aborts it
    */
  def prepareSetState(record: BucketRecord, state: BucketState, revision: ObjectRevision)(using tx: Transaction): Unit =
    tx.update(stateObject(record), None, None, List(KeyRevision(StateKey, revision)),
      List(new Insert(StateKey, state.toByteArray)))

  /** `prepareSetState` of a state found `at`: a missing key is written under the object's revision (a pin). Without a
    * state object nothing is staged, as there is nowhere to write it
    */
  def prepareSetStateAt(record: BucketRecord, state: BucketState, at: StateAt)(using tx: Transaction): Unit = at match
    case StateAt.Held(revision) => prepareSetState(record, state, revision)
    case StateAt.NoKey(revision) =>
      tx.update(stateObject(record), Some(revision), None, List(DoesNotExist(StateKey)),
        List(new Insert(StateKey, state.toByteArray)))
    case StateAt.NoObject => ()

  /** Guards the bucket's state as it was found `at` until the transaction commits. Not a pin. A state object that is
    * gone needs no guard: it stays gone
    */
  def prepareGuardStateAt(record: BucketRecord, at: StateAt)(using tx: Transaction): Unit = at match
    case StateAt.Held(revision) =>
      tx.guardKeys(stateObject(record), None, List(SharedKeyGuard.Item.Present(StateKey, revision)))
    case StateAt.NoKey(_) =>
      tx.guardKeys(stateObject(record), None, List(SharedKeyGuard.Item.Absent(StateKey)))
    case StateAt.NoObject => ()
