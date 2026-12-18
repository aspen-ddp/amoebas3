package io.github.aspen_ddp.amoebas3.bucket

import io.github.aspen_ddp.amoebas3.codec.{BucketRecord, BucketState}
import io.github.aspen_ddp.asyncs3.storage.BucketInfo
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID

/** The bucket record's and the bucket state object's layout */
object Buckets:
  /** The state object's one key, whose value is a BucketState */
  val StateKey: Key = Key(1)

  /** A bucket's key in the bucket registry: its name in UTF-8 */
  def registryKey(name: String): Key = Key(name.getBytes(UTF_8))

  /** The id that tells this bucket from another of the same name, created before or after it */
  def creationId(record: BucketRecord): UUID = byte2uuid(record.creationId.toByteArray)

  def stateObject(record: BucketRecord): KeyValueObjectPointer = KeyValueObjectPointer(record.stateObject.toByteArray)

  /** What S3 reports of the bucket `name` */
  def info(name: String, record: BucketRecord): BucketInfo =
    BucketInfo(name, record.owner, Instant.ofEpochMilli(record.createdMillis))

  /** Rewrites the bucket's state to `state`, requiring the state key at `revision` (the revision read): a pin, and a
    * concurrent change of the state aborts it
    */
  def prepareSetState(record: BucketRecord, state: BucketState, revision: ObjectRevision)(using tx: Transaction): Unit =
    tx.update(stateObject(record), None, None, List(KeyRevision(StateKey, revision)),
      List(new Insert(StateKey, state.toByteArray)))
