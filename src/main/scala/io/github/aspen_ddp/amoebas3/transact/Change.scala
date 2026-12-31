package io.github.aspen_ddp.amoebas3.transact

import io.github.aspen_ddp.asyncs3.storage.{DeleteCondition, DeleteResult, ObjectAcl, ObjectInfo, ObjectLock,
  ObjectMetadata, ObjectTags, WritePrecondition}

/** One change of S3 objects, or a requirement of one, for `S3Session.prepare`. It is judged as the HTTP request of its
  * kind, on the objects as they were before the transaction
  */
sealed trait Change

/** Stores `bytes`, up to the bucket's segment size, as the object `key`, as a PutObject does. They must not be
  * modified until the transaction ended. `condition` is judged on the current version. Without `acl` the object is
  * private
  */
final case class Put(bucket: String, key: String, bytes: Array[Byte], condition: Option[WritePrecondition] = None,
                     metadata: ObjectMetadata = ObjectMetadata(), tags: ObjectTags = ObjectTags.Empty,
                     acl: Option[ObjectAcl] = None, lock: ObjectLock = ObjectLock.None) extends Change

/** Deletes the object `key`, or for good the version of it that `versionId` names, as a DeleteObject does. One that
  * finds nothing to delete succeeds, and the transaction then commits only if there is still nothing
  */
final case class Delete(bucket: String, key: String, versionId: Option[String] = None,
                        condition: Option[DeleteCondition] = None, bypassGovernance: Boolean = false) extends Change

/** Changes nothing: the transaction commits only if the current version of `key` is as `requirement` says, and still
  * the one that was judged. It needs the right to read the object, as a HeadObject does
  */
final case class Require(bucket: String, key: String, requirement: Requirement) extends Change

/** What a `Require` asks of a key. A delete marker is no object */
enum Requirement:
  /** There is an object */
  case Exists
  /** There is none. That is told only to who may list the bucket */
  case Absent
  /** There is an object, whose ETag is `etag` (no quotes) */
  case Matches(etag: String)
  /** The current version is an object, of the version id `id`: `null` in a bucket whose versioning was never set */
  case Version(id: String)

/** What a change did, once its transaction committed */
enum ChangeResult:
  /** The object written, without its expiration */
  case Written(info: ObjectInfo)
  case Deleted(result: DeleteResult)
  /** The object that a `Require` found, as far as the account may see it, without its expiration; None: there is none
    */
  case Found(info: Option[ObjectInfo])
