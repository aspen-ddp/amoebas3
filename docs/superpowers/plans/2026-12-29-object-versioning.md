# Object Versioning Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A bucket can keep every version of its objects, list them, serve, copy and delete each by its id, and expire old ones by its lifecycle rules.

**Architecture:** async-s3-server gets the calls, rights and headers, and passes version ids to the backend. amoebas3 keeps the current version of a key in the bucket's index, as today, and older ones in a second tree per bucket, newest first. A pure planner decides what each change does to a key's versions, and one transaction carries it out over both trees.

**Tech stack:** Scala 3, ScalaTest, ScalaPB, Aspen, boto3 through `uv`.

**Spec:** `docs/superpowers/specs/2026-12-29-object-versioning-design.md`. Read it with every task: it holds the tables of behaviour, rights and errors, which this plan does not repeat.

## Global constraints

- "L" is `/home/rakis/devel/async-s3-server`, "A" is `/home/rakis/devel/amoebas3`. Tasks 1 to 5 are in L, 6 to 15 in A (14 and 15 touch both). Commit on `main` in each; do not push
- Commit messages end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- Scala 3 quiet syntax, `if/then/else` indented, lines up to 120 characters, comments in the style of their file
- L's `core` gets no library dependency
- No version is lost that nobody asked to delete, whatever races with what
- A bucket whose versioning was never set (`Never`) costs a request no more reads, writes or index bytes than today
- A: every transaction is pinned; one update per object per transaction, so all changes to one tree go into one `prepareUpdates`; `amoebas3.proto` changes in place, with no migration
- PutBucketVersioning is answered `NotImplemented` over S3 in A until Task 13. Until then tests turn versioning on by `BucketVersioning.set`
- A delete marker's owner is the bucket's owner, whoever deletes (a choice of this plan; no request carries an owner for it)
- `sbt publishLocal` in L after Task 5, before Task 6, and after any later change there

Paths: in L, `CORE` is `core/src/main/scala/io/github/aspen_ddp/asyncs3`, `CORETEST` the same under `core/src/test`, `KIT` is `testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit`. In A, `AMOEBA` is `src/main/scala/io/github/aspen_ddp/amoebas3`, `AMOEBATEST` the same under `src/test`.

## Review focus

1. The keys `a`, `a` + NUL, `a` + NUL + `b`, `é` and one of 1,024 NULs: their versions stay apart and list in the order of the index (Tasks 6 and 10)
2. A gateway whose clock is an hour behind overwrites a key: its version is still the newest (Task 7)
3. A range and a `partNumber` of an archived multipart object read right, also when its data was rewritten by the repacker after it was archived (Task 9)
4. `?versionId=` (empty), an id in upper case and one of 31 digits are `InvalidArgument`, not a read of the current object (Tasks 2 and 9)
5. DeleteObjects naming one version twice, or a plain key and one of its versions, answers each and deletes no other version (Task 12)

---

### Task 1: Types, rights, errors and the bucket's versioning (L)

**Files**
- Create: `CORE/storage/Versioning.scala`, `CORE/s3/VersioningOperations.scala` (document and calls); test `CORETEST/s3/VersioningOperationsSuite.scala`
- Modify: `CORE/storage/{StorageBackend,InMemoryBackend}.scala`, `CORE/s3/{Authorization,S3Error,JudgedRead,Router,S3Handler,BucketOperations}.scala`
- Test: `CORETEST/s3/{AuthorizationSuite,JudgedReadSuite,RouterSuite,ErrorResponseSuite}.scala`

**Interfaces, produced**

```scala
// storage/Versioning.scala
enum BucketVersioning:
  case Enabled, Suspended
object VersionIds:
  /** How the null version is named */
  val Null = "null"
final case class GetBucketVersioningRequest(authorize: Authorize, bucket: String)
final case class PutBucketVersioningRequest(authorize: Authorize, bucket: String, versioning: BucketVersioning)
// StorageBackend; defaults as the lifecycle calls'. None: never set
def getBucketVersioning(r: GetBucketVersioningRequest)(using ExecutionContext): Future[Option[BucketVersioning]]
def putBucketVersioning(r: PutBucketVersioningRequest): Future[Unit]
// S3Action, with the names and rights of the design's table: PutBucketVersioning, ListBucketVersions, GetObjectVersion,
// GetObjectVersionTagging, GetObjectVersionAttributes, PutObjectVersionTagging, DeleteObjectVersionTagging,
// DeleteObjectVersion, GetObjectVersionAcl, PutObjectVersionAcl
// Authorization
/** `action`, or its counterpart for a version if the request names one */
def ofVersion(action: S3Action, versionId: Option[String]): S3Action
def reading(requester: Requester, access: BucketAccess, key: String, versioned: Boolean = false): ReadAccess
// S3Error
final case class NoSuchKey(key: String, message: String = <as today>, marker: Option[String] = None) // the marker's id
final case class NoSuchVersion(key: String, versionId: String)                  // 404
final case class DeleteMarkerRead(versionId: String, lastModified: Instant)     // code MethodNotAllowed, 405
final case class IllegalVersioningConfiguration(message: String)  // code IllegalVersioningConfigurationException, 400
// JudgedRead gets `versionId: Option[String] = None`; its `reads` are given unversioned and mapped by `ofVersion`
```

**Steps**
- [ ] **1. Write the failing tests:**
  - `AuthorizationSuite`: each new action for the owner, a `Read`, a `Write` and no grant, exactly as the design's table; a policy that lets everyone read `*` refuses `GetObjectVersion`; `reading(..., versioned = true)` is `ByObjectAcl` for a stranger while ACLs are on, `Refused` while off
  - `JudgedReadSuite`: `NoSuchVersion` and `DeleteMarkerRead` stay for who may list versions, and are `AccessDenied` for who may not; `NoSuchKey(marker = Some("x"))` hidden is a plain `AccessDenied` without headers
  - `ErrorResponseSuite`: headers `x-amz-delete-marker: true`, `x-amz-version-id: x` for `NoSuchKey("k", marker = Some("x"))`; those and `Last-Modified` for `DeleteMarkerRead`; none of them for `NoSuchKey("k")`
  - `VersioningOperationsSuite`: PUT `Enabled`, `Suspended` 200 and shown by GET; GET of a new bucket is an empty `VersioningConfiguration`; no `Status` → `IllegalVersioningConfigurationException`; `<Status>enabled</Status>`, an unknown element, `Status` twice, another root → `MalformedXML`; `MfaDelete` `Disabled` taken, `Enabled` → `NotImplemented`; a caller with every grant is `AccessDenied` on PUT with the body unread, and may GET; a missing bucket `NoSuchBucket`
- [ ] **2. Run** `sbt 'core/testOnly *AuthorizationSuite *JudgedReadSuite *ErrorResponseSuite *VersioningOperationsSuite *RouterSuite'`. Expected: does not compile
- [ ] **3. Implement.** `ListBucketVersions` decides in `hiding` for a versioned read, `ListBucket` otherwise. PUT checks the bucket before it reads the body, through `SmallBody` with 64 KiB. `InMemoryBackend` only keeps the setting in this task
- [ ] **4. Run** `sbt core/test`. Expected: pass
- [ ] **5. Commit:** `Bucket versioning: the setting, the rights and the errors`

### Task 2: Versions of objects in the operations and the in-memory backend (L)

**Files**
- Create: `CORE/storage/InMemoryVersions.scala`, `KIT/VersioningConformance.scala`
- Modify: `CORE/storage/{StorageBackend,InMemoryBackend}.scala`, `CORE/s3/{ObjectOperations,ObjectHeaders,CopyOperation,MultipartOperations,DeleteObjectsOperation,TaggingOperations,AclOperations,AttributesOperation}.scala`, `KIT/{ConformanceSupport,StorageBackendConformance,ObjectConformance}.scala`
- Test: `CORETEST/s3/{ObjectOperationsSuite,CopyOperationSuite,PartCopyOperationSuite,MultipartOperationsSuite,DeleteObjectsOperationSuite,TaggingOperationsSuite,AclOperationsSuite,AttributesOperationSuite}.scala`

**Interfaces**
- Consumes: Task 1
- Produces:

```scala
// `versionId: Option[String] = None` added last to PutObjectAclRequest, PutObjectTagsRequest, ListObjectPartsRequest
/** Both answer the id of the version changed, None in a bucket whose versioning was never set */
def putObjectAcl(r: PutObjectAclRequest): Future[Option[String]]
def putObjectTags(r: PutObjectTagsRequest): Future[Option[String]]
// Contracts, in scaladoc: ObjectInfo.versionId is None in a bucket whose versioning was never set, else the id, `null`
// included. The backend judges ids: InvalidArgument("Invalid version id specified", Some("versionId" -> id)) for one
// that is not an id. DeleteResult: the marker made, or the version removed and whether that was a marker
// ConformanceSupport
/** Whether the backend keeps versions; false cancels the tests that need them */
protected def keepsVersions: Boolean = true
// InMemoryVersions, package-private: the versions of a bucket, newest first under each key
private[storage] final class InMemoryVersions[A]:
  final case class Version(id: String, content: Option[A], millis: Long, owner: AccountId, noncurrentSince: Option[Long])
  def current(key: String): Option[Version]
  def find(key: String, id: String): Option[Version]
  def write(key: String, content: Option[A], owner: AccountId, millis: Long, state: Option[BucketVersioning]): Version
  def remove(key: String, id: String): Option[Version]
  def replace(key: String, id: String, content: A): Unit
  def iteratorFrom(key: String): Iterator[(String, List[Version])]
  def isEmpty: Boolean
```

**Steps**
- [ ] **1. Write the failing operation tests**, over `InMemoryBackend` through the handler:
  - `x-amz-version-id` on PUT, copy, Complete, GET, HEAD, tagging and ACL calls when `Enabled`; none when never set; when `Suspended` none on PUT, copy and Complete, and `null` on GET and HEAD
  - every row of the design's table of errors, with its headers. GET and DELETE with `versionId=` empty → `InvalidArgument`; in DeleteObjects an empty `VersionId` stays "none"
  - `DELETE` answers `x-amz-delete-marker: true` and an id for a marker made, and for a marker removed; for an object version removed the id alone. DeleteObjects: `DeleteMarker` and `DeleteMarkerVersionId` likewise
  - copy: `x-amz-copy-source: /b/k?versionId=<id>` copies that version and answers `x-amz-copy-source-version-id`; UploadPartCopy too; onto itself without new metadata is `InvalidRequest`, with a `versionId` 200; a marker by id `InvalidRequest`
  - rights: with a `Write` grant `DELETE` is 204 and `DELETE ?versionId=` of any id, `null` included, `AccessDenied`; with a `Read` grant GET of a version 200; `x-amz-tagging-count` of a version needs `GetObjectVersionTagging`
- [ ] **2. Write `VersioningConformance`**, mixed into `StorageBackendConformance`, each test cancelled unless `keepsVersions`. Remove the two tests "a versionId is NotImplemented" of `ObjectConformance`:
  - three PUTs when `Enabled`: three ids, each read back by its own; plain GET is the last. DELETE: `NoSuchKey` with the marker's id; removing the marker brings the third back; removing the third brings the second back
  - an object of before versioning is `null`, stays when overwritten, and is deleted by `null`
  - `Suspended`: a PUT over a version with an id keeps it and is `null`; a second PUT replaces the first; a DELETE replaces the null version by a null marker; switching back to `Enabled` and writing keeps the null version
  - DELETE of a missing key makes a marker, two DELETEs two; with a condition on a missing object it succeeds and makes none
  - conditions: `IfNoneMatch` passes over a marker, `IfMatch` over one is `NoSuchKey`; a `DeleteCondition` on a named version is judged on that version; a missing version is success
  - tags and ACL of an old version change it alone; a copy of an old multipart version has its parts; `listObjectParts` of a version
  - DeleteObjects: all versions of a key in one call; a version and a missing one; one version twice; a plain key and one of its versions, in both orders
  - DeleteBucket is `BucketNotEmpty` with only a marker, and with only old versions under a marker; succeeds once all are removed
  - 5 PUTs and 5 removals of one key at once: every id acknowledged and not removed is readable
- [ ] **3. Run** `sbt test`. Expected: the new tests fail
- [ ] **4. Implement.** `InMemoryBackend` keeps its objects in `InMemoryVersions[StoredObject]`. Its ids are a counter in 16 hex digits and 16 random ones; anything but 32 lowercase hex digits or `null` is not an id. The core drops `versionId = null` from what a PUT, copy or Complete shows. `CopyOperation` takes the source's id from the info that `selectSource` saw
- [ ] **5. Run** `sbt test`. Expected: pass
- [ ] **6. Commit:** `Object versions: ids, delete markers and reads, writes and deletes by id`

### Task 3: ListObjectVersions (L)

**Files**
- Modify: `CORE/storage/{Versioning,StorageBackend,InMemoryBackend}.scala`, `CORE/s3/{ListOperations,Router,S3Handler}.scala`, `KIT/VersioningConformance.scala`
- Test: `CORETEST/s3/ListOperationsSuite.scala`

**Interfaces, produced**

```scala
/** Versions after (`afterKey`, `afterVersionId`), by key and then newest first; without `afterVersionId` after every
  * version of `afterKey`. Grouping, and skipping a group, as `ListObjectsRequest` */
final case class ListObjectVersionsRequest(authorize: Authorize, bucket: String, prefix: String = "",
  delimiter: Option[String] = None, afterKey: Option[String] = None, afterVersionId: Option[String] = None,
  maxKeys: Int = 1000)
enum ListedVersion:
  /** `info.versionId` is set, `null` in a bucket whose versioning was never set */
  case Object(info: ObjectInfo, isLatest: Boolean)
  case Marker(key: String, versionId: String, lastModified: Instant, owner: AccountId, isLatest: Boolean)
final case class ListObjectVersionsResult(versions: Vector[ListedVersion], commonPrefixes: Vector[String],
  truncated: Boolean, nextAfterKey: Option[String], nextAfterVersionId: Option[String])
def listObjectVersions(r: ListObjectVersionsRequest): Future[ListObjectVersionsResult] // default NotImplemented
```

**Steps**
- [ ] **1. Write the failing tests:**
  - `ListOperationsSuite`: `Version` and `DeleteMarker` interleaved in order with `Key`, `VersionId`, `IsLatest`, `LastModified`, `Owner`, and for a version `ETag`, `Size`, `StorageClass`; `KeyMarker` and `VersionIdMarker` echoed, the `Next...` ones only when truncated; `version-id-marker` without `key-marker` → `InvalidArgument`; `encoding-type=url`; `max-keys=0`; a `Write` grant → `AccessDenied`; unsigned → `AccessDenied`
  - conformance: 3 keys of 3 versions in pages of 1, 2 and 4 give all 9 once, in order; a page ending on a null marker, `NextVersionIdMarker` `null`, goes on after it; a `version-id-marker` deleted since goes on at the next older version; prefix and delimiter with groups of several versions counted once; a never versioned bucket lists `null`, latest
- [ ] **2. Run** `sbt 'core/testOnly *ListOperationsSuite' testkit/test`. Expected: fail
- [ ] **3. Implement**, with the pager offered one item per version and no `after` when `afterVersionId` is set, as ListMultipartUploads does
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `ListObjectVersions`

### Task 4: Lifecycle rules on versions (L)

**Files**
- Modify: `CORE/storage/{Lifecycle,InMemoryBackend}.scala`, `CORE/s3/LifecycleDocument.scala`, `KIT/LifecycleConformance.scala`
- Test: `CORETEST/storage/LifecycleSuite.scala`, `CORETEST/s3/LifecycleDocumentSuite.scala`

**Interfaces, produced** (methods of `LifecycleConfiguration`)

```scala
/** When a current delete marker without older versions is removed: at once by ExpiredDeleteMarker(true), by Days and
  * Date as an object. A rule with a condition on tags or size never matches a marker */
def markerExpirationOf(key: String, lastModified: Instant, day: FiniteDuration = 1.day): Option[ObjectExpiration]
/** When a version that stopped being current at `since`, `newer` noncurrent ones being newer, is removed. `content`:
  * size and tags, None for a marker */
def noncurrentExpirationOf(key: String, content: Option[(Long, ObjectTags)], since: Instant, newer: Int,
                           day: FiniteDuration = 1.day): Option[ObjectExpiration]
def markerPrefixes: Vector[String]
def noncurrentPrefixes: Vector[String]
/** The largest `newerVersions` of the enabled rules, 0 without any */
def mostNewerVersions: Int
```

**Steps**
- [ ] **1. Write the failing tests:** `NoncurrentExpiration(2, None)`, since `2014-01-15T10:30:00Z`: at `2014-01-18T00:00:00Z`; with `Some(3)` `None` for `newer` 0 to 2, `Some` for 3; two rules, the earliest wins; tags and sizes on the version; a marker matches no rule with a tag or size; `ExpiredDeleteMarker(true)` gives `at == lastModified`, `false` none; prefixes merged as `expiringPrefixes`. `LifecycleDocumentSuite`: `NewerNoncurrentVersions` 100 passes, 101 is `InvalidArgument`. Conformance, by `runLifecycle`, cancelled unless `keepsVersions`: `Days(1)` on a versioned object leaves a marker and the old version; noncurrent expiry keeps the newest N of 5; a marker goes in the same run as the last version under it; a marker over a version stays; when `Suspended` an expired null version is replaced by a null marker
- [ ] **2. Run** `sbt 'core/testOnly *LifecycleSuite *LifecycleDocumentSuite' testkit/test`. Expected: fail
- [ ] **3. Implement.** `runLifecycle` goes over noncurrent versions first, then current ones
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `Lifecycle rules on old versions and delete markers`

### Task 5: s3-tests, smoke scripts and documents (L)

**Files**
- Modify: `scripts/s3-tests/{cleanup_shim.py,test_cleanup_shim.py,run.sh}`, `scripts/smoke/{rclone,mc}.sh`, `README.md`, `CLAUDE.md`, `Backlog.txt`
- Create: `scripts/s3-tests/phase3-pass-list.txt`

**Steps**
- [ ] **1.** Remove `list_versions` and `pytest_collection_finish` from the shim, with their tests; the opening of buckets stays. Run `python3 -I -m unittest discover -s scripts/s3-tests -p 'test_*.py'`. Expected: pass
- [ ] **2.** Pass the third list in `run.sh` as the second is. Run `scripts/s3-tests/run.sh` twice in full. Expected: no listed test regressed. Add with `--update` the tests that passed in both runs to `phase3-pass-list.txt`. Every test of `test_s3.py` whose name holds `versioning`, `versioned`, `version_if_match`, `noncur`, `deletemarker` or `delete_marker`, and no `object_lock`, `transition`, `cloud`, `restore`, `read_through` or `logging`, must be on it, or be named with its reason in `Backlog.txt`
- [ ] **3.** `rclone.sh`: enable versioning with `curl --aws-sigv4`, as `mc.sh` lifts the block, overwrite and delete a file, list and fetch the old one with `--s3-versions`. `mc.sh`: `mc version enable`, overwrite, `mc ls --versions` shows 2, `mc rm`, `mc undo` brings it back. Both then delete all versions and the bucket. Run both. Expected: exit 0
- [ ] **4.** Bring `README.md` and `CLAUDE.md` up to date: calls, table of rights, `StorageBackend` contract, conformance areas, pass lists. Policies on versions go to `Backlog.txt`
- [ ] **5. Run** `sbt test publishLocal`. Expected: pass. **Commit:** `Versioning: s3-tests, smoke scripts, documents`

### Task 6: The format and the versions tree (A)

**Files**
- Create: `AMOEBA/tree/KeyEscape.scala` (`escape` and its inverse, moved from `UploadKeys`), `AMOEBA/objects/{VersionId,Versions}.scala`, `AMOEBA/bucket/BucketVersioning.scala`; tests `AMOEBATEST/objects/VersionIdSuite.scala`, `AMOEBATEST/objects/VersionsSuite.scala`, `AMOEBATEST/bucket/BucketVersioningSuite.scala`
- Modify: `amoebas3.proto`, `AMOEBA/tree/{RootField,EntryRoom}.scala`, `AMOEBA/service/Service.scala`, `AMOEBA/bucket/{BucketRegistry,BucketDeletionTask}.scala`, `AMOEBA/cleanup/CleanupHandlers.scala`, `AMOEBA/objects/{IndexEntries,ObjectStore}.scala`, `AMOEBA/backend/AspenBackend.scala`
- Test: `AMOEBATEST/{backend/AspenConformanceSuite,bucket/BucketDeletionSuite,cleanup/FreeBucketSuite,tree/EntryRootManagerSuite}.scala`

**Interfaces, produced**

```protobuf
enum Versioning { VERSIONING_NEVER = 0; VERSIONING_ENABLED = 1; VERSIONING_SUSPENDED = 2; }
// BucketRecord: bytes versions_root = 16; Versioning versioning = 17;     FreeBucket: bytes versions_root = 5;
// ObjectEntry: ObjectVersion version = 16;                                IndexValue.value: DeleteMarker marker = 3;
message ObjectVersion { int64 ordinal = 1; fixed64 random = 2; bool is_null = 3; bytes null_version = 4;
                        fixed64 last_promotion = 5; int64 noncurrent_millis = 6; }
// In IndexValue
message DeleteMarker { bytes owner = 1; int64 created_millis = 2; bytes write_id = 3; ObjectVersion version = 4; }
```
```scala
/** Where a version is among those of its key. Ordered newest first */
final case class VersionId(ordinal: Long, random: Long):
  def render: String                     // 32 lowercase hex digits
  def bytes: Array[Byte]                 // 16
object VersionId:
  def parse(s: String): Option[VersionId]
  def treeKey(key: String, id: VersionId): Key     // esc(key) 00 00 ~ordinal random
  def keyParts(k: Key): (String, VersionId)
  def keyStart(key: String): Array[Byte]           // esc(key) 00 00: before every version of `key`
  def prefixStart(prefixUtf8: Array[Byte]): Array[Byte]
object Versions: // over the IndexValue of an object or a marker
  def idOf(value: IndexValue): VersionId           // without a message: (last-modified, 0)
  def isNull(value: IndexValue): Boolean
  def shownId(value: IndexValue): String           // `null` or the id rendered
  def nullVersion(value: IndexValue): Option[VersionId]
  def writeId(value: IndexValue): UUID
  def marker(owner: AccountId, writeId: UUID, millis: Long): IndexValue
  def withVersion(value: IndexValue, version: ObjectVersion): IndexValue
  def archived(value: IndexValue, at: Long): IndexValue
  def promoted(value: IndexValue, nullVersion: Option[VersionId], promotion: Long): IndexValue
// BucketRegistry
def versionsTree(name: String, record: BucketRecord, settled: Boolean = true, deadlinePerRead: Boolean = false): TieredKeyValueList
// EntryRoom: val VersionKeyBytes: Int = 2 * IndexKeyBytes + 18.  Service: val VersionsNodeSize: Int = 32 * 1024
class BucketVersioning(service: Service, buckets: BucketRegistry, settings: BucketSettings):
  def get(bucket: String, check: AccessCheck): Future[Option[storage.BucketVersioning]]
  def set(bucket: String, check: AccessCheck, to: storage.BucketVersioning): Future[Unit]
object BucketVersioning:
  def of(record: BucketRecord): Versioning         // not known: ENABLED, logged
```

**Steps**
- [ ] **1. Write the failing tests:**
  - `VersionIdSuite`: `parse(render(id)) == Some(id)`; upper case, 31 and 33 digits, empty and `null` are `None`; tree keys of the keys of review focus 1, each with ordinals 1, 2 and `Long.MaxValue`, sort by key as in the index and then newest first, and `keyParts` gives them back; the longest is 2,066 bytes
  - `VersionsSuite`: `idOf`, `isNull` and `shownId` of an entry without a version; `archived` clears `null_version` and `last_promotion`, sets `noncurrent_millis`; `promoted` clears it; an entry written in a `Never` bucket encodes to the same bytes as before this change
  - `BucketVersioningSuite`: set, get, set again writes nothing; `Suspended` first is taken; a change collides with a change of grants and both hold; the record and the rules' key change in one transaction, the rules' value staying; a transaction that guards the old revision of that key aborts; an index allocator of 16 KiB objects → `InvalidRequest`; a bucket being deleted → `OperationAborted`; an unknown outcome as `RevisionRetry` says; if its settings object is lost the record is changed alone, as no rules can then be read
  - `BucketDeletionSuite`: a bucket whose index holds only a marker, or whose versions tree alone holds an entry, is `BucketNotEmpty` and live again. `FreeBucketSuite`: the versions tree's nodes and the data its entries name are freed. `EntryRootManagerSuite`: field 3
- [ ] **2. Run** `sbt 'testOnly *VersionIdSuite *VersionsSuite *BucketVersioningSuite *BucketDeletionSuite *FreeBucketSuite *EntryRootManagerSuite'`. Expected: does not compile
- [ ] **3. Implement.** First make A compile against the new L: `versionId = null` in a request is the current object, another id stays `NotImplemented`; `AspenConformanceSuite.keepsVersions` is `false`. `parseSound` reads a marker too, and `IndexListing` and every reader of the index that expects an object passes over one. `set` goes by `RecordChanges.retrying` and `commit` with a `SettingChange` of `BucketSetting.Lifecycle` to the value held. Its check of room: `EntryRoom.most` of the versions tree's node size and key length is at least that of the index plus 2,048
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `Versions: format, versions tree and the bucket's setting`

### Task 7: The planner (A)

**Files**
- Create: `AMOEBA/objects/VersionPlan.scala`; test `AMOEBATEST/objects/VersionPlanSuite.scala`

**Interfaces**
- Consumes: `Versions`, `VersionId`
- Produces:

```scala
/** A value as a settled read found it, at `revision` */
final case class Held(value: IndexValue, revision: ObjectRevision)
/** What is known of a key: `current` None if absent or a tombstone (`indexRevision` is then the tombstone's), the
  * archived versions read, by id, and `next`, the newest archived one that the change leaves */
final case class KeyView(current: Option[Held], indexRevision: Option[ObjectRevision],
                         archived: Map[VersionId, Held], next: Option[(VersionId, Held)])
enum VersionChange:
  case Write(entry: IndexValue.ObjectEntry)
  case Delete(owner: AccountId, writeId: UUID)
  case Remove(ids: Set[VersionId])
/** `index`: the new index value, None to leave it; a tombstone is `Tombstone`. `archive`: into the versions tree.
  * `remove`: from it, each at its revision. `freed`: whose data nothing names any more. `written`: the new version */
final case class VersionPlan(index: Option[VersionPlan.NewIndex], archive: Option[(VersionId, IndexValue)],
                             remove: Vector[(VersionId, ObjectRevision)], freed: Vector[IndexValue],
                             written: Option[VersionId])
object VersionPlan:
  enum NewIndex:
    case Put(value: IndexValue)
    case Tombstone
  /** What `apply` must be given: ids to look up in the versions tree, whether `next`, and whether `archived` must
    * have every archived version of the key, by a walk, as the current value is damaged */
  final case class Needs(ids: Set[VersionId], next: Boolean, all: Boolean = false)
  def needs(state: Versioning, current: Option[Held], change: VersionChange): Needs
  /** `random` makes the new version's id and a promotion's mark. In a `NEVER` bucket a current value with a version
    * message is `StaleRecord` */
  def apply(state: Versioning, view: KeyView, change: VersionChange, now: Long, random: () => Long): VersionPlan
  final class StaleRecord extends Exception
```

**Steps**
- [ ] **1. Write the failing tests:**
  - one per cell of the design's table and per bullet of `Remove`, with the whole plan compared
  - current at ordinal 5,000,000, `now` 1,400,000: the new ordinal is 5,000,001 (review focus 2)
  - `Remove` of ids that are nowhere: a plan that does nothing; of the current one and all archived: `Tombstone`, all freed
  - over a damaged current value in a bucket that is not `NEVER`: `needs` answers `all = true`; the ordinal is above every archived one, and `null_version` names the archived null version
  - **model test**, 2,000 random runs of 40 changes over one key, states switched in between, against a list of versions: after each step both trees applied from the plan equal the model; at most one null version; `null_version` right; every value is freed exactly once, on leaving; an archived version implies a current one
- [ ] **2. Run** `sbt 'testOnly *VersionPlanSuite'`. Expected: does not compile
- [ ] **3. Implement.** Pure: no Aspen client, no clock. The new version: `ordinal = max(now, idOf(current).ordinal + 1)`, `null_version` and `last_promotion` as the design's table of fields
- [ ] **4. Run** the same. Expected: pass
- [ ] **5. Commit:** `VersionPlan: what a change does to a key's versions`

### Task 8: Writes (A)

**Files**
- Create: `AMOEBA/objects/VersionStore.scala`; test `AMOEBATEST/objects/VersionedWritesSuite.scala`, `AMOEBATEST/objects/VersionFixtures.scala` (over `DeleteFixtures`: versioning on or off, all versions of a key from both trees, the plan's invariants asserted on a whole bucket)
- Modify: `AMOEBA/objects/{ObjectStore,ObjectCopy,IndexEntries}.scala`, `AMOEBA/uploads/Uploads.scala`

**Interfaces**
- Consumes: Tasks 6 and 7
- Produces:

```scala
private[amoebas3] class VersionStore(gateway: Gateway, buckets: BucketRegistry, store: ObjectStore):
  /** Settled reads: the index first, then what `VersionPlan.needs` asks for */
  def view(name: String, record: BucketRecord, key: String, change: VersionChange): Future[KeyView]
  /** Stages `plans`, each of another key, in one update of each tree. Answers the cleanups to queue, with due times */
  def stage(name: String, record: BucketRecord, plans: Vector[(String, KeyView, VersionPlan)], deleteId: UUID,
            now: Long)(using Transaction): Future[List[(CleanupEntry, Long)]]
// ObjectStore, in place of `stageEntry` and `dataCleanupOf` for every writer
/** `replaced`: the key's revision required; `cleanups`: not yet queued */
final case class StagedWrite(entry: IndexValue.ObjectEntry, info: ObjectInfo, replaced: Option[ObjectRevision],
                             cleanups: List[(CleanupEntry, Long)])
def stageWrite(name: String, record: BucketRecord, key: String, entry: IndexValue.ObjectEntry,
               precondition: Option[WritePrecondition])(using Transaction): Future[StagedWrite]
/** `info` with its version id, None in a `Never` bucket */
def IndexEntries.info(key: String, entry: IndexValue.ObjectEntry, record: BucketRecord): ObjectInfo
```

**Steps**
- [ ] **1. Write the failing tests**, audited for pins:
  - a small PUT, a large PUT, a Complete and a copy, each over nothing, an inline object, one segment and a root object, when `Enabled` and when `Suspended`: the versions, their order, what is queued to be freed (nothing when `Enabled`)
  - versioning turned on between a PUT's read of the record and its commit, and between a Complete's: nothing with an id is lost; over a version with an id the write starts again and archives it
  - two PUTs of one key at once: both ids are there; an unknown outcome that committed, and was overwritten since, answers its own id; one that did not commit is made again, once
  - a copy onto itself with new metadata when `Enabled`: root count 2, both versions read after a drain; when `Suspended` over a null version: count 1
  - an entry of the largest size the index takes is archived and promoted; `null_version` and `last_promotion` counted in `EntryRoom`
  - a damaged current value is overwritten, and the archived null version is still found by `null`
  - reads and objects written of a PUT, an overwrite and a Complete in a `Never` bucket equal today's: record the counts before changing the code, by a counting `BucketRegistry` and `PinAudit`, and assert them as numbers
- [ ] **2. Run** `sbt 'testOnly *VersionedWritesSuite'`. Expected: fail
- [ ] **3. Implement.** `Never`: today's `stageEntry` flow, a held value with a version message aborting with `KeyNotAtRevision`. Else `view`, precondition, room, plan, `stage`. `recognisedPut` also looks for the attempt's version in the versions tree. Suspended: an archived null version leaves in the same `prepareUpdates` that archives. `ontoItself` keeps the data only if the plan frees the value replaced
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `Versioned writes`

### Task 9: Reads by id, and the single DELETE (A)

**Files**
- Modify: `AMOEBA/objects/{VersionStore,ObjectStore}.scala`
- Test: `AMOEBATEST/objects/{VersionedReadsSuite,VersionedDeleteSuite}.scala`

**Interfaces, produced**

```scala
/** Which tree an entry was read from */
enum Place:
  case Index
  case Archive(id: VersionId)
// HeldEntry gets `place: Place`; readHeld gets `versionId: Option[String]`
// VersionStore
/** The version `versionId` names (None: the current one), by the design's three steps. Fails InvalidArgument,
  * NoSuchVersion, NoSuchKey (with the marker) and DeleteMarkerRead */
def read(name: String, record: BucketRecord, key: String, versionId: Option[String]): Future[HeldEntry]
/** Seam: called between the read of the index and that of the versions tree */
private[objects] def indexRead(): Future[Unit]
```

**Steps**
- [ ] **1. Write the failing tests:**
  - GET, HEAD, range and `partNumber` of current, archived and null versions, inline, one segment, tree and multipart; the archived multipart one again after `Repacker` rewrote it (review focus 3); ids that are not ids (review focus 4)
  - by `indexRead`: the version asked for becomes current again, and is archived again: found; it is deleted: `NoSuchVersion`; 1,000 PUTs to the key meanwhile: answered after at most two rounds
  - DELETE per cell of the table; answers of `DeleteResult`; `Remove` of current with 0, 1 and 3 archived, over a marker, of the null version current and archived
  - versioning turned on between a DELETE's read of the record and its commit: an object with an id stays, under a marker
  - races: deleting the current version against a PUT, against the removal of the version that would come back, and against a second delete of itself; a DELETE while the bucket is marked deleting adds no marker (`OperationAborted`)
  - unknown outcomes of a marker, committed and since archived: one marker, its id answered; of a removal: success; with a condition, as the contract says
  - after every test the bucket's invariants hold, and after a drain exactly the data of the versions left is there
  - DELETE and GET in a `Never` bucket: the same reads and writes as recorded in Task 8's way
- [ ] **2. Run** `sbt 'testOnly *VersionedReadsSuite *VersionedDeleteSuite'`. Expected: fail
- [ ] **3. Implement.** A marker's transaction uses `prepareGuardLive`; `UncertainDelete` also holds the id of the marker its attempt staged. `withExpiration` only for a current version
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `Versions: reads by id, delete markers and permanent deletes`

### Task 10: ListObjectVersions (A)

**Files**
- Create: `AMOEBA/objects/VersionListing.scala`; test `AMOEBATEST/objects/VersionListingSuite.scala`
- Modify: `AMOEBA/objects/ObjectStore.scala`, `AMOEBA/backend/AspenBackend.scala`

**Interfaces, produced**

```scala
class VersionListing(buckets: BucketRegistry, versions: VersionStore):
  def page(record: BucketRecord, r: ListObjectVersionsRequest): Future[ListObjectVersionsResult]
  /** Seams: after the first read of the index, and after that of the versions tree */
  private[objects] def indexWalked(): Future[Unit]
  private[objects] def versionsWalked(): Future[Unit]
```

**Steps**
- [ ] **1. Write the failing tests:** the conformance cases of Task 3 on trees of 256-byte nodes; the keys of review focus 1; a prefix skipped by a delimiter costs no walk through its versions; at each seam: an overwrite (each version once), a removal of the current version (the one that came back is listed), a removal of all, a switch to `Suspended` and a write (a null version is listed); a key overwritten at every seam call for the whole page: the page completes; damaged entries in either tree are listed and can be deleted by the ids listed; a `null` marker gone: the key starts again
- [ ] **2. Run** `sbt 'testOnly *VersionListingSuite'`. Expected: fail
- [ ] **3. Implement.** The page's key range is that of the index page read, ended early at the pager's last key; within one key of many versions the versions tree alone is walked on. Drop a version listed as current from the archived ones
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `ListObjectVersions over both trees`

### Task 11: Copies, tags, ACL and attributes of a version (A)

**Files**
- Modify: `AMOEBA/objects/{ObjectCopy,EntryChanges,ObjectStore}.scala`, `AMOEBA/backend/AspenBackend.scala`
- Test: `AMOEBATEST/objects/{ObjectCopySuite,ObjectTaggingSuite,ObjectAclsSuite}.scala`

**Interfaces:** `putAcl` and `putTags` answer `Future[Option[String]]`; `EntryChanges` and `ObjectCopy.guardSource` go by `HeldEntry.place`

**Steps**
- [ ] **1. Write the failing tests:** a copy of an archived version, inline, segment and root (count + 1), within a bucket and across; restoring an old version onto its key when `Enabled` and `Suspended`, there also from the archived null version that the copy removes; the source becoming current again, or deleted, between read and commit: made again, or `NoSuchVersion`; tags and ACL of an archived version leave the current one, and stay with it when it comes back; a version archived between the read and the write of a change: the change lands on that version; tags too large for the index on an archived version → `InvalidRequest`; attributes and parts of a version
- [ ] **2. Run** `sbt 'testOnly *ObjectCopySuite *ObjectTaggingSuite *ObjectAclsSuite'`. Expected: the new ones fail
- [ ] **3. Implement.** A source that the plan itself removes is required by that removal, not guarded a second time
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `Versions: copies, tags, ACLs and attributes`

### Task 12: Bulk deletes and DeleteObjects (A)

**Files**
- Modify: `AMOEBA/objects/{BulkDelete,BatchDelete,ObjectStore}.scala`
- Test: `AMOEBATEST/objects/{BulkDeleteSuite,BatchDeleteSuite}.scala`

**Interfaces, produced** (changes to `BulkDelete`)

```scala
/** One key's change. `size`: how many versions it names, at least 1; a batch has at most `MaxBatch` of them */
final case class KeyChange(key: String, change: VersionChange)
val MaxMovedBytes: Int = 256 * 1024
enum Decision:
  case Do(change: VersionChange); case Leave, SetAside
trait Policy:
  def wanted(key: String): VersionChange   // decides what is read before `judge`
  def judge(record: BucketRecord, key: String, view: KeyView, previous: Option[Previous]): Decision
/** For background work, in any bucket whose versioning was ever set: read and judged before the first attempt */
def change(bucket: String, changes: Vector[KeyChange])(wanted: (KeyChange, KeyView) => Boolean,
           guard: Transaction ?=> Unit, proceed: () => Future[Boolean]): Future[Result]
```

**Steps**
- [ ] **1. Write the failing tests:**
  - 1,000 versions of 10 keys deleted by one DeleteObjects: at most 12 transactions, all answered, nothing left after a drain; 250 versions of one key: three transactions, the current one last, one promotion at most
  - 10,000 versions of one key, listed in pages of 1,000 and deleted by DeleteObjects as listed: all gone, each page's transactions at most 12
  - plain mentions in a versioned bucket: 100 markers in one transaction, each with its own id in the answer; when `Suspended` null markers, null versions freed
  - review focus 5: both orders of a plain key and one of its versions, one version twice; `null` and an id that is not one as that mention's error; a condition per version
  - 100 entries of 10 KB moved: no transaction moves over 256 KiB
  - a batch of unknown outcome, committed, with one marker archived since: every key answered with the marker it got, no second marker; the same of removals
  - versioning turned on between two attempts of a batch: the next attempt makes markers
  - today's tests of a `Never` bucket unchanged in their numbers of transactions and reads
- [ ] **2. Run** `sbt 'testOnly *BulkDeleteSuite *BatchDeleteSuite'`. Expected: the new ones fail
- [ ] **3. Implement.** All mentions of a key by id make one `Remove`, over `MaxBatch` ids oldest first; a key mentioned both plainly and by id is set aside, and finished in order by the single delete. A batch whose plans move more than `MaxMovedBytes` is halved without counting a failure. A marker's write id is the attempt's delete id, so a marker found proves an attempt as a tombstone does
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `Bulk deletes of versions`

### Task 13: Lifecycle, and versioning served (A)

**Files**
- Modify: `AMOEBA/lifecycle/{LifecycleTask,LifecycleWalk}.scala`, `AMOEBA/backend/AspenBackend.scala`
- Test: `AMOEBATEST/lifecycle/{LifecycleTaskSuite,LifecycleWalkSuite}.scala`, `AMOEBATEST/backend/{AspenConformanceSuite,AspenBackendHttpSuite}.scala`

**Interfaces, produced**

```scala
// LifecycleWalk
/** An archived version and how many archived ones of its key are newer, counted up to `most` */
final case class Noncurrent(key: String, id: VersionId, value: IndexValue, newer: Int)
def versions(tree: TieredKeyValueList, prefixes: Vector[String], after: Option[Key], limit: Int, most: Int): Future[Page[Noncurrent]]
// LifecycleTask walks: VersionsWalk = 0, IndexWalk = 1, UploadsWalk = 2
```

**Steps**
- [ ] **1. Write the failing tests:**
  - walk: pages of 1 to 7 over keys of 5 versions give the same `newer` as one page; a damaged version, and one without `noncurrent_millis`, is never an item but counts as newer
  - task: the cases of Task 4; stopped after each page and each batch and resumed, it deletes the same; a version that came back between judging and commit stays; a PUT between them wins
  - versioning turned on between the task's reads of the record and of the settings, after both, and between two batches: no object of before is gone without a marker over it (fails with today's order of reads)
  - in a `Never` bucket the versions tree is not read, nor the index for a rule on markers alone
  - `AspenBackendHttpSuite`: enable, overwrite, GET by id, list, delete by id over HTTP
- [ ] **2. Run** `sbt 'testOnly *LifecycleTaskSuite *LifecycleWalkSuite'`. Expected: the new ones fail
- [ ] **3. Implement.** `current()` reads the record, the settings object, then the record again, and answers the second; a bucket gone or another then ends the run. Current objects expire by `delete` in a `Never` bucket and by `change` with `Delete` else; the marker's owner is the bucket's. A walk resumed within a key first reads up to `most` of its newer versions
- [ ] **4.** Serve `getBucketVersioning` and `putBucketVersioning` in `AspenBackend`, and drop `keepsVersions = false`. **Run** `sbt test`. Expected: pass, no versioning test cancelled
- [ ] **5. Commit:** `Lifecycle of versions; PutBucketVersioning served`

### Task 14: Real hosts (A)

**Files**
- Create: `scripts/versioning.sh`
- Modify: `AMOEBA/bench/Patterns.scala`, `scripts/s3-tests.sh`, `scripts/s3-tests/exceptions.txt`; test `AMOEBATEST/bench/PatternsSuite.scala`

**Steps**
- [ ] **1.** Write `scripts/versioning.sh` after `scripts/takeover.sh` (cluster, cleanup, exit 77, grace 20 s, `--take-over-after 15s`), two gateways. With boto3, 60 s of 8 writers and 4 deleters by id over 5 keys, through both gateways; every acknowledged id is recorded with the MD5 of its content, and every one whose deletion was sent. After 30 s one gateway is killed with -9. Then it fails unless every id acknowledged and never sent for deletion is listed once and reads back with its MD5; for each key exactly one `IsLatest`, and dates by listing order never rise; the bucket empties by `list_object_versions` and `delete_objects`, is deleted, and `gateway-list` shows queues of 0 within 10 minutes
- [ ] **2.** Run it three times. Expected: exit 0 each time. A failure is a bug to find (superpowers:systematic-debugging), not a limit to loosen
- [ ] **3.** Bench pattern `overwrite`: `hot` overwrites 1,000 keys of 1 KiB in a versioned bucket, `control` in a `Never` one; its case in `PatternsSuite`. Run `scripts/bench.sh` with it, and at the commit before Task 6 with the control side alone. Record both in the design under Tests. A `Never` bucket more than 10% slower over three runs each is a regression to explain
- [ ] **4.** `scripts/s3-tests.sh` with all three lists. Expected: no listed test fails; a gap goes to `exceptions.txt` with its reason, and is reported to the user
- [ ] **5.** Run `scripts/smoke.sh rclone`, `scripts/smoke.sh mc`, `scripts/lifecycle.sh`. Expected: exit 0
- [ ] **6. Commit:** `Versioning on real hosts: checks and measurements`

### Task 15: Documents (A)

- [ ] **1.** `CLAUDE.md`: the tables' rows of every class added or changed, the invariant of the two trees, `scripts/versioning.sh`, the third pass list. `README.md`: versioning for users, who may destroy a version, what the lifecycle rules now do (the line that they "do nothing yet" goes). `Backlog.txt`: policies on versions, and what the build left open. `Todo.txt`: versioning leaves the list of Phase 3. `../aspen/docs/potential_integrations/s3.md`: versioning done, and "the index value becomes a version list" corrected. The design's status: implemented
- [ ] **2. Run** `sbt test` in L and A. Expected: pass
- [ ] **3. Commit** in A, L and Aspen: `Versioning: documents`
