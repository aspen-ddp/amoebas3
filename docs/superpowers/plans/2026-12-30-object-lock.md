# Object Lock Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A bucket can refuse every S3 request that would destroy a version before its retention date has passed or its legal hold is lifted.

**Architecture:** async-s3-server gets the calls, headers, rights and the pure rules of locks. amoebas3 keeps each lock in its version's entry and the default retention in the bucket's record. `VersionPlan`, which every permanent deletion goes through, leaves locked versions out and names them.

**Tech stack:** Scala 3, ScalaTest, ScalaPB, Aspen, boto3 through `uv`.

**Spec:** `docs/superpowers/specs/2026-12-30-object-lock-design.md` (approved). Read it with every task: its tables of rules, rights and errors are not repeated here.

## Global constraints

- "L" is `/home/rakis/devel/async-s3-server`, "A" is `/home/rakis/devel/amoebas3`. Commit on `main` in each; do not push
- Commit messages end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- Scala 3 quiet syntax, indented `if/then/else`, lines up to 120 characters, comments in the style of their file
- L's `core` gets no library dependency. S3's rules live in L; A calls them
- What cannot be read counts as locked. No request makes more reads or writes than today
- A: every transaction is pinned; one update per object per transaction; `amoebas3.proto` changes in place, no migration
- A answers `NotImplemented` to turning Object Lock on over S3 until Task 9. Tests turn it on by `BucketObjectLock.set` (from Task 4)
- `sbt publishLocal` in L after Task 2 and after any later change there

Paths: in L, `CORE` is `core/src/main/scala/io/github/aspen_ddp/asyncs3`, `CORETEST` the same under `core/src/test`, `KIT` is `testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit`. In A, `AMOEBA` is `src/main/scala/io/github/aspen_ddp/amoebas3`, `AMOEBATEST` the same under `src/test`.

## Review focus

1. DeleteObjects names a key's locked current version and its free older ones: the current one stays current, the others go (Task 7)
2. A client reads a compliance date back and puts it again: never "earlier" through rounding, answered 200, nothing written (Tasks 1 and 6)
3. A locked object copied onto itself with new metadata: the old version keeps its lock, the new one has none of it (Task 5)
4. Dates with fractional seconds, with an offset such as `+02:00`, and in 2140 are read right; year 10000 is refused (Task 1)
5. One locked version named twice in a DeleteObjects: both mentions are `AccessDenied` (Task 7)

---

### Task 1: Types, rules, rights and documents (L)

**Files**
- Create: `CORE/storage/ObjectLock.scala`, `CORE/s3/ObjectLockDocument.scala`; tests `CORETEST/storage/ObjectLockSuite.scala`, `CORETEST/s3/ObjectLockDocumentSuite.scala`
- Modify: `CORE/s3/{Authorization,S3Error}.scala`, `CORE/storage/BucketAccess.scala`; test `CORETEST/s3/{AuthorizationSuite,ErrorResponseSuite}.scala`

**Interfaces, produced**

```scala
// storage/ObjectLock.scala
enum RetentionMode(val name: String):          // "GOVERNANCE", "COMPLIANCE", exact case
  case Governance, Compliance
final case class ObjectRetention(mode: RetentionMode, until: Instant)   // whole milliseconds
enum LegalHold:                                // "ON", "OFF"
  case On, Off
/** Of a version, or asked for by a write. No hold: never set */
final case class ObjectLock(retention: Option[ObjectRetention] = None, hold: Option[LegalHold] = None)
object ObjectLock:
  val None: ObjectLock
enum RetentionPeriod:
  case Days(count: Int)
  case Years(count: Int)
final case class DefaultRetention(mode: RetentionMode, period: RetentionPeriod):
  def from(created: Instant): ObjectRetention  // 24-hour days; calendar years in UTC
final case class ObjectLockConfiguration(default: Option[DefaultRetention] = None)
/** Whether the caller may bypass governance and asked to, by the bucket's access */
type BypassGovernance = BucketAccess => Boolean
object ObjectLockRules:
  def protects(lock: ObjectLock, now: Instant, bypass: Boolean): Boolean
  def takesRetention(held: Option[ObjectRetention], asked: ObjectRetention, now: Instant, bypass: Boolean): Either[S3Error, Unit]
  def onWrite(asked: ObjectLock, bucket: Option[ObjectLockConfiguration], created: Instant): ObjectLock
// BucketAccess: objectLock: Boolean = false, last
// S3Action: PutObjectRetention, PutObjectLegalHold, LiftObjectLegalHold (name "s3:PutObjectLegalHold"),
//   BypassGovernanceRetention, GetObjectRetention, GetObjectLegalHold, GetBucketObjectLockConfiguration,
//   PutBucketObjectLockConfiguration
// S3Error: InvalidRetentionPeriod 400, InvalidBucketState 409, ObjectLockConfigurationNotFoundError 404,
//   NoSuchObjectLockConfiguration 404
// s3/ObjectLockDocument.scala, each with parse(body): Either[S3Error, T] and render, MaxBytes 65536
object ObjectLockConfigurationDocument; object RetentionDocument; object LegalHoldDocument
object LockDates:                              // ISO 8601, up to year 9999, truncated to milliseconds
  def parse(text: String): Option[Instant]
  def render(at: Instant): String
```

- [ ] **1. Write the failing tests**
  - `protects`: with `until = now + 1 ms`, `now`, `now - 1 ms`, each mode, with and without bypass, each hold: true only for hold `On`, compliance after `now`, governance after `now` without bypass
  - `takesRetention`: every row of the design's table; the same date and mode is `Right` for both modes; governance to compliance with a later date is `AccessDenied` without bypass; `until <= now` asked is `InvalidArgument` whatever is held
  - `DefaultRetention.from(2028-02-29T10:00Z)`: 1 year → `2029-02-28T10:00Z`; 1 day → `2028-03-01T10:00Z`
  - `onWrite`: the asked retention wins over the default; a hold alone still gets the default; no default, nothing asked → `ObjectLock.None`
  - `LockDates`: `2030-01-01T00:00:00Z`, `...00.123456Z` → `.123`, `2030-01-01T02:00:00+02:00` equals the first, `2140-01-01T00:00:00Z`; `10000-...`, `2030-01-01`, `""` → `None`; `parse(render(x)) == Some(x)`
  - Documents: every error of the design's API section; days 0, -1, 36501 and years 0, 101 → `InvalidRetentionPeriod`; both or no period, mode `governance`, `Disabled`, an empty `Retention`, status `abc` → `MalformedXML`; no `Rule` → no default
  - `AuthorizationSuite`: each new action for the owner, a `Read`, a `Write` and no grant; a policy and a public ACL give none of them
- [ ] **2. Run** `sbt 'core/testOnly *ObjectLock* *AuthorizationSuite *ErrorResponseSuite'`. Expected: does not compile
- [ ] **3. Implement**
- [ ] **4. Run** `sbt core/test`. Expected: pass
- [ ] **5. Commit:** `Object Lock: types, rules, rights and documents`

### Task 2: The calls, the headers and the in-memory backend (L)

**Files**
- Create: `CORE/s3/{ObjectLockOperations,ObjectLockHeaders}.scala`, `KIT/ObjectLockConformance.scala`, `CORETEST/s3/ObjectLockOperationsSuite.scala`
- Modify: `CORE/storage/{StorageBackend,InMemoryBackend,InMemoryVersions}.scala`, `CORE/s3/{Router,S3Handler,BucketOperations,ObjectHeaders,ObjectOperations,CopyOperation,MultipartOperations,DeleteObjectsOperation,VersioningOperations,JudgedRead,Authorization}.scala`
- Test: the suites of those operations, and the testkit's in-memory conformance suite

**Interfaces**
- Consumes: Task 1
- Produces:

```scala
final case class GetObjectLockConfigurationRequest(authorize: Authorize, bucket: String)
final case class PutObjectLockConfigurationRequest(authorize: Authorize, bucket: String, configuration: ObjectLockConfiguration)
final case class PutObjectRetentionRequest(authorize: Authorize, bucket: String, key: String, retention: ObjectRetention,
  bypassGovernance: BypassGovernance, versionId: Option[String] = None)
final case class PutObjectLegalHoldRequest(authorize: Authorize, bucket: String, key: String, hold: LegalHold,
  versionId: Option[String] = None)
// StorageBackend. None: Object Lock is off. The last two answer the id of the version changed
def getObjectLockConfiguration(r: GetObjectLockConfigurationRequest)(using ExecutionContext): Future[Option[ObjectLockConfiguration]]
def putObjectLockConfiguration(r: PutObjectLockConfigurationRequest): Future[Unit]
def putObjectRetention(r: PutObjectRetentionRequest): Future[Option[String]]
def putObjectLegalHold(r: PutObjectLegalHoldRequest): Future[Option[String]]
// New fields, last, with defaults:
// CreateBucketRequest.objectLock: Boolean = false
// PutObjectRequest, CopyObjectRequest, CreateUploadRequest, UploadInfo: lock: ObjectLock = ObjectLock.None (as asked)
// ObjectInfo.lock: ObjectLock = ObjectLock.None (as the version has it)
// DeleteObjectRequest, DeleteObjectsRequest: bypassGovernance: BypassGovernance = _ => false
// s3/ObjectLockHeaders.scala
def asked(headers: Headers, now: Instant): Either[S3Error, ObjectLock]
def bypass(headers: Headers, requester: Requester): BypassGovernance
```

- A write's `authorize` asks `PutObjectRetention` and `PutObjectLegalHold` for what it names, and then, like GET and PUT of `?retention` and `?legal-hold`, fails `InvalidRequest` on an access whose `objectLock` is false
- `S3Handler` hands its `clock` to what judges dates

- [ ] **1. Write the failing tests**
  - Operations: every point of the design's API section, status and code. PUT of either subresource checks the bucket and object before it reads the body, as `?tagging`
  - Headers: mode without date, date without mode, a past date, mode `governance`, hold `on` → `InvalidArgument` with the body unread; the bypass header from a `Write` grantee's plain DELETE → 204, on `PUT ?retention` shortening governance → `AccessDenied`
  - GET and HEAD show the three headers to the owner and a `Read` grant, and none to an unsigned reader of a public object
  - `ObjectLockConformance`: configuration on, replaced, default removed, never off; `InvalidBucketState` for no versioning, for `Suspended`, and for suspending later; every row of the rules through the backend; a plain delete puts a marker over a locked version; removing the marker brings it back, lock and all; DeleteObjects with one locked and one free key; default on PUT, copy and Complete, not on older versions; a copy without its source's lock; a false delete condition on a locked version is `412`; a lifecycle run of old versions keeps the retained and the held one
- [ ] **2. Run** `sbt test`. Expected: does not compile
- [ ] **3. Implement.** Mix `ObjectLockConformance` into the in-memory suite only. `StorageBackendConformance` gets it in Task 9
- [ ] **4. Run** `sbt test publishLocal`, then `sbt test` in A. Expected: both pass. Until Task 9, A's `AspenBackend` refuses, `NotImplemented`, a `CreateBucketRequest.objectLock` or any `lock` asked for; no bucket has `objectLock`, so L refuses the latter first
- [ ] **5. Commit** in L and in A: `Object Lock: the calls, the headers and the in-memory backend`

### Task 3: Split `VersionStore` (A)

**Files**
- Create: `AMOEBA/objects/VersionReads.scala` (`view`, `viewOver`, `lookUp`, `walk`, `newestLeft`, `read`, `find`, `readIndex`, and the seams `walkStarts`, `indexRead`), `AMOEBA/objects/VersionRemovals.scala` (`addMarker`, `markerOf`, `remove`), `AMOEBA/objects/WriteRecognition.scala`
- Modify: `AMOEBA/objects/{VersionStore,ObjectStore,ObjectDelete,BatchDelete,BulkDelete,VersionViews,EntryChanges,ObjectCopy}.scala`; tests only for names

**Interfaces, produced**
- `VersionStore` keeps staging (`stage`, `stageWrite`, `stageChange`, `roomForChange`, `planOf`, `planned`) and has `val reads: VersionReads`, `val removals: VersionRemovals`
- `WriteRecognition.find(ids: Set[VersionId], isOurs: IndexValue => Boolean, current: Option[Held]): Future[Option[Held]]`: the current value, else an archived one; used by both `ObjectStore.retriedPut` and `markerOf`

- [ ] **1. Run** `sbt test` and note the number of tests
- [ ] **2. Move the code.** No behaviour changes; scaladoc moves with its method
- [ ] **3. Run** `sbt test`. Expected: the same number, all pass; `wc -l AMOEBA/objects/VersionStore.scala` is under 450
- [ ] **4. Commit:** `VersionStore split: reads, staging, removals`

### Task 4: Format, records and the planner (A)

**Files**
- Create: `AMOEBA/objects/EntryLocks.scala`, `AMOEBA/bucket/{BucketLocks,BucketObjectLock}.scala`; tests `AMOEBATEST/objects/EntryLocksSuite.scala`, `AMOEBATEST/bucket/{BucketLocksSuite,BucketObjectLockSuite}.scala`
- Modify: `src/main/protobuf/amoebas3.proto`, `AMOEBA/objects/{VersionPlan,VersionStore,VersionRemovals,BulkDelete}.scala`, `AMOEBA/bucket/{Buckets,BucketVersioning}.scala`, `AMOEBA/gateway/Gateway.scala`; test `AMOEBATEST/objects/VersionPlanSuite.scala`, `AMOEBATEST/bucket/BucketVersioningSuite.scala`

**Interfaces, produced**

```scala
// amoebas3.proto. ObjectEntry: 17 RetentionMode retention_mode, 18 int64 retain_until_millis, 19 LegalHold legal_hold
// UploadRecord.Live: the same three, 9 to 11. BucketRecord: 18 optional ObjectLockSettings object_lock
//   { RetentionMode default_mode = 1; int32 default_days = 2; int32 default_years = 3; }
// enum RetentionMode { RETENTION_NONE = 0; RETENTION_GOVERNANCE = 1; RETENTION_COMPLIANCE = 2; }
// enum LegalHold { HOLD_UNSET = 0; HOLD_ON = 1; HOLD_OFF = 2; }
object EntryLocks:
  val NoEnd: Instant                           // 9999-12-31T23:59:59Z, for a retention that cannot be read
  def of(entry: ObjectEntry, what: => String): ObjectLock       // damage logged, and locked
  def set(entry: ObjectEntry, lock: ObjectLock): ObjectEntry
  def atFullLength(entry: ObjectEntry): ObjectEntry
object BucketLocks:
  def isOn(record: BucketRecord): Boolean
  def of(record: BucketRecord): Option[ObjectLockConfiguration] // IllegalStateException, logged, for a damaged default
  def encode(configuration: ObjectLockConfiguration): ObjectLockSettings
class BucketObjectLock(service: Service, buckets: BucketRegistry, settings: BucketSettings):
  def get(bucket: String, check: AccessCheck): Future[Option[ObjectLockConfiguration]]
  def set(bucket: String, check: AccessCheck, to: ObjectLockConfiguration): Future[Unit]
// VersionPlan
final case class LockTerms(bucketLocks: Boolean, bypass: Boolean)
def kept(view: KeyView, ids: Set[VersionId], terms: LockTerms, now: Long): Set[VersionId]
def apply(state, view, change, now, random, terms: LockTerms): VersionPlan   // gains `kept: Set[VersionId]`
// VersionPlan.archive becomes Option[(VersionId, ByteString)], as an unknown version is archived as stored
// Gateway: @volatile private[amoebas3] var lockClock: () => Long = () => System.currentTimeMillis()
```

- `BucketAccess.objectLock` is `BucketLocks.isOn(record)`, set where `Buckets` builds the access
- An unknown current value under `bucketLocks` is archived under ordinal `max(now, newest archived + 1)`; the new version gets that + 1. `archives` says so too

- [ ] **1. Write the failing tests**
  - `EntryLocksSuite`: round trip of all combinations; an unknown mode, a mode without a date and a date without a mode → compliance until `NoEnd`; an unknown hold → `On`
  - `BucketLocksSuite`: round trip; a mode without a period, both periods, an unknown mode fail `of` and leave `isOn` true
  - `VersionPlanSuite`, by hand: remove a locked current with a free older one → only the older goes, index untouched; remove a free current over a locked older one → that is promoted with its lock; all locked → no change at all; a damaged version with `bucketLocks` is kept, also with bypass, and without `bucketLocks` goes; `Write` by `Suspended` or `Never` over a locked null version, current or archived → `StaleRecord`; an unknown current value is archived byte for byte
  - `VersionPlanSuite`, the random model with locks, bypass and a clock that moves: no protected version is ever destroyed, each unprotected one asked for goes, and today's invariants hold
  - `BucketObjectLockSuite`: `InvalidBucketState` unless `Enabled`; a race of `set` with `BucketVersioning.set(Suspended)`, both orders by the `prepared` seam, never leaves a suspended bucket with Object Lock; one unknown outcome each way; the same configuration again writes nothing; a damaged default is replaced
- [ ] **2. Run** `sbt 'testOnly *EntryLocksSuite *BucketLocksSuite *VersionPlanSuite *BucketObjectLockSuite *BucketVersioningSuite'`. Expected: does not compile
- [ ] **3. Implement.** `planned` treats a `StaleRecord` that a fresh record repeats as today: `IllegalStateException`. Existing callers pass `LockTerms(BucketLocks.isOn(record), bypass = false)`
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `Object Lock: format, bucket record and planner`

### Task 5: Writes, reads and the single delete (A)

**Files**
- Modify: `AMOEBA/objects/{ObjectStore,ObjectCopy,IndexEntries,Versions,VersionStore,VersionRemovals,ObjectDelete}.scala`, `AMOEBA/uploads/{Uploads,UploadRecords}.scala`
- Test: create `AMOEBATEST/objects/{ObjectLockWritesSuite,ObjectLockDeleteSuite}.scala`; `AMOEBATEST/uploads/{CompleteSuite,UploadRecordsSuite}.scala`

**Interfaces**
- Consumes: Task 4
- Produces: `EntryLocks.onWrite(entry: ObjectEntry, asked: ObjectLock, record: BucketRecord): ObjectEntry`, called on each attempt's record, `created` being the entry's last-modified time; `IndexEntries.info` fills `lock`

- [ ] **1. Write the failing tests**
  - PUT (inline, one segment, many), copy and Complete: the lock asked for, the default, both; the default set between two attempts of one PUT counts for the second; the default of a Complete counts from the Complete; an upload's own date that has passed is kept
  - A copy has nothing of its source's lock; a locked object copied onto itself with new metadata is archived with its lock, and the new version has only the default
  - A damaged default: a PUT without retention fails, one with its own passes
  - An entry at the index's limit less the locks' length can still be given a lock; one byte more is refused `InvalidRequest` as it is written
  - DELETE by id: governance without and with bypass, compliance, hold, passed date (`lockClock` moved), a marker over it, `null` in a bucket whose lock came later; a false condition is `412` first
  - A lock put on between the delete's read and its commit → `AccessDenied`, the version there; after an unknown outcome → `ServiceUnavailable`
  - Versioning and Object Lock turned on, and the null version locked, under a PUT and a DELETE that read `Suspended`, and under ones that read `Never`: the version is archived, not lost
  - A PUT over an unknown current value: both listed, the old bytes unchanged in the versions tree, its DELETE by id `AccessDenied`
  - Reads and objects written by PUT, GET, DELETE in a bucket with Object Lock equal those in one that only keeps versions
- [ ] **2. Run** `sbt 'testOnly *ObjectLockWritesSuite *ObjectLockDeleteSuite *CompleteSuite *UploadRecordsSuite'`. Expected: fail
- [ ] **3. Implement.** `copyEntry` clears the three fields. The tombstone of `ObjectDelete` in a `Never` bucket goes by `planned`, as now, with the locks judged there. `roomForChange` and `stageVersion` count `EntryLocks.atFullLength` under `isOn`
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `Object Lock: writes, reads and the single delete`

### Task 6: Changing retention and legal hold (A)

**Files**
- Modify: `AMOEBA/objects/{EntryChanges,ObjectStore}.scala`, `AMOEBA/backend/AspenBackend.scala`
- Test: create `AMOEBATEST/objects/ObjectLockChangesSuite.scala`

**Interfaces, produced**
- `EntryChanges.putRetention(r: PutObjectRetentionRequest)`, `putLegalHold(r: PutObjectLegalHoldRequest)`: `Future[Option[String]]`, and the same on `ObjectStore`
- `EntryChanges.run`'s `change` becomes `(BucketRecord, ObjectEntry) => Either[S3Error, ObjectEntry]`

- [ ] **1. Write the failing tests**
  - Every row of the retention table on a current and on an archived version; all else of the entry, write id included, stays
  - The same compliance date put again: 200, nothing written
  - Two requests at once, one extending and one shortening with bypass: the outcome is that of one order, and compliance never gets shorter
  - An unknown outcome, committed and not; the version archived in between; the version deleted in between
  - A damaged retention cannot be changed, a damaged hold can be lifted
- [ ] **2. Run** `sbt 'testOnly *ObjectLockChangesSuite'`. Expected: does not compile
- [ ] **3. Implement.** Judge `takesRetention` in each attempt, on the entry whose revision is required, with `lockClock`
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `Object Lock: changes of retention and legal hold`

### Task 7: DeleteObjects (A)

**Files**
- Modify: `AMOEBA/objects/{BulkDelete,BatchDelete,BulkDeletePolicies}.scala`
- Test: create `AMOEBATEST/objects/ObjectLockBatchDeleteSuite.scala`

**Interfaces, produced**
- `BulkDelete.Policy.bypass(record: BucketRecord): Boolean = false`
- `BulkDelete.Policy.kept(key: String, ids: Set[VersionId]): Unit = ()`, called after `judge` answered `Do(Remove(ids))`, with those locked
- The engine narrows the target to the rest, by `VersionPlan.kept` at `lockClock`. With nothing left the key is `Spared`. A plan whose `kept` is not empty at the attempt (a clock that stepped back) has the key read and judged again

- [ ] **1. Write the failing tests**
  - A locked current and three free older versions of one key: `AccessDenied` for the first, which stays current, the others gone
  - A free current over a locked older one, both named: the older becomes current, with its lock
  - One locked version named twice, and once as `null`: `AccessDenied` for each mention
  - 250 versions of one key, every third locked: exactly the free ones go, over several transactions
  - 100 keys, one locked: one transaction for the other 99
  - Bypass by the owner removes governance, not compliance nor a hold
  - A lock put on between judging and commit (`prepared` seam): that one refused, the rest deleted
  - An attempt of unknown outcome, then a lock on what it had not removed: `ServiceUnavailable`
- [ ] **2. Run** `sbt 'testOnly *ObjectLockBatchDeleteSuite'`. Expected: fail
- [ ] **3. Implement.** `BatchDelete` answers `AccessDenied` for the mentions of what is kept
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `Object Lock: DeleteObjects`

### Task 8: Lifecycle runs (A)

**Files**
- Modify: `AMOEBA/lifecycle/LifecycleTask.scala`
- Test: create `AMOEBATEST/lifecycle/ObjectLockLifecycleSuite.scala`

- [ ] **1. Write the failing tests**
  - Of four old versions, one retained, one held, one damaged, one free: only the free one goes; the next run after the date (`lockClock` moved) takes the retained one
  - The locked ones count among `NewerNoncurrentVersions`
  - A page of locked versions alone makes no transaction but the run's own
  - An expired current locked object gets a delete marker and is archived with its lock
  - A lock put on between judging and commit keeps the version
- [ ] **2. Run** `sbt 'testOnly *ObjectLockLifecycleSuite'`. Expected: fail
- [ ] **3. Implement.** `versionsPage` leaves out what `VersionPlan.kept` would; the planner still decides
- [ ] **4. Run** `sbt test`. Expected: pass
- [ ] **5. Commit:** `Object Lock: lifecycle runs pass over locked versions`

### Task 9: Served (A and L)

**Files**
- Modify: `AMOEBA/bucket/{BucketRegistry,BucketVersioning}.scala`, `AMOEBA/backend/AspenBackend.scala`; in L `KIT/StorageBackendConformance.scala`
- Test: `AMOEBATEST/bucket/BucketRegistrySuite.scala`, `AMOEBATEST/backend/{AspenConformanceSuite,AspenBackendHttpSuite,PermissionsSuite}.scala`, `AMOEBATEST/objects/VersionRaceSuite.scala`

**Interfaces, produced**
- `BucketRegistry.create(name, owner, ownership, objectLock: Boolean = false)`: with it the record starts `Enabled` and locked, after `BucketVersioning.checkRoom`, made shared

- [ ] **1. Write the failing tests**
  - `BucketRegistrySuite`: a bucket created with Object Lock; again by its owner, changing nothing; `InvalidRequest` where versions have no room
  - `AspenBackendHttpSuite`: create with lock, PUT with headers, HEAD, DELETE `403`, with bypass `204`, all over HTTP
  - `PermissionsSuite`: each row of the rights table with real grants
  - `VersionRaceSuite`: lockers join the race; no version is gone whose lock was acknowledged and in force
- [ ] **2. Implement.** Remove the `NotImplemented` of Task 2. In L add `ObjectLockConformance` to `StorageBackendConformance` and to A's `SmallNodesConformanceSuite`; `sbt test publishLocal` there
- [ ] **3. Run** `sbt test` in A, and `VersionRaceSuite` 20 times. Expected: pass
- [ ] **4. Commit** in both: `Object Lock: served`

### Task 10: Real hosts and documents (L and A)

**Files**
- Create: `scripts/object-lock.sh` (A)
- Modify: `scripts/smoke/mc.sh`, `scripts/s3-tests/phase3-pass-list.txt` (L); in both `README.md`, `CLAUDE.md`, `Backlog.txt`; in A `Todo.txt`, and `../aspen/docs/potential_integrations/s3.md`

- [ ] **1. Write `scripts/object-lock.sh`** after `scripts/versioning.sh`, with two gateways, a grace period of 20 s and `--take-over-after 15s`: 60 s of 8 writers, 4 lockers and 4 deleters on 5 keys, locks lasting 90 s, `second` killed after 30 s. It fails if a version is gone before an acknowledged date, if a free one cannot be deleted, if no delete was refused, or if the bucket cannot be emptied and deleted after the dates. Exit 77 without `uv` or boto3
- [ ] **2. Run it 3 times.** Expected: exit 0 each time
- [ ] **3. Add to `mc.sh`:** a bucket made `--with-lock`, `mc retention set --default`, `mc legalhold set`, a refused `mc rm --version-id`, then the hold lifted and the version removed with `--bypass`. Run `scripts/smoke.sh mc` in A. Expected: exit 0, or 77 without `mc`
- [ ] **4. Run** `scripts/s3-tests.sh` twice. Add to the third list the tests marked `object_lock` that passed both times. Expected missing: `test_object_lock_bypass_denied_by_bucket_policy` and `test_lifecycle_cloud_transition_object_lock`; explain any other before going on. No listed test regressed
- [ ] **5. Run** `scripts/versioning.sh` and `scripts/lifecycle.sh`. Expected: exit 0
- [ ] **6. Documents.** Backlog: the entries of versioning about Object Lock go; new ones for a locked bucket with a damaged version that cannot be emptied, and for `Deny` policies. READMEs: every gateway of a service must run this version before a bucket gets Object Lock; who may lock, lift and bypass. The design's status becomes implemented
- [ ] **7. Run** `sbt test` in both. Expected: pass
- [ ] **8. Commit** in each: `Object Lock: real hosts and documents`
