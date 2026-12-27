# Lifecycle Rules Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Buckets delete their own objects and unfinished uploads by the rules their owners set over S3, in bulk, once a day.

**Architecture:** async-s3-server parses the rules, judges what has expired in one pure function, and answers the three calls and the header. amoebas3 keeps the rules in the bucket's settings object with their id in the bucket record, and a scheduler in each gateway claims a durable task per bucket and day, which walks the index and tombstones up to 100 expired entries in a transaction.

**Tech stack:** Scala 3, ScalaTest, ScalaPB, Aspen, Scaffeine, boto3 through `uv`.

**Spec:** `docs/superpowers/specs/2026-12-27-lifecycle-rules-design.md`. Read it with every task: it holds the exact statuses, codes, limits and rules, which this plan does not repeat.

## Global constraints

- "L" is `/home/rakis/devel/async-s3-server`, "A" is `/home/rakis/devel/amoebas3`. Tasks 1 to 3 are in L, 4 to 9 in A. Commit on `main` in each; do not push
- Commit messages end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- Scala 3 quiet syntax, `if/then/else` indented, lines up to 120 characters, comments in the style of their file
- L's `core` gets no library dependency
- Nothing is deleted that no rule in force names. Once a change of the rules is answered, nothing more is deleted by the old ones
- A request to a bucket without rules makes no more reads than today
- A: every transaction is pinned; one update per object per transaction; `amoebas3.proto` changes in place, with no migration
- `sbt publishLocal` in L after its last task, before Task 4, and after any later change there

Paths: in L, `CORE` is `core/src/main/scala/io/github/aspen_ddp/asyncs3`, `CORETEST` the same under `core/src/test`, `KIT` is `testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit`. In A, `AMOEBA` is `src/main/scala/io/github/aspen_ddp/amoebas3`, `AMOEBATEST` the same under `src/test`.

## Review focus

1. A rule id holding `"`, a space, `é` or CR LF cannot break or fail the response that carries it in `x-amz-expiration` (Task 2)
2. `Days` of 2147483647 means practically never: no overflow into the past, and no failed request for a date that cannot be written (Tasks 1 and 2)
3. An object overwritten, or copied onto itself, starts its age anew (Task 2, conformance)
4. A rule's prefix ending in `é`, or holding a NUL, matches the same keys in the walk of the index, the walk of the uploads and the header (Task 6)
5. A gateway whose clock was once far ahead leaves a `Done` of a future day: the bucket must still get its runs (Task 7)

---

### Task 1: Rules, and when something expires (L)

**Files**
- Create: `CORE/storage/Lifecycle.scala`; test `CORETEST/storage/LifecycleSuite.scala`

**Interfaces, produced**

```scala
final case class LifecycleConfiguration(rules: Vector[LifecycleRule]):
  /** The earliest expiry of an object, by the enabled rules that match it; of equal ones the first rule's */
  def expirationOf(key: String, size: Long, tags: ObjectTags, lastModified: Instant,
                   day: FiniteDuration = 1.day): Option[ObjectExpiration]
  /** When an upload begun at `initiated` is to be aborted */
  def abortOf(key: String, initiated: Instant, day: FiniteDuration = 1.day): Option[ObjectExpiration]
  /** The prefixes of the enabled rules with Days or Date, none being a prefix of another; `Vector("")`: every key */
  def expiringPrefixes: Vector[String]
  /** The same of the enabled rules that abort uploads */
  def abortingPrefixes: Vector[String]
final case class LifecycleRule(id: String, enabled: Boolean, filter: LifecycleFilter,
  expiration: Option[LifecycleExpiration] = None, abortUploadsAfterDays: Option[Int] = None,
  noncurrentExpiration: Option[NoncurrentExpiration] = None)
/** `inRule`: the prefix was given in the rule itself, the old form, and is shown there */
final case class LifecycleFilter(prefix: Option[String] = None, tags: Vector[(String, String)] = Vector.empty,
  sizeGreaterThan: Option[Long] = None, sizeLessThan: Option[Long] = None, inRule: Boolean = false)
enum LifecycleExpiration:
  case Days(days: Int)
  case Date(date: Instant)
  case ExpiredDeleteMarker(value: Boolean)
final case class NoncurrentExpiration(days: Int, newerVersions: Option[Int])
final case class ObjectExpiration(at: Instant, ruleId: String)
```

**Steps**
- [ ] **1. Write the failing tests** in `LifecycleSuite`:
  - `Days(3)`, modified `2014-01-15T10:30:00Z`: at `2014-01-19T00:00:00Z`; `Days(1)`, modified `2014-01-15T00:00:00Z`: at `2014-01-17T00:00:00Z`
  - with `day = 10.seconds`, `Days(1)`, modified at epoch second 1003: at epoch second 1020
  - `Date(2015-01-01)` is that instant for an object of 2014 and of 2020, whatever `day` is
  - `Days(Int.MaxValue)` is after the year 5,000,000 and `isAfter(lastModified)`
  - each of prefix, tag, `sizeGreaterThan` and `sizeLessThan` alone, at its bound (size 2000 matches neither `> 2000` nor `< 2000`), and all four together with each in turn failing; a tag of the right key and another value does not match
  - a disabled rule, `ExpiredDeleteMarker`, and `noncurrentExpiration` alone give `None`
  - rules of 5 days, 1 day and 1 day: the second rule's id
  - `abortOf` counts from `initiated` by the same rounding, and ignores `expiration`
  - `expiringPrefixes` of `a/`, `a/b/`, `c`, a disabled `d` is `Vector("a/", "c")`; with a rule without a prefix `Vector("")`
- [ ] **2. Run in L** `sbt 'core/testOnly *LifecycleSuite'`. Expected: does not compile
- [ ] **3. Implement.** In milliseconds since the epoch: `(floorDiv(t, d) + 1 + days) * d`, all `Long`. This rounds a time of exactly midnight up
- [ ] **4. Run** the same. Expected: pass
- [ ] **5. Commit:** `Lifecycle rules: what they say of an object or upload`

### Task 2: The calls, the header and the in-memory backend (L)

**Files**
- Create: `CORE/s3/LifecycleOperations.scala`, `CORE/s3/LifecycleDocument.scala`, `KIT/LifecycleConformance.scala`, `CORETEST/s3/{LifecycleDocumentSuite,LifecycleOperationsSuite}.scala`
- Modify: `CORE/storage/{StorageBackend,InMemoryBackend}.scala`, `CORE/s3/{Router,S3Handler,Authorization,S3Error,ObjectHeaders,ObjectOperations,CopyOperation,MultipartOperations}.scala`, `KIT/{ConformanceSupport,StorageBackendConformance}.scala`
- Test: `CORETEST/s3/{RouterSuite,PermissionsSuite,ObjectOperationsSuite,CopyOperationSuite,MultipartOperationsSuite}.scala`

**Interfaces**
- Consumes: Task 1
- Produces:

```scala
// StorageBackend; defaults as the CORS calls'
final case class GetBucketLifecycleRequest(authorize: Authorize, bucket: String)
final case class PutBucketLifecycleRequest(authorize: Authorize, bucket: String, configuration: LifecycleConfiguration)
final case class DeleteBucketLifecycleRequest(authorize: Authorize, bucket: String)
def getBucketLifecycle(r: GetBucketLifecycleRequest)(using ExecutionContext): Future[Option[LifecycleConfiguration]]
def putBucketLifecycle(r: PutBucketLifecycleRequest): Future[Unit]
def deleteBucketLifecycle(r: DeleteBucketLifecycleRequest): Future[Unit]
// ObjectInfo, added last: expiration: Option[ObjectExpiration] = None     by real days; None in listings
// InMemoryBackend
/** One run over every bucket: deletes what has expired, and aborts what is to be aborted, as of `now` */
def runLifecycle(now: Instant, day: FiniteDuration = 1.day): Unit
// S3Action: GetLifecycleConfiguration, PutLifecycleConfiguration.  S3Error: NoSuchLifecycleConfiguration(bucket), 404
private[s3] object LifecycleDocument:
  val MaxBytes: Long = 512 * 1024
  def parse(body: Array[Byte], newId: () => String): Either[S3Error, LifecycleConfiguration]
  def render(c: LifecycleConfiguration): Array[Byte]
// ObjectHeaders
/** x-amz-expiration, none if `info` has no expiration or one past the year 9999 */
def expirationHeader(info: ObjectInfo): Seq[(String, String)]
// ConformanceSupport
/** Has the backend do a lifecycle run of `bucket` as of `now`; None: it has no way to, and the tests are cancelled */
protected def runLifecycle(bucket: String, now: Instant): Option[Future[Unit]] = None
```

**Steps**
- [ ] **1. Write the failing tests of the document** in `LifecycleDocumentSuite`: one for every row of the design's table and every condition in it, with its code; 1,000 rules pass and 1,001 fail; an id of 255 characters passes and 256 fails; `<Filter/>`, `<Prefix></Prefix>` and `<Filter><Prefix/></Filter>` match everything; `Date` as `2030-01-01T00:00:00Z`, `2030-01-01T00:00:00.000Z` and `2030-01-01` pass, `2030-01-01T01:00:00Z` is `InvalidArgument`, `20300101` is `MalformedXML`; two rules without ids get different ones, neither one that another rule gives; `parse(render(c)) == Right(c)` for a configuration using every field, prefixes in both places, and values with `&`, `<` and `é`
- [ ] **2. Write the failing tests of the calls and the header:**
  - `LifecycleOperationsSuite`: 200, 200, 204, 404 `NoSuchLifecycleConfiguration`; a caller with every grant but not the owner is `AccessDenied` on all three; a refused PUT leaves its body unread; `x-amz-transition-default-minimum-object-size` changes nothing; `RouterSuite` no longer expects `?lifecycle` to be `NotImplemented`
  - the header is exactly `expiry-date="Fri, 23 Dec 2012 00:00:00 GMT", rule-id="picture-deletion-rule"` in form (the day name as the date has it), on GET, a range GET, HEAD, PUT, copy and Complete; absent from a 304, an error, UploadPart, and an object no rule matches
  - the id `a "b" é` + CR LF is sent as `a%20%22b%22%20%C3%A9%0D%0A`; an expiry in the year 10000 sends no header, and the GET is 200
- [ ] **3. Write `LifecycleConformance`**, mixed into `StorageBackendConformance`. Tests with a run call `runLifecycle(bucket, now)` and `cancel` on `None`:
  - put, get, replace, delete, delete again; 1,000 rules kept in order; `NoSuchBucket`; each call's check made before anything; none in a new bucket of a deleted one's name
  - as of now + 3 days, `Days(1)` under `a/`: `a/1` gone, `b/1` there; as of now: both there. By tag, by each size, by past date and future date; a disabled rule deletes nothing
  - 250 objects under one prefix go in one run, and their bucket can then be deleted
  - an object overwritten, and one copied onto itself with `REPLACE`, have a later `expiration` than before (the backend's own clock: wait 5 ms and compare `lastModified` and `expiration.at >=`)
  - an upload under the prefix is aborted (`NoSuchUpload` on UploadPart), another stays; a completed upload's object is untouched by the abort rule
  - `expiration` is set by put, head, get, copy and Complete, and `None` in a listing and after the rules are deleted
- [ ] **4. Run in L** `sbt 'core/testOnly *Lifecycle*'`. Expected: does not compile
- [ ] **5. Implement**, following `CorsOperations` and `CorsDocument`. Structure is judged first, then the number of rules, then values. Generated ids are 32 hex characters
- [ ] **6. Run in L** `sbt test`. Expected: all pass, the in-memory backend's conformance suite with no lifecycle test cancelled
- [ ] **7. Commit:** `Lifecycle configuration: calls, header and conformance`

### Task 3: Runs in the standalone server, s3-tests, docs (L)

**Files**
- Modify: `netty/src/main/scala/io/github/aspen_ddp/asyncs3/netty/StandaloneServer.scala` and its suite, `scripts/s3-tests/{run.sh,phase2-pass-list.txt}`, `scripts/smoke/smoke_boto3.py`, `scripts/lib/` (where `standalone_start` is), `README.md`, `CLAUDE.md`, `Backlog.txt`

**Interfaces, produced:** `StandaloneServer --lifecycle-day <seconds>` (a whole number of at least 1; default 86400), a run every 96th of it but at least every second. `run.sh` reads `S3TESTS_LC_DAY` (default 10), passes it to the standalone server and writes `lc_debug_interval = $S3TESTS_LC_DAY` under `[s3 main]`; pytest runs with `TZ=UTC`

**Steps**
- [ ] **1. Write the failing tests:** `parseArgs` takes `--lifecycle-day 10`, refuses `0`, `x` and a missing value; a server started with a day of 1 s deletes an object of a `Days(1)` rule within 10 s
- [ ] **2. Run in L** `sbt 'netty/testOnly *StandaloneServer*'`. Expected: fails. **Implement. Run again.** Expected: pass
- [ ] **3. Add the design's 23 s3-tests** to `phase2-pass-list.txt`, sorted. **Run** `scripts/s3-tests/run.sh -k lifecycle`. Expected: exit 0
- [ ] **4. Add to `smoke_boto3.py`** the three calls and the header on PUT and HEAD, and run it as its header says. Expected: pass
- [ ] **5. Docs:** README (the calls, what is refused, an example), CLAUDE.md (modules table, protocol section), Backlog (under "Decided": filters with several elements outside `And` are refused, so `tags1` and `tags2` fail; open: `x-amz-abort-date` and `x-amz-abort-rule-id`)
- [ ] **6. Run in L** `sbt test publishLocal`. Expected: pass, published. **Commit:** `Lifecycle rules: standalone server, s3-tests, docs`

### Task 4: The rules in storage, and the header (A)

**Files**
- Create: `AMOEBA/lifecycle/{LifecycleRecords,LifecycleRules}.scala`; tests `AMOEBATEST/lifecycle/{LifecycleRecordsSuite,LifecycleRulesSuite}.scala`
- Modify: `src/main/protobuf/amoebas3.proto`, `AMOEBA/bucket/{BucketSetting,BucketSettings,BucketRegistry}.scala`, `AMOEBA/backend/AspenBackend.scala`, `AMOEBA/objects/{ObjectStore,ObjectCopy}.scala`, `AMOEBA/uploads/Uploads.scala`

**Interfaces**
- Consumes: Tasks 1 and 2
- Produces:

```protobuf
// BucketRecord: the id of the lifecycle rules in force (16 random bytes). Empty: none
bytes lifecycle_id = 15;
message LifecycleSettings {
  bytes rules_id = 1;
  repeated Rule rules = 2;      // every field of LifecycleRule, optional ones as `optional`, Date in milliseconds
}
message LifecycleRun {
  message Running { bytes run_id = 1; bytes gateway_id = 2; }
  message Done { int64 day = 1; bytes rules_id = 2; }
  oneof state { Running running = 1; Done done = 2; }
}
```
```scala
// BucketSetting: case Lifecycle extends BucketSetting(Key(3))
// BucketSettings: val RunKey: Key = Key(4), not a BucketSetting; CreateBucket writes it empty.
//   val RunRoom = 64, the most bytes a run key's value takes, which checkRoom counts whatever the key holds
object LifecycleRecords:
  final case class Stored(rulesId: ByteString, configuration: LifecycleConfiguration)
  def encode(stored: Stored): Array[Byte]
  /** None for no bytes; fails InvalidProtocolBufferException or IllegalStateException on damage */
  def decode(bytes: Array[Byte]): Option[Stored]
class LifecycleRules(service: Service, buckets: BucketRegistry, settings: BucketSettings):
  def get(bucket: String, check: AccessCheck): Future[Option[LifecycleConfiguration]]
  def set(bucket: String, check: AccessCheck, configuration: Option[LifecycleConfiguration]): Future[Unit]
  /** `info` with its expiration by the rules `record` names. Never fails; without rules it reads nothing */
  def withExpiration(bucket: String, record: BucketRecord, info: ObjectInfo): Future[ObjectInfo]
```

**Steps**
- [ ] **1. Write the failing tests:**
  - `LifecycleRecordsSuite`: a round trip of a configuration using every field; `decode` of no bytes, of garbage, and of a `rules_id` of 15 bytes
  - `LifecycleRulesSuite`: a put sets record and setting to one id, a second put to another; an equal put still writes a new id; a delete empties both, and one without rules commits no transaction; a put against a grant change, and against a PUT of an object with no retry of the latter (`RetryCounters`); a put during a deletion is `OperationAborted`; an unknown outcome that committed is success; a setting that does not parse: `get` fails, `head` has no expiration, `set` writes over it; a lost settings object: `get` and `set` fail, `head` succeeds without one
  - reads, counted by `recordRead` and `settingsRead`: `head` without rules makes 0 settings reads, with rules 1, a second `head` 0, and 1 after a put of new rules
  - `BucketSettingsSuite`: a new bucket's settings object holds keys 1 to 4, all empty; `checkRoom` refuses a value that leaves less than `RunRoom`
- [ ] **2. Run in A** `sbt 'testOnly *Lifecycle* *BucketSettingsSuite'`. Expected: does not compile
- [ ] **3. Implement.** `set` is `BucketPublicAccess.setPolicy`'s transaction: move its `retrying`, `prepareGuardUndeleted` and the pairing of record and setting to a class both use, `AMOEBA/bucket/RecordChanges.scala`, rather than copy them. An attempt recognises its own commit by the id it chose, one for the whole call. The cache: Scaffeine, `maximumSize(256)`, keyed by `rules_id`. `withExpiration` is called where the record is at hand: `ObjectStore.get`, `head`, `put`, `ObjectCopy.run` and `Uploads.complete`, after their work is done
- [ ] **4. Run in A** `sbt test`. Expected: pass; conformance tests with runs are cancelled until Task 7
- [ ] **5. Commit:** `Lifecycle rules kept with the bucket, and the expiration header`

### Task 5: Bulk delete, bulk purge, and a measurement (A)

**Files**
- Create: `AMOEBA/objects/BulkDelete.scala`; test `AMOEBATEST/objects/BulkDeleteSuite.scala`
- Modify: `src/main/protobuf/amoebas3.proto` (`PurgeTombstone`: `repeated bytes keys = 3`), `AMOEBA/cleanup/CleanupHandlers.scala`, `AMOEBA/objects/{ObjectStore,IndexEntries}.scala`, `AMOEBA/uploads/UploadRecords.scala`, `AMOEBA/bench/Patterns.scala`; tests that build or read `PurgeTombstone`: `PurgeTombstoneSuite`, `FreeUploadRemainderSuite`, `ObjectStoreSuite`, `UploadRecordsSuite`

**Interfaces, produced**

```scala
object BulkDelete:
  val MaxBatch = 100
  val MaxCleanupBytes = 4096
  final case class Item(key: String, entry: IndexValue.ObjectEntry, revision: ObjectRevision)
  /** `failed`: given up on. `stopped`: `proceed` answered false, and the items not yet deleted were left */
  final case class Result(deleted: Int, spared: Int, failed: Vector[String], stopped: Boolean)
  /** The cleanup of `items` deleted by `deleteId`: purges, frees of segments and of root objects, with due times */
  def cleanup(bucket: String, record: BucketRecord, items: Seq[Item], deleteId: UUID, now: Long,
              grace: FiniteDuration): List[(CleanupEntry, Long)]
final class BulkDelete(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore):
  /** Deletes `items`, in batches of `batch`. An item found changed is deleted as it is now if `wanted` says so.
    * `guard` stages what every transaction must hold; `proceed` is asked after each failed one
    */
  def delete(bucket: String, record: BucketRecord, items: Vector[Item], batch: Int = MaxBatch)
            (wanted: (String, IndexValue.ObjectEntry) => Boolean, guard: Transaction ?=> Unit,
             proceed: () => Future[Boolean]): Future[Result]
  /** Called once a batch is staged, before its commit: a seam for tests */
  private[amoebas3] def prepared(keys: Seq[String]): Future[Unit] = Future.unit
```

**Steps**
- [ ] **1. Write the failing tests** in `BulkDeleteSuite`, all under `audited`:
  - 250 items: 3 transactions, 250 tombstones, each batch of one delete id; after draining past every due time, no tombstone, segment or root object is left
  - in `prepared`, a PUT over one of 10 items: it stays with its new content, 9 go; the same with a tag change where `wanted` looks at tags; with `wanted` still true the changed object goes too
  - in `prepared`, a DELETE of one: the rest go, `spared` is 1
  - an outcome unknown but committed: `deleted` counts the items, and nothing is queued twice
  - `prepared` failing whenever one key is in the batch: the others go, `failed` is that key alone, after 5 attempts of it alone
  - `guard` contradicted, `proceed` false: `stopped`, nothing deleted after it
  - one item inline, one of a segment, one of a root object, and two copies of one root object: every reference is dropped once
  - `cleanup` of 100 keys of 1,000 bytes: no entry over `MaxCleanupBytes` that holds more than one key, all keys present once
  - `PurgeTombstoneSuite`: an entry of 5 keys of which one is absent, one an object, one another's tombstone: the other 2 go in one transaction, the 3 stay
- [ ] **2. Run in A** `sbt 'testOnly *BulkDeleteSuite *PurgeTombstoneSuite'`. Expected: does not compile
- [ ] **3. Implement.** One `prepareUpdates` of the index for the batch and one `prepareQueueAll`. After a failure: `proceed`, then a settled read of the batch's keys (one tree, so one deadline for each), then another attempt; after 2 failures of one batch halve it, a single item gets 5 attempts. Space attempts by the client's retry strategy. `HostEntryGone` is answered by `buckets.answeringGone`, as in `delete`. `ObjectStore.tombstone` uses `cleanup` too. Failures of a read are thrown to the caller
- [ ] **4. Run in A** `sbt test`. Expected: pass
- [ ] **5. Add the pattern `bulk-delete`** to `Patterns` beside `delete-objects`: neighbouring keys of 1 KiB objects, one operation being a `BulkDelete.delete` of 100. Extend `PatternsSuite` as for the others
- [ ] **6. Measure:** `scripts/bench.sh` with the two patterns at one client. Write objects per second of both, and of the drain that follows, into the spec under "Approaches" as "Measured". If `bulk-delete` deletes fewer than 115 objects a second, which is 10 million a day, or the drain is slower than the deletes, **stop and report to the user** before Task 6
- [ ] **7. Commit:** `Bulk delete of index entries, and purges of many tombstones`

### Task 6: The task of a run (A)

**Files**
- Create: `AMOEBA/lifecycle/{LifecycleRuns,LifecycleTask,LifecycleWalk}.scala`; tests `AMOEBATEST/lifecycle/{LifecycleTaskSuite,LifecycleWalkSuite,LifecycleFixtures}.scala`
- Modify: `AMOEBA/StaticTypeRegistry.scala`, `AMOEBA/gateway/{Gateway,GatewayConfig}.scala`, `AMOEBA/cleanup/CleanupDrainer.scala`, `AMOEBA/uploads/Uploads.scala`, `AMOEBATEST/bucket/UncheckedReadsSuite.scala`

**Interfaces**
- Consumes: Tasks 4 and 5
- Produces:

```scala
// GatewayConfig, added last: lifecycleParallelism: Int = 2, lifecycleDay: FiniteDuration = 1.day
final case class LifecycleLimits(page: Int = 1000, saveEvery: FiniteDuration = 30.seconds,
  maxLag: FiniteDuration = 1.minute, giveUpAfter: FiniteDuration = 10.minutes)
// Gateway, seams and state, @volatile private[amoebas3]
var lifecycleClock: () => Long = () => System.currentTimeMillis()
var lifecycleLimits: LifecycleLimits = LifecycleLimits()
/** How long the oldest due cleanup entry has been due that is neither running nor backed off; set by the drainer */
var cleanupLag: () => FiniteDuration = () => Duration.Zero
def lifecycleRunning: Int      // the runs of this gateway in this process, resumed ones included

object LifecycleRuns:
  /** The run key's state. One that does not parse is logged and counts as none */
  def read(settings: KeyValueObjectState): Option[LifecycleRun]
  /** The claim. False if another got there first, or the bucket is gone or not live */
  def claim(gateway: Gateway, buckets: BucketRegistry, settings: BucketSettings, bucket: String): Future[Boolean]
object LifecycleTask extends DurableTaskFactory:
  val typeUUID: UUID = UUID.fromString("6d0c1f52-93f1-4a53-8f0e-2b7f0c9a4e17")
object LifecycleWalk:
  final case class Page[A](items: Vector[A], last: Option[Key], done: Boolean)
  /** The next entries after `after` under the merged `prefixes`, at most `limit` passed over */
  def index(tree: TieredKeyValueList, prefixes: Vector[String], after: Option[Key], limit: Int): Future[Page[BulkDelete.Item]]
  def uploads(tree: TieredKeyValueList, prefixes: Vector[String], after: Option[Key], limit: Int): Future[Page[(Key, UploadRecord.Live, ObjectRevision)]]
// Uploads
/** Aborts the upload at `key` if its record is still at `revision`; false if not */
private[amoebas3] def abortAt(bucket: String, record: BucketRecord, key: Key, revision: ObjectRevision)
                             (guard: Transaction ?=> Unit): Future[Boolean]
```

**Steps**
- [ ] **1. Write the failing tests of the walk:** prefixes `a/` and `c` over keys on both sides of each: only theirs, in order, in pages of 2; tombstones and damaged entries are passed over, never items; `after` in the middle of a prefix, and past one; the prefix `é` and one holding `\u0000` find the same keys in both walks as `String.startsWith` does; completed uploads, part records and damaged upload records are passed over
- [ ] **2. Write the failing tests of the task** in `LifecycleTaskSuite`, under `audited`, `lifecycleClock` 3 days on:
  - a claim and its run: expired objects gone, others there, uploads aborted, the run key `Done` with today's day and the rules' id, the task object free
  - two claims at once by two gateways: one true. A claim of a deleting bucket is false; by a removed gateway it fails `GatewayRemoved`, the run key unchanged
  - rules changed in `BulkDelete.prepared`: nothing is deleted once the change is answered; `Done` with the old id. The same with the rules deleted
  - `gateway.stop()` after the first page, then a new start: the run resumes after the saved position (count the entries passed over) and finishes. One caretaken (`CaretakingFixtures`) likewise. One resumed after a change of rules finishes without deleting
  - two copies of the task at once (`OtherProcess`): both end, each object's data freed once
  - the bucket deleted in mid-run: the task ends, and writes nothing. Recreated under its name: the new bucket is untouched
  - an object whose entry is damaged stays, under a rule of 1 day; so does a damaged upload record
  - `cleanupLag` of 2 minutes: no batch commits, and the position is saved; back at zero, it finishes
  - index reads that keep failing with `giveUpAfter` of 1 s: `Done`, and an error logged; failing twice only: the run finishes with nothing skipped
  - `CleanupDrainerSuite`: the lag with nothing due, one entry due for a minute, that entry backed off, that entry running
- [ ] **3. Run in A** `sbt 'testOnly *Lifecycle* *CleanupDrainerSuite'`. Expected: does not compile
- [ ] **4. Implement.** State keys: `gateway`, `bucket`, `creation`, `run`, `rules`, and `position` (the walk, 0 or 1, then the raw last key), each in its own `Key` below `DurableTask.ReservedFromKeyId`. Each round: pause if the lag exceeds `maxLag`; a settled read of record and settings; one page; judge with `expirationOf(..., gateway.config.lifecycleDay)` at `lifecycleClock`; delete; save the position after the page, and between batches once `saveEvery` has passed. The guard is `SharedKeyGuard.Item.Present(BucketSetting.Lifecycle.key, revision)` on the settings object. The task checks `isStopped` before each transaction. A failed save reads the task object: `TaskEnrollment.isCurrent` false ends the task with `TaskSuperseded`. A failed read backs off as the drainer does, and gives up `giveUpAfter` the first of an unbroken row. At its end it logs, at info, the bucket and how many entries it passed over, deleted, spared, failed on and aborted
- [ ] **5. Run in A** `sbt test`. Expected: pass. **Commit:** `Lifecycle runs: a durable task per bucket`

### Task 7: The scheduler, and `serve` (A)

**Files**
- Create: `AMOEBA/lifecycle/LifecycleScheduler.scala`; test `AMOEBATEST/lifecycle/LifecycleSchedulerSuite.scala`
- Modify: `AMOEBA/bucket/BucketRegistry.scala`, `AMOEBA/cmdline/{Serve,Main}.scala`, `AMOEBATEST/cmdline/{MainSuite,ServeSuite}.scala`, `AMOEBATEST/backend/AspenConformanceSuite.scala`

**Interfaces**
- Consumes: Task 6
- Produces:

```scala
// BucketRegistry: every bucket whose record names lifecycle rules; damaged records are left out, logged
private[amoebas3] def withLifecycle(): Future[Vector[(String, BucketRecord)]]
object LifecycleScheduler:
  /** Starts the looks, which stop with the gateway */
  def start(gateway: Gateway, buckets: BucketRegistry): LifecycleScheduler
  def isDue(run: Option[LifecycleRun], today: Long, rulesId: ByteString, registered: UUID => Boolean): Boolean
final class LifecycleScheduler:
  /** One look: claims due buckets while the gateway has room. Answers those claimed. Never fails */
  def lookOnce(): Future[Vector[String]]
```

**Steps**
- [ ] **1. Write the failing tests:**
  - `isDue`: no run; `Done` yesterday; `Done` today with these rules is not due, with others it is; `Running` of a registered gateway is not, of another it is; `Done` tomorrow is not due (clocks differ a little around midnight), `Done` in 2 days or later is
  - `lookOnce`: with 5 due buckets and `lifecycleParallelism = 2` it claims 2, and none while they run (hold them by `cleanupLag`); with 0 none; a bucket without rules has its settings not read; one with a lost settings object is logged and the others are claimed; two gateways looking at once claim 4 different ones
  - `ServeSuite`: with `lifecycleDay` 2 s an object of a 1-day rule goes over HTTP within 30 s, and a warning is logged. `MainSuite`: both options parse; a day under 1 s and a negative parallelism are refused
- [ ] **2. Run in A** `sbt 'testOnly *LifecycleSchedulerSuite *MainSuite *ServeSuite'`. Expected: does not compile
- [ ] **3. Implement.** Looks every `max(lifecycleDay / 96, 1 s)`, each wait varied by up to a tenth, on a daemon thread as `Caretaker` has; the first at once. `Serve` starts it where it starts the `Caretaker`. Due buckets are shuffled
- [ ] **4. In `AspenConformanceSuite`** implement `runLifecycle(bucket, now)`: set `lifecycleClock`, `LifecycleRuns.claim`, wait until the run key is `Done`
- [ ] **5. Run in A** `sbt test`. Expected: pass, no lifecycle conformance test cancelled. **Commit:** `Lifecycle scheduler, started by serve`

### Task 8: Three real hosts (A)

**Files**
- Create: `scripts/lifecycle.sh`
- Modify: `scripts/s3-tests.sh` (exports `S3TESTS_LC_DAY=10` and adds `--lifecycle-day 10s` to `AMOEBAS3_SERVE_ARGS`), `scripts/s3-tests/exceptions.txt` only if a gap is found that is recorded in `Backlog.txt`

**Steps**
- [ ] **1. Write `scripts/lifecycle.sh`** after `scripts/takeover.sh`, on `--lifecycle-day 60s --take-over-after 15s --data-grace-period 20s`, with a second gateway: 10,000 objects of 1 KiB under `expire/`, 20 of 5 MiB there too, 100 under `keep/`, an unfinished upload under each prefix; then a rule of 1 day for `expire/` with an abort of 1 day. Once the first object is gone it kills, with `-9`, the gateway whose log says that it claimed the run. It passes only if within 10 minutes `expire/` lists empty, its upload is gone, the 100 objects and the other upload are there, the kill came while objects were left, and both gateways' queues reach 0. It prints objects deleted per second and the seconds the queues took to drain. Exit 77 without `uv` or boto3
- [ ] **2. Run it.** Expected: exit 0. Record its figures in the spec under "Tests"
- [ ] **3. Run** `scripts/s3-tests.sh`. Expected: exit 0 with the lifecycle tests passed
- [ ] **4. Run** `scripts/takeover.sh` and `scripts/accounts.sh`. Expected: exit 0
- [ ] **5. Commit:** `Lifecycle rules validated on three hosts`

### Task 9: Docs (A)

**Files**
- Modify: `CLAUDE.md`, `README.md`, `Todo.txt`, `Backlog.txt`, the spec's status, `../aspen/docs/potential_integrations/s3.md`

**Steps**
- [ ] **1. `CLAUDE.md`:** a row for `lifecycle`; `BucketSetting`, `BucketSettings`, `RecordChanges`, `BulkDelete`, the purge of many keys, the drainer's lag and the scheduler in `Serve` in their rows; `scripts/lifecycle.sh` under validation
- [ ] **2. `README.md`:** rules and an example with the AWS CLI; when runs happen; clocks must be kept in step; versions' rules do nothing yet; `--lifecycle-parallelism`, and `--lifecycle-day` for tests only
- [ ] **3. `Backlog.txt`:** many expiring copies of one object free slowly; what else was found. **`Todo.txt`:** remove item 11, and say in item 13 that `BulkDelete` exists, with the figures measured. **Outline:** Phase 2 is done but for validation
- [ ] **4. Commit** in A, and in `../aspen` the outline alone: `Lifecycle rules: docs`
