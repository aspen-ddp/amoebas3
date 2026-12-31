# Native Transactions Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Scala application can put, copy, move, delete and require S3 objects in the same Aspen transaction as its own changes, under every rule an HTTP request obeys.

**Architecture:** async-s3-server makes its request rules callable with values instead of headers. amoebas3 gets a public package `transact`: a gateway process without a listener, a session per access key, and a combining step that judges all changes on one state, plans them with `VersionPlan` and stages each Aspen object once. aspen-sqlite gets an option by which a block's own conflict makes it run again.

**Tech Stack:** Scala 3.7.3, ScalaTest, Aspen, async-s3-server, aspen-sqlite, bash and boto3 (through `uv`) for real hosts.

**Spec:** `docs/superpowers/specs/2026-12-31-native-transactions-design.md` (approved). Read it with every task: its rules and tables are not repeated here.

## Global Constraints

- "L" is `/home/rakis/devel/async-s3-server`, "A" is `/home/rakis/devel/amoebas3`, "Q" is `/home/rakis/devel/aspen-sqlite`. Commit on `main` in each; no branches or worktrees; do not push
- Q's `README.md` has uncommitted changes of the user's. Never commit, stage or revert them (see Task 9)
- Commit messages end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- Scala 3 quiet syntax, indented `if/then/else`, lines up to 120 characters, comments in the style of their file
- `sbt publishLocal` in L after Task 1, and in Q after Task 8, or A builds against old jars
- HTTP requests behave as now, and read and write as much as now. Existing suites pass unedited, but for renames
- Limits: 100 changes (`BulkDelete.MaxBatch`), commit within 1 minute of `prepare`, reruns for up to 10 s
- Every transaction is pinned or marked `replaySafe`; one update per object; `prepareQueueAll` once per transaction
- No stored format changes. No code under `io.github.aspen_ddp.aspen`. Q does not learn of S3, nor A's main code of Q
- Requests reach a bucket's record only through `BucketRegistry.get` or `prepareGuardLive` (`UncheckedReadsSuite`)
- Package roots: L `core/src/main/scala/io/github/aspen_ddp/asyncs3/`, A `src/main/scala/io/github/aspen_ddp/amoebas3/`, Q `src/main/scala/io/github/aspen_ddp/sqlite/`; tests in the same packages under `src/test/scala`

## Review Focus

1. Metadata that no HTTP header could carry (CR, LF, a name with capitals or spaces): a GET would answer broken headers. Refused, or the name lowercased (Task 1)
2. A key that is empty, or a `String` with an unpaired surrogate, which UTF-8 turns into `?`, so that two keys become one: refused (Task 1)
3. A transaction whose changes come to nothing, such as the delete of a missing key: `run` succeeds (Task 6)
4. A block that does not wait for `prepare` before it commits: Aspen cannot stop it, so it is logged as an error that names the transaction (Task 4)
5. Many large puts in a row: the one-minute timer must not keep each transaction, and its bytes, in memory after its commit (Task 4)

## File Structure

| File | Holds |
|---|---|
| L `s3/RequestRules.scala` (new) | The rules of put, copy and delete, from values: limits, `Authorize`s |
| L `s3/JudgedRead.scala`, `s3/CopySourceRead.scala` (new) | A judged read, now public; the same of a copy's source |
| A `transact/GatewayProcess.scala` | Options, start, `as` |
| A `transact/Change.scala`, `transact/Failures.scala` | The public changes, requirements, results and failures |
| A `transact/S3Session.scala` | One access key's `prepare`, `run`, `transact` and reads |
| A `transact/Step.scala` | A change as L's request objects, validated without a read |
| A `transact/Contribution.scala` | What one step reads and contributes; the kinds are here only |
| A `transact/Combined.scala` | Guards, reads, merging and staging; knows no kinds |
| A `objects/SourceContent.scala` (new) | What `ObjectCopy` and copies in `transact` share |

---

### Task 1: L, requests from values

**Files:**
- Create: L `s3/RequestRules.scala`, `s3/CopySourceRead.scala`
- Modify: L `s3/JudgedRead.scala`, `s3/Authorization.scala`, `s3/ObjectOperations.scala`, `s3/CopyOperation.scala`, `s3/ObjectHeaders.scala`, `s3/ObjectLockHeaders.scala`, `s3/Router.scala`, `body/DigestStream.scala`
- Test: L `s3/RequestRulesSuite.scala`, `s3/CopySourceReadSuite.scala`, `body/BodyDigestsSuite.scala`

**Interfaces:**
- Produces, all public:

```scala
object RequestRules:
  def checkKey(key: String): Either[S3Error, Unit]
  /** The metadata as a PUT would store it: names lowercased, as `ObjectHeaders.metadata` */
  def metadata(asked: ObjectMetadata): Either[S3Error, ObjectMetadata]
  def checkLock(lock: ObjectLock, now: Instant): Either[S3Error, Unit]
  def ofPut(requester: Requester, bucket: String, key: String, precondition: Option[WritePrecondition],
            acl: Option[AskedAcl], tags: ObjectTags, lock: ObjectLock, expectedOwners: Seq[String] = Nil): Authorize
  def ofDelete(requester: Requester, bucket: String, key: String, versionId: Option[String],
               condition: Option[DeleteCondition], expectedOwners: Seq[String] = Nil): Authorize
  def bypass(requester: Requester, asked: Boolean): BypassGovernance
  def checkOntoItself(source: CopySource, bucket: String, key: String, metadata: Option[ObjectMetadata]): Either[S3Error, Unit]

final class JudgedRead(...)                      // as now, no longer private[s3]
  def shown(info: ObjectInfo): ObjectInfo        // for a caller that is not HTTP

final class CopySourceRead(requester: Requester, source: CopySource, tags: Option[ObjectTags],
                           expectedOwners: Seq[String] = Nil):
  val authorize: Authorize
  def select(info: ObjectInfo, conditions: ObjectInfo => Either[S3Error, Unit] = _ => Right(())): Either[S3Error, Unit]
  def reading[T](read: => Future[T])(using ExecutionContext): Future[T]
  def mayTakeTags(info: ObjectInfo): Either[S3Error, Unit]
  def isJudged: Boolean

object Authorization:
  def shownListed(access: BucketAccess, info: ObjectInfo): ObjectInfo
object BodyDigests:
  def of(bytes: Array[Byte]): BodyDigests        // MD5 and CRC64NVME, checksumDefaulted = true
```

- [ ] **Step 1: Write the failing tests**

`RequestRulesSuite`:
- `"a key is 1 to 1024 bytes of UTF-8"`: `""` is `InvalidArgument`; 1024 bytes pass; 1025 are `KeyTooLongError(1025, 1024)`; 342 three-byte characters (1026 bytes) are too long
- `"a key with an unpaired surrogate is refused"`: `"a\uD800b"` is `InvalidArgument`; `"a\uD83D\uDE00"` passes
- `"metadata is stored as a PUT would store it"`: `user = Vector("Owner" -> "é")` gives `"owner" -> "é"`; two names equal once lowercased are joined with `,`; 2048 bytes pass and 2049 are `MetadataTooLarge(2049, 2048)`
- `"metadata that no header can carry is refused"`: `InvalidArgument` for `"a b" -> "x"`, `"a:b" -> "x"`, `"" -> "x"`, a value or `contentType` with `\r`, `\n` or `\u0000`, and a content header with a character above `\u00FF`
- `"a retention date must be after now, and before the year 10000"`: `now` is `InvalidArgument`, `now + 1 ms` passes, `Instant.MAX` is `InvalidArgument`; no retention passes
- `"a put is authorized as over HTTP"`: for each of owner, writer, reader and stranger, over each of plain, `IfMatch`, `public-read`, tags, retention and hold, `ofPut(...)(access)` equals the answer that `ObjectOperations.putObject` passes to a stub backend for the same request; likewise `ofDelete` with and without a version and conditions
- `"checkOntoItself"`: same key without metadata or version `InvalidRequest`; with either, or another key, passes

`CopySourceReadSuite`: a missing source is `AccessDenied` for who may not list and `NoSuchKey` for who may; `DeleteMarkerRead` becomes `InvalidRequest`; tags without the right are `AccessDenied` unless replaced; 5 GiB + 1 is `InvalidRequest`; `conditions` is judged after the tags and before the size.

In `JudgedReadSuite`: `"shown leaves out what the reader may not see"`: without `GetObjectTagging` the tags are `Empty`; without the two lock rights the lock is `None`; the ACL is always `ObjectAcl()`; the owner is `Authorization.shownOwner`'s. `shownListed` has no tags, lock or ACL.

`BodyDigestsSuite`: for 0, 1, 5000 and 1,000,000 bytes, `BodyDigests.of(bytes)` has the MD5, checksum and `checksumDefaulted` of a `DigestStream` over the same bytes with CRC64NVME as the default.

- [ ] **Step 2: Run them:** `sbt 'core/testOnly *RequestRulesSuite *CopySourceReadSuite *JudgedReadSuite *BodyDigestsSuite'`. Expected: does not compile, `RequestRules` not found

- [ ] **Step 3: Implement.** Move the rules rather than copy them: `Router`, `ObjectHeaders.metadata`, `ObjectLockHeaders.asked`/`bypass`, `ObjectOperations` and `CopyOperation` call the new functions. The surrogate, control-character and token checks are new, and apply to values only. `CopyOperation` keeps the checksum check after `select`, so the order of its errors stays. UploadPartCopy uses `CopySourceRead.reading` too

- [ ] **Step 4: Run everything in L:** `sbt test`. Expected: all pass, no existing suite edited

- [ ] **Step 5: Commit and publish**

```bash
git add -A && git commit -m "feat: the rules of put, copy and delete can be used without headers"
sbt publishLocal
```

---

### Task 2: A, `GatewayProcess`

**Files:**
- Create: A `transact/GatewayProcess.scala`
- Modify: A `cmdline/Serve.scala`
- Test: A `transact/GatewayProcessSuite.scala`; `cmdline/ServeSuite.scala` stays as it is

**Interfaces:**
- Produces:

```scala
final case class ListenerOptions(host: String = "0.0.0.0", port: Int = 9000, region: String = "us-east-1",
                                 publicEndpoint: Option[String] = None, baseDomains: Seq[String] = Nil)
final case class GatewayOptions(serviceName: String, gatewayName: String, force: Boolean = false,
                                listener: Option[ListenerOptions] = None,
                                gateway: GatewayConfig => GatewayConfig = identity)

final class GatewayProcess private[amoebas3] (private[amoebas3] val gateway: Gateway,
    private[amoebas3] val buckets: BucketRegistry, private[amoebas3] val credentials: AspenCredentialProvider,
    private[amoebas3] val backend: AspenBackend, private[amoebas3] val server: Option[NettyServer],
    val liveness: Future[Unit], private[amoebas3] val caretaker: Future[Caretaker]):
  val settled: Future[Unit]
  def port: Option[Int]                                       // the listener's

object GatewayProcess:
  val halt: String => Unit                                    // Serve.halt becomes this
  def start(client: AspenClient, options: GatewayOptions, exit: String => Unit = halt): Future[GatewayProcess]
  private[amoebas3] def start(client: AspenClient, options: GatewayOptions, exit: String => Unit,
    startGateway: GatewayConfig => Future[Gateway], background: (Gateway, BucketRegistry) => Unit,
    listening: NettyServer => Unit): Future[GatewayProcess]
```

- [ ] **Step 1: Write the failing tests**, in the style of `ServeSuite` (`stampInterval` short, an `Exits`):
- `"without a listener a process settles and drains its queue"`: `server` and `port` are `None`; after `settled`, a due `FreeBucket` entry put into the queue is gone within 30 s
- `"with a listener it serves S3"`: a signed PUT to `port` answers 200
- `"a second process of the same name exits"`: with `OtherProcess.of`, `exit` is called once, `liveness` fails `GatewayRunning`
- `"a port in use fails the start and stops the gateway"`: `BindException`, and `exit` is not called

- [ ] **Step 2: Run:** `sbt 'testOnly *GatewayProcessSuite'`. Expected: does not compile

- [ ] **Step 3: Implement** by moving `Serve.start`'s body and `watch`. `Serve.start` maps `ServeOptions` to `GatewayOptions` with a listener and prints its line in `listening`, so still before the stamp is taken. `Serving` is built from the process. Handler and sessions share one `buckets`, `credentials` and `backend`

- [ ] **Step 4: Run:** `sbt 'testOnly *GatewayProcessSuite *ServeSuite *MainSuite *CaretakerSuite'`. Expected: PASS

- [ ] **Step 5: Commit:** `git commit -m "feat: a gateway process that needs no listener"`

---

### Task 3: A, plans apart from their transactions

What HTTP does in one go (read, judge, plan, stage) becomes callable in parts. No behaviour changes.

**Files:**
- Create: A `objects/SourceContent.scala`
- Modify: A `objects/VersionStore.scala`, `objects/VersionRemovals.scala`, `objects/ObjectCopy.scala`, `objects/VersionReads.scala`, `bucket/BucketSettings.scala`, `lifecycle/LifecycleTask.scala`, `gateway/Gateway.scala`
- Test: A `objects/PlannedChangesSuite.scala`

**Interfaces:**
- Produces, `private[amoebas3]`:

```scala
// VersionStore
final case class PlannedWrite(plan: VersionPlan, entry: IndexValue.ObjectEntry, info: ObjectInfo)
/** Judges `precondition` and the index's room on `seen`, then plans. Fails with the S3Error, ConditionFailed unwrapped */
def planWrite(name: String, record: BucketRecord, key: String, seen: KeyView, entry: IndexValue.ObjectEntry,
              precondition: Option[WritePrecondition], takesOver: Boolean): Future[PlannedWrite]
def stage(name: String, record: BucketRecord, plans: Vector[(String, KeyView, VersionPlan)], deleteId: UUID,
          now: Long, dueFrom: Option[Long] = None)(using Transaction): Future[List[(CleanupEntry, Long)]]

// VersionRemovals. None: nothing to delete, which is success
final case class PlannedDelete(plan: VersionPlan, seen: KeyView, result: DeleteResult)
def planDelete(name: String, record: BucketRecord, key: String, seen: KeyView, condition: Option[DeleteCondition],
               deleteId: UUID, now: Long): Future[Option[PlannedDelete]]
def planRemoval(name: String, record: BucketRecord, key: String, removal: Removal, versionId: String,
                condition: Option[DeleteCondition], bypass: BypassGovernance, now: Long): Future[PlannedDelete]

// SourceContent
enum SourceContent:
  case InEntry
  case Segment(bytes: ByteBuffer)
  case Shared(rootObject: KeyValueObjectPointer, root: RootInfo)
object SourceContent:
  def read(store: ObjectStore, source: HeldEntry, treeKey: Key, again: () => Future[HeldEntry]): Future[SourceContent]
  def data(store: ObjectStore, content: SourceContent, source: HeldEntry, record: BucketRecord)
          (using Transaction): Future[IndexValue.ObjectEntry.Data]
  def treeKeyOf(source: HeldEntry, key: String): Key
  def isReplaced(source: HeldEntry, record: BucketRecord): Boolean

// BucketSettings
def prepareGuardLifecycle(settings: KeyValueObjectState)(using Transaction): Unit   // fails if the key is missing
// Gateway: `f` runs after `limit` unless the answer is called first, which also drops it from the timer
def timeout(limit: FiniteDuration)(f: => Unit): () => Unit                          // IllegalStateException once stopped
```

- [ ] **Step 1: Write the failing tests**, `PlannedChangesSuite` on `VersionFixtures`:
- `"a planned write staged alone does what a put does"`: for each versioning (never, Enabled, Suspended) and each of absent, object, tombstone and marker at the key, `planWrite` then `stage` leaves the index and versions tree as `store.put` leaves an equal bucket's (ids and times aside)
- `"a planned delete does what a delete does"`: the same for `planDelete` and `planRemoval`, results included; a locked version fails as `ObjectLockRules.refusal`
- `"conditions fail with their S3Error"`: `IfNoneMatch` over an object `PreconditionFailed`, `IfMatch` at an absent key `NoSuchKey`, a delete's condition over a marker what `overDeleteMarker` is
- `"dueFrom moves due times only"`: with `dueFrom = Some(now + 60000)`, every entry is due 60,000 ms later than without, and the tombstone's time is `now`

- [ ] **Step 2: Run:** `sbt 'testOnly *PlannedChangesSuite'`. Expected: does not compile

- [ ] **Step 3: Implement.** `stageVersion` calls `planWrite`; `stageUnversioned` keeps its reads and shares only the judging. In a bucket never versioned `planWrite` checks room for the value as it is, against the bytes held; else as `stageVersion` does. `addMarker` and `remove` keep their recognition and call the planners. `LifecycleTask.guardRules` calls `prepareGuardLifecycle`

- [ ] **Step 4: Run:** `sbt test`. Expected: PASS, existing suites unedited but for renamed private members

- [ ] **Step 5: Commit:** `git commit -m "refactor: plan a version change apart from staging it"`

---

### Task 4: A, `prepare` with `Put`, `Delete` and `Require`

**Files:**
- Create: A `transact/Change.scala`, `transact/Failures.scala`, `transact/Step.scala`, `transact/Contribution.scala`, `transact/Combined.scala`, `transact/S3Session.scala`
- Modify: A `transact/GatewayProcess.scala`
- Test: A `transact/TransactFixtures.scala`, `transact/StepSuite.scala`, `transact/PrepareSuite.scala`, `transact/PrepareRaceSuite.scala`

**Interfaces:**
- Consumes: Tasks 1 to 3
- Produces:

```scala
sealed trait Change
final case class Put(bucket: String, key: String, bytes: Array[Byte], condition: Option[WritePrecondition] = None,
  metadata: ObjectMetadata = ObjectMetadata(), tags: ObjectTags = ObjectTags.Empty, acl: Option[ObjectAcl] = None,
  lock: ObjectLock = ObjectLock.None) extends Change
final case class Delete(bucket: String, key: String, versionId: Option[String] = None,
  condition: Option[DeleteCondition] = None, bypassGovernance: Boolean = false) extends Change
final case class Require(bucket: String, key: String, requirement: Requirement) extends Change
enum Requirement:
  case Exists, Absent
  case Matches(etag: String)
  case Version(id: String)

enum ChangeResult:
  case Written(info: ObjectInfo)                              // Put, Copy
  case Moved(info: ObjectInfo, source: DeleteResult)          // Move, Task 5
  case Deleted(result: DeleteResult)
  case Found(info: Option[ObjectInfo])                        // Require

final class ChangeRefused(val index: Int, val change: Change, val error: S3Error) extends Exception
final class S3Conflict(cause: Throwable) extends Exception(cause)
object S3Conflict:
  def matches(failure: Throwable): Boolean                    // it, or one of its causes; safe on circular causes
final class CommitTooLate(limit: FiniteDuration) extends Exception

final class S3Session:                                        // GatewayProcess.as(accessKeyId: String): S3Session
  def prepare(changes: Change*)(using Transaction): Future[Vector[ChangeResult]]

private[amoebas3] enum Step:                                  // each with `index: Int`, its change's
  case Put(index: Int, request: PutObjectRequest, bytes: Array[Byte])        // request.body is not read
  case Delete(index: Int, request: DeleteObjectRequest)
  case Require(index: Int, bucket: String, key: String, read: JudgedRead, requirement: Requirement)
private[amoebas3] object Step:
  /** Without a read. Left: the refused change's index and error */
  def of(changes: Seq[Change], account: AccountId, now: Instant): Either[(Int, S3Error), Vector[Step]]

private[amoebas3] final class Combined(gateway: Gateway, buckets: BucketRegistry, store: ObjectStore,
                                       limit: FiniteDuration = 1.minute):
  def prepare(steps: Vector[Step])(using Transaction): Future[Combined.Prepared]
  protected def prepared(): Future[Unit]                      // a seam: after all is staged
object Combined:
  final case class Prepared(results: Vector[StepResult], wrote: Boolean)
  enum StepResult { case Written(info: ObjectInfo); case Deleted(result: DeleteResult); case Found(info: Option[ObjectInfo]) }

private[transact] final case class Contribution(
  plans: Vector[Contribution.KeyPlan] = Vector.empty,         // KeyPlan(bucket, key, seen: KeyView, plan: VersionPlan)
  indexGuards: Vector[Contribution.Guard] = Vector.empty,     // Guard(bucket, key: Key, at: Option[ObjectRevision])
  archiveGuards: Vector[Contribution.Guard] = Vector.empty,
  references: Map[KeyValueObjectPointer, Contribution.Added] = Map.empty,   // Added(root: RootInfo, count: Int)
  result: StepResult)
```

- [ ] **Step 1: Write the failing tests of what needs no read**, `StepSuite`:
- no changes, or 101, `InvalidRequest` (index 0 and 100); 100 pass
- one key written twice `InvalidRequest` with the second's index; a `Require` of a written key passes; two `Require`s of one key pass
- `ObjectTags.stored` with 11 tags `InvalidTag`; a bad key, bad metadata and a past retention with their index
- an empty `Put` passes; its request has `BodyDigests.of` and the session's account as owner

- [ ] **Step 2: Write the failing tests of `prepare`**, `PrepareSuite`. `TransactFixtures` gives a `GatewayProcess` with the bucket segment size 8 KiB, sessions of `Owner`, of `Stranger` and of keys granted read or write, a data object of the application's (`own`) that each transaction also overwrites, `drain()` and `leaked(): Future[Seq[ObjectPointer]]` (as `holdsItsVersionsData`). All tests run `audited`:
- `"puts, deletes and the application's change commit together"`: 0, 4096, 4097 and 8192 bytes in two buckets, one delete; afterwards HTTP-side `store.get` returns the same bytes, the ETag is the MD5, the result's `info` equals `store.head`'s without expiration, `own` changed
- `"a put over the segment size is EntityTooLarge"`: 8193 bytes: `ChangeRefused(1, _, EntityTooLarge(8193, 8192))`
- `"neighbouring keys of one leaf, and a leaf that splits"`: 100 puts into a tree with 512-byte nodes
- `"in each versioning state"`: put over, delete over, and delete by version id, each beside another change; the versions equal those that the same HTTP calls leave
- `"a refusal stores nothing, also if it is swallowed"`: for each of a stranger's bucket, a write by a reader, a public ACL without the right, tags without the right, a failed condition, a locked version, a missing bucket and an unmet `Require`: `ChangeRefused` with index and error; the block then recovers and commits: the commit fails, `own` and the index are unchanged
- `"Require"`: each requirement met, unmet, on an absent key and over a marker. Unmet: `NoSuchKey` where there is no object, else `PreconditionFailed`; `Version("null")` in a bucket never versioned passes; `Absent` without the right to list is `AccessDenied`
- `"a second prepare aborts"`: `IllegalStateException`, from the same session and from another; nothing stored
- `"a key disabled or unknown is InvalidAccessKeyId"`, once `credentialCacheTtl` has passed
- `"a prepare that writes nothing leaves the pin to the application"`: with `own` it commits; without, `UnpinnedTransaction`
- `"a commit without waiting for prepare is logged"`: `prepare` held at the seam, the transaction committed: one error in the log with the transaction's id
- `"nothing holds a transaction after its commit"`: after 50 commits `gateway.pendingTimeouts` (now `private[amoebas3]`) is what it was before
- `"a lost settings object fails prepare"`; `"nothing leaks"`: after all kinds above and `drain()`, `leaked()` is empty

- [ ] **Step 3: Write the failing race tests**, `PrepareRaceSuite`, each acting at the seam and then committing. The commit must abort, and nothing be stored, after: an HTTP put of a key put, deleted, or required (each requirement); an HTTP put where a delete found nothing; a legal hold put on the version replaced; versioning turned on, and suspended; new lifecycle rules; a `DeleteBucket` of a written bucket; the commit held past `limit` (100 ms here), which fails `CommitTooLate`. It must commit after: a revoked grant; an HTTP put of another key. Before the seam: a stale leaf read makes `prepare` fail `S3Conflict`

- [ ] **Step 4: Run:** `sbt 'testOnly *StepSuite *PrepareSuite *PrepareRaceSuite'`. Expected: does not compile

- [ ] **Step 5: Implement `Combined.prepare`** in this order, which later correctness rests on:
  1. Claim the transaction: its `id.uuid` in a set of the gateway's, dropped when `tx.result` completes. Start `Gateway.timeout(limit)(tx.abort(CommitTooLate(limit)))`, cancelled then too; an `AbortAfterCommit` there means that the commit began in time. If the result succeeds while `prepare` runs, log the error
  2. Per written bucket: `get` with the check, `BucketSettings.readObject` of `Lifecycle`, then `prepareGuardLive` with the same check; the record of the last is what all goes by. If its `creationId` is not the first's: conflict. `prepareGuardLifecycle` at the revision read. Per bucket only required from: `get`. The check of a bucket combines its steps' `Authorize`s in order and notes the index refused
  3. Read each key once (`ObjectStore.confirmHeld`), all steps on a key sharing the `KeyView` base
  4. Each step contributes; a `Put` over `InlineLimit` allocates its segment here, after its size was judged
  5. Merge, then stage per bucket within `BucketRegistry.answeringGone`: `VersionStore.stage` (one `deleteId` for all, `dueFrom = now + limit`), then one `prepareGuardKeys` per tree, without the keys that the plans write. Then the count changes, then one `prepareQueueAll`, then `replaySafe` if a plan writes a key whose `indexRevision` is `None`

  Any failure aborts the transaction before it is returned. An `S3Error` of a step below 500 becomes `ChangeRefused`; `KeyNotAtRevision`, `KeyNotAbsent`, `KeyAlreadyExists`, `InitialNodeAlreadyExists`, `StaleWritePath`, `StaleRecord` and `ConflictingRequirements` become `S3Conflict`; all else stays

- [ ] **Step 6: Run the three suites, then `sbt test`.** Expected: PASS

- [ ] **Step 7: Commit:** `git commit -m "feat: puts, deletes and requirements in an application's transaction"`

---

### Task 5: A, `Copy` and `Move`

**Files:**
- Modify: A `transact/Change.scala`, `transact/Step.scala`, `transact/Contribution.scala`
- Test: A `transact/CopyMoveSuite.scala`; `StepSuite`, `PrepareRaceSuite`

**Interfaces:**
- Produces:

```scala
final case class Copy(from: (String, String), to: (String, String), versionId: Option[String] = None,
  condition: Option[WritePrecondition] = None, metadata: Option[ObjectMetadata] = None,
  tags: Option[ObjectTags] = None, acl: Option[ObjectAcl] = None, lock: ObjectLock = ObjectLock.None) extends Change
final case class Move(from: (String, String), to: (String, String), condition: Option[WritePrecondition] = None,
  metadata: Option[ObjectMetadata] = None, tags: Option[ObjectTags] = None, acl: Option[ObjectAcl] = None,
  lock: ObjectLock = ObjectLock.None) extends Change

// Step. `reading` is CopySourceRead.reading; a Move is a Copy and a Delete with one index
case Copy(index: Int, request: CopyObjectRequest, reading: Step.Reading)
trait Reading { def apply[T](read: => Future[T]): Future[T] }
```

- [ ] **Step 1: Write the failing tests**
- `StepSuite`: a copy after the change that writes its source `InvalidRequest`, before it passes, naming a version passes; `Move` onto itself `InvalidRequest`; two moves to one target `InvalidRequest`; copy onto itself without metadata `InvalidRequest`
- `"each form, within and between buckets, in each versioning state"`: inline, one segment, root object; the copy reads the same, keeps the ETag, and tags and metadata unless replaced
- `"several copies of one root object change its count once"`: three copies raise the count by 3; also when two of the sources are different keys sharing that root object
- `"a move of a root object"`: the count is raised by 1, and after `drain()` is what it was; the source is a marker if versioned, else gone; the data stays
- `"keep the old, then overwrite"`: `Copy(doc, old)`, `Put(doc)`: `old` has the former bytes, `doc` the new
- `"a copy onto itself with new metadata keeps its data"`, alone and beside another copy of it, root object included
- `"access"`: a source without read; a missing source without the right to list `AccessDenied`, with it `NoSuchKey`; tags without the right; a `Move` without the right to delete: each with the right index, nothing stored
- `"a source segment larger than the target's segments"` is refused as `ObjectCopy` refuses it; nothing leaks after `drain()`
- `PrepareRaceSuite`: the source overwritten, deleted, its tags changed, or its archived version deleted, between `prepare` and commit: aborted; the root object's rewrite switched between: aborted or right, never a wrong read

- [ ] **Step 2: Run:** `sbt 'testOnly *CopyMoveSuite *StepSuite *PrepareRaceSuite'`. Expected: does not compile

- [ ] **Step 3: Implement.** A named version is found by `VersionReads.find`; if the index revision that it saw is not that of the key's one read, `KeyNotAtRevision`. Each root object is read once per `prepare`, by pointer. A source is guarded in the tree that holds it unless a plan writes or removes that very key there. A copy onto its own current source that is replaced (`SourceContent.isReplaced`) takes the data over: `takesOver = true`, no reference added

- [ ] **Step 4: Run the suites, then `sbt test`.** Expected: PASS

- [ ] **Step 5: Commit:** `git commit -m "feat: copies and moves in an application's transaction"`

---

### Task 6: A, `run`, `transact`, reads and conformance

**Files:**
- Modify: A `transact/S3Session.scala`
- Test: A `transact/SessionSuite.scala`, `transact/TransactConformanceSuite.scala`, `transact/TransactLoadSuite.scala`

**Interfaces:**
- Produces, on `S3Session`:

```scala
def run(changes: Change*): Future[Vector[ChangeResult]]
def transact[T](body: Transaction => Future[T]): Future[T]
def get(bucket: String, key: String, versionId: Option[String] = None, range: Option[ByteRange] = None): Future[ObjectData]
def head(bucket: String, key: String, versionId: Option[String] = None): Future[ObjectInfo]
def list(bucket: String, prefix: String = "", delimiter: Option[String] = None, after: Option[String] = None,
         maxKeys: Int = 1000): Future[ListObjectsResult]
def listVersions(bucket: String, prefix: String = "", delimiter: Option[String] = None,
                 afterKey: Option[String] = None, afterVersionId: Option[String] = None,
                 maxKeys: Int = 1000): Future[ListObjectVersionsResult]
```

- [ ] **Step 1: Write the failing tests**
- `SessionSuite`: `"run of changes that come to nothing succeeds"`: the delete of a missing key, and a met `Require`; `"transact runs again after a conflict"`: a competing put at the first attempt, two runs, one commit; `"and after nothing else"`: one run each for `ChangeRefused`, the block's own exception and an unknown outcome; `"it gives up after 10 s"` with the limit injected as 300 ms, failing with the last conflict; reads: a stranger is refused, a missing key without the right to list is `AccessDenied`, tags and lock are shown only with the rights, a range is served, `maxKeys` over 1000 counts as 1000 and below 0 is `InvalidArgument`; `"over Aspen's limit nothing is stored"`: five puts of 8 MiB on the replicated test pool fail `TransactionSizeLimitExceeded`, after one run
- `TransactConformanceSuite extends AspenConformance with StorageBackendConformance`: `newBackend` is an `AspenBackend` whose `putObject` (bodies up to the segment size), `copyObject` and `deleteObject` build one `Step` from the request itself, with its own `authorize`, and go through the retry behind `run`; the answers get their expiration as `AspenBackend`'s do; larger bodies go to `super`
- `TransactLoadSuite`, on `LaggingStores` and `audited`: 8 writers for 10 s move random objects among 6 keys in 2 buckets while each records the move in an object of its own, against HTTP puts and deletes on the same keys. Prints its seed, taken from `AMOEBAS3_RACE_SEED` if set. After that every record matches what a reader finds, and `leaked()` is empty after `drain()`

- [ ] **Step 2: Run:** `sbt 'testOnly *SessionSuite *TransactConformanceSuite *TransactLoadSuite'`. Expected: does not compile

- [ ] **Step 3: Implement.** The retry is an `ExponentialBackoffRetryStrategy` as in Q's `impl/Reruns.scala`: again after `TransactionAborted` or what `S3Conflict.matches`, while within 10 s; else `StopRetrying`. `run` marks the transaction `replaySafe` if `Prepared.wrote` is false. Reads go through `GatewayProcess.backend` with a `JudgedRead`, `hiding` and `shown`, or for lists `Authorization.authorize` and `shownListed`

- [ ] **Step 4: Run the suites, then `sbt test`.** Expected: PASS

- [ ] **Step 5: Commit:** `git commit -m "feat: transactions and reads of a session, held to the library's conformance suite"`

---

### Task 7: A, guide and documentation

**Files:**
- Create: A `docs/native-transactions.md`
- Modify: A `README.md`, `CLAUDE.md`; L `CLAUDE.md`

- [ ] **Step 1: Write `docs/native-transactions.md`** for an application's author: starting a process and naming it, `as` (an id from configuration, never from users), the five changes, what `prepare` promises, the failure table, waiting for `prepare` before the commit, the minute, the pin, `run` and `transact`, what reads leave out, use with aspen-sqlite (`isConflict = S3Conflict.matches`), and that hosts need amoebas3's jars as for `serve`. Its first example is the spec's
- [ ] **Step 2: Compile its examples** as `transact/GuideSuite.scala`, the aspen-sqlite one excepted (Task 9 runs that). Run `sbt 'testOnly *GuideSuite'`: PASS
- [ ] **Step 3: Update** A's `README.md` (status, a short section with a link), A's `CLAUDE.md` (a row for `transact`, the changed classes, "every change goes by `VersionPlan`, through `VersionStore`" now with three callers) and L's `CLAUDE.md` (`RequestRules`)
- [ ] **Step 4: Commit** in A and L: `git commit -m "docs: native transactions"`

---

### Task 8: Q, `isConflict`

**Files:**
- Modify: Q `Options.scala`, `impl/Blocks.scala`, `impl/SpanningBlocks.scala`, `docs/Design.md`
- Test: Q `TransactSuite.scala`, `SpanningTransactSuite.scala`

**Interfaces:**
- Produces: `SqliteOptions(..., isConflict: Throwable => Boolean = _ => false, ...)`, placed before `timers`

- [ ] **Step 1: Write the failing tests**, in both suites (over several databases the first one's option counts):
- `"a block that fails with a conflict of the application's is run again"`: fails twice with `Clash()`, `isConflict = _.isInstanceOf[Clash]`: three runs, committed once, each with a new transaction
- `"until retryTimeout"`: always failing: `RequirementFailed` whose cause is the `Clash`; with `retryTimeout = 0` one run
- `"by default no failure of a block is one"`: one run, and the `Clash` itself
- `"a lost snapshot or an ended transaction is told first"`: a block that ends the SQL transaction and then fails with `Clash` gets `TransactionEnded`, one run
- `"an isConflict that throws counts as false"`: one run, and the `Clash` itself

- [ ] **Step 2: Run:** `sbt 'testOnly *TransactSuite'`. Expected: does not compile

- [ ] **Step 3: Implement** in both `finish` methods: a block's failure that the connections explain nothing of, and that `isConflict` accepts, becomes `Future.failed(RequirementFailed(e))` instead of `StopRetrying(e)`. The transaction is aborted as before

- [ ] **Step 4: Update `docs/Design.md`**, *Retries* ("The block's own failure is never a reason to rerun" becomes "unless `isConflict` accepts it") and the `RequirementFailed` row

- [ ] **Step 5: Run `sbt test`, commit and publish**

```bash
git add src docs/Design.md && git commit -m "feat: a block can say that it met a conflict, and is run again"
sbt publishLocal
```

---

### Task 9: Real hosts, and aspen-sqlite's README

**Files:**
- Create: A `scripts/native.sh`, `native-test/src/main/scala/io/github/aspen_ddp/amoebas3/nativetest/NativeApp.scala`
- Modify: A `build.sbt`, `CLAUDE.md`, `README.md`, `docs/native-transactions.md`; Q `README.md`

**Interfaces:**
- Consumes: `scripts/cluster.sh up --key`, `gateway-list`; Tasks 2 to 8

- [ ] **Step 1: Add the project** `nativeTest` (`in file("native-test")`, `dependsOn(root)`, aspen-sqlite `0.1-SNAPSHOT`), which `root` does not aggregate. Check: `sbt 'show Test/allDependencies'` does not list aspen-sqlite

- [ ] **Step 2: Write `NativeApp`**: `run --config F --service S --gateway G --key ID` and `check`. Table `contracts(id, bucket, key, etag, size)`. 8 workers over 200 ids; each step is one `db.transact` that does one of: put (1 KiB, 64 KiB, 5 MiB) and insert or update the row; `Move` between buckets `drafts` and `archive` and update the row; delete object and row. `isConflict = S3Conflict.matches`. It prints `ready` once settled and one line per commit. `check` reads every row and both listings: each row's object is there with its ETag and size, its bytes have that MD5, and each object has a row

- [ ] **Step 3: Write `scripts/native.sh`** in the shape of `scripts/takeover.sh`: a cluster with `--data-grace-period 20s --take-over-after 15s`; the app as gateway `app`, killed with `kill -9` at a random moment 5 to 15 s after `ready` and started again, 8 times; then `check`, a wait of at most 5 minutes until both queues are empty by `gateway-list`, `check` again, and a full read of every listed object over HTTP with boto3. It fails if fewer than 200 transactions committed or no kill came while one was under way. It prints both numbers. Exit 77 without `uv`, boto3 or aspen-sqlite's jar

- [ ] **Step 4: Run it:** `scripts/native.sh`. Expected: `PASS native`. Then `scripts/s3-tests.sh` and `scripts/versioning.sh`, as HTTP's write path was split. Expected: both pass

- [ ] **Step 5: Document** the script in A's `CLAUDE.md` and the result in `README.md`. In Q's `README.md`, *Reaching outside Aspen* says that an S3 store on Aspen can take part, with a link to the guide. The file has the user's uncommitted text: edit the working tree only, leave it uncommitted, and say so in the report

- [ ] **Step 6: Commit** in A: `git commit -m "test: an application's S3 and SQL changes survive kills together on real hosts"`
