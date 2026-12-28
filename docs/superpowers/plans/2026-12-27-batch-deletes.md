# Faster Batch Deletes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** DeleteObjects deletes up to 100 keys in a transaction, each key keeping its own permission check, condition and result.

**Architecture:** `BulkDelete`'s loop (transaction, read again, recognise, halve) becomes an engine driven by a policy. Lifecycle runs keep their API as one policy; a new class `BatchDelete`, behind `ObjectStore.deleteMany`, is the other. Keys the engine sets aside are finished by the single DELETE, which takes over what is uncertain about them.

**Tech Stack:** Scala 3, Aspen (`TieredKeyValueList`, transactions), async-s3-server's `StorageBackend`, ScalaTest on Aspen's in-memory fixtures.

**Spec:** `docs/superpowers/specs/2026-12-27-batch-deletes-design.md`. Read it, and `CLAUDE.md`, before any task.

## Global Constraints

- Work on `main`. No feature branch. No changes in `../aspen` (other work is under way there), `../async-s3-server` or `amoebas3.proto`
- A batch is at most `BulkDelete.MaxBatch` (100) keys; one transaction in flight per request; at most `ObjectStore.DeleteConcurrency` (16) read lanes, and as many set-aside keys at once
- `Authorize.Always` appears in `ObjectStore.scala` only (`UncheckedReadsSuite`)
- Every new test on the fixtures runs under `audited` (`PinAudit`), unless it says otherwise
- Quiet Scala 3 syntax, lines of at most 120 characters, scaladoc in the style of the file it is in
- Commit messages end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- One sbt at a time in this directory. Benchmarks run alone on the machine

## Review Focus

Not named by the spec's test list; each has its test in Task 4:

1. Several requests at once on a fresh gateway, whose queue has no first node: all succeed
2. Two requests at once naming the same keys: both answer success for every key, and each object's data is freed once
3. Keys of S3's longest length, 100 in a batch: one transaction, not a refusal
4. Copies sharing a root object, deleted in one batch: the shared data is freed, once
5. A request of which nothing is to be deleted (all absent, or all refused): no transaction, and nothing queued

## Files

| File (under `src/main/scala/io/github/aspen_ddp/amoebas3/`) | Change |
|---|---|
| `bench/Patterns.scala`, `bench/Runner.scala` | the pattern `delete-beside` |
| `objects/ObjectStore.scala` | single DELETE: once uncertain, always uncertain; takes over a set-aside key; `deleteMany` delegates |
| `objects/BulkDelete.scala` | the engine and its policy; `delete` for lifecycle runs on top |
| `objects/BatchDelete.scala` (new) | one DeleteObjects: mentions, answers, batches, set-aside keys |
| `RetryCounters.scala` | the site `object.deleteMany` |

Tests: `bench/PatternsSuite.scala`, `objects/ObjectStoreSuite.scala`, `objects/BulkDeleteSuite.scala`, new
`objects/BatchDeleteSuite.scala`.

---

### Task 1: The bench pattern `delete-beside`, and today's figures

**Files:** Modify `bench/Patterns.scala`, `bench/Runner.scala` (`ShortestWindows`), the pattern lists in comments and `--help` texts that name delete-objects and bulk-delete. Test: `bench/PatternsSuite.scala`

**Interfaces:**
- Produces: `Patterns.names` has `"delete-beside"` after `"bulk-delete"`. An operation is one DELETE; each writer is one client. Hot: beside them, one client sends DeleteObjects of `sizes.deleteBatch` keys without a pause. Control: the same prefill, no such client

- [ ] **Step 1: Failing tests.** In `PatternsSuite`, add `"delete-beside"` to the expected sets of "only delete-objects and bulk-delete ... take no warm-up" (rename it: "the patterns whose keys run out take no warm-up") and of the `maxConcurrency` test (`Some(8)`), and to the patterns given 3 s in "every pattern runs". Add:

```scala
  atest("delete-beside: the hot side's other client deletes batches meanwhile, and the point ends with its keys"):
    val (hot, control) = patterns("delete-beside", sizes = small.copy(keys = 200))
    val Seq(h, c) = Seq(hot, control).map(_.asInstanceOf[BenchVariant])
    // 200 keys for the batches and 100 for the single DELETEs on both sides
    // hot: op(0) until it answers 0, within 200 calls; then the bucket holds none of the batches' 200 keys
    //   (keysOf(h).size shouldBe 100 - the DELETEs that answered 1)
    // control: after 5 ops keysOf(c).size shouldBe 295
```

- [ ] **Step 2:** `sbt 'testOnly *PatternsSuite'`. Expected: FAIL, no pattern `delete-beside`
- [ ] **Step 3: Implement.** Prefill `prefillKeys(name, sizes, c)` keys for the batches (that function gives `sizes.keys` for this pattern) and half as many for the single DELETEs, as two `prefill` calls, on both sides. The hot side's client starts with the first `op`, runs `deleteBatch` until it answers 0 or the workload finishes, and its failure fails every later `op`. Once its keys have run out, `op` answers 0, so that the point measures only the time beside it. `finish` stops the client and waits for its request. Gateways `(1, 1)`, drainers `(true, true)`. In `Consuming`. `ShortestWindows("delete-beside") = 60.seconds`
- [ ] **Step 4:** the same command. Expected: PASS. Also `sbt 'testOnly *BenchSuite *RunnerSuite'`: PASS
- [ ] **Step 5: Commit** "Bench: single DELETEs beside a batch delete"
- [ ] **Step 6: Measure today's code** and keep the summaries for Task 5 in `target/bench-item13/before-*.log`:

```bash
scripts/bench.sh delete-beside --concurrency 4 --repeat 2 --duration 60s --out target/bench-item13 2>&1 | tee target/bench-item13/before-beside.log
scripts/bench.sh delete-objects --concurrency 1 --repeat 1 --out target/bench-item13 2>&1 | tee target/bench-item13/before-objects.log
```

Expected: valid points; `delete-objects` near 25 keys/s. Rename the `.jsonl` files to `before-*.jsonl`, as later runs append.

---

### Task 2: The single DELETE: once uncertain, always uncertain

**Files:** Modify `objects/ObjectStore.scala` (`DeleteRecognition`, `delete`, `recognisedDelete`). Test: `objects/ObjectStoreSuite.scala`

**Interfaces:**
- Produces, in `object ObjectStore`:

```scala
  enum DeleteRecognition:
    /** The object the attempt was to delete, as it is now. The attempt may still commit */
    case NotCommitted(entry: IndexValue.ObjectEntry, revision: ObjectRevision)
    case Gone
    case Replaced

  /** An attempt at a delete whose outcome is unknown: the record it went by, and the write id of its object */
  private[objects] final case class UncertainDelete(record: BucketRecord, writeId: UUID)
```

- Produces, in `class ObjectStore`: `private[objects] def delete(request: DeleteObjectRequest, deleteId: UUID, check: AccessCheck, uncertain: Option[UncertainDelete]): Future[DeleteResult]`. `delete(request, deleteId)` calls it with a new `AccessCheck(request.authorize)` and `None`. `recognisedDelete` keeps its signature

- [ ] **Step 1: Failing tests.** In `ObjectStoreSuite`:
  - Change "a conditional delete that fails Unknown without committing is judged again": the object put after the recognition now gives `lost.failed.get shouldBe a [S3Error.InternalError]`, `lostRead shouldBe others`. The case `alone` stays. Rename it: "... is tried again, and never on another object". Match `NotCommitted` by type here and in the test of damaged entries
  - Add "a DELETE of unknown outcome that commits only after its recognition leaves an object written since". As that test's `delete`, with `afterRecognition` = write a tombstone at the key (`f.rewrite(key, IndexEntries.tombstone(UUID.randomUUID(), 1).toByteArray)`), then `put` `others`. Without a condition: `Success(DeleteResult())`; with `etag = md5(old)`: InternalError; both times `getBytes` gives `others`
  - Add "a set-aside DELETE goes by the uncertain attempt it takes over": call the four-argument `delete` with `Some(UncertainDelete(record, id))`. `id` the entry's own write id: the object goes. `id` another: the object stays, success without a condition, InternalError with `etag = "*"`. The bucket deleted and created again with an object at the key, `record` being the old one: success, and the new object stays
- [ ] **Step 2:** `sbt 'testOnly *ObjectStoreSuite'`. Expected: these fail (or do not compile until Step 3's signatures exist)
- [ ] **Step 3: Implement.** `delete` holds one `Option[UncertainDelete]`, set by the first TransactionOutcomeUnknown and never cleared, in place of `mayHaveCommitted` and `everUncertain`. An attempt while it is set:
  1. `recognisedDelete` through its record. `Gone`: success. `Replaced`: success without a condition, else InternalError
  2. `NotCommitted(entry, revision)`: read the record again with `check`. NoSuchBucket, or another creation id: success, as the object went with its bucket. Else judge the condition on this `entry` and write the tombstone at this `revision`. The key is not read again in between: that is the gap
- [ ] **Step 4:** `sbt 'testOnly *ObjectStoreSuite *ObjectStoreLaggingSuite'`. Expected: PASS
- [ ] **Step 5: Commit** "DELETE: after an unknown outcome, never delete another object"

---

### Task 3: `BulkDelete` as an engine with policies

**Files:** Modify `objects/BulkDelete.scala`. Test: `objects/BulkDeleteSuite.scala`

**Interfaces:**
- Consumes: `ObjectStore.UncertainDelete` (Task 2)
- Produces, in `object BulkDelete`:

```scala
  /** What earlier attempts of this call were to delete at a key. `unchanged`: the entry read now is at the revision they
    * required. `uncertain`: the outcome of one is unknown. `proven`: one of those is known to have committed
    */
  final case class Previous(record: BucketRecord, writeId: UUID, unchanged: Boolean, uncertain: Boolean, proven: Boolean)

  enum Decision:
    case Delete, Leave, SetAside

  enum Fate:
    /** Deleted by this call, whatever is at the key now */
    case Deleted
    /** Nothing there, or left there */
    case Spared
    case SetAside(uncertain: Option[UncertainDelete])
    case GivenUp
    /** The batch ended with `err`, which also fails the call */
    case Failed(err: Throwable, uncertain: Boolean)

  /** What a caller of the engine decides. Its methods are called for one batch at a time */
  trait Policy:
    def site: String                                             // of RetryCounters
    def record(): Future[BucketRecord]                           // read for each attempt that reads the keys
    def parse(key: String, bytes: Array[Byte]): IndexValue       // a failure spares the key, logged
    /** `entry`: None if the key is absent or holds a tombstone; the decision is then ignored */
    def judge(record: BucketRecord, key: String, entry: Option[IndexValue.ObjectEntry], previous: Option[Previous]): Decision
    def settled(key: String, fate: Fate): Unit                   // once per key, unless the call was stopped
    def guard(using Transaction): Unit = ()
    def proceed(): Future[Boolean] = Future.successful(true)     // asked after each failed attempt
    def readLanes: Int = 1
    /** Whether a key that fails alone, or whose read fails, is set aside: after 2 attempts. Else given up after 5 */
    def setsAside: Boolean = false
```

- Produces, in `class BulkDelete`: `private[objects] def deleteKeys(bucket: String, keys: Vector[String], policy: Policy): Future[Unit]`: one batch, its keys distinct and at most `MaxBatch`, read before the first attempt. It completes once every key is settled, or fails after settling the rest as `Failed`
- Unchanged: `delete(bucket, record, items, batch)(wanted, guard, proceed): Future[Result]`, `Item`, `Result`, `cleanup`, `held`, and the seam `prepared(keys)`

- [ ] **Step 1: Failing tests.** In `BulkDeleteSuite`, the lifecycle side:
  - "an object deleted by an attempt of unknown outcome counts as deleted, though another was written over it": `keys(3)`, `net.reportCommitAsUnknown(_ => true)`, `proceed` overwrites `k001` once, `wanted` answers false. `result shouldBe Result(3, 0, Vector.empty, stopped = false)`, `left shouldBe Vector("k001")`, one attempt
  - "each attempt has a delete id of its own": `keys(2)`, the first attempt fails in `prepared`; at the second `prepared`, note the tombstone ids by running the engine to its end: all tombstones share one id, and `purges` holds that id only

  And the engine through `deleteKeys`, with a test policy that records `judge` and `settled` calls:
  - "a key found changed can be set aside while the rest goes": `keys(5)`, `k002` overwritten at the first `prepared`, `judge` answers `SetAside` if `previous.exists(!_.unchanged)`. `k002` settles as `SetAside(None)`, the others as `Deleted`; attempts are `keys(5)`, then the 4 others
  - "a key set aside after an unknown outcome says so": the first attempt fails in `prepared` with `TransactionOutcomeUnknown` (as `ObjectStoreSuite.unknown()`), `k002` gets new tags. It settles as `SetAside(Some(UncertainDelete(_, its write id)))`
  - "with `setsAside`, a key failing alone is set aside after 2 attempts": the test "given up on after 5 attempts" with sizes `List(10, 10, 5, 5, 3, 3, 2, 2, 1, 1)`
  - "a tombstone of the attempt proves every key of it deleted, across halves": 4 keys. Attempt 1 commits, reported Unknown; before the read that follows (`proceed`), `k001` is overwritten. `k001`'s `judge` sees `previous` with `uncertain` and `proven`; answered `Leave`, it settles as `Deleted`
  - "a failed read of some keys sets those aside": `readLanes = 4`, `setsAside`, 8 keys, a `BucketRegistry` or seam whose read of the lane holding `k000` fails. The keys of that lane settle as `SetAside(None)`, the others as `Deleted`. Once with an unknown outcome before it: `Failed(_, uncertain = true)` for that lane only, and the call still completes
  - "a failed `record()` settles every key as Failed, and fails the call"
- [ ] **Step 2:** `sbt 'testOnly *BulkDeleteSuite'`. Expected: the new tests fail; the old ones pass
- [ ] **Step 3: Implement.** Decisions beyond the interfaces:
  - A pending key holds its target (entry, revision, write id, record), if any, the ids of its failed attempts, and whether one was `TransactionOutcomeUnknown`. Every attempt draws a new delete id, and every failed attempt's id is kept; `judgedAgain`'s `changedId` goes
  - `proven` for a key: some key of the same read holds a tombstone with an id this key has kept. `Leave`, `SetAside` or no entry, with `proven`: the fate is `Deleted`; no entry without it: `Spared`. `Delete` with `proven` deletes the later object too, as lifecycle runs do today
  - A lane is a run of neighbours in index order. Lanes share one tree with `deadlinePerRead = true`. If a lane's read fails: without `setsAside` the call fails, as today; with it, its certain keys are set aside and its uncertain ones settle as `Failed`, without failing the call
  - An `S3Error` from a transaction ends the call, as today
  - `delete` becomes a policy over the engine: `record()` answers the record given, `parse = parseSound`, first attempts go by the items without a read, `judge` is `Delete` for an unchanged entry and else `wanted`, and `Result` counts the fates
  - A seam for the lane read, if the tests need one: `private[objects] def read(tree, keys): Future[Map[Key, ValueState]]`, calling `held`
- [ ] **Step 4:** `sbt 'testOnly *BulkDeleteSuite *Lifecycle* *PurgeTombstoneSuite *PatternsSuite'`. Expected: PASS, the old tests of `BulkDeleteSuite` unedited
- [ ] **Step 5: Commit** "Bulk delete: an engine that reports each key's fate"

---

### Task 4: `BatchDelete`, and `deleteMany` over it

**Files:** Create `objects/BatchDelete.scala`, `src/test/.../objects/BatchDeleteSuite.scala`. Modify `objects/ObjectStore.scala` (`deleteMany`), `RetryCounters.scala` (scaladoc: `object.deleteMany`), `objects/ObjectStoreSuite.scala`

**Interfaces:**
- Consumes: `BulkDelete.deleteKeys`, `Policy`, `Fate` (Task 3); the four-argument `ObjectStore.delete` (Task 2)
- Produces:

```scala
/** One DeleteObjects. `record`: a settled read of the bucket's record that checks nothing, as each mention has a check */
private[objects] class BatchDelete(bulk: BulkDelete, objects: ObjectStore, record: String => Future[BucketRecord]):
  def delete(request: DeleteObjectsRequest): Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]]
```

- `ObjectStore.deleteMany` keeps its signature and whole-call refusals. No identifier: an empty answer. One: the single `delete`. More: `BatchDelete`, over `private[objects] def bulkDelete: BulkDelete = new BulkDelete(gateway, buckets, this)`, the tests' seam

- [ ] **Step 1: Failing tests** in `BatchDeleteSuite` (fixture as `BulkDeleteSuite`'s; move what both use to a trait `DeleteFixtures`). `results` below are the second elements; `ok = Right(DeleteResult())`:
  - "250 keys, given in random order, go in 3 transactions, and the answers keep the order": attempts are the sorted keys in groups of 100, ids as given, all `ok`; after `drain()` the index is empty
  - "each key of a batch gets its own answer": a refused key (`authorize` answers `Left(S3Error.AccessDenied())` for it), a condition `size = Some(99)`, an absent key, a damaged entry (`overwrite(key, Array[Byte](-1, -1))`), an absent key that is refused, two plain ones: AccessDenied, PreconditionFailed, `ok`, `ok`, AccessDenied, `ok`, `ok`; one attempt
  - "mentions of one key are judged in order on one entry": conditions false, none, false, and a refused fourth: PreconditionFailed, `ok`, `ok`, AccessDenied; one tombstone. With conditions false, false: both PreconditionFailed, no attempt
  - "a key overwritten under a batch is judged as it is then, and the others do not wait": `k002` overwritten at the first `prepared`. Without a condition: `ok` and gone. With `etag` of the old object: PreconditionFailed, the new one stays. Attempts: all, then all but `k002`
  - "a key whose tags change under a batch is still deleted"
  - "an unknown outcome that committed": all `ok`, one attempt. With `k001` overwritten before the read again: `ok` with and without a condition (proof by the others' tombstones), the new object stays
  - "an unknown outcome without proof": the first attempt fails with `unknown()`, never sent, and `k001` is overwritten: `ok` without a condition, InternalError with one, the new object stays; the other keys are deleted
  - "an attempt that commits only after its keys were read again leaves what was written since": the first attempt fails with `unknown()`; at the second `prepared` a tombstone, then a new object, are written at `k001`: it stays, and `k001` answers as above
  - "a key that fails for a while is deleted after the others": `prepared` fails for batches holding `k006`; the store's single delete notes that, when called for `k006`, every other key was gone. All `ok`
  - "the bucket deleted between batches" (150 keys, deleted and emptied at the second batch's first `prepared`, which then fails): the first 100 `ok`, the rest NoSuchBucket. The same after `unknown()`: all `ok`. Deleted and created again with an object at `k120`, after an abort: the new object is judged by the new record's check (refused: AccessDenied and it stays)
  - "a refusal that follows an uncertain attempt is ServiceUnavailable": a key set aside as uncertain whose `authorize` refuses a bucket recreated since is `ok` or ServiceUnavailable, never AccessDenied
  - The five of Review Focus: 8 requests of 10 keys at once on a fresh gateway; two requests at once over the same 30 keys of 5,000 bytes, after `drain()` every segment `provenDeleted`; 100 keys of 1,000 bytes and up in one attempt; a 3-segment object and 2 copies in one batch, after `drain()` its root object, segments and nodes `provenDeleted`; 20 absent keys, and 20 refused ones: no attempt, `queued(gateway)` empty
- [ ] **Step 2:** `sbt 'testOnly *BatchDeleteSuite'`. Expected: FAIL (with only stubs, not implemented)
- [ ] **Step 3: Implement.** For each distinct key, its mentions in request order, each with its index and its own `AccessCheck`; a mention once answered is never judged again. `judge`, over the undecided mentions of a key:

```
1. unless the attempt is uncertain and the record's creation id is no longer previous.record's:
     each mention's check on `record`; a refusal is its answer (ServiceUnavailable if previous is uncertain)
2. gone = no entry, or proven, or uncertain with another creation id
     gone: every mention succeeds; Leave
3. uncertain, and the entry's write id is not previous.writeId:
     a mention without a condition succeeds, one with a condition gets InternalError; Leave
4. in order: a false condition is its mention's answer; at the first that passes, stop
     none passes: Leave
     else: SetAside if previous exists and is not unchanged, else Delete
```

  `settled`: `Deleted`: the undecided mentions succeed. `Spared`: none is left undecided. `Failed(err, uncertain)`: success if uncertain and `err` is NoSuchBucket, else `S3Errors.toS3Error(err)`. `SetAside(u)`: remembered with `u`. Policy: `parse = parseOrDamaged`, `setsAside = true`, `readLanes = 16`, `site = "object.deleteMany"`.

  Batches run in order; a failed `deleteKeys` does not stop the next. Then the set-aside keys, 16 at once: each undecided mention of a key in order through the four-argument `delete`, with its own `AccessCheck` and `u`, its failure by `S3Errors.toS3Error`
- [ ] **Step 4: Update `ObjectStoreSuite`.** "deleteMany answers a key's failure as its Left": refuse `"refused"` through `authorize`, and make `"broken"` fail in every batch and in the overridden four-argument `delete`; its expectations stay. The other `deleteMany` tests stay unedited
- [ ] **Step 5:** `sbt 'testOnly *BatchDeleteSuite *ObjectStoreSuite *BulkDeleteSuite *UncheckedReadsSuite'`, then `sbt test`. Expected: PASS, the backend's conformance suite included
- [ ] **Step 6: Commit** "DeleteObjects in batches of up to 100 keys a transaction"

---

### Task 5: Real hosts, figures and docs

**Files:** Modify the spec, `CLAUDE.md`, `Todo.txt`, and `Backlog.txt` if something is left open

- [ ] **Step 1: Bench**, one after another, each log kept as `target/bench-item13/after-*.log`:

```bash
scripts/bench.sh delete-objects --concurrency 1,4,8 --repeat 1 --out target/bench-item13
scripts/bench.sh delete-beside --concurrency 4 --repeat 2 --duration 60s --out target/bench-item13
scripts/bench.sh bulk-delete --concurrency 1 --repeat 1 --out target/bench-item13
```

Expected: `delete-objects` at 1 client at least 250 keys/s; the hot side of `delete-beside` more keys/s, and a lower p50, than before; `bulk-delete` within or above 1,013 to 1,858 (neighbours) and 630 to 824 (scattered) keys/s. If one is missed, stop and report the figures; do not tune the target
- [ ] **Step 2: Clients:** `scripts/s3-tests.sh`, `scripts/smoke.sh rclone`, `scripts/smoke.sh mc`, `scripts/lifecycle.sh`. Expected: exit 0 (77: client not installed; say so)
- [ ] **Step 3: Docs.** Spec: status implemented, and a table of the figures before and after, with the drain that `bulk-delete` printed. `CLAUDE.md`: the `objects` row (`BatchDelete`; `BulkDelete` as the engine of both; the single DELETE's rule on uncertainty), and the pattern in the bench's description if it lists patterns. `Todo.txt`: remove item 13, and put the figures of `delete-beside` in item 14 as its starting point. `Backlog.txt`: the entry on two stale nodes says what a DeleteObjects does then; a cleanup backlog, if the drain is slower than the deletes
- [ ] **Step 4:** `sbt test`. Expected: PASS
- [ ] **Step 5: Commit** "Batch deletes: measured, docs"
