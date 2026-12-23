# Conditional Writes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** PUT, CompleteMultipartUpload and the deletes honour S3's conditions, with no write ever made against its
condition.

**Architecture:** The library (L, `../async-s3-server`) defines what a condition means, as `check` methods on two small
types, and parses the headers and XML into them. The Aspen backend (A, this repository) runs the same `check` on the value whose
revision the write's transaction already requires, plus one early settled read to refuse before expensive work.

**Tech Stack:** Scala 3, sbt, ScalaTest, Aspen; Python and bash for the s3-tests runner.

**Spec:** `docs/superpowers/specs/2026-12-22-conditional-writes-design.md`

## Global Constraints

- Branch `conditional-writes` in both repositories (it exists here; create it in `../async-s3-server` in Task 1). Never
  push
- Commit trailer: `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- Quiet Scala 3 syntax, indented if/then/else, lines of at most 120 characters, Futures on an explicit
  ExecutionContext. Scaladoc states contracts, as the surrounding code does
- `sbt publishLocal` in `../async-s3-server` after every change there that A must see
- No new transaction, no new write, no persisted format change. Every transaction stays pinned (`audited` in tests)
- A write without a condition does no extra read. A winning `If-None-Match: *` does no extra read in its commit
- Never 412 or 404 on unsettled state; never success or a failed condition when the truth is unknown (500)
- A condition that cannot be parsed or is not supported is refused; nothing is written
- `sbt test` passes at the end of every task, except where Task 4 and 5 name the tests still failing

## Review Focus

1. An empty ETag in a DeleteObjects body (`<ETag></ETag>`): a condition that is false, not a missing one that would
   let the delete through (Task 2)
2. `LastModifiedTime` as an SDK sends it (an HTTP date or ISO 8601), against an object stored with milliseconds: equal
   at whole seconds (Task 1, 2)
3. A large conditional PUT refused early: its body is cancelled unread, and nothing is in the in-flight tree (Task 4)
4. The same key twice in one DeleteObjects, once with a false condition: one result per mention, in order (Task 1)
5. A conditional PUT of a deleted key whose tombstone is still there: `If-None-Match: *` succeeds, `If-Match` is 404
   (Task 4)

---

### Task 1: L, the conditions, the in-memory backend and conformance

Library paths are under `../async-s3-server/`; `CORE` is `core/src/main/scala/io/github/aspen_ddp/asyncs3`, `KIT` is
`testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit`.

**Files:**
- Modify: `CORE/storage/StorageBackend.scala`, `CORE/storage/InMemoryBackend.scala`
- Modify: `KIT/ObjectConformance.scala`, `KIT/MultipartConformance.scala`
- Test: `core/src/test/scala/io/github/aspen_ddp/asyncs3/storage/ConditionsSuite.scala` (create)

**Interfaces:**
- Produces, in `StorageBackend.scala`:

```scala
enum WritePrecondition:
  case IfMatch(etag: String) // "*": any object
  case IfNoneMatch           // If-None-Match: *
  /** Whether a write of `key` over `existing` (None: no object) may proceed */
  def check(key: String, existing: Option[ObjectInfo]): Either[S3Error, Unit]

/** All the conditions set must hold. A delete of a missing object succeeds whatever its condition */
final case class DeleteCondition(etag: Option[String] = None, lastModified: Option[Instant] = None,
  size: Option[Long] = None):
  def check(existing: ObjectInfo): Either[S3Error, Unit]

final case class DeleteObjectRequest(bucket: String, key: String, versionId: Option[String] = None,
  condition: Option[DeleteCondition] = None)
final case class ObjectIdentifier(key: String, versionId: Option[String] = None,
  condition: Option[DeleteCondition] = None)
```

- [ ] **Step 1: Create the branch**

Run in `../async-s3-server`: `git switch -c conditional-writes`

- [ ] **Step 2: Write `ConditionsSuite`** (`AnyFunSuite`), with `info` an `ObjectInfo` of etag `"abc"`, size 3,
  `lastModified` `2026-12-06T08:09:10.123Z`

```scala
test("IfNoneMatch: proceeds over nothing, 412 over an object"):
  assert(WritePrecondition.IfNoneMatch.check("k", None) == Right(()))
  assert(WritePrecondition.IfNoneMatch.check("k", Some(info)) == Left(S3Error.PreconditionFailed("If-None-Match")))
test("IfMatch: the ETag or *, 412 for another, NoSuchKey over nothing"):
  for tag <- Seq("abc", "*") do assert(WritePrecondition.IfMatch(tag).check("k", Some(info)) == Right(()))
  assert(WritePrecondition.IfMatch("x").check("k", Some(info)) == Left(S3Error.PreconditionFailed("If-Match")))
  for tag <- Seq("abc", "*") do assert(WritePrecondition.IfMatch(tag).check("k", None) == Left(S3Error.NoSuchKey("k")))
test("DeleteCondition: every condition set must hold; times compare at whole seconds"):
  val time = Instant.parse("2026-12-06T08:09:10Z")
  assert(DeleteCondition(Some("abc"), Some(time), Some(3)).check(info) == Right(()))
  assert(DeleteCondition(Some("*")).check(info) == Right(()))
  assert(DeleteCondition(Some("")).check(info) == Left(S3Error.PreconditionFailed("If-Match")))
  assert(DeleteCondition(lastModified = Some(time.plusSeconds(1))).check(info) ==
    Left(S3Error.PreconditionFailed("x-amz-if-match-last-modified-time")))
  assert(DeleteCondition(Some("abc"), size = Some(4)).check(info) ==
    Left(S3Error.PreconditionFailed("x-amz-if-match-size")))
```

- [ ] **Step 3: Run it to see it fail**

Run: `sbt 'core/testOnly *ConditionsSuite'`
Expected: does not compile, `check` and `DeleteCondition` undefined

- [ ] **Step 4: Implement the interface above** in `StorageBackend.scala`. Check order: etag, time, size. Rewrite the
  scaladoc of `PutObjectRequest`, `CompleteUploadRequest`, the delete requests and `StorageBackend` as the contract of
  the spec's Behaviour section, dropping "Phase 2" for these fields

- [ ] **Step 5: Run it to see it pass** (same command; expected: 3 tests pass)

- [ ] **Step 6: Write the conformance tests.** In `ObjectConformance`: remove the `putObject` line and the `body`
  assertion from "later-phase object fields are NotImplemented...", and rename it "a versionId is NotImplemented". Add a
  helper `conditional(bucket, key, bytes, p: WritePrecondition): Future[ObjectInfo]` beside `putBytes`. New tests, each
  asserting what its name says and that a refused write leaves the object's bytes as they were:
  - `"If-None-Match: * stores a new key and fails PreconditionFailed over an object"`
  - `"If-Match replaces the object it names, or any with *, and fails PreconditionFailed over another"`
  - `"If-Match of a missing key fails NoSuchKey, and so does one of a deleted key; If-None-Match then succeeds"`
  - `"a PUT whose condition is false cancels its body unread"`: a `RecordingStream` with `digests = Future.never`;
    `reads == 0 && cancelled`
  - `"of 8 concurrent If-None-Match: * PUTs of one key exactly one succeeds"`: distinct bodies; the other 7 fail
    `PreconditionFailed`; the stored bytes are the winner's
  - `"of 8 concurrent If-Match PUTs on one ETag exactly one succeeds"`: likewise, with distinct bodies
  - `"a conditional delete deletes on a match and fails PreconditionFailed otherwise"`: once per condition (etag, `*`,
    lastModified from `headObject` truncated to seconds, size)
  - `"a conditional delete of a missing key succeeds"`
  - `"deleteObjects judges each identifier's own condition"`: `a` with a true one, `b` with a false one, `c` with
    none, `missing` with a false one: results `Right, Left(PreconditionFailed), Right, Right`, each paired with the
    identifier sent; only `b` remains
  - `"deleteObjects of one key twice, once with a false condition, answers both mentions in order"`: the identifier
    with the false condition (size 99) may answer `PreconditionFailed` or, if the other went first, success; the other
    succeeds; the key is gone

  In `MultipartConformance`, replace "a completion with a precondition is NotImplemented" with:
  - `"a completion with If-None-Match: * over an object fails PreconditionFailed and leaves the upload usable"`: then
    `listParts` still lists the part and the same completion without the condition succeeds
  - `"a completion with If-Match: true, false, and of a missing key"`: success; `PreconditionFailed`; `NoSuchKey`
  - `"a conditional completion repeated after it succeeded answers the object"`: `IfNoneMatch`, the same request twice,
    equal answers

- [ ] **Step 7: Run them to see them fail**

Run: `sbt test`
Expected: the new conformance tests fail in the in-memory backend's suite with `NotImplemented` or a wrong success

- [ ] **Step 8: Implement in `InMemoryBackend`.** `putObject` checks in the first `locked` block (after the bucket is
  found) and again in `commit`; `completeMultipartUpload` checks after `Multipart.complete` succeeds, before storing;
  both deletes check an existing object before removing it. Remove the three "Conditional writes" refusals

- [ ] **Step 9: Run `sbt test`.** Expected: all pass, except that `ObjectOperationsSuite`'s "later-phase PUT and DELETE
  headers..." and `MultipartOperationsSuite`'s "If-None-Match on completion is NotImplemented" now fail for the PUT and
  Complete conditions. Move those conditions out of the first test and delete the second (Task 2 adds their
  replacements); all pass

- [ ] **Step 10: Commit** `git commit -am "Conditional writes and deletes: the backend contract, in memory, and conformance"`
  (with `git add` of the new suite)

### Task 2: L, the conditions over HTTP

**Files:**
- Create: `CORE/s3/DeleteConditions.scala`
- Modify: `CORE/s3/ObjectHeaders.scala` (`writePrecondition`), `CORE/s3/ObjectOperations.scala` (`deleteObject`),
  `CORE/s3/DeleteObjectsOperation.scala` (`Entry`, `parse`, `identify`), `CORE/s3/Preconditions.scala` (`parseDate(v)`
  becomes `private[s3]`)
- Test: `ObjectOperationsSuite`, `DeleteObjectsOperationSuite`, `MultipartOperationsSuite` in
  `core/src/test/scala/io/github/aspen_ddp/asyncs3/s3/`

**Interfaces:**
- Consumes: Task 1's types
- Produces:

```scala
/** The conditions of a delete, from DeleteObject's headers or an `Object` of a DeleteObjects body */
private[s3] object DeleteConditions:
  /** InvalidArgument for a time or size that does not parse */
  def fromHeaders(headers: Headers): Either[S3Error, Option[DeleteCondition]]
  /** MalformedXML for a time or size that does not parse, or an element given twice */
  def fromXml(obj: XmlElement): Either[S3Error, Option[DeleteCondition]]
```

- [ ] **Step 1: Write the failing tests.**

  `ObjectOperationsSuite`:
  - `"conditional PUTs: 200, 412 and 404 as S3 answers them"`: `If-None-Match: *` on a new key 200, again 412 with code
    `PreconditionFailed`; `If-Match` with the quoted ETag 200, unquoted 200, `*` 200, `"abc"` 412; on a missing key 404
    `NoSuchKey`. After each refusal GET returns the old body
  - `"If-None-Match with an ETag on a PUT is NotImplemented; with If-Match it is InvalidRequest"`: 501, and 400 for
    `If-Match: "a"` with `If-None-Match: *`; nothing stored; the body cancelled
  - `"conditional DELETEs: 204 and 412; 204 for a missing key"`: once per header, both outcomes; the time given as
    `Sun, 06 Dec 2026 08:09:10 GMT` (the suite's `LastModified`) and as `2026-12-06T08:09:10Z`
  - `"a DELETE condition that does not parse is InvalidArgument and deletes nothing"`: time `yesterday`, sizes `x` and
    `-1`: 400

  `DeleteObjectsOperationSuite`, replacing "conditional deletes are NotImplemented and delete nothing":
  - `"each object's conditions are judged on their own"`: keys `a` (`<ETag>` its quoted ETag), `b` (`<Size>9</Size>`),
    `c` (`<LastModifiedTime>2026-12-06T08:09:10.000Z</LastModifiedTime>`), `d` (the same time as an HTTP date): `Deleted`
    for a, c, d; `Error` with code `PreconditionFailed` for b; only b exists
  - `"an empty ETag is a condition that is false"`: `<ETag></ETag>`: `PreconditionFailed`, the key exists
  - `"a condition that does not parse is MalformedXML and deletes nothing"`: `<Size>x</Size>`,
    `<LastModifiedTime>x</LastModifiedTime>`, `<ETag>a</ETag><ETag>b</ETag>`, each on the second of two objects: 400, both
    keys exist
  - `"1000 objects with every condition are within the element limit"`: 1000 `Object`s of Key, VersionId `null`, ETag,
    LastModifiedTime, Size on missing keys: 200, 1000 `Deleted`

  `MultipartOperationsSuite`:
  - `"a completion's condition: 412 over an object, the upload stays; 200 once it holds"`

- [ ] **Step 2: Run them to see them fail**

Run: `sbt 'core/testOnly *ObjectOperationsSuite *DeleteObjectsOperationSuite *MultipartOperationsSuite'`
Expected: the new tests fail (501 for deletes; 200 for both headers together)

- [ ] **Step 3: Implement.** Times: `Preconditions.parseDate`, else `Instant.parse` (after trim). Sizes: a
  non-negative Long (after trim). ETags: trimmed and unquoted with `Preconditions.unquote`, never dropped when empty.
  `writePrecondition`: `If-Match` with any `If-None-Match` is `InvalidRequest("If-Match and If-None-Match cannot be
  combined on a write")`, before the `*` check. `identify` passes the condition into the `ObjectIdentifier`

- [ ] **Step 4: Run `sbt test`.** Expected: all pass

- [ ] **Step 5: Commit** `git commit -am "Conditional PUT, Complete, DeleteObject and DeleteObjects over HTTP"` (with the
  new file), then `sbt publishLocal`

### Task 3: L, the Phase 2 pass list, smoke test and docs

**Files:**
- Create: `scripts/s3-tests/phase2-pass-list.txt`
- Modify: `scripts/s3-tests/report.py`, `scripts/s3-tests/test_report.py`, `scripts/s3-tests/run.sh`,
  `scripts/smoke/smoke_boto3.py`, `CLAUDE.md`, `README.md`, `Backlog.txt`

**Interfaces:**
- Produces: `report.py --pass-list FILE` may be repeated; the lists are one set for every check, and `--update` adds new
  passes to the last one given. `run.sh` passes both lists; `S3TESTS_PASS_LIST`, when set, replaces both

- [ ] **Step 1: Write the failing tests** in `test_report.py`:
  - `test_several_pass_lists_are_one_set`: a regression of either list is reported and exits 1; a test on either is not
    "newly passing"; an exception on either is accepted
  - `test_update_adds_to_the_last_pass_list_only`: the first file's bytes unchanged, and no test on both

- [ ] **Step 2: Run** `python3 -I -m unittest discover -s scripts/s3-tests -p 'test_*.py'`. Expected: the two fail

- [ ] **Step 3: Implement** (`argparse` `action="append"`), then run the same command. Expected: all pass

- [ ] **Step 4: Fill `phase2-pass-list.txt`**, sorted, each prefixed `s3tests/functional/test_s3.py::`:

```
test_atomic_conditional_write_1mb
test_atomic_dual_conditional_write_1mb
test_delete_object_if_match
test_delete_object_if_match_last_modified_time
test_delete_object_if_match_size
test_delete_objects_if_match
test_delete_objects_if_match_last_modified_time
test_delete_objects_if_match_size
test_put_object_ifmatch_failed
test_put_object_ifmatch_good
test_put_object_ifmatch_nonexisted_failed
test_put_object_ifmatch_overwrite_existed_good
test_put_object_ifnonmatch_nonexisted_good
test_put_object_ifnonmatch_overwrite_existed_failed
```

- [ ] **Step 5: Run `scripts/s3-tests/run.sh`** (needs `uv`). Expected: `regressions: 0`. Failing as the spec expects:
  `test_put_object_ifnonmatch_{good,failed}`, `test_put_object_if_match`, `test_multipart_put_object_if_match`. Any other
  conditional test of an unversioned bucket that fails is a bug to fix here, not a line to drop

- [ ] **Step 6: Extend `smoke_boto3.py`**, before the final deletes: `put_object(Key="cond", IfNoneMatch="*")` succeeds,
  again raises `ClientError` with status 412; `delete_object(Key="cond", IfMatch='"bad"')` raises 412, and with its ETag
  succeeds. Run `scripts/smoke/boto3.sh`. Expected: `PASS boto3`

- [ ] **Step 7: Docs.** `CLAUDE.md` and `README.md`: both pass lists, `DeleteConditions`, conditions as supported.
  `Backlog.txt`: remove the two conditional entries from the Phase 2 roadmap; add to "Decided" that `If-None-Match` with an
  ETag on a write stays `NotImplemented` (AWS documents only `*`), naming the four tests that fail for it

- [ ] **Step 8: Commit** `git add -A scripts CLAUDE.md README.md Backlog.txt && git commit -m "s3-tests: a Phase 2 pass list, with conditional writes"`

### Task 4: A, conditional PUTs

`MAIN` is `src/main/scala/io/github/aspen_ddp/amoebas3`, `TEST` is `src/test/scala/io/github/aspen_ddp/amoebas3`.

**Files:**
- Modify: `MAIN/objects/ObjectStore.scala`, and the `stageEntry` call in `MAIN/uploads/Uploads.scala`
- Test: `TEST/objects/ObjectStoreSuite.scala`, `TEST/objects/LargeObjectSuite.scala`,
  `TEST/objects/ObjectStoreLaggingSuite.scala`

**Interfaces:**
- Consumes: L's `WritePrecondition.check`, `DeleteCondition`, published
- Produces, in `ObjectStore`:

```scala
// companion
/** A write's precondition is false on settled state. `error` is what the request answers unless its caller knows better */
private[amoebas3] final case class ConditionFailed(error: S3Error) extends Exception(error.getMessage)

/** As today, with the object's key as a string; `precondition` is judged on the value the entry replaces */
private[amoebas3] def stageEntry(name: String, record: BucketRecord, key: String, value: Value,
                                 precondition: Option[WritePrecondition] = None)
                                (using tx: Transaction): Future[Option[ValueState]]

/** Fails ConditionFailed if `precondition` is false now, from a settled read; no read without one */
private[amoebas3] def checkEarly(name: String, record: BucketRecord, key: String,
                                 precondition: Option[WritePrecondition]): Future[Unit]
```

- [ ] **Step 1: Make A compile against the new library.** In `deleteMany`, collect versions with `ids.flatMap(_.versionId).headOption`.
  Until Task 6, `delete` and `deleteMany` fail `NotImplemented("Conditional deletes are not implemented")` for a condition, before
  deleting anything. Run `sbt Test/compile`. Expected: compiles

- [ ] **Step 2: Write the failing tests.** All `audited`.

  `ObjectStoreSuite`: turn "a precondition is NotImplemented" into "a versionId is NotImplemented" (its GET and HEAD
  parts), and add:
  - `"a conditional PUT over an entry, a tombstone and an absent key"`: the write rows of the spec's table, for
    `IfNoneMatch`, `IfMatch(etag)`, `IfMatch("*")`, `IfMatch("bad")`; the tombstone made by `store.delete`
  - `"a PUT refused early cancels its body unread and writes nothing"`: `stored` and `queued` unchanged
  - `"a condition that turns false between the early check and the commit fails, and nothing is written"`: a body gated
    on a promise (as in "a PUT whose bucket was deleted while it read its body"); meanwhile another PUT stores the
    key: `IfNoneMatch` answers 412; and with a delete meanwhile, `IfMatch(etag)` answers `NoSuchKey`
  - `"a stale leaf read showing no key does not fail If-Match"`: override `indexWrite` to answer `None` for its first
    call on a held key: the PUT succeeds, after one retry
  - `"a winning If-None-Match: * confirms nothing at its commit"`: `confirmHeld` counted, as the suite's existing count
    test does: 0 calls
  - `"a conditional PUT reported Unknown though it committed answers success"`: `nextCommitReportedUnknown`, for both
    conditions
  - `"a conditional PUT that fails Unknown without committing is judged again"`: `putPrepared` fails its first call with
    `TransactionOutcomeUnknown`, having first let another PUT store the key: `IfNoneMatch`'s recognition finds another
    writer's entry: `InternalError`. Without the other PUT: success
  - `"16 If-None-Match: * PUTs through 4 gateways: one succeeds, 15 fail PreconditionFailed"`: four `Gateway.start`s of
    one service, each with its own `BucketRegistry` and `ObjectStore`; stop them all in teardown. The same with
    `IfMatch` on one ETag and distinct bodies. Unlucky losers may not answer `InternalError` here: nothing is
    reported Unknown

  `LargeObjectSuite`:
  - `"a large PUT refused early cancels its body unread and stages nothing"`: no in-flight entry at its write id
  - `"a large PUT whose condition turns false at its commit cleans up"`: the other PUT runs in `inIndexWrite`, once;
    assert with the suite's `cleanedUp`; answers 412; the other object survives
  - `"a large conditional PUT reported Unknown at its commit answers success, though overwritten since"`: as the
    unconditional test of that name, with `IfNoneMatch`
  - `"4 large If-None-Match: * PUTs of one key: one succeeds"`: the losers fail `PreconditionFailed`

  `ObjectStoreLaggingSuite`:
  - `"a conditional PUT under an undecided first PUT waits, then judges it"`: `undecided(...)` holds a PUT of `key`; an
    `IfNoneMatch` PUT is not complete after 200 ms; after `release()` it fails `PreconditionFailed`
  - `"If-None-Match: * under an undecided delete waits, then succeeds"`

- [ ] **Step 3: Run them to see them fail**

Run: `sbt 'testOnly *ObjectStoreSuite *LargeObjectSuite *ObjectStoreLaggingSuite'`
Expected: the new tests fail with `NotImplemented`

- [ ] **Step 4: Implement `stageEntry`'s condition.** After `indexWrite`:
  - it reports a held key: `confirmHeld` as today (a revision mismatch is `KeyNotAtRevision`), then `check` on the
    confirmed value
  - it reports none: if `check(key, None)` is `Left`, `confirmHeld` must also find none, and then that error is the
    answer; if it finds a value, `KeyNotAtRevision(key, its revision)`

  An object for `check` is `IndexEntries.info` of an entry; a tombstone is `None`. A failure goes through
  `tx.abortAndThrow(ConditionFailed(error))`. Add no read when there is no condition

- [ ] **Step 5: Implement the PUT paths.** `put` calls `checkEarly` once the record is read, before the segment size and
  the body, in place of the refusal; both `stageEntry` calls (small PUT, `IndexTarget`) pass `request.precondition`. `put`
  as a whole maps `ConditionFailed(e)` to `e`. `ConditionFailed` needs no case in `onFailure` or `WriteRetries`: both end
  the request on what they do not know, and `Staging` then runs its failure transaction. Update the scaladoc of `put`,
  `stageEntry` and `IndexTarget`

- [ ] **Step 6: Run `sbt test`.** Expected: all pass but, in `AspenConformanceSuite`, the conditional completion and
  conditional delete tests (`NotImplemented`), which Tasks 5 and 6 build

- [ ] **Step 7: Commit** `git commit -am "Conditional PUT: judged early on a settled read, and at commit on the value replaced"`

### Task 5: A, conditional Complete

**Files:**
- Modify: `MAIN/uploads/Uploads.scala` (`complete`, `commitComplete`)
- Test: `TEST/uploads/CompleteSuite.scala`

**Interfaces:**
- Consumes: Task 4's `ConditionFailed`, `stageEntry(..., precondition)`, `checkEarly`
- Produces: nothing new for later tasks

- [ ] **Step 1: Write the failing tests** in `CompleteSuite`, all `audited`, replacing "a precondition fails
  NotImplemented". "One segment" is one part of 100 bytes; "assembled" is parts of `MiB5` and 1000 bytes:
  - `"a Complete whose condition is false fails, its upload left usable"`: 412 and `NoSuchKey`, one segment and
    assembled; the upload is `Live`, its part records unchanged, no `Assembly` was started; then the same Complete
    without the condition succeeds
  - `"a condition that turns false during the assembly fails 412, frees the tree and leaves the upload usable"`: the
    other PUT runs in an `indexWrite` override, once; one `FreeTree` queued, no part's segment freed
  - `"a Complete overtaken at its read by its own repeat answers the object"`: `completeRead` runs the same request
    through a second `Uploads` (without the seam) on its first call; `IfNoneMatch`, and `IfMatch` on the ETag of an
    object put before; one segment and assembled; both answers equal
  - `"a Complete overtaken between its uploads write and its index write answers the object"`: likewise, from an
    `indexWrite` override of the first `Uploads`' `ObjectStore`
  - `"a conditional Complete reported Unknown though it committed answers the object"`: one segment and assembled
  - `"4 conditional Completes of different uploads of one key: one succeeds, 3 fail PreconditionFailed"`: `IfNoneMatch`,
    distinct contents, the three uploads still `Live`

- [ ] **Step 2: Run them to see them fail**

Run: `sbt 'testOnly *CompleteSuite'`
Expected: the new tests fail with `NotImplemented`

- [ ] **Step 3: Implement.** In `attempt`, replace the refusal: after `completeRead()`, `objects.checkEarly`, then the layout as
  today; `commitComplete` passes `r.precondition` to `stageEntry`. Around the whole of that, for the early check, the
  one-transaction commit and the assembly alike, a `ConditionFailed(e)` is answered by a settled read of the upload
  record:
  - `Live` at `read.uploadRevision`: fail with `e`
  - otherwise: `attempt()` again, as for `AssemblyLost`

  An upload that `readCompletion` finds gone still goes to `retriedAnswer`, before any condition. Update `complete`'s
  scaladoc (a step for the condition, and why the upload is read again)

- [ ] **Step 4: Run `sbt test`.** Expected: all pass but `AspenConformanceSuite`'s conditional delete tests

- [ ] **Step 5: Commit** `git commit -am "Conditional Complete: a false condition is answered only while the upload is live"`

### Task 6: A, conditional deletes

**Files:**
- Modify: `MAIN/objects/ObjectStore.scala` (`delete`, `stillHeld`, `deleteMany`)
- Test: `TEST/objects/ObjectStoreSuite.scala` (and its override of `stillHeld`, about line 775)

**Interfaces:**
- Produces, replacing `stillHeld`:

```scala
// companion
enum DeleteRecognition:
  case NotCommitted // the entry required is still there
  case Gone         // a tombstone or an absent key
  case Replaced     // another entry: the delete may or may not have committed before it

private[objects] def recognisedDelete(name: String, record: BucketRecord, key: String,
                                      required: ObjectRevision): Future[DeleteRecognition]
```

- [ ] **Step 1: Write the failing tests**, all `audited`:
  - `"a conditional delete: a match deletes, a mismatch fails PreconditionFailed and writes nothing, a missing key or a
    tombstone succeeds"`: each of the three conditions and `*`; `queued` unchanged after a mismatch
  - `"a conditional delete racing an overwrite is judged on what it finds"`: an `indexWrite` override lets a PUT replace the
    entry first, once: `PreconditionFailed`, and the new object stays
  - `"a conditional delete reported Unknown: committed answers success; its key since replaced fails InternalError; the
    same without a condition succeeds"`: the replacement made in a `recognisedDelete` override
  - `"deleteMany passes each identifier's condition"`: one true, one false, in order

- [ ] **Step 2: Run them to see them fail**

Run: `sbt 'testOnly *ObjectStoreSuite'`
Expected: the new tests fail with `NotImplemented`

- [ ] **Step 3: Implement.** `attempt` checks `request.condition` on `IndexEntries.info` of the entry its settled read
  returned, before `tombstone`, and fails with the error. After an unknown outcome: `NotCommitted` tries again; `Gone`
  succeeds; `Replaced` succeeds without a condition and fails `InternalError` with one. `deleteMany` passes
  `ids(i).condition` on. Remove Task 4's refusals; update the scaladoc

- [ ] **Step 4: Run `sbt test`.** Expected: all pass, `AspenConformanceSuite` included

- [ ] **Step 5: Commit** `git commit -am "Conditional DeleteObject and DeleteObjects"`

### Task 7: A, real hosts and docs

**Files:**
- Modify: `scripts/s3-tests.sh` (its comments), `README.md`, `CLAUDE.md`, `Todo.txt`,
  `docs/superpowers/specs/2026-12-22-conditional-writes-design.md` (status)

- [ ] **Step 1: Publish and rebuild.** `sbt publishLocal` in `../async-s3-server`, then `sbt test` here. Expected: all pass

- [ ] **Step 2: Run `scripts/s3-tests.sh`.** Expected: exit 0, `regressions: 0` over both pass lists. A failure is a bug to
  fix, not an exception to add

- [ ] **Step 3: Run `scripts/smoke.sh boto3`.** Expected: `PASS boto3`

- [ ] **Step 4: Docs.** `CLAUDE.md`: the `objects` and `uploads` rows of the layout table (where conditions are judged),
  and "Phase 1 pass list" becomes the library's pass lists there, in `README.md` and in `s3-tests.sh`. `README.md`'s status
  lists conditional writes and deletes. Remove item 1 from `Todo.txt`; its rule "started by item 1" now names
  `phase2-pass-list.txt`. The spec's status: implemented

- [ ] **Step 5: Commit** `git commit -am "Conditional writes: validated on real hosts; docs; Todo item 1 done"`
