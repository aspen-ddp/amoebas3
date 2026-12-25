# Shared Root Objects and CopyObject Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** CopyObject for every object up to 5 GiB, sharing the data of objects that have a root object.

**Architecture:** The root object gains a count, the layout and the part table pointer. A copy raises the count and guards its source's index entry; `FreeObject` lowers it, or frees the data at 1. The library (L) parses the protocol; this repository (A) implements the copy.

**Tech Stack:** Scala 3, sbt, ScalaTest, ScalaPB, Aspen; bash and Python for smoke tests.

**Spec:** `docs/superpowers/specs/2026-12-25-copy-object-design.md`

## Global Constraints

- Work on `main` in both repositories; never push. End commits with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- Every transaction has a pin and updates each object at most once. New suites run under `PinAudit`
- Aspen's own refcounts of root objects and segments stay at 1. No segment belongs to two root objects
- No extra read or write in the request path of a DELETE, or of an overwriting PUT or Complete
- Formats change in place, with no migration. No type's UUID changes
- `sbt test` passes at the end of every task, in each repository the task touched
- Paths: `A` = `src/main/scala/io/github/aspen_ddp/amoebas3`, `AT` = the same under `src/test`; `CORE` = `../async-s3-server/core/src/main/scala/io/github/aspen_ddp/asyncs3`, `CT` = the same under `src/test`; `KIT` = the testkit's package directory

## Review Focus

1. Source keys holding a space, `+`, `%`, `?` or non-ASCII text: the right object is copied (Task 4)
2. A copy sent with a non-empty body: the body is ignored and the connection stays usable (Task 4)
3. A zero-byte object, copied elsewhere and onto itself: works like any other (Tasks 5, 6)
4. A target key holding a recent tombstone: the copy succeeds, and the old tombstone's purge does not remove it (Task 6)
5. A target bucket being deleted: `OperationAborted`, and the source's count is unchanged (Task 6)

---

### Task 1: A, the root object holds what copies share

**Files:** modify `src/main/protobuf/amoebas3.proto`, `A/objects/{RootObjects,IndexEntries,StagedRoot,Staging,ObjectStore}.scala`, `A/uploads/{Assembly,Uploads}.scala`; test `AT/objects/{RootObjectsSuite,IndexEntriesSuite,LargeObjectSuite}.scala`, `AT/uploads/CompleteSuite.scala`

**Produces:**
- Proto: `RootCount { int64 count = 1; }`, `RootLayout { int32 segment_size = 1; bool uniform = 2; }`. In `ObjectEntry`, field 10 becomes `bytes root_object`, field 12 `optional Checksum part_checksum`. `TreeData` goes
- `RootObjects.CountKey = Key(3)`, `LayoutKey = Key(4)`, `PartTableKey = Key(5)`
- `RootObjects.initial(root: Root, staging: StagingState, segmentSize: Int, uniform: Boolean): Map[Key, Value]`, with count 1; used by the starts of both `Staging` and `Assembly`
- `final case class RootInfo(count: Long, countRevision: ObjectRevision, segmentSize: Int, uniform: Boolean, partTable: Option[DataObjectPointer])` and `RootObjects.read(client, rootObject, reader: ObjectReader): Future[RootInfo]`. A missing or unparsable count or layout, or a count below 1, is `IllegalStateException`
- `StagedRoot.Staged[T](result: T, cleanups: List[(CleanupEntry, Long)], partTable: Option[DataObjectPointer] = None)`, returned by `commit`'s `stage`. A part table joins the commit's one root object update, beside the Staging key's delete

- [ ] Write failing tests: a large PUT's root reads `RootInfo(1, _, segmentSize, true, None)`; an assembled object's root has its part table and `uniform`; each damaged value fails; a one-part multipart object up to 8 MiB allocates no part table, and `partNumber=1` returns its checksum
- [ ] Run `sbt 'testOnly *RootObjectsSuite *IndexEntriesSuite *CompleteSuite *LargeObjectSuite'`; expect failures
- [ ] Implement. `served` and `partOf` in `ObjectStore` read `RootInfo` settled, before the first segment. `dataCleanup` queues only `FreeObject` for a root and `FreeData` for a segment
- [ ] Run `sbt test`; a freed multipart object leaks its part table until Task 2, so assert that table's free there, not here
- [ ] Commit "Root objects hold the count, layout and part table"

### Task 2: A, FreeObject drops one reference

**Files:** modify `A/cleanup/CleanupHandlers.scala`; test `AT/cleanup/FreeObjectSuite.scala` (create), `AT/cleanup/{CleanupEndToEndSuite,FreeBucketSuite}.scala`

**Consumes:** `RootObjects.read`, `RootInfo`. **Produces:** `CleanupHandlers.freeObject(rootObject: KeyValueObjectPointer, finish: Finish): Future[Unit]`; `freeRooted` stays for `FreeTree` only

- [ ] Write failing tests, setting the count directly: count 3 becomes 2 and the queue entry goes, with all data readable; count 1 frees segments, nodes, root and part table; two entries at count 2 free the data once; a root proven deleted ends the entry; a missing count keeps it; a collision on the count keeps it and the next pass finishes; a free interrupted after the tree, and before the last transaction, finishes when run again; under `Finish.Nested`, count 2 is left at 2 and logged as an error
- [ ] Run `sbt 'testOnly *FreeObjectSuite'`; expect failures
- [ ] Implement. Above 1: one transaction writes the count under `KeyRevision(CountKey, countRevision)` and calls `prepareFinish`. At 1: `freeTree`, then `Frees.prepareFree` of root and part table in the last transaction
- [ ] Run `sbt test`; commit "FreeObject drops one reference, and frees the data with the last"

### Task 3: A, bucket deletion settles completed uploads

This closes the data-loss hole, and must land before copying exists.

**Files:** modify the proto, `A/uploads/{UploadRecords,Uploads}.scala`, `A/cleanup/CleanupHandlers.scala`, `A/gateway/Gateway.scala`, `A/bucket/BucketDeletionTask.scala`; test `AT/uploads/{UploadRecordsSuite,UploadsSuite,CompleteSuite}.scala`, `AT/cleanup/FreeUploadRemainderSuite.scala`, `AT/bucket/BucketDeletionSuite.scala`

**Produces:**
- Proto: `UploadRecord.Ended.taken` (`bytes`, 4); `FreeUploadRemainder.upload_key` (5) and `end_id` (6)
- `UploadRecords.ended(endId, millis, completed, taken: Set[Int] = Set.empty)`; `UploadRecords.remainder(bucket, record, id, taken, uploadKey: Key, endId: UUID)`
- `Finish.Remove(q: QueueEntry, queue: List[(CleanupEntry, Long)] = Nil)`: `prepareFinish` deletes `q` and inserts `queue` in one `prepareUpdates`, since both change the queue's tree. `Gateway` exposes the inserts `prepareQueueAll` builds, for this
- `BucketDeletionTask.steps = Array(inspect, settleUploads, finish)`

- [ ] Write failing tests: after Complete and after Abort, no purge is queued until the remainder ends, then one is due 60 s later; an `Ended` record is never purged while its part records exist
- [ ] Write the failing deletion test, for one-segment and staged parts, listed and unlisted: complete, run no cleanup, delete the object and the bucket. Before `FreeBucket` runs, no part record of the upload is left, the taken segments still exist and the untaken ones are freed. Repeat with the step interrupted and resumed, and with the remainder running during it
- [ ] Run those suites; expect failures
- [ ] Implement `settleUploads`: only for outcome `Empty`, page settled over the upload records (`UploadKeys.keyPrefix(empty)` to `UploadsEnd`), and for each `Ended` with `completed`, call `freeParts(..., takenParts(e.taken), Finish.Nested, walk)`. The step's own transaction writes only its step key
- [ ] Correct the comments on `freeBucketDelay` and `freeBucket` that rely on the object being deleted first
- [ ] Run `sbt test`; commit "Bucket deletion settles completed uploads before the bucket goes"

### Task 4: L, CopyObject over HTTP

**Files:** create `CORE/s3/CopyOperation.scala`; modify `CORE/s3/{Router,S3Handler,Preconditions}.scala`; test `CT/s3/CopyOperationSuite.scala` (create), `CT/s3/{RouterSuite,PreconditionsSuite}.scala`

**Produces:** `Operation.CopyObject`; `CopyOperation(backend).copyObject(request, context): Future[HttpResponse]`; `CopyOperation.parseSource(header: String): Either[S3Error, CopySource]`; `Preconditions.checkCopySource(headers, info): Either[S3Error, Unit]`

- [ ] Write failing tests for each row of the spec's Behaviour table and each refusal. `parseSource`: `/b/k`, `b/k`, `b/a%20b`, `b/a+b` (stays `+`), `b/a%3Fb?versionId=null`; `b`, `b/`, `b/%zz` and `b/k?versionId=x` are `InvalidArgument`. All four source conditions fail 412, never 304. A source of 5 GiB passes and one byte more is `InvalidRequest`. Add a request with a body, followed by another on the same connection, in the netty suite
- [ ] Run `sbt 'testOnly *CopyOperationSuite *RouterSuite *PreconditionsSuite'` in L; expect failures
- [ ] Implement. `selectSource` runs conditions, then size, then `x-amz-checksum-algorithm`. The reply is `CopyObjectResult` with `LastModified`, `ETag`, the checksum element and `ChecksumType`
- [ ] Run `sbt test` in L; commit "CopyObject over HTTP"

### Task 5: L, in-memory copy, conformance and scripts

**Files:** modify `CORE/storage/{StorageBackend,InMemoryBackend}.scala`, `KIT/StorageBackendConformance.scala`, `scripts/s3-tests/phase2-pass-list.txt`, `scripts/smoke/{s3fs.sh,smoke_boto3.py}`, `README.md`, `CLAUDE.md`, `Backlog.txt`; create `KIT/CopyConformance.scala`

- [ ] Write `CopyConformance`: sizes 0, 3 bytes, 1 MiB, 16 MiB, and multipart of one and of three parts; within a bucket and across two; COPY and REPLACE; onto itself; ETag, checksum and parts count kept, with `partNumber` GETs; source deleted first and copy deleted first; missing source bucket and key; `selectSource` failing; target `IfMatch` and `IfNoneMatch`
- [ ] Run it; expect `NotImplemented` failures. Implement `InMemoryBackend.copyObject` under its lock and state the contract in `StorageBackend`'s scaladoc; expect passes
- [ ] Add the spec's s3-tests to the pass list; add rename, chmod and touch of a small and a 12 MiB file to `s3fs.sh`, and a copy to `smoke_boto3.py`
- [ ] Run `scripts/s3-tests/run.sh`, `scripts/smoke/s3fs.sh` and `scripts/smoke/boto3.sh`; expect exit 0
- [ ] Update L's docs, run `sbt test publishLocal`; commit "CopyObject: in-memory backend, conformance, s3-tests, smoke"

A's conformance suite fails on copies from here until Task 6 ends.

### Task 6: A, copyObject

**Files:** modify `A/objects/ObjectStore.scala`, `A/backend/AspenBackend.scala`; create `A/objects/ObjectCopy.scala`; test `AT/objects/ObjectCopySuite.scala` (create)

**Consumes:** `RootObjects.read`, `CopyObjectRequest`, `stageEntry`, `recognisedPut`, `dataCleanupOf`. **Produces:** `ObjectStore.copy(request: CopyObjectRequest): Future[ObjectInfo]`, over `ObjectCopy(store, gateway, buckets).run(request, writeId: UUID)`; test seams `ObjectStore.copyRead()` (after the source's read) and `copyPrepared()` (before the commit); retry site `"object.copy"`

- [ ] Write failing tests for every line of the spec's A testing list, each checking the count and the Aspen objects left once cleanup has drained; add Review Focus 3 to 5. For the bucket deletion case, copy a multipart object to another bucket, delete the source and its bucket with no remainder run, drain, then read the copy whole
- [ ] Run `sbt 'testOnly *ObjectCopySuite'`; expect failures
- [ ] Implement one attempt, in this order: settled read of the source entry and `selectSource`; read the segment or `RootInfo` if needed; then in the transaction `prepareGuardLive(target)`, `stageEntry`, the count's write under its revision, `prepareGuardKeys` on the source's index entry (after `stageEntry`, as both may touch one node), and the replaced data's cleanup
- [ ] Onto itself: reuse the entry's data, write no count, queue no cleanup, and abort with `KeyNotAtRevision` if `stageEntry` reports another revision than the source's
- [ ] Retry as `ObjectStore.write` does, sharing its loop by extracting it if the copy needs no special case in it. Each attempt reads the source again. Only an absent target of a rootless copy is marked `replaySafe`
- [ ] Run `sbt test`, conformance included; commit "CopyObject, sharing root objects"

### Task 7: real hosts and docs

**Files:** modify `Todo.txt`, `CLAUDE.md`, `README.md`, the spec's status

- [ ] Run `scripts/s3-tests.sh`, `scripts/smoke.sh s3fs` and `scripts/smoke.sh boto3`; expect exit 0, with nothing added to `exceptions.txt`
- [ ] Remove item 2 from `Todo.txt`; update `CLAUDE.md`'s `objects`, `uploads`, `cleanup`, `bucket` and `backend` rows; mark the spec implemented
- [ ] Run `sbt test` in both repositories; commit "CopyObject: validated on real hosts; docs; Todo item 2 done"

## Before starting

Save this plan as `docs/superpowers/plans/2026-12-25-copy-object.md` and commit it.

**How to run it:** I recommend subagent-driven, with a fresh implementer and a fresh reviewer per task: Tasks 2, 3 and 6 decide when data is freed, and a mistake there loses data. The cheaper alternative is that I do every task in this session, with one review at the end.
