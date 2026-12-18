# A4 Large Objects Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** PutObject and GetObject of objects larger than one segment (up to 5 GiB), staged across transactions into segments whose tree is rooted in a root object of their own, streamed with at most two segments buffered per request.

**Architecture:** A large PUT runs a start transaction (segment 0, the tree, the root object, the in-flight entry), one staging transaction per middle segment, and a commit (last segment, index entry, removal of the root object's Staging key, in-flight tombstone). A new `Staging` class in `objects` holds those steps and their retries; `ObjectStore.put` dispatches to it by size. GET of a tree streams segment by segment through a new `SegmentStream`. Failures after the start tombstone the in-flight entry and queue the root object for freeing.

**Tech Stack:** Scala 3.7.3, Aspen 0.6-SNAPSHOT (`DataObjectTKVL`, `KVObjectRootManager`, `Root.create`, `readRange`), async-s3-server 0.1-SNAPSHOT, ScalaPB, ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-17-a4-large-objects-design.md`, on A1 (`2026-12-17-a1-aspen-backend-design.md`, as amended for A4), A2 and A3. Read them, `CLAUDE.md` and its required Aspen guides (Aspen's root `CLAUDE.md`, `client/CLAUDE.md`, `client/tkvl/CLAUDE.md`) before Task 1.

## Global Constraints

- Work on `main`; commit per task, ending the message with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`; never push
- Public Aspen API only (`AspenBoundarySuite`); quiet syntax; Futures on `client.clientContext`; lines at most 120 characters
- Every transaction pinned or `replaySafe`; `PinAudit.unpinned` empty in every suite that writes (`audited`). The only `replaySafe` A4 adds is on the start's in-flight insert, with A3's text: `"tombstones: a key is absent only after its replay window closed"`. The commit needs none: it is pinned by the Staging key's delete
- Every read of metadata is settled (record, index entry, root object, segment tree, in-flight entry); segment reads are ordinary
- Large means `length > segmentSize(record)`; `n = ceil(length / segmentSize)`; segments `0 .. n-2` are full, from the bucket's data allocator; segment `n-1` holds `length - (n-1) * segmentSize` bytes, from `FinalSegmentAllocator` (`SameAllocator` over the data allocator)
- One segment per transaction; at most two segments buffered per request (one in a transaction or being served, one read ahead)
- Root object: a KV object from the bucket's index allocator, keys `TreeKey = Key(1)` (encoded `Root`, `TreeKind.DataObjects`, `ByteArrayKeyOrdering`) and `StagingKey = Key(2)` (a `StagingState`, present only until the commit). Tree keys: the segment's byte offset as 8 bytes big-endian; values: the encoded `DataObjectPointer`. Tree nodes from the bucket's index allocator
- In-flight entries: key the write id's 16 bytes, in `gateway.inFlight`; removed only through tombstones
- Due times: in-flight and index tombstone purges `IndexEntries.TombstonePurgeDelay` (60 s) after; replaced or deleted data `dataGracePeriod` after; a failed upload's FreeObject at once
- All of one transaction's cleanup entries go through one `prepareQueueAll`
- Persisted formats only in `src/main/protobuf/amoebas3.proto`; never renumber; `IndexValue.ObjectEntry` fields 11 to 19 stay free for A6
- Errors: as A3; a commit whose outcome cannot be established `ServiceUnavailable`; a body shorter or longer than `length` `IncompleteBody`

## Review Focus

- A body that ends exactly on a segment boundary, and one a byte short of it: `n` and the last segment's size are right, and a body one byte short of `length` fails `IncompleteBody` after the start, cleaning up. Tests in Tasks 2 and 4
- A body whose buffers straddle segment boundaries arbitrarily (1-byte buffers, buffers larger than a segment): the segments cut at exact offsets. Test in Task 2 (a body yielding 7-byte and `3 * segmentSize + 5`-byte buffers)
- A client that disconnects mid-GET of a large object: `cancel()` stops reading further segments and nothing keeps reading. Test in Task 3
- Two large PUTs of one key racing: both succeed, GET serves one whole object (never a mix), and the loser's root object is queued once as FreeObject. Test in Task 2
- A large PUT into a bucket deleted mid-body: `NoSuchBucket` or `OperationAborted`, the in-flight entry a tombstone, FreeObject queued. Test in Task 4

---

### Task 1: Formats

**Files:**
- Modify: `src/main/protobuf/amoebas3.proto`, `src/main/scala/io/github/aspen_ddp/amoebas3/objects/IndexEntries.scala`
- Create: `src/main/scala/io/github/aspen_ddp/amoebas3/objects/RootObjects.scala`, `src/main/scala/io/github/aspen_ddp/amoebas3/gateway/InFlightEntries.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/objects/IndexEntriesSuite.scala`, `objects/RootObjectsSuite.scala` (plain `AnyFunSuite`)

**Interfaces:**
- Produces proto: `IndexValue.ObjectEntry.data` gains `TreeData tree = 10` with `message TreeData { bytes root_object = 1; int32 segment_size = 2; bool uniform = 3; }`; `message StagingState { string bucket = 1; bytes creation_id = 2; string key = 3; bytes write_id = 4; bytes gateway_id = 5; int64 started_millis = 6; }`; `message InFlightEntry { message ObjectUpload { bytes root_object = 1; } message Tombstone { int64 finished_millis = 1; bool committed = 2; } oneof value { ObjectUpload object = 1; Tombstone tombstone = 2; } }`; `CleanupEntry` gains `FreeObject free_object = 4` (`bytes root_object = 1;`) and `PurgeInFlight purge_in_flight = 5` (`bytes gateway_id = 1; bytes write_id = 2;`)
- Produces `object RootObjects` (package `objects`): `val TreeKey: Key`; `val StagingKey: Key`; `def offsetKey(offset: Long): Key`; `def offsetOf(key: Key): Long`; `def nodeAllocator(client: AspenClient, allocator: ObjectAllocator, preferredNodeSize: Int): NodeAllocator` (`fittingNodeSize(preferred, nodeSizeLimit(allocator, TreeKind.DataObjects))`); `def tree(client: AspenClient, rootObject: KeyValueObjectPointer, readWith: Option[ObjectReader]): DataObjectTKVL` (`new DataObjectTKVL(client, new KVObjectRootManager(client, TreeKey, rootObject, TierCache.default(), readWith))`); `def parseStaging(bytes: Array[Byte]): StagingState`
- Produces in `IndexEntries`: `def tree(entry: IndexValue.ObjectEntry): Option[TreeData]`; `def dataCleanup(entry: IndexValue.ObjectEntry): Option[CleanupEntry]` (FreeData for a segment, FreeObject for a tree, None inline), replacing `ObjectStore`'s private `freeData`/`segmentOf` uses
- Produces `object InFlightEntries` (package `gateway`): `def key(writeId: UUID): Key`; `def objectUpload(rootObject: KeyValueObjectPointer): InFlightEntry`; `def tombstone(millis: Long, committed: Boolean): InFlightEntry`; `def parse(bytes: Array[Byte]): InFlightEntry` (throws `IllegalStateException` like `IndexEntries.parse`); `def purge(gatewayId: UUID, writeId: UUID): CleanupEntry`

- [ ] **Step 1: Write failing tests:** `"offsetKey sorts as the offsets do and round-trips"` (0, 1, 8 MiB, 5 GiB, `Long.MaxValue` under `ByteArrayKeyOrdering`); `"dataCleanup: none inline, FreeData for a segment, FreeObject for a tree"`; `"an entry with tree data round-trips its root object, segment size and uniform flag"`; `"InFlightEntries.parse refuses an unparsable value and one with no case"`
- [ ] **Step 2: Run** `sbt "testOnly *IndexEntriesSuite *RootObjectsSuite"` — Expected: compile FAIL
- [ ] **Step 3: Implement** the proto additions and the three objects; switch `ObjectStore`'s replaced-data and delete paths to `dataCleanup`
- [ ] **Step 4: Run** `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"Objects: formats of root objects, tree entries, in-flight entries and their cleanup"`

### Task 2: The large PUT

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebas3/objects/Staging.scala`
- Modify: `objects/ObjectStore.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/objects/LargeObjectSuite.scala` (extends `AmoebaS3Suite`, fixture as `ObjectStoreSuite`'s; its `ObjectStore` is a test subclass with `segmentSize` 8192 and `segmentTreeNodeSize` 16 KiB unless a test sets them)

**Interfaces:**
- Consumes: Task 1; A3's `BucketRegistry.prepareGuardLive`, `indexTree`, `whyGone`, `Gateway.prepareQueueAll`, `ObjectStore.indexWrite`
- Produces on `ObjectStore` (seams tests override): `def segmentSize(record: BucketRecord): Future[Int]` (now overridable, unchanged default); `private[objects] def segmentTreeNodeSize: Int = Service.TreeNodeSize`; `private[objects] def stagingCommitted(rootObject: KeyValueObjectPointer, required: ObjectRevision): Future[Boolean]` (settled read of the Staging key: `true` if absent, `false` if at `required`, `IllegalStateException` otherwise); `private[objects] def staged(offset: Long): Unit = ()` (called once each segment's transaction committed)
- Produces `private[objects] final class Staging(store: ObjectStore, gateway: Gateway, buckets: BucketRegistry, record: BucketRecord, request: PutObjectRequest, writeId: UUID, segmentSize: Int)` with `def run(): Future[ObjectInfo]`. `ObjectStore.put(request, writeId)` calls it when `request.length > segmentSize` instead of failing `NotImplemented`

- [ ] **Step 1: Write failing tests**, each `audited`, reading the stored object back by walking the root object's tree (a fixture helper `treeBytes(key): Future[Array[Byte]]`, settled reads, segments concatenated in key order) since GET of trees comes in Task 3:
  - `"objects of segment+1, 2 and 3 segments, and 2 segments + 1 byte store their bytes in that many segments"` (sizes 8193, 16384, 24576, 16385; segment counts 2, 2, 3, 3; last segment sizes 1, 8192, 8192, 1; `TreeData.segmentSize` 8192, `uniform` true; the root object has no Staging key; the in-flight entry is a tombstone with `committed = true`; one `PurgeInFlight` queued, due about 60 s after)
  - `"a body of 7-byte and 3*segment+5-byte buffers cuts at exact offsets"`
  - `"no more than two segments of the body are read ahead of the last committed segment"` (a counting body; the `staged` seam records committed bytes; at every `read()`, `read - committed <= 2 * 8192`; 10 segments)
  - `"an object of exactly one segment still takes A3's path"` (data case `segment`)
  - `"overwrites queue the replaced data: large over inline, inline over large, large over large"` (FreeObject naming the old root object, or FreeData, due `dataGracePeriod` after)
  - `"DELETE of a large object queues FreeObject and the tombstone's purge"`
  - `"two racing large PUTs of one key both succeed; the survivor reads whole and the loser's root object is queued once"`
- [ ] **Step 2: Run** `sbt "testOnly *LargeObjectSuite"` — Expected: FAIL
- [ ] **Step 3: Implement `Staging.run()`** per the design's "PUT of a large object" steps 2 to 7: read each segment with a bounded read of exactly its size from `request.body` (leftover bytes of a buffer carried into the next segment), start the next segment's read when a transaction is issued; start (`Root.create(client, ByteArrayKeyOrdering, nodes, Map(offsetKey(0) -> pointer), TreeKind.DataObjects)`, `allocateKeyValueObject(Map(TreeKey -> root, StagingKey -> staging))`, in-flight insert `requireDoesNotExist` with the `replaySafe` text); steps (`tree.set(offsetKey(o), pointer, requireDoesNotExist = true)` on `RootObjects.tree(client, rootObject, None)`); commit with `prepareGuardLive`, the last segment, the index write through `store.indexWrite`, the Staging key's delete at its revision (a `KeyValueUpdate` requiring that key's revision; the only root object write), the in-flight tombstone (`committed = true`) at its revision, and one `prepareQueueAll` of `PurgeInFlight` and the replaced entry's `dataCleanup`. Retries of every transaction as A3's `onFailure` (aborts, collisions, `InitialNodeAlreadyExists`, `KeyAlreadyExists`, `KeyNotAtRevision` retry; Unknown sets `mayHaveCommitted`); recognition is Task 4's, so here an Unknown fails the request with `InternalError` and a `// Task 4` note
- [ ] **Step 4: Run** `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"Objects: PUT of objects larger than one segment, staged into a root object's tree"`

### Task 3: GET of a large object

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebas3/objects/SegmentStream.scala`
- Modify: `objects/ObjectStore.scala` (`get`, `served`)
- Test: `objects/LargeObjectSuite.scala`, `objects/ObjectStoreSuite.scala`

**Interfaces:**
- Consumes: Tasks 1, 2
- Produces on `ObjectStore`: `private[objects] def readSegment(pointer: DataObjectPointer, offset: Int, length: Int, segmentBytes: Int): Future[ByteBuffer]` (whole read and slice when `offset == 0 && length == segmentBytes`; otherwise `client.readRange(pointer, offset, Some(length))`, falling back to a whole read and slice on `RangeReadNotSupported`; read-only buffer); used by A3's single-segment path too
- Produces `private[objects] final class SegmentStream(store: ObjectStore, tree: DataObjectTKVL, segmentSize: Int, objectSize: Long, first: Long, last: Long) extends ByteStream`: one buffer per segment from `(first / s) * s` to `(last / s) * s`, the next segment's lookup and read issued when one is handed out; `cancel()` stops further reads and fails later `read()`s with `StreamAborted`; a missing key or a segment whose size disagrees fails `read()` with `IllegalStateException`

- [ ] **Step 1: Write failing tests:**
  - `"GET of a large object: whole, partNumber 1, the first and last byte, a range inside one segment, one across a boundary, one across three segments"` (on a 5-segment + 3-byte object; bytes equal the slice)
  - `"a GET reads at most one segment ahead of its consumer"` (a counting `readSegment` override; consumer reads one buffer per 100 ms tick; issued - consumed <= 2 at all times)
  - `"a cancelled GET reads no further segments"` (cancel after the first buffer; `readSegment` count stops; `read()` then fails `StreamAborted`)
  - `"a range of a single-segment object is read with readRange"` (in `ObjectStoreSuite`: the `readSegment` override sees `offset`, `length` of the range)
  - `"a segment freed under a GET fails the stream"` (test-only delete of segment 2 after the first buffer was read: a later `read()` fails, not hangs)
- [ ] **Step 2: Run** `sbt "testOnly *LargeObjectSuite *ObjectStoreSuite"` — Expected: FAIL
- [ ] **Step 3: Implement** `SegmentStream` and the `tree` case of `served`: open `RootObjects.tree(client, rootObject, Some(client.settledReaderBy(service.readDeadline.fromNow)))` per GET; settled `get(offsetKey(k))` per segment
- [ ] **Step 4: Run** `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"Objects: GET of large objects streams segment by segment; ranges read with readRange"`

### Task 4: Retries and failure

**Files:**
- Modify: `objects/Staging.scala`
- Test: `objects/LargeObjectSuite.scala`

**Interfaces:**
- Consumes: Task 2's seams `stagingCommitted`, `staged`
- Produces in `Staging`: `private def fail(cause: Throwable): Future[Nothing]` (the failure transaction, then `Future.failed(cause)`)

- [ ] **Step 1: Write failing tests**, each `audited`, Unknown outcomes from `net.reportCommitAsUnknown` matching the transaction by what it writes (the in-flight insert for the start; a tree node for a step; the root object for the commit), after `waitForTransactionsToComplete()`:
  - `"a start reported Unknown is recognised: one root object, one in-flight entry"`; `"a staging step reported Unknown stages its segment once"`; `"a commit reported Unknown answers success and queues once"`
  - `"a commit reported Unknown whose key was overwritten before the retry answers success"` (the overwrite written from the `stagingCommitted` override before delegating)
  - `"a commit whose outcome cannot be read answers ServiceUnavailable and leaves the in-flight entry live"` (`stagingCommitted` fails `ReadTimeout`)
  - `"a body error after the start, a client cancel, a digest mismatch and a body one byte short each tombstone the in-flight entry (committed = false), queue FreeObject due at once, keep the previous object and fail with their error"` (`IncompleteBody` for the short body and a length mismatch; `StreamAborted` passes through as the body's error)
  - `"a large PUT into a bucket deleted mid-body fails NoSuchBucket; into one marked deleting, OperationAborted; both clean up"` (a body pausing after segment 1 until the test deletes or marks the bucket)
  - `"a failure transaction reported Unknown is recognised by its tombstone"`
- [ ] **Step 2: Run** `sbt "testOnly *LargeObjectSuite"` — Expected: FAIL
- [ ] **Step 3: Implement** per the design's retry bullets and "Failure": start recognition by a settled read of the in-flight entry (this write id's `ObjectUpload` -> committed, use its root object); step recognition by a settled `get(offsetKey(o))`; commit recognition through `stagingCommitted` (a failure of that read -> `ServiceUnavailable`, no failure transaction); `fail` runs after the start committed for any failure but the unrecognisable commit, cancels the body, tombstones the in-flight entry at its live revision (`committed = false`) and queues `PurgeInFlight` and `FreeObject` (due now) in one `prepareQueueAll`; its own Unknown is recognised by an in-flight tombstone with `committed = false`
- [ ] **Step 4: Run** `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"Objects: a large PUT recognises each of its commits, and cleans up after a failure"`

### Task 5: Deep trees, settled reads, conformance and HTTP

**Files:**
- Test: `objects/LargeObjectSuite.scala`, `objects/ObjectStoreLaggingSuite.scala`, `backend/AspenBackendHttpSuite.scala`

**Interfaces:**
- Consumes: Tasks 2 to 4. No production change is expected; a failure is a bug in an earlier task, fixed with a commit naming it

- [ ] **Step 1: Write tests:**
  - `"a tree split several tiers deep reads whole before and after its finalization actions land"` (`segmentSize` 4096 bytes + 1 so objects stay large, `segmentTreeNodeSize` 256 bytes (about three entries a node); 300 segments; GET whole straight after the PUT, then after `waitForTransactionsToComplete()`; the root object's `Root.tier >= 2` at the end)
  - In `ObjectStoreLaggingSuite`: `"a GET under an undecided commit of a large overwrite waits and serves the new object"`
  - In `AspenBackendHttpSuite`: `"a PUT of 2 segments + 1 byte with an aws-chunked signed body, and ranged GETs across its boundaries"` (real 8 MiB segments; ETag the MD5; `Range: bytes=8388600-8388615` equals the slice)
  - `AspenConformanceSuite` runs unchanged
- [ ] **Step 2: Run** `sbt test` — Expected: all pass (if not, debug and fix the cause in the owning task's code)
- [ ] **Step 3: Commit** `"Objects: deep segment trees, settled reads and large objects over HTTP"`

### Task 6: Documentation

**Files:**
- Modify: `CLAUDE.md` (Layout table: `objects` row now "objects of any size: inline, one segment, or a tree of segments in a root object", adding `Staging`, `SegmentStream`, `RootObjects`; `gateway` row: `InFlightEntries`, the cleanup queue's `FreeObject` and `PurgeInFlight`), the A2 design's `RootField` note that A4 adds no field (segment trees use root objects)

- [ ] **Step 1: Edit** both files
- [ ] **Step 2: Run** `sbt test` and `awk 'length>120' $(git ls-files '*.scala')` — Expected: all pass; no output
- [ ] **Step 3: Commit** `"Docs: large objects, root objects and in-flight entries"`
