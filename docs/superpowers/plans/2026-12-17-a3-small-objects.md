# A3 Small Objects Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** PutObject, GetObject, HeadObject, DeleteObject and DeleteObjects for objects of up to one segment on Aspen, plus a time bound on DeleteBucket, with the library's `ObjectConformance` passing against `AspenBackend`.

**Architecture:** A new `objects` package (index entry format, `ObjectStore`, `FinalSegmentAllocator`) over A2's bucket registry, bucket guard and gateway cleanup queue; `AspenBackend` delegates the object operations to it. DeleteBucket gains a paged emptiness scan, a bounded wait, a per-gateway map of running deletions and a memory of recent ones.

**Tech Stack:** Scala 3.7.3, Aspen 0.6-SNAPSHOT (TKVL, SimpleTaskExecutor, SteppedDurableTask), async-s3-server 0.1-SNAPSHOT, ScalaPB, Scaffeine, ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-17-a3-small-objects-design.md`, built on A1 (`2026-12-17-a1-aspen-backend-design.md`) and A2 (`2026-12-17-a2-registries-buckets-design.md`). Read all three and `CLAUDE.md`'s required Aspen guides before Task 1.

## Global Constraints

- Work on `main`; commit per task, ending the message with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`; never push
- Public Aspen API only (`AspenBoundarySuite`); quiet syntax; Futures on `client.clientContext`; lines at most 120 characters
- Every transaction pinned or `replaySafe` with an argument from the design; `PinAudit.unpinned` empty in every suite that writes
- The only `replaySafe` A3 adds is on a PUT of an absent key: `tx.replaySafe("tombstones: a key is absent only after its replay window closed")`
- Every metadata read (bucket record, state object, index entry) is settled (`settledReaderBy(readDeadline.fromNow)`); segment reads are ordinary reads
- Inline limit 4096 bytes (0 to 4096 inline, 4097 and up in a segment); segment size `min(dataAllocator.maxObjectSize.getOrElse(8 MiB), 8 MiB)` with `8 MiB = 8 * 1024 * 1024`
- Defaults: `TombstonePurgeDelay` 60 s; `GatewayConfig.dataGracePeriod` 15 minutes; `deleteBucketWait` 30 s; `deletedBucketMemory` 5 minutes; DeleteObjects concurrency 16; emptiness scan page 1000 keys
- Index keys are the object key's UTF-8 bytes; the index tree's ordering is `ByteArrayKeyOrdering` (A2)
- A write's cleanup entries all go into the gateway's queue through one `prepareUpdates` call (one update per object per transaction)
- Persisted formats only in `src/main/protobuf/amoebas3.proto`; never renumber existing fields
- Error answers: no bucket `NoSuchBucket`; absent or tombstoned key `NoSuchKey`; bucket deleting `OperationAborted`; settled read past its deadline `ServiceUnavailable`; unrecognisable retry `InternalError`; request field of a later phase (`precondition`, `versionId`) or a PUT longer than one segment `NotImplemented`

## Review Focus

- Object keys with non-ASCII UTF-8 and bytes that sort differently from UTF-16 (`"é"`, `"\uFFFD"`, `"𝄞"`): stored and read back under their UTF-8 bytes. Test in Task 2 (`"pütöbject/𝄞"` round-trips through PUT, GET, DELETE)
- Range requests at the inline/segment boundaries: a GET of byte 4095 of a 4096-byte object and of the last byte of a segment-sized object serves exactly that byte. Test in Task 2
- Two PUTs of the same new key racing on one gateway: both answer success, a later GET serves one of the two, and exactly one entry (the loser's segment, if any) is queued for free data. Test in Task 2
- DeleteObjects naming the same key many times and keys of a missing bucket: one result per mention, in order; a missing bucket fails the whole call. Covered by `ObjectConformance` (Task 3) plus a test of 50 mentions of one key in Task 3
- DeleteBucket retried while its own deletion is scanning tens of thousands of tombstones: no `ReadTimeout`, answered within `deleteBucketWait` with 503 or the result. Test in Task 5 (3000 tombstones, page 1000, a short wait)

---

### Task 1: Formats, index entries and configuration

**Files:**
- Modify: `src/main/protobuf/amoebas3.proto`, `src/main/scala/io/github/aspen_ddp/amoebas3/gateway/GatewayConfig.scala`, `gateway/Gateway.scala`
- Create: `src/main/scala/io/github/aspen_ddp/amoebas3/objects/IndexEntries.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/objects/IndexEntriesSuite.scala` (plain `AnyFunSuite`, no Aspen system)

**Interfaces:**
- Produces proto: `IndexValue.ObjectEntry { int64 size = 1; bytes md5 = 2; Checksum checksum = 3; Metadata metadata = 4; int64 last_modified_millis = 5; string owner = 6; bytes write_id = 7; oneof data { bytes inline = 8; bytes segment = 9; } }` with fields 10 to 19 left free for A4/A6; `Checksum { string algorithm = 1; bytes digest = 2; bool composite = 3; }` (algorithm by the library's `ChecksumAlgorithm` name); `Metadata` holding the six optional content headers and `repeated UserMeta user` (`name`, `value`); `IndexValue.Tombstone` gains `bytes delete_id = 2`; `CleanupEntry` gains `PurgeTombstone purge_tombstone = 2` (`string bucket = 1; bytes creation_id = 2; bytes key = 3; bytes delete_id = 4;`) and `FreeData free_data = 3` (`repeated bytes segments = 1;`)
- Produces `object IndexEntries` (package `objects`): `val InlineLimit = 4096`; `val MaxSegmentSize = 8 * 1024 * 1024`; `val TombstonePurgeDelay: FiniteDuration = 60.seconds`; `def indexKey(key: String): Key`; `def objectEntry(key: String, size: Long, digests: BodyDigests, owner: String, metadata: ObjectMetadata, writeId: UUID, lastModifiedMillis: Long, data: IndexValue.ObjectEntry.Data): IndexValue.ObjectEntry`; `def info(key: String, entry: IndexValue.ObjectEntry): ObjectInfo`; `def tombstone(deleteId: UUID, millis: Long): IndexValue`; `def parse(bytes: Array[Byte]): IndexValue` (throws `IllegalStateException` for an unparsable value or one with no case set); `def writeId(entry: IndexValue.ObjectEntry): UUID`; `def segment(entry): Option[DataObjectPointer]`
- Produces `GatewayConfig` parameters (appended, defaults as Global Constraints): `dataGracePeriod`, `deleteBucketWait`, `deletedBucketMemory`, documented in its scaladoc
- Produces on `Gateway`: `def prepareQueueAll(entries: List[(CleanupEntry, Long)])(using Transaction): Future[Unit]` (one `prepareUpdates` of all inserts; `prepareQueue` becomes `prepareQueueAll(List(entry -> due))`)

- [ ] **Step 1: Write failing tests:** `"an entry round-trips to the ObjectInfo it was made from"` (size, `etag == digests.md5Hex`, owner, metadata incl. two user pairs in order, last-modified ms, a CRC32 checksum as `Checksum(CRC32, base64, FullObject)`); `"an entry without a checksum has none"`; `"indexKey is the key's UTF-8 bytes"` (`"pütöbject/𝄞"`); `"parse refuses bytes that are not an IndexValue, and an IndexValue with no case"`
- [ ] **Step 2: Run** `sbt "testOnly *IndexEntriesSuite"` — Expected: compile FAIL
- [ ] **Step 3: Implement** the proto additions, `IndexEntries`, the three `GatewayConfig` fields and `prepareQueueAll`
- [ ] **Step 4: Run** `sbt test` — Expected: all pass (A2's suites unchanged)
- [ ] **Step 5: Commit** `"Objects: index entry format, cleanup entries for tombstones and data, gateway settings"`

### Task 2: PUT, GET and HEAD

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebas3/objects/FinalSegmentAllocator.scala`, `objects/ObjectStore.scala`
- Modify: `bucket/BucketRegistry.scala` (`whyGone`), `backend/AspenBackend.scala` (put, get, head)
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/objects/ObjectStoreSuite.scala` (extends `AmoebaS3Suite`; a fresh service, gateway and bucket per test, as `AspenBucketConformanceSuite` builds them)

**Interfaces:**
- Consumes: Task 1's `IndexEntries`, `prepareQueueAll`, `GatewayConfig.dataGracePeriod`; A2's `BucketRegistry.get`, `prepareGuardLive`, `indexTree(name, record, settled)`
- Produces `trait FinalSegmentAllocator { def allocatorFor(bytes: Int): Future[ObjectAllocator] }` and `final class SameAllocator(allocator: ObjectAllocator) extends FinalSegmentAllocator`
- Produces `class ObjectStore(gateway: Gateway, buckets: BucketRegistry)`: `def put(request: PutObjectRequest): Future[ObjectInfo]`; `private[objects] def put(request: PutObjectRequest, writeId: UUID): Future[ObjectInfo]`; `def get(request: GetObjectRequest): Future[ObjectData]`; `def head(request: HeadObjectRequest): Future[ObjectInfo]`; `def segmentSize(record: BucketRecord): Future[Int]`; `private[objects] def recognisedPut(name: String, record: BucketRecord, key: String, writeId: UUID, required: Option[ObjectRevision]): Future[PutRecognition]` with `enum PutRecognition { case Committed(info: ObjectInfo); case NotCommitted; case Unknowable }` (`required`: the revision the attempt required, `None` for an absent key)
- Produces on `BucketRegistry`: `def whyGone(name: String, creationId: UUID): Future[S3Error]` (settled re-read: no record or another creation id -> `NoSuchBucket`; `deleting` -> `OperationAborted`; otherwise `InternalError`)

- [ ] **Step 1: Write failing tests**, each wrapped in `audited`:
  - `"objects of 0, 4096 and 4097 bytes and of the segment size round-trip; the first two are inline"` (bytes equal; `etag` is the MD5; the index entry's `data` case checked through `indexTree(...).get`)
  - `"a PUT of the segment size + 1 is NotImplemented, cancels its body and writes nothing"` (a `RecordingStream`-style body: `cancelled` true)
  - `"ranges: byte 4095 of a 4096-byte object, the last byte and a middle range of a segment object"`; `"partNumber 1 is the whole object, 2 is InvalidPart; a range outside the object is InvalidRange"`; `"a zero-length object with partNumber 1 is InvalidRange"`
  - `"an overwrite replaces bytes and metadata; segment over inline and inline over segment queue free data only for a replaced segment"` (scan `gateway.cleanupQueue()`: one `FreeData` naming the old segment, due at least `dataGracePeriod` after the PUT)
  - `"a PUT over a tombstone replaces it at once"` (tombstone written with a test-only insert of `IndexEntries.tombstone`)
  - `"GET and HEAD of an absent key and of a tombstone are NoSuchKey; of a missing bucket NoSuchBucket"`
  - `"a precondition is NotImplemented"`; `"a PUT whose digests fail or disagree with its length commits nothing"`
  - `"a key with non-ASCII UTF-8 round-trips"` (`"pütöbject/𝄞"`)
  - `"two racing PUTs of one new key both succeed and one survives"` (4097-byte bodies; exactly one `FreeData`)
  - `"a PUT into a bucket being deleted fails OperationAborted"` (mark set with `Buckets.prepareSetState` as `BucketDeletionSuite` does)
  - `"a PUT whose bucket was deleted while it read its body fails NoSuchBucket"` (a body whose `read()` completes only after the test deletes the bucket)
  - `"a new-key PUT reported Unknown commits once"` and `"an overwrite reported Unknown commits once"` (`net.reportCommitAsUnknown`, waiting for the network to settle first, as `AccessKeysSuite.nextCommitReportedUnknown`; one entry, the PUT's own write id; the overwrite queues exactly one `FreeData`)
  - `"recognisedPut: own write id Committed, the required state NotCommitted, another writer's entry Unknowable"`; `"a put whose retry finds another writer's entry fails InternalError"` (through `put(request, writeId)` after pre-writing another entry, as `BucketDeletionSuite`'s own-mark test drives its seam)
- [ ] **Step 2: Run** `sbt "testOnly *ObjectStoreSuite"` — Expected: compile FAIL
- [ ] **Step 3: Implement** per the design's PUT, GET and HEAD. PUT: refusals cancel the body; `ByteStream.readAll(body, length)` then `digests` (length mismatch -> `IncompleteBody`); `client.transact` under `StopRetrying.collisionRetry()`, on `mayHaveCommitted` calling `recognisedPut` (`NotCommitted` -> attempt again, `Unknowable` -> `InternalError`); in the attempt: `prepareGuardLive`, settled `get` of the index key, segment by `allocateDataObject(DataBuffer(bytes))` from `SameAllocator(bucket data allocator)`, `prepareUpdates(List(TKVLInsert(..., requiredRevision = Some(rev))))` or `requireDoesNotExist = true` plus the Global Constraints' `replaySafe`, and `prepareQueueAll` of a replaced segment's `FreeData`. A `HostEntryGone` failure is replaced by `whyGone`. GET of a segment: `client.read(pointer)`, slice, `asReadOnlyBuffer`
- [ ] **Step 4: Wire** `AspenBackend.putObject`, `getObject`, `headObject` to an `ObjectStore` built in the backend's constructors; run `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"Objects: PUT, GET and HEAD of objects up to one segment, inline up to 4 KiB"`

### Task 3: DELETE, DeleteObjects and the object conformance suite

**Files:**
- Modify: `objects/ObjectStore.scala`, `backend/AspenBackend.scala`
- Rename: `src/test/scala/io/github/aspen_ddp/amoebas3/backend/AspenBucketConformanceSuite.scala` -> `AspenConformanceSuite.scala`, mixing in `BucketConformance with ObjectConformance`
- Test: `objects/ObjectStoreSuite.scala`

**Interfaces:**
- Produces on `ObjectStore`: `def delete(request: DeleteObjectRequest): Future[DeleteResult]`; `private[objects] def delete(request: DeleteObjectRequest, deleteId: UUID): Future[DeleteResult]`; `def deleteMany(request: DeleteObjectsRequest): Future[Vector[(ObjectIdentifier, Either[S3Error, DeleteResult])]]`; `val DeleteConcurrency = 16` in its companion

- [ ] **Step 1: Write failing tests**, each `audited`:
  - `"DELETE of an inline object writes a tombstone and queues its purge only"` (`PurgeTombstone` with bucket, creation id, key, the tombstone's `delete_id`; due at least 60 s after); `"DELETE of a segment object also queues its FreeData"`
  - `"DELETE of an absent key, a tombstone, or with no bucket"`: success, success writing nothing (no new queue entry), `NoSuchBucket`; `"a versionId is NotImplemented"`
  - `"a DELETE reported Unknown succeeds and queues once"`; `"a DELETE whose retry finds another request's live entry succeeds"` (through `delete(request, deleteId)` with a pre-written entry)
  - `"a bucket holding only tombstones deletes"` (PUT then DELETE, then `deleteBucket`)
  - `"deleteMany answers 50 mentions of one key with 50 successes, in order"`; `"deleteMany with a versionId deletes nothing"`
- [ ] **Step 2: Run** `sbt "testOnly *ObjectStoreSuite"` — Expected: compile FAIL
- [ ] **Step 3: Implement** per the design's DELETE and DeleteObjects; retry after unknown outcome: a tombstone, an absent key or another request's live entry is success. `deleteMany` checks every `versionId` and the bucket before deleting, then runs `delete` per identifier at most `DeleteConcurrency` at once, a per-key `S3Error` as that key's `Left` (others through `AspenBackend.toS3Error`)
- [ ] **Step 4: Wire** `deleteObject` and `deleteObjects`; rename the conformance suite; run `sbt test` — Expected: all pass, `ObjectConformance`'s tests among them
- [ ] **Step 5: Commit** `"Objects: DELETE with tombstones, DeleteObjects; the object conformance suite against AspenBackend"`

### Task 4: Settled reads under a writer, and over HTTP

**Files:**
- Test: `objects/ObjectStoreLaggingSuite.scala` (`AmoebaS3Suite with LaggingStores`, `testHostOptions.copy(clientStatusCache = true)`, as `AspenBackendHttpSuite`), `backend/AspenBackendHttpSuite.scala`

**Interfaces:**
- Consumes: Tasks 2 and 3 only. No production change is expected; a failure here is a bug in Task 2's or 3's code, fixed there with a commit naming it

- [ ] **Step 1: Write tests:** `"a GET under an undecided overwrite waits and serves the new object"` (`undecided(change)` on the PUT's index node write, release, GET answers the new bytes); `"a HEAD under an undecided PUT past the read deadline is ServiceUnavailable"` (gateway `readDeadline` 300 ms); in `AspenBackendHttpSuite` replace the 501 test with `"PUT, GET and DELETE of an object over SigV4"` (200 with the ETag header; GET body equal; DELETE 204; GET 404 `NoSuchKey`)
- [ ] **Step 2: Run** `sbt "testOnly *ObjectStoreLaggingSuite *AspenBackendHttpSuite"` — Expected: PASS (if not, debug and fix the cause)
- [ ] **Step 3: Commit** `"Objects: settled reads under an undecided writer; objects over HTTP"`

### Task 5: DeleteBucket's bound

**Files:**
- Modify: `gateway/Gateway.scala`, `bucket/BucketRegistry.scala`, `bucket/BucketDeletionTask.scala`
- Test: `bucket/BucketDeletionSuite.scala`

**Interfaces:**
- Produces on `Gateway`: `private[amoebas3] def deletionRunning(requestId: UUID): Option[Future[Option[AnyRef]]]`; `private[amoebas3] def trackDeletion(requestId: UUID, completion: Future[Option[AnyRef]]): Unit` (removes itself on completion); `private[amoebas3] def rememberDeleted(name: String): Unit`; `private[amoebas3] def recentlyDeleted(name: String): Boolean` (Scaffeine, `expireAfterWrite(config.deletedBucketMemory)`, the gateway's `Ticker` injectable as `AspenCredentialProvider` does); `private[amoebas3] def within[T](f: Future[T], limit: FiniteDuration): Future[T]` (fails `S3Error.ServiceUnavailable()` after `limit`, leaving `f` running; a timer owned by the gateway, cancelled on `stop()`)
- Produces in `BucketDeletionTask`: `val ScanPage = 1000`; the task calls `gateway.trackDeletion` when created (enrolled or resumed), and `gateway.rememberDeleted(name)` when its outcome is `Empty` or `Gone`

- [ ] **Step 1: Write failing tests:**
  - `"a deletion slower than deleteBucketWait answers ServiceUnavailable and still finishes"` (`deleteBucketWait` 200 ms; the inspect step held by an undecided write on the index, or a test seam delaying the task; after release, the record is gone)
  - `"a retry while the deletion runs here waits on it and gets its result"` (both success and `BucketNotEmpty`)
  - `"a retry after the deletion finished answers success; after deletedBucketMemory, NoSuchBucket"` (advance the injected ticker)
  - `"a mark of a task not running here answers OperationAborted"` (mark with an id the gateway does not track); keep A2's own-mark test, which still answers `ServiceUnavailable`
  - `"the emptiness scan crosses pages of tombstones"` (3000 tombstones by test-only inserts, one live entry after them -> `BucketNotEmpty`; without it -> success; with `readDeadline` short enough that one unpaged scan would fail, if the fixture's timing allows; otherwise assert pages via a scan counter seam)
- [ ] **Step 2: Run** `sbt "testOnly *BucketDeletionSuite"` — Expected: FAIL
- [ ] **Step 3: Implement** per the design's "DeleteBucket's bound": `delete` waits through `gateway.within(completion, config.deleteBucketWait)`; finding no record, answers success if `recentlyDeleted(name)`; finding `deleting(id)` with `deletionRunning(id)` defined, waits on it the same way; the inspect step pages with `foreachFrom(lastKey, ..., stopWhen = found || seen >= ScanPage)` on a freshly built settled index tree per page, `lastKey` excluded on the next page
- [ ] **Step 4: Run** `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"DeleteBucket: bounded wait, a retry joins the running deletion or finds it done; paged emptiness scan"`

### Task 6: Documentation

**Files:**
- Modify: `CLAUDE.md` (Layout table: `objects` row), `Backlog.txt` if anything was found, the A2 design's "Carried to later chunks" (mark the HostEntryGone mapping and DeleteBucket bound as done in A3)

- [ ] **Step 1: Edit** the three files
- [ ] **Step 2: Run** `sbt test` and `awk 'length>120' $(git ls-files '*.scala')` — Expected: all pass; no output
- [ ] **Step 3: Commit** `"Docs: the objects package; A2's carried items closed by A3"`
