# A6 Multipart Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The six multipart operations on `AspenBackend` (Create, UploadPart, Complete, Abort, ListParts,
ListMultipartUploads), with parts written once into segments and Complete linking them into the object without
copying data; multipart objects (uniform or not) readable whole, by range and by `partNumber`.

**Architecture:** A new `uploads` package keeps upload and part records in each bucket's uploads tree (two key
spaces). A part of up to one segment is one transaction whose record names its segment; a larger part runs A4's
`Staging`, generalised over what its commit writes. Complete validates with the library's `Multipart.complete`,
builds the object's tree in a new root object (`Assembly`) unless the object is empty or one single-segment part,
and commits the index entry, a part table, the upload record's tombstone and a `FreeUploadRemainder` entry in one
transaction. GET learns non-uniform trees and multipart `partNumber`.

**Tech Stack:** Scala 3.7.3, Aspen 0.6-SNAPSHOT (`TieredKeyValueList.prepareUpdates` with `requireAtRevision` and
`guardAtRevision`, `DataObjectTKVL`, `KVObjectRootManager`), async-s3-server 0.1-SNAPSHOT (`Multipart`,
`Listing.Pager`, testkit `MultipartConformance`), ScalaPB, ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-18-a6-multipart-design.md`, on A1 to A5 in the same directory. Read it,
`CLAUDE.md` and its required Aspen guides (Aspen's root `CLAUDE.md`, `client/CLAUDE.md`, `client/tkvl/CLAUDE.md`)
before Task 1. `objects/Staging.scala` and `objects/ObjectStore.scala` are the patterns every write here follows.

## Global Constraints

- Work on `main`; commit per task, the message ending `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`;
  never push
- Public Aspen API only; quiet syntax; Futures on `client.clientContext`; lines at most 120 characters
- Every transaction pinned or `replaySafe`; `PinAudit.unpinned` empty in every suite that writes (`audited`).
  `replaySafe` texts: upload record and in-flight inserts and the index insert of an absent key reuse
  `"tombstones: a key is absent only after its replay window closed"`; a new part record (single-segment path)
  uses `"part records: removed only after their upload ended, which the upload record's guard excludes"`
- Every read of metadata settled (bucket record, upload and part records, index entries, root objects, trees);
  segment and part table reads ordinary
- Every transaction's retry follows `Staging.retried` / `ObjectStore.write`: aborts, `KeyNotAtRevision`,
  `InitialNodeAlreadyExists`, `StaleWritePath` retry; `TransactionOutcomeUnknown` (and `KeyAlreadyExists` on an
  insert of a key only this request writes) recognise first
- Upload ids: 32 lowercase hex of a version-7 UUID; anything else `NoSuchUpload`
- Uploads tree keys: upload record `0x01 || esc(key UTF-8) || 0x00 0x00 || uploadId(16)` (`esc`: each `0x00` →
  `0x00 0xFF`); part record `0x02 || uploadId(16) || partNumber (4 bytes big-endian)`
- Parts are never inline: 0 bytes no data, up to `segmentSize` one segment (`FinalSegmentAllocator`), larger staged
- Due times: tombstone purges (index, uploads, in-flight) `IndexEntries.TombstonePurgeDelay` after; replaced data
  (objects and parts) `dataGracePeriod` after; `FreeUploadRemainder`, a failed assembly's `FreeTree` and a failed
  part's `FreeObject` at once. One `prepareQueueAll` per transaction
- Persisted formats only in `src/main/protobuf/amoebas3.proto`; never renumber; `ObjectEntry` uses 11
  (`parts_count`) and 12 (`part_table`)
- Precondition on Complete: `NotImplemented`; Complete's and UploadPart's S3 rules come from `Multipart` only

## Review Focus

- An object key containing `0x00` or a key that is a prefix of another (`a` and `a/b`, `a` and `a\u0000`):
  upload records sort by key then id, and a delimiter listing groups them right. Test in Task 1 (`UploadKeys`) and
  Task 8
- A part number re-uploaded while Complete assembles: Complete fails `InvalidPart`, the object is unchanged, the
  assembly's tree is queued as `FreeTree` and no part segment is queued. Test in Task 6
- Two Completes of one upload at once (a client retry while the first runs): both answer the same object, only one
  commit, the loser's assembly freed. Test in Task 6
- UploadPart of an upload completed or aborted while its body streamed: `NoSuchUpload`, a staged part cleaned up
  (FreeObject), a single-segment part's segment never referenced (the transaction did not commit). Test in Task 3
  and Task 4
- A ranged GET of a non-uniform object starting exactly at a segment boundary, at a part boundary, and in the last
  byte: right bytes. Test in Task 7

---

### Task 1: Library pager and formats

**Files:**
- Modify (async-s3-server): `core/src/main/scala/io/github/aspen_ddp/asyncs3/storage/Listing.scala` (`Pager` doc:
  a key may be offered again, each offer counted, `after` skipping every offer of keys `<= after`),
  `core/src/test/scala/io/github/aspen_ddp/asyncs3/storage/ListingSuite.scala`
- Modify: `src/main/protobuf/amoebas3.proto`, `objects/IndexEntries.scala`, `gateway/InFlightEntries.scala`
- Create: `src/main/scala/io/github/aspen_ddp/amoebas3/uploads/UploadKeys.scala`, `uploads/UploadRecords.scala`,
  `uploads/PartTables.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/uploads/UploadKeysSuite.scala`, `uploads/UploadRecordsSuite.scala`,
  `objects/IndexEntriesSuite.scala` (plain `AnyFunSuite`)

**Interfaces:**
- Produces proto: `UploadRecord { message Live { int64 initiated_millis = 1; string owner = 2; Metadata metadata = 3;
  string checksum_algorithm = 4; ChecksumKind checksum_type = 5; } message Ended { int64 ended_millis = 1; bytes
  end_id = 2; bool completed = 3; } oneof value { Live live = 1; Ended ended = 2; } }` with `enum ChecksumKind {
  CHECKSUM_KIND_UNSET = 0; FULL_OBJECT = 1; COMPOSITE = 2; }`; `PartRecord { int64 size = 1; bytes md5 = 2; optional
  Checksum checksum = 3; int64 last_modified_millis = 4; bytes write_id = 5; oneof data { bytes segment = 6; bytes
  tree = 7; } }`; `PartTable { message Part { int64 size = 1; optional Checksum checksum = 2; } repeated Part parts =
  1; }`; `ObjectEntry`: `int32 parts_count = 11; bytes part_table = 12;`; `StagingState`: `string upload_id = 7;
  int32 part_number = 8;`; `InFlightEntry.Assembly { bytes root_object = 1; }` as `value` case 3;
  `CleanupEntry.FreeTree { bytes root_object = 1; }` (case 6), `CleanupEntry.FreeUploadRemainder { string bucket = 1;
  bytes creation_id = 2; bytes upload_id = 3; bytes taken = 4; }` (case 7, `taken` a bitmap, bit `n-1` for part
  `n`); `PurgeTombstone`: `bool uploads = 5;` (false: the index tree)
- Produces `object UploadKeys`: `def newUploadId(): UUID` (v7); `def render(id: UUID): String` (32 hex);
  `def parseId(s: String): Option[UUID]`; `def uploadKey(key: String, id: UUID): Key`; `def uploadKeyParts(k: Key):
  (String, UUID)`; `def keyPrefix(prefixUtf8: Array[Byte]): Array[Byte]` (`0x01 || esc(prefix)`, no terminator: the
  start of a walk or seek); `val UploadsEnd: Key` (`0x02`); `def partKey(id: UUID, part: Int): Key`;
  `def partsStart(id: UUID): Key`; `def partsEnd(id: UUID): Key`; `def partNumberOf(k: Key): Int`
- Produces `object UploadRecords`: `def live(info: UploadInfo): UploadRecord`, `def ended(endId: UUID, millis:
  Long, completed: Boolean): UploadRecord`, `def info(key: String, id: UUID, live: UploadRecord.Live): UploadInfo`,
  `def parse(bytes: Array[Byte]): UploadRecord`, `def parsePart(bytes: Array[Byte]): PartRecord`,
  `def partInfo(number: Int, p: PartRecord): PartInfo`, `def remainder(record: BucketRecord, id: UUID, taken:
  Set[Int]): CleanupEntry`, `def purge(record: BucketRecord, key: Key, endId: UUID): CleanupEntry`; parse failures
  `IllegalStateException` as `IndexEntries.parse`
- Produces `object PartTables`: `def encode(parts: Vector[PartInfo]): Array[Byte]`, `def decode(bytes: Array[Byte]):
  Vector[(Long, Option[Checksum])]`
- Produces in `IndexEntries`: `info` gives `etag = hex(md5) + "-" + partsCount` and `partsCount = Some(n)` when
  `parts_count > 0`, the checksum's type from `composite`; `def multipartEntry(key: String, c: Completion, upload:
  UploadInfo, writeId: UUID, millis: Long, data: Data, partTable: DataObjectPointer): ObjectEntry` (md5 = the 16
  bytes of `c.etag` before `-`); `dataCleanup` now returns `List[CleanupEntry]` (adds a FreeData of the part table);
  callers adjusted

- [ ] **Step 1: Library test** in `ListingSuite`: `"a pager counts a key offered twice twice, and after skips both"`
  (keys `a`, `a`, `b`, maxKeys 2 → entries `a`, `a`, truncated; after `a` → only `b`). Run `sbt "core/testOnly
  *ListingSuite"` in `../async-s3-server` (passes already: it pins the contract); edit the doc; `sbt publishLocal`
  there; commit there `"Listing: a pager may be offered a key more than once"`
- [ ] **Step 2: Write failing tests:** `"upload keys sort by object key bytes then upload id"` (keys `a`, `a\u0000`,
  `a/b`, `ab`, `b` each with two ids; sorted under `ByteArrayKeyOrdering` equals sorted by (UTF-8, id)); `"keyPrefix
  of a prefix is a byte prefix of the upload key of every key it prefixes"` (including prefixes ending in `\u0000`);
  `"uploadKeyParts inverts uploadKey"`; `"upload ids are 32 hex, parse back, refuse 31 chars, uppercase-free garbage
  and non-hex"`; `"ids issued 2 ms apart sort in issue order"`; `"part keys sort by part number within an upload and
  stay inside partsStart..partsEnd"` (parts 1, 255, 256, 10000); `"a multipart entry's info has the -N etag,
  partsCount and a composite checksum"`; `"dataCleanup of a multipart entry frees its part table too"`; `"a remainder's
  taken bitmap round-trips parts 1 and 10000"`; `"part tables round-trip"`
- [ ] **Step 3: Run** `sbt "testOnly *UploadKeysSuite *UploadRecordsSuite *IndexEntriesSuite"` — Expected: compile
  FAIL
- [ ] **Step 4: Implement** the proto and the three objects; switch `ObjectStore` to `dataCleanup`'s list
- [ ] **Step 5: Run** `sbt test` — Expected: all pass
- [ ] **Step 6: Commit** `"Uploads: formats of upload and part records, part tables and multipart entries"`

### Task 2: Create, Abort and ListParts

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebas3/uploads/Uploads.scala`
- Modify: `backend/AspenBackend.scala` (`createMultipartUpload`, `abortMultipartUpload`, `listParts`)
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/uploads/UploadsSuite.scala` (extends `AmoebaS3Suite`, fixture as
  `LargeObjectSuite`'s: a service, a gateway, bucket `bucket-a`, a test `ObjectStore`/`Uploads` with seams)

**Interfaces:**
- Consumes: Task 1; `BucketRegistry.get`, `uploadsTree`, `prepareGuardLive`; `Gateway.prepareQueueAll`
- Produces `class Uploads(gateway: Gateway, buckets: BucketRegistry, objects: ObjectStore)` with
  `def create(r: CreateUploadRequest): Future[UploadInfo]`, `def abort(r: AbortUploadRequest): Future[Unit]`,
  `def listParts(r: ListPartsRequest): Future[ListPartsResult]`; and, for later tasks,
  `private[uploads] def liveUpload(name: String, record: BucketRecord, key: String, uploadId: String):
  Future[(UUID, UploadInfo, ObjectRevision)]` (settled; `NoSuchUpload` unless `Live`)

- [ ] **Step 1: Write failing tests** (`audited`): `"create answers a sortable id and the record holds the request's
  metadata and checksum settings"`; `"create in a missing bucket fails NoSuchBucket; in one marked deleting,
  OperationAborted"`; `"abort tombstones the record (completed = false), queues its purge and a remainder with
  nothing taken"`; `"abort of an unknown id, of an id under another key, of a malformed id, and a second abort fail
  NoSuchUpload"`; `"create and abort reported Unknown commit once"` (`net.reportCommitAsUnknown`);
  `"listParts of a fresh upload is empty and not truncated; of an aborted one NoSuchUpload"`
- [ ] **Step 2: Run** `sbt "testOnly *UploadsSuite"` — Expected: FAIL
- [ ] **Step 3: Implement** per the design's CreateMultipartUpload, AbortMultipartUpload and ListParts sections.
  `listParts` walks `partsStart(id)` .. `partsEnd(id)` with `foreachInRange`, from `partKey(id, afterPart + 1)`,
  stopping after `maxParts + 1` records
- [ ] **Step 4: Run** `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"Uploads: CreateMultipartUpload, AbortMultipartUpload and ListParts"`

### Task 3: UploadPart up to one segment

**Files:**
- Modify: `uploads/Uploads.scala`, `backend/AspenBackend.scala` (`uploadPart`)
- Test: `uploads/UploadsSuite.scala`

**Interfaces:**
- Consumes: Task 2's `liveUpload`; `ObjectStore.segmentSize`, `dataAllocator`, `readDeadline`
- Produces `def uploadPart(r: UploadPartRequest): Future[PartInfo]` (dispatching larger parts to Task 4's path,
  until then `NotImplemented`); `private[uploads] def partCommit(...)`: the shared part commit (bucket guard, part
  record write with `guardAtRevision` on the upload record, replaced part's data queued), taking the part's data and
  staged-commit extras so Task 4 reuses it inside Staging's commit

- [ ] **Step 1: Write failing tests** (`audited`, `Segment = 8192`): `"parts of 0, 1, 4096 and 8192 bytes: records
  name no segment or one of that size, ListParts lists them with md5 etags and sizes"`; `"a re-uploaded part replaces
  the record and queues the old segment after dataGracePeriod"`; `"a part of an unknown, aborted or other-key upload
  fails NoSuchUpload before reading the body"` (the body is cancelled, never read); `"a part whose upload is aborted
  while its body streams fails NoSuchUpload and commits nothing"` (a body pausing until the test aborts);
  `"a checksum of another algorithm than the upload's fails InvalidRequest"`; `"a part reported Unknown commits
  once"`; `"ten concurrent parts of one upload all commit"`; `"ListParts pages: afterPart and maxParts, truncated"`
- [ ] **Step 2: Run** `sbt "testOnly *UploadsSuite"` — Expected: FAIL
- [ ] **Step 3: Implement** per the design's UploadPart steps 1 to 5 for the single-segment path
- [ ] **Step 4: Run** `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"Uploads: UploadPart of up to one segment"`

### Task 4: Staged parts

**Files:**
- Modify: `objects/Staging.scala`, `objects/ObjectStore.scala`, `uploads/Uploads.scala`
- Test: `uploads/UploadsSuite.scala`; `objects/LargeObjectSuite.scala` must pass unchanged

**Interfaces:**
- Produces in `objects`: `trait StagingTarget[T]` with `def stagingState: StagingState` (without gateway/write id,
  which Staging fills), `def check(digests: BodyDigests): Either[S3Error, Unit]` and `def prepareCommit(live:
  BucketRecord, tree: TreeData, now: Long)(using Transaction): Future[(T, List[(CleanupEntry, Long)])]` (the
  target's writes; Staging adds the guard, last segment, Staging key delete, in-flight tombstone and the purge);
  `Staging[T](store, gateway, buckets, record, body: ByteStream, length: Long, digests: Future[BodyDigests], writeId,
  segmentSize, target: StagingTarget[T])` with `run(): Future[T]`. `ObjectStore.put` passes an index-entry target
  (today's commit body, moved); `Uploads` a part target built on `partCommit`

- [ ] **Step 1: Write failing tests** (`audited`): `"parts of segment + 1 and of 3 segments are staged: the record
  names a root object without Staging key, the in-flight entry is a committed tombstone"`; `"re-uploading a staged
  part queues FreeObject of the old root object"`; `"a staged part whose upload is completed or aborted mid-body
  fails NoSuchUpload and queues FreeObject due at once"`; `"a staged part's commit reported Unknown commits once"`;
  `"a staged part with a checksum of the wrong algorithm fails InvalidRequest and cleans up"`
- [ ] **Step 2: Run** `sbt "testOnly *UploadsSuite *LargeObjectSuite"` — Expected: FAIL
- [ ] **Step 3: Implement** the generalisation (no behaviour change for PUT) and the part target; `StagingState`
  carries `upload_id` and `part_number` for parts
- [ ] **Step 4: Run** `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"Uploads: parts larger than one segment, staged as a large PUT"`

### Task 5: Complete without assembly

**Files:**
- Modify: `uploads/Uploads.scala`, `backend/AspenBackend.scala` (`completeMultipartUpload`)
- Test: `uploads/CompleteSuite.scala` (fixture as `UploadsSuite`)

**Interfaces:**
- Produces `def complete(r: CompleteUploadRequest): Future[ObjectInfo]`, structured as: read and validate
  (steps 1 to 3), a layout `enum Layout { case Empty; case OneSegment(p: DataObjectPointer); case Assembled(tree:
  TreeData) }`, and `private[uploads] def commitComplete(..., layout: Layout, extras)` (step 5) which Task 6's
  assembly calls inside its own commit. Until Task 6, a layout needing assembly fails `NotImplemented`
- Seam: `private[uploads] def completeRead(): Unit = ()` called between the part read and the commit (tests race it)

- [ ] **Step 1: Write failing tests** (`audited`; parts at `Multipart.MinPartSize` would be 5 MiB, so the fixture's
  `Segment` is 8 MiB here and objects are one part or empty): `"an upload of one empty part completes to an empty
  object with etag -1"`; `"an upload of one single-segment part completes to an entry naming that part's segment,
  partsCount 1, a part table, and a remainder taking part 1"`; `"unlisted parts are left to the remainder"`;
  `"InvalidPart, InvalidPartOrder and a wrong x-amz-mp-object-size fail as the library says, changing nothing"`;
  `"complete over an existing object queues its data"`; `"a completion retried after it committed answers the
  object (Multipart.retried); with other parts NoSuchUpload"`; `"a complete reported Unknown commits once"`;
  `"complete after abort fails NoSuchUpload"`; `"a part committing after complete fails NoSuchUpload"`;
  `"complete into a bucket marked deleting fails OperationAborted"`; `"a precondition fails NotImplemented"`
- [ ] **Step 2: Run** `sbt "testOnly *CompleteSuite"` — Expected: FAIL
- [ ] **Step 3: Implement** per the design's CompleteMultipartUpload section; the part table allocated from the
  index allocator in the commit
- [ ] **Step 4: Run** `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"Uploads: CompleteMultipartUpload of empty and single-segment objects"`

### Task 6: Assembly

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebas3/uploads/Assembly.scala`
- Modify: `uploads/Uploads.scala`, `gateway/InFlightEntries.scala` (`assembly(rootObject)`)
- Test: `uploads/CompleteSuite.scala`, with the test `ObjectStore`'s `segmentSize` at 1 MiB: aligned parts of 5 MiB
  (five segments each), unaligned parts of 5 MiB + 1000 bytes

**Interfaces:**
- Produces `private[uploads] final class Assembly(uploads: Uploads, gateway: Gateway, record: BucketRecord,
  parts: Vector[(Long, PartRecord)], writeId: UUID, uploadId: UUID)`: `parts` are the listed parts' records with
  their object offsets; each part's segment pointers are read as the build reaches it (its `segment`, or a settled
  walk of its tree), never all held at once. `def run(commit: (KeyValueObjectPointer, TreeData) => Transaction ?=>
  Future[ObjectInfo]): Future[ObjectInfo]`: start, batched steps, then `commit` inside the assembly's commit
  transaction (which adds the Staging key delete, in-flight tombstone and purge), and A4's failure transaction
  queuing `FreeTree`. The in-flight entry is of kind `Assembly`. Seam: `private[uploads] def assemblyBatch: Int`
  (pointers per step transaction)

- [ ] **Step 1: Write failing tests** (`audited`): `"parts that are multiples of the segment size assemble into a
  uniform tree whose keys are object offsets and whose pointers are the parts' own segments"` (no new data object
  allocated beyond the tree, root object and part table); `"unaligned parts assemble into a non-uniform tree"`;
  `"a re-upload of a listed part during assembly fails InvalidPart, keeps the old object, queues FreeTree of the
  assembly and nothing of the parts"` (through `completeRead`); `"two concurrent completes of one upload answer the
  same object, one FreeTree queued"`; `"assembly start, a step and the commit reported Unknown each commit once"`;
  `"an assembly spanning several step transactions"` (`assemblyBatch` 3)
- [ ] **Step 2: Run** `sbt "testOnly *CompleteSuite"` — Expected: FAIL
- [ ] **Step 3: Implement** per the design's Assembly section
- [ ] **Step 4: Run** `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"Uploads: Complete assembles the object's tree from its parts' segments"`

### Task 7: GET of multipart objects

**Files:**
- Modify: `objects/ObjectStore.scala` (`get`, `served`), `objects/SegmentStream.scala`
- Test: `uploads/CompleteSuite.scala` (reads through `ObjectStore.get`)

**Interfaces:**
- Produces: `SegmentStream` serving non-uniform trees (a floor lookup for `first`, then the next key in order; a
  segment's length the gap to the next key, or to `objectSize`), keeping its read-ahead, cancel and failure rules;
  `get` with `partNumber` on an entry with `parts_count` reads the part table (`InvalidPart` past the count,
  `InvalidRange` for a 0-byte part) and sets `ObjectData.partChecksum`

- [ ] **Step 1: Write failing tests:** on a non-uniform object of three unaligned parts: `"GET whole, ranges from a
  segment boundary, from a part boundary, across both, and the last byte"`; `"every partNumber serves its part's bytes
  and checksum; partNumber past the count fails InvalidPart"`; `"HEAD and a listing report the -N etag and
  partsCount"`; on a uniform multipart object: `"partNumber serves its part"`; `"a cancelled GET of a non-uniform
  object reads no further segments"`
- [ ] **Step 2: Run** `sbt "testOnly *CompleteSuite"` — Expected: FAIL
- [ ] **Step 3: Implement**
- [ ] **Step 4: Run** `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"Objects: GET of multipart objects, uniform or not, whole, by range and by part"`

### Task 8: ListMultipartUploads

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebas3/uploads/UploadListing.scala`
- Modify: `uploads/Uploads.scala`, `backend/AspenBackend.scala` (`listMultipartUploads`; the class doc no longer
  names multipart as not implemented)
- Test: `uploads/UploadListingSuite.scala`

**Interfaces:**
- Consumes: `Listing.Pager[UploadInfo]`, Task 1's `UploadKeys`; follows `objects/IndexListing.page` (seek on
  `SkipGroup`, each node its own read deadline via `deadlinePerRead`, failures recorded, not thrown)
- Produces `def listUploads(r: ListUploadsRequest): Future[ListUploadsResult]`

- [ ] **Step 1: Write failing tests:** `"uploads list by key then id, ended ones skipped"`; `"several uploads of one
  key count one each towards maxUploads"`; `"afterKey alone skips every upload of that key; with afterUploadId
  resumes after that upload"`; `"prefix and delimiter give common prefixes, seeking past them"` (a walk counter as
  `listWalkStarted`); `"keys a, a\\u0000x and a/b under delimiter / group right"`; `"nextAfterUploadId is None when
  a page ends on a common prefix"`
- [ ] **Step 2: Run** `sbt "testOnly *UploadListingSuite"` — Expected: FAIL
- [ ] **Step 3: Implement** per the design's ListMultipartUploads section
- [ ] **Step 4: Run** `sbt test` — Expected: all pass
- [ ] **Step 5: Commit** `"Uploads: ListMultipartUploads over the uploads tree"`

### Task 9: Conformance, HTTP and documentation

**Files:**
- Modify: `src/test/scala/io/github/aspen_ddp/amoebas3/backend/AspenConformanceSuite.scala` (mix in
  `MultipartConformance`), `backend/AspenBackendHttpSuite.scala`, `CLAUDE.md` (Layout: an `uploads` row; `objects`
  row mentions non-uniform trees and parts; `gateway` row adds `Assembly` in-flight entries, `FreeTree` and
  `FreeUploadRemainder`)

- [ ] **Step 1: Write tests:** conformance runs `MultipartConformance`; HTTP: `"a multipart upload of two 5 MiB
  aws-chunked parts and a 1 MiB part, then a ranged GET across a part boundary and GET partNumber=2"` (SigV4; ETag
  `-3`)
- [ ] **Step 2: Run** `sbt test` — Expected: all pass (a failure is a bug in the owning task, fixed in a commit naming
  it)
- [ ] **Step 3: Run** `awk 'length>120' $(git ls-files '*.scala')` — Expected: no output
- [ ] **Step 4: Commit** `"Uploads: multipart conformance and HTTP; docs"`
