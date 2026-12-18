# A3: Small objects

Date: 2026-12-17. Status: approved. Chunk A3 of `2026-12-16-s3-server-design.md`; builds on A1
(`2026-12-17-a1-aspen-backend-design.md`) and A2 (`2026-12-17-a2-registries-buckets-design.md`), which this design
follows and does not repeat.

## Intent

Make buckets hold objects: PutObject, GetObject, HeadObject, DeleteObject and DeleteObjects for every object that fits
in one segment, with A1's index entry format, tombstones, write ids and settled reads. A3 is the first write path
that runs on every request, so it is where A1's argument for `replaySafe` new-key inserts and its retry recognition
after `TransactionOutcomeUnknown` are first exercised. It also closes what A2 carried to A3: the mapping of
`HostEntryGone` on write paths and a time bound on DeleteBucket.

## Goals

- PUT, GET (whole, range, `partNumber`), HEAD, DELETE and DeleteObjects work for objects of up to one segment, inline
  up to 4 KiB, in one segment beyond
- The library's `ObjectConformance` suite passes against `AspenBackend`, alongside `BucketConformance`
- Every write path passes `PinAudit` and recognises its own commit after `TransactionOutcomeUnknown`
- DeleteBucket answers within a bounded time, and a client's retry of a deletion still running on the same gateway
  gets the deletion's real result

## Non-goals

- Objects larger than one segment, the in-flight tree, staging (A4): such a PUT fails `NotImplemented`
- Listing (A5), multipart (A6)
- Draining the cleanup queue (A7): A3 queues purge-tombstone and free-data entries that nothing drains yet, as A2
  queues FreeBucket
- An implementation of `FinalSegmentAllocator` that chooses by size (A1 leaves it open)
- Phase 2 and 3 request fields (`precondition`, `versionId`, CopyObject)

## Anti-goals

- Anything that breaks A1's arguments: an unpinned write not covered by the tombstone argument, a stale read of an
  index entry, a retry that redoes a write it may already have made
- Buffering more than the one segment a request is writing or serving
- A DELETE whose key is later brought back by a replayed insert

## Decisions made with the user

1. **DeleteObjects is in A3**, so the whole object conformance suite runs (my proposal, accepted)
2. **A PUT larger than one segment answers `NotImplemented` until A4**, its body cancelled (my proposal, accepted)
3. **`HostEntryGone` on a write path is mapped by a settled re-read of the bucket record**, as A2 carried: no record
   -> `NoSuchBucket`, `deleting` -> `OperationAborted` (my proposal, accepted)
4. **DeleteBucket waits a bounded time (option a).** A request waits for its deletion task at most a configurable
   time, then answers `ServiceUnavailable` (503, which clients retry); the task keeps running. A DeleteBucket that
   finds the bucket marked deleting by a task running in this gateway waits on that task (bounded the same way)
   instead of answering `OperationAborted`, so the client's retry ends with the deletion's real result. The
   emptiness scan reads in pages, each with a fresh settled-read deadline
5. **A retried DeleteBucket answers success after its deletion finished**: the gateway remembers the names its
   deletions removed for a few minutes (Recent deletions, below)
   - Narrowed 2026-12-18 (A8, decided with the user): only the retry of a DeleteBucket answered `ServiceUnavailable`
     is owed success; any other DeleteBucket finding no bucket answers `NoSuchBucket`, as on S3 (`ceph/s3-tests`'
     `test_bucket_create_delete` expects it)

## Approaches

One sensible way: A1 fixed the data model and every write path's pin and retry, and A2 the bucket guard and trees.
A3 adds an `objects` package beside `bucket`: the index entry format, an `ObjectStore` with the operations, and the
backend wiring. Putting the object operations into `BucketRegistry` was rejected: A4 to A6 each build on the object
code, not on the registry.

For DeleteBucket's bound, the options were (a) above; (b) the same 503, but a retry always answering
`OperationAborted` while the deletion runs (simpler, but clients do not retry 409, so a deletion that may still
succeed shows as an error); (c) no bound, leaving it to the HTTP client's timeout. The user chose (a).

## Constraints

- Everything in A1, A2 and `CLAUDE.md` (public Aspen API, quiet syntax, crash-only, own protobuf formats)
- A2's carried constraints: no two roots of one registry leaf in one transaction (A3's writes touch only the index
  tree's root, through splits); TKVL scans swallow callback failures (decide after the walk); FreeBucket's due time

## Design

### Packages

| Package | Adds |
|---|---|
| `objects` | `IndexEntries` (the index value format and conversions to `ObjectInfo`), `ObjectStore` (put, get, head, delete, delete many), `FinalSegmentAllocator` |
| `bucket` | the paged emptiness scan, the bounded wait, and the gateway's map of running deletions (below) |
| `gateway` | `GatewayConfig.deleteBucketWait`, `deletedBucketMemory` and `dataGracePeriod`; the map of running deletions and the memory of recent ones |
| `backend` | the object operations wired to `ObjectStore`; `HostEntryGone` mapping |

### Index entries

`IndexValue.ObjectEntry` (reserved in A2) gets its fields: size, ETag (the MD5's 16 bytes), checksum (algorithm,
digest, type), the content headers and `x-amz-meta-*` pairs in order (as `ObjectMetadata` holds them),
last-modified (ms), owner, **write id** (16 UUID bytes, chosen per request), and a `oneof data`: `inline` bytes, or
`segment` (the encoded `DataObjectPointer`). `IndexValue.Tombstone` keeps its `deleted_millis`. Fields are left for
A4's tree and A6's part count (protobuf numbering only; nothing built).

- Objects of 0 to 4096 bytes are inline; 4097 bytes up to the segment size take one segment
- The **segment size** of a bucket is `min(dataAllocator.maxObjectSize.getOrElse(8 MiB), 8 MiB)`, the data
  allocator being the one the bucket's record names
- Unknown `oneof` cases and values that do not parse are errors (`InternalError`), never "absent"

### `FinalSegmentAllocator`

A1's interface: given a byte count, the `ObjectAllocator` to allocate the final segment from. A3's only
implementation returns the bucket's data allocator for every size. A4 uses the same interface for its last segments.

### PUT

1. Settled read of the bucket record (`NoSuchBucket`); `precondition` set -> `NotImplemented`; `length` above the
   segment size -> `NotImplemented` ("objects larger than one segment arrive in A4"). Every refusal cancels the body
2. Read the body (at most one segment) into one buffer, then await `digests`: a failed body or digest commits
   nothing and the previous object stays; digests whose length differs from `length` fail `IncompleteBody`
3. One transaction, `client.transact` with the retry below:
   - `prepareGuardLive(bucket)` (A2's guard; also yields the record)
   - settled read of the key in the index tree (write-path tree, `settled = false`, for the write itself)
   - a segment, if the object is not inline, allocated with its content from `FinalSegmentAllocator`
   - the entry written:
     - over an object entry or a tombstone: `TKVLInsert(requiredRevision = Some(rev))` (pin). If the replaced entry
       held a segment, queue **free data** for it, due `dataGracePeriod` later (default 15 minutes)
     - key absent: `requireDoesNotExist = true` and `tx.replaySafe` with A1's tombstone argument
4. **Retry** after `TransactionOutcomeUnknown`: settled read of the key. This request's write id -> success with the
   stored info. The value the attempt required (absent, or the revision it required) -> the attempt did not commit:
   retry. Anything else -> `InternalError` (A1: it may have committed and been overwritten; it must not be redone).
   Only an attempt ending Unknown since the last such read is recognised: once the read proved it did not commit, later
   attempts are ordinary ones, whose aborts retry without a read (a local flag, not `CollisionRetry`'s, which stays set)
5. The answer is the `ObjectInfo` of the entry written: `etag = digests.md5Hex`, the checksum from `digests`

The body is read before the transaction so that a slow client never holds a transaction open.

### GET and HEAD

- Settled read of the record (`NoSuchBucket`), then a settled read of the key: absent or tombstone -> `NoSuchKey`
- HEAD answers the info. GET hands the info to `select`; a `Left` fails with it. `partNumber`: 1 serves the whole
  object (`range = None`), any other -> `InvalidPart`; a zero-length object -> `InvalidRange`, as the library says
- Inline: the stream serves the entry's bytes (or the range's slice). Segment: an ordinary read of the segment (it is
  written once and never changes), then the range's slice. Served buffers are read-only
- A GET already answered keeps its bytes: the inline bytes are in hand, and a replaced segment is freed only after
  the grace period

### DELETE and DeleteObjects

- `versionId` set -> `NotImplemented` (DeleteObjects: before deleting anything, as the library says)
- Settled read of the record (`NoSuchBucket`), then of the key. Absent or tombstone -> success, no write
- Object entry: one transaction replaces it with a tombstone under its `KeyRevision` (pin), queues **purge
  tombstone** (below; due `TombstonePurgeDelay`, 60 s) and, for a segment, **free data** (due `dataGracePeriod`).
  Deletes need no bucket guard: they add nothing, and a tombstone left in a bucket being deleted does not
  make it non-empty
- Retry after `TransactionOutcomeUnknown`: a tombstone at the key, or an absent key, is success (the object is gone,
  which is what the client asked for)
- **DeleteObjects** runs each key as its own DeleteObject, a bounded number at once (my call: 16), and answers one
  result per identifier in order, a per-key failure as that key's error. A1 batched keys into transactions; one
  transaction per key keeps a collision on one key from retrying the others, and batching is left to A9's
  benchmarks if the numbers call for it (my call)

### `HostEntryGone` on write paths

A write whose index tree fails `HostEntryGone` (its bucket's record is gone or of another creation id) is answered
after a settled re-read of the record: absent or another creation id -> `NoSuchBucket`; `deleting` ->
`OperationAborted`; a live record of the same creation id means the write path's ordinary read was stale (as
one straight after CreateBucket can be), and the attempt is tried again. `AspenBackend.toS3Error`'s direct mapping
stays as a fallback.

### Cleanup entries

`CleanupEntry` gets two kinds, nothing draining them until A7:

- **PurgeTombstone**: bucket name, the bucket's creation id, the key, and what identifies the tombstone (its
  `deleted_millis` and the write id of the delete, which the tombstone records), so A7 deletes it only if the key
  still holds that tombstone
- **FreeData**: the segment pointer(s)

Due times as in A1: tombstones 60 s after the delete, data after `dataGracePeriod`.

### DeleteBucket's bound

- `GatewayConfig.deleteBucketWait`, default 30 s: the request waits that long for the task's completion, then fails
  `ServiceUnavailable`. The task is not cancelled
- The gateway keeps an in-process map from request id to the completion of each `BucketDeletionTask` it runs,
  filled when the task is created (enrolled or resumed) and cleared when it completes. The request that marks the
  bucket fills it before its mark commits, so no request reads a mark of this gateway's before it is there
- `BucketRegistry.delete` finding the bucket marked `deleting(id)` with `id` in that map waits on that completion,
  bounded by `deleteBucketWait`. A2's case for this request's own mark stays as it is (`ServiceUnavailable`): it
  arises when the executor's follow-up read after an unknown outcome failed, so the task is enrolled but not running
  here until the gateway's next resume, and is not in the map (my call). Any other mark (another gateway's deletion,
  or one not running here) -> `OperationAborted`
- DELETE of a key whose retry finds a live entry written by another request answers success: the delete committed
  and a later PUT replaced the tombstone, or it did not and the client's view is the same as a delete followed by
  that PUT (my call). The two cleanup entries of one delete go into the queue in one `prepareUpdates` (one update
  per object per transaction)
- **Recent deletions.** A retry arriving after its deletion finished would find no bucket and answer `NoSuchBucket`,
  which clients report as a failure. The gateway therefore remembers, in process, the names of buckets its deletion
  tasks removed, for `GatewayConfig.deletedBucketMemory` (default 5 minutes; a Scaffeine cache with
  `expireAfterWrite`), from when the finish step prepares the record's removal (only a name with no record consults
  it, and the record goes only by that commit). A DeleteBucket that finds no record for a remembered name answers
  success. A name created again since has a record and is handled as any bucket. The memory is lost on restart,
  which only brings back the 404 for a retry spanning a restart (decided with the user: option 1 of the builder check)
  - Narrowed 2026-12-18 (A8): the gateway also remembers, for the same time, the names whose DeleteBucket it answered
    `ServiceUnavailable`, and a DeleteBucket finding no record answers success only for a name in both memories (the
    deletion's end restarts the second). A retry after a success the client did not hear answers `NoSuchBucket`, as
    on S3. The joiner path (a mark read whose task has just completed) still needs only the first
- The inspect step scans the index tree in pages of a fixed number of keys (my call: 1000), each through a freshly
  built settled tree (`foreachFrom` the last key seen, `stopWhen` at the page's end or at the first object entry),
  so no single read deadline covers the whole index

### `AspenBackend`

`putObject`, `getObject`, `headObject`, `deleteObject` and `deleteObjects` go to `ObjectStore`; the multipart and
listing operations stay `NotImplemented`.

### Tests

- `ObjectConformance` and `BucketConformance` against `AspenBackend`, under `PinAudit`
- Sizes: 0, 4096 (inline), 4097 (segment), the segment size (segment), the segment size + 1 (`NotImplemented`, body
  cancelled); GET ranges within the inline data and the segment
- Overwrites: inline over segment and segment over inline queue free data for a replaced segment only; a PUT over a
  tombstone replaces it at once
- DELETE writes a tombstone and queues its purge, and free data for a segment; GET and HEAD of a tombstone are
  `NoSuchKey`; a bucket holding only tombstones deletes
- Retry: a PUT of a new key, a PUT over an entry, and a DELETE reported Unknown (`net.reportCommitAsUnknown`) each
  succeed once, write once and queue once; a PUT whose key was overwritten by another request between its unknown
  attempt and its retry fails `InternalError` (driven through a test seam if the fixtures cannot interleave it)
- A PUT committing after a DeleteBucket's mark fails `OperationAborted`; a PUT into a bucket deleted while it read
  its body fails `NoSuchBucket` (the `HostEntryGone` mapping, or the guard)
- Settled reads: a GET under an undecided PUT of the key (`LaggingStores`) waits and serves the new object, or 503
  past the deadline
- DeleteBucket: a deletion stalled past `deleteBucketWait` answers 503 and finishes; a retry after it finished
  answers success, and after `deletedBucketMemory` (or for a name never deleted here) `NoSuchBucket`; a second
  DeleteBucket on the same gateway waits on it and gets its result (success, or `BucketNotEmpty`); one whose mark
  belongs to a task not running here answers `OperationAborted`; the scan crosses several pages of tombstones
- HTTP: PUT, GET and DELETE of an object over a SigV4-signed request, replacing the 501 test

## Left to the builder

- Protobuf layouts and field numbers, the `objects` package's class names, how a tombstone is identified for its
  purge (the requirement: A7 can tell the tombstone queued from a later one at the same key)
- How the backend reads a bucket's data allocator and its `maxObjectSize`
- Test seams for the interleavings the fixtures cannot produce

## Carried to later chunks

- DeleteObjects runs one transaction per key; A9 decides whether batching pays
- The free-data and purge-tombstone entries A3 queues are A7's to drain, honouring due times
