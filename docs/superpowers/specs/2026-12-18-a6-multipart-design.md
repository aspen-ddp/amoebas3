# A6: Multipart upload

Date: 2026-12-18. Status: approved. Chunk A6 of `2026-12-16-s3-server-design.md`; builds on A1
(`2026-12-17-a1-aspen-backend-design.md`), A2, A3, A4 and A5, which this design follows and does not repeat. It
amends A1's multipart section where noted.

## Intent

Make the six multipart operations work on `AspenBackend`: CreateMultipartUpload, UploadPart,
CompleteMultipartUpload, AbortMultipartUpload, ListParts and ListMultipartUploads, with S3's semantics as the library
defines them (`StorageBackend`, `Multipart`, the testkit's `MultipartConformance`). Nearly every SDK switches to
multipart above 8 to 16 MiB, so without it most clients cannot store large objects at all. Parts are written once,
into segments, and Complete links those segments into the object's tree without moving data.

## Goals

- The six operations answer the library's contracts; `MultipartConformance` passes against `AspenBackend`, and a
  multipart upload works over HTTP with SigV4
- A part of up to one segment is written in one transaction, its record naming its segment directly; a larger part
  is staged as A4 stages a large PUT
- Complete makes the object visible and the upload gone atomically, without copying segment data, and is idempotent
  across client retries (`Multipart.retried`)
- A multipart object reads correctly whether or not its parts line up with segments: GET (whole, range,
  `partNumber`), HEAD (`partsCount`), listings (the `-N` ETag), DELETE and overwrites
- Every transaction passes `PinAudit` and recognises its own commit after `TransactionOutcomeUnknown`
- A request buffers at most two segments, as in A4

## Non-goals

- Repack of objects whose segments are not uniform (A6b, decided with the user). Until then such an object keeps
  its parts' segments as they are, and on FSIF pools a short segment still takes a full slot
- Buffering or merging parts in memory to write full segments (raised by the user, deferred: an optimisation for
  later)
- Draining the cleanup queue, freeing abandoned in-flight entries and the part data of a deleted bucket's uploads
  (A7)
- `UploadPartCopy`, lifecycle `AbortIncompleteMultipartUpload`, conditional Complete (`precondition`: refused with
  `NotImplemented`, as a conditional PUT is)

## Anti-goals

- Answering UploadPart before its data and record are durable
- A Complete that commits with a part other than the one whose ETag the client listed (a re-upload racing it)
- Data of an ended upload reachable from nothing: every part record, tree and segment it leaves is either the
  object's or named by a queued cleanup entry
- Copying segment data in Complete

## Decisions made with the user

1. **Repack is its own chunk, A6b.** A6 serves non-uniform objects as they are
2. **A part of up to one segment points straight at its segment** (approach A below). Amends A1, which gave every
   part a root object and tree
3. **No in-memory merging of parts** for now

## Approaches

For how parts are stored:

- **Chosen: one-segment parts point straight at their segment** (decision 2). A part of up to `segmentSize` bytes
  (the SDKs' default 8 MiB parts and rclone's 5 MiB ones) is one transaction, like A3's small PUT: no root object,
  no tree, no in-flight entry. Larger parts take A4's staged path. Two paths, both reusing code that exists for
  objects
- Rejected: every part a root object and tree (A1 as written). One path, but every part pays an extra object, a tree
  and a separate start transaction, and a 10,000-part upload leaves 10,000 root objects to free

For how Complete disposes of part records (my call, amending A1):

- **Chosen: Complete requires the listed part records at their revisions and deletes none;** one queued
  `FreeUploadRemainder` entry, recording which parts the object took, deletes every part record later (A7) and frees
  what the object did not take. Complete's commit stays small whatever the part count, and a part that commits
  unseen between Complete's read and its commit (unlisted) is freed by the same entry
- Rejected: deleting the listed part records in Complete's commit (A1). Up to 10,000 deletes in one transaction,
  and the unlisted and late parts still need a queued entry

## Constraints

- Everything in A1 to A5 and `CLAUDE.md` (public Aspen API, quiet syntax, crash-only, own protobuf formats, the pin
  rule, one update per object per transaction, the allocation rule)
- The library decides S3's rules: `Multipart.complete`, `Multipart.retried`, `Multipart.partChecksum`,
  `Listing.Pager`. Any protocol change goes into async-s3-server (`publishLocal` after it)
- `SizeLimits` (32 MiB per store per transaction, 8 MiB segments)
- A part is 0 to 5 GiB (`Multipart.MaxPartSize`); at most 10,000 parts

## Design

### Packages

| Package | Adds |
|---|---|
| `uploads` (new) | `UploadKeys` (key encodings of the uploads tree), `UploadRecords` (formats), `Uploads` (create, part, complete, abort, list parts, list uploads), `Assembly` (Complete's build of an object tree), `UploadListing` |
| `objects` | `PartTables`; `Staging` generalised over what its commit writes (an index entry, or a part record); `IndexEntries` learns multipart entries; GET of non-uniform trees and of parts |
| `gateway` | the `Assembly` in-flight kind |
| `backend` | the six operations wired to `Uploads` |

(Package and class names are the builder's; this split is my proposal.)

### Upload ids

32 lowercase hex digits of a time-ordered UUID (version 7: millisecond time, then random), so ids sort by creation
as the library asks. An id that is not 32 hex digits is `NoSuchUpload`. In keys, the 16 bytes of the UUID (their
order is the hex order).

### The uploads tree

One per bucket, already allocated by A2 (`BucketRecord.uploads_root`, `BucketRegistry.uploadsTree`). KV TKVL,
ByteArray ordering, settled reads. Two key spaces, by a first byte (my call):

- **Upload records**: `0x01 || esc(key UTF-8) || 0x00 0x00 || uploadId(16)`, where `esc` doubles as `0x00 0xFF`
  every `0x00` byte, so keys sort by (object key in UTF-8 byte order, upload id), ListMultipartUploads' order, and
  `esc(prefix)` is a byte prefix of `esc(key)` whenever `prefix` is a prefix of `key` (seeks past common prefixes
  work on escaped bytes)
- **Part records**: `0x02 || uploadId(16) || partNumber (4 bytes, big-endian)`. An upload's parts are adjacent and in
  part-number order; concurrent part commits of one upload write disjoint keys of the same node (per-key
  requirements let them commit together; splits contend, A9)

Upload record value, `UploadRecord { oneof { Live live; Ended ended } }`:

- `Live { initiated_millis, owner, Metadata metadata, checksum_algorithm (name, or empty), checksum_type (unset,
  FULL_OBJECT, COMPOSITE) }`
- `Ended { ended_millis, end_id (16 bytes), completed }`: the tombstone of a completed or aborted upload. `end_id` is
  the id of the Complete or Abort request that ended it, so that request's retry recognises its commit

Upload records are removed only through tombstones (purged after `TombstonePurgeDelay`), so their insert is
`replaySafe` by A1's argument.

Part record value, `PartRecord { size, md5 (16), optional Checksum checksum, last_modified_millis, write_id (16),
oneof data { bytes segment = encoded DataObjectPointer; bytes tree = encoded KeyValueObjectPointer of a root object }
}`; a 0-byte part has no data. Part records are never tombstoned (A1: the guard on the upload record makes their
inserts safe, below).

### Index entry of a multipart object

`IndexValue.ObjectEntry` gains, in the range A4 left:

- `parts_count = 11`: set for a multipart object; `IndexEntries.info` then gives `etag = hex(md5) + "-" + count` and
  `partsCount`. `md5` holds the MD5 of the parts' MD5s
- `part_table = 12`: the encoded `DataObjectPointer` of its part table
- `checksum.composite` set for a composite checksum (the field exists)

Data is one of A3/A4's cases: `inline` for an empty object, `segment` for an object of one part of one segment
(the part's own segment), `tree` otherwise, `uniform` set as below.

### Part tables

A DataObject from the bucket's **index** allocator (metadata, A1), written once at Complete and never changed, read
ordinarily (like a segment): `PartTable { repeated Part { size, optional Checksum checksum } }`, one per listed part
in order. Every multipart object has one (my call): with SDKs sending a checksum on every part, a GET with
`partNumber` needs the part's checksum for nearly every object, and one rule is simpler than two. At most about
10,000 × 60 bytes. It is freed with the object's data: the entry's data cleanup (`IndexEntries.dataCleanup`) also
queues the table's pointer, in a FreeData (a table is a DataObject, freed as a segment is).

### CreateMultipartUpload

1. Settled read of the record (`NoSuchBucket`)
2. One transaction: `prepareGuardLive(bucket)`; insert the `Live` upload record at `(key, new uploadId)`,
   `requireDoesNotExist`, `replaySafe` (tombstones)
3. Retry after Unknown: a settled read of the key; present: committed. Absent: run again
4. Answer `UploadInfo` from the record

### UploadPart

1. Settled reads of the record (`NoSuchBucket`) and of the upload record at `(key, uploadId)`: absent or `Ended` is
   `NoSuchUpload` (an id of another key is absent at this key). Both before reading the body; any failure cancels it
2. The part's `writeId` is a fresh UUID. Its length picks the path:
   - **up to `segmentSize`**: read the body whole (as A3), await the digests (`IncompleteBody` on a length mismatch),
     check `Multipart.partChecksum(upload, digests)`, then one transaction (below), allocating the segment (none
     for 0 bytes) through `FinalSegmentAllocator`
   - **larger**: A4's staging (start, steps, commit, failure), with the commit's index write replaced by the part
     commit below. The in-flight entry is A4's `ObjectUpload` kind (abandoned, its root object and segments are
     freed, as for a PUT), and `StagingState` gains `upload_id` and `part_number` so A7 can tell what it was.
     `partChecksum` is checked once the digests are in, before the commit
3. **The part commit** (either path):
   - `prepareGuardLive(bucket)`
   - one `prepareUpdates` on the uploads tree: the part record at `(uploadId, partNumber)` (over an existing record
     `requiredRevision`, the pin, as read in this transaction; absent, `requireDoesNotExist`), with
     `guardAtRevision` on the upload record at the revision read in step 1. Complete and Abort rewrite that key, so a
     part committing after either fails (`KeyNotAtRevision`: re-read, `Ended` → `NoSuchUpload`)
   - a new part record is `replaySafe` (my wording of A1's argument): a replay can commit only while the guard
     holds, so while the upload is open, and part records are removed only after it ended (A7's remainder drain);
     while open the key holds this part or a replacement, and the replay's `DoesNotExist` fails. A staged part is
     pinned anyway by its Staging key delete and in-flight tombstone
   - over an existing record: queue free data for the replaced part's data (FreeData for a segment, FreeObject for
     a root object), due after `dataGracePeriod` (my call: a Complete assembling from the old part fails its
     revision requirement, but its build may still read the old part's tree)
   - staged path: A4's Staging key delete, in-flight tombstone and purge, in the same transaction
4. Retry after Unknown: the single-segment path reads the part record (settled): this write id is committed; absent
   or at the revision the attempt required is not; anything else (a concurrent re-upload of the same part number
   replaced it) is `InternalError`, as A3's PUT. The staged path recognises its commit as A4 does (Staging key gone)
5. Answer `PartInfo(partNumber, md5Hex, length, lastModified, checksum)`

### CompleteMultipartUpload

1. Settled reads of the record (`NoSuchBucket`) and of the upload record. `precondition` set: `NotImplemented`
2. Upload absent or `Ended` (not by this request): read the index entry at the key; `Multipart.retried` decides
   (the object these parts produced, an error, or `NoSuchUpload`)
3. Read the upload's part records: one settled walk of `0x02 || uploadId`, keeping each record's revision.
   `Multipart.complete(upload, stored, request)` gives the `Completion` or the error
4. The layout, from the listed parts in order (`s` the bucket's segment size):
   - total 0: `inline`, empty
   - one listed part with a `segment`: the entry names that segment. No new data
   - otherwise: an **assembly** (below) builds a tree in a new root object, keyed by object offset: each listed
     part's segments, in order, at its offset plus the part's own segment offsets. `uniform` iff every listed part
     but the last has a size that is a multiple of `s` (then every segment but the object's last is full, and
     offsets are arithmetic). `TreeData.segment_size = s` either way
5. **The commit**, one transaction:
   - `prepareGuardLive(bucket)`
   - one `prepareUpdates` on the uploads tree: the `Ended { completed = true, end_id }` tombstone at the upload
     record, `requiredRevision` as read (the pin), and `requireAtRevision` on every listed part record at the
     revision step 3 read. A part re-uploaded since fails the commit (`KeyNotAtRevision`): Complete starts again
     from step 1, and `Multipart.complete` then answers `InvalidPart` (the client's ETag no longer matches)
   - allocate the part table (index allocator; the data allocator when the table exceeds the index allocator's
     `maxObjectSize`)
   - write the index entry as a PUT does: over an entry or tombstone `requiredRevision`, absent `requireDoesNotExist`
     and `replaySafe`; queue the replaced entry's data cleanup after `dataGracePeriod`
   - for an assembly: its Staging key delete, in-flight tombstone and purge (as A4's commit)
   - queue, in one `prepareQueueAll`: the upload tombstone's purge (`TombstonePurgeDelay`; A3's `PurgeTombstone`
     gains a field naming the tree, index or uploads, my call, with `delete_id` the `end_id`), and
     `FreeUploadRemainder { bucket, creation_id, upload_id, taken }`, due at once, where `taken` lists the part
     numbers the object took (a bitmap of up to 10,000 bits, my call)
   - Retry after Unknown: a settled read of the upload record: `Ended` with this request's `end_id` is committed
     (answer the info this attempt computed); `Live` at the revision required is not; anything else goes to step 2
6. Answer the `ObjectInfo` of the entry written

A Complete retried by the client while the first still runs builds a second assembly; one commit wins the upload
record, and the other, finding it `Ended` by another request, fails its assembly (below) and answers by step 2.

### Assembly

Complete's build of an object tree, A4's staging without segment data:

- **Start**: one transaction allocating a root object (Tree and Staging keys; `StagingState` with the upload id),
  the tree's root holding the first batch of pointers, and an in-flight entry of a new kind,
  `InFlightEntry.Assembly { root_object }`, at a fresh write id (`requireDoesNotExist`, `replaySafe`)
- **Steps**: further batches of `(offset, segment pointer)` set into the tree (`prepareUpdates`,
  `requireDoesNotExist`), one transaction each. Batch size within `SizeLimits` is the builder's. A part's segment
  pointers come from its record (`segment`) or a settled walk of its tree
- **Commit**: Complete's commit above. Retries recognise as A4 does (in-flight entry, the offsets present, Staging
  key gone)
- **Failure** (the upload ended by another request, `InvalidPart` after a race, the bucket gone, an error that stops
  retrying): A4's failure transaction, queuing a new `CleanupEntry.FreeTree { root_object }`, due at once: frees the
  tree's nodes and the root object, **never the segments**, which still belong to the parts. An abandoned assembly's
  in-flight entry, being of the `Assembly` kind, tells A7 the same

### AbortMultipartUpload

Settled read of the upload record: absent or `Ended` by another request → `NoSuchUpload`. One transaction: the
`Ended { completed = false, end_id }` tombstone under `requiredRevision` (pin); queue its purge and
`FreeUploadRemainder` with nothing taken. No bucket guard (it adds nothing). Retry: `Ended` with this `end_id` is
committed; otherwise as Complete.

### `FreeUploadRemainder` (queued here, drained by A7)

Deletes every part record of the upload, a batch per transaction under each record's revision, and frees what each
named: for a part in `taken`, its tree's nodes and root object only (a `segment` part has nothing of its own left);
for any other part, its segments too. Once the upload record is `Ended` no part can commit (the guard), so the drain
sees the final set.

### ListParts

Settled read of the upload record (`Live`, else `NoSuchUpload`), then a settled walk of `0x02 || uploadId` from
part `afterPart + 1`, taking `maxParts + 1` records to know `truncated`. `ListPartsResult(uploadInfo, parts,
truncated)`.

### ListMultipartUploads

A settled walk of the `0x01` key space through `Listing.Pager`, as A5's `IndexListing` walks the index (seeking past
common prefixes on escaped bytes, each node its own read deadline), offering each `Live` record and skipping `Ended`.
With `afterUploadId`, the walk starts just past `(afterKey, afterUploadId)` and the pager gets no `after`; without
it, the pager's `after` is `afterKey` (past every upload of that key), as the in-memory backend does.
`nextAfterUploadId` is the last upload's id when the page ends on an upload.

**Library change (my call):** `Listing.Pager` requires distinct keys; an object key with several uploads is offered
once per upload. The pager's code already counts each offer, so the change is to its contract (a key may be offered
again, each offer counted, `after` skipping all of them), with a test, in async-s3-server.

### GET of a multipart object

- **Non-uniform trees**: the segment holding `first` is the greatest key at or below it (`getContainingNode`, then
  the node's greatest key `<= first`); each next segment is the next key in order; a segment's length is the next
  key's offset minus its own (the object's size for the last). Same read-ahead of one, `readRange` and failure
  rules as `SegmentStream`
- **`partNumber`**: of an entry with `parts_count`, read the part table: `n` past the count is `InvalidPart`, a
  0-byte part `InvalidRange`, otherwise the part's range is served, with `partChecksum` the part's checksum. An
  object without `parts_count` is its own part 1 (A3)
- HEAD and listings report `partsCount` and the `-N` ETag through `IndexEntries.info`

### DELETE, overwrite, DeleteBucket

- DELETE and overwrite of a multipart object queue its data cleanup as before, plus the part table
- DeleteBucket counts objects only (the library: uploads in progress are discarded). Its FreeBucket must, in A7,
  free the part data of the uploads tree's remaining part records, not only the tree's nodes (noted for A7)

### Tests

- `MultipartConformance` (and the rest of `StorageBackendConformance`) against `AspenBackend`
- Parts: 0 bytes, under 4 KiB, exactly one segment, one segment + 1, several segments; re-upload of a part (old
  data queued); a part of another upload's id or key (`NoSuchUpload`); a checksum of the wrong algorithm
- Complete: parts aligned (uniform tree), unaligned (non-uniform: GET whole, ranges across part and segment
  boundaries, every `partNumber`), one single-segment part (entry names its segment), empty object; ETag `-N`;
  composite and full-object checksums; unlisted parts in `FreeUploadRemainder` with the right `taken`
- Races: a part re-uploaded during Complete's assembly (`InvalidPart`, assembly's FreeTree queued); a part
  committing after Complete or Abort (`NoSuchUpload`); concurrent Completes of one upload; Complete retried after it
  committed (`Multipart.retried`); concurrent UploadParts of one upload (ten at a time, as the AWS CLI)
- Retry: each transaction reported Unknown (`net.reportCommitAsUnknown`) commits once
- ListParts and ListMultipartUploads: paging, prefix and delimiter (with keys containing `0x00` if the library
  allows them), several uploads per key, `afterUploadId`, ended uploads skipped
- Bucket marked deleting during a part or a Complete (`OperationAborted`/`NoSuchBucket`)
- `PinAudit` over all of it; over HTTP, a multipart upload of an unaligned object with SigV4 and `aws-chunked`
  parts, then ranged and `partNumber` GETs

## Left to the builder

- Protobuf layouts and field numbers within the ranges above, class names, the package split
- The assembly's batch size, and how `Staging` is generalised over its commit
- How the non-uniform stream is shared with `SegmentStream`

## Carried to later chunks

- A6b: repack of non-uniform objects (A1's design), and any in-memory merging of parts
- A7: drains `FreeUploadRemainder` and `FreeTree`, purges upload record tombstones (by the tree field of
  `PurgeTombstone`), frees abandoned `Assembly` in-flight entries without their
  segments, and frees the part data of a deleted bucket's uploads
- A9: concurrent part commits into one upload's node

## As built (2026-12-18)

Decisions taken while building, beyond the text above:

- A single-segment part's retry after an unknown outcome recognises only its own write id; anything else writes the
  part again (last writer wins, the replaced data queued by whoever replaced it), rather than `InternalError`
- Complete's index insert at an absent key is pinned by the upload record's write, so it carries no `replaySafe`
- Part records carry no segment size: a bucket's segment size is fixed by its recorded data allocator
- Each assembly has an in-flight entry of its own write id; its commit is recognised by its Staging key being gone
- A part table larger than the index allocator's largest object comes from the data allocator
- `PartTables` lives in `objects`; `WriteRetries`, `StagedRoot`, `TreeListing` and `BucketRegistry.answeringGone`
  are shared by objects and uploads

Review notes deferred (none affects correctness):

- A7: when decoding `FreeUploadRemainder.taken`, require part numbers 1 to 10000; free tree parts with the same rule
  as `Uploads.partDataCleanup`
- `UploadRecords.parsePart` does not check the md5 length; `UploadKeys.partKey` does not check the part number
- `ObjectStore.write` and `delete` keep retry loops of their own (their recognition can be unknowable)
- A staged part's checksum algorithm is checked only after staging, and decided twice (`check` and `prepareCommit`)
- The other-incarnation `NoSuchBucket` check appears in both `Staging` and `Uploads`
- `Assembly` derives `uniform` from part sizes and the current segment size, not from the offsets it set
- A retried assembly commit re-reads every part record of the upload (at most 10,000)
- Tests: the assembly step-Unknown matcher is heuristic; no test re-uploads a part during an assembly step; no test
  of non-uniform read-ahead bounds; the GET cancel test does not count lookups; no ListMultipartUploads test of
  `afterUploadId` inside a delimiter group; the `timer`/`pause` helper is duplicated in two suites
