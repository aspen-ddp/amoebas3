# A4: Large objects

Date: 2026-12-17. Status: approved. Chunk A4 of `2026-12-16-s3-server-design.md`; builds on A1
(`2026-12-17-a1-aspen-backend-design.md`, as amended for A4), A2 and A3, which this design follows and does not
repeat.

## Intent

Make PUT and GET work for objects of any size S3 allows in one PUT (5 GiB), streamed with backpressure end to end:
a request never holds more than a bounded number of segments, however large its object. Objects larger than one
segment are staged across transactions into segments whose pointers go into a tree of their own, rooted in a
**root object** that is allocated when staging starts and lives as long as the data. A4 also lays the structure A6
reuses for parts: the in-flight tree, root objects, staging steps and their retries.

## Goals

- PutObject of more than one segment (up to `MaxPutBytes`, 5 GiB) stages and commits; a smaller one behaves as in A3
- GetObject of such an object, whole, by range (across segment boundaries) and by `partNumber=1`, streams segment by
  segment; HEAD, DELETE and DeleteObjects handle it
- A request buffers at most two segments (one being written or served, one read ahead)
- Every transaction passes `PinAudit` and recognises its own commit after `TransactionOutcomeUnknown`
- A PUT that fails after staging began (body error, digest mismatch, client gone, bucket deleted) leaves its staged
  data queued for freeing and the previous object untouched

## Non-goals

- Multipart upload (A6), repack and non-uniform trees (A6): every A4 tree is uniform
- Draining the cleanup queue, and cleanup of in-flight entries a crashed gateway left (A7)
- Freeing a root object (A7). A7 depends on the Aspen fix at the top of `../aspen/Todo.txt` (a TKVL finalization
  action retries forever once its root's host object is deleted)
- Conditional PUT, CopyObject, versions (Phase 2 and 3); the root object only leaves room for a copy's refcount
- An implementation of `FinalSegmentAllocator` that chooses by size

## Anti-goals

- Buffering a body or a served object whole, or more than two segments per request
- A slow client holding a transaction open: each transaction starts only once its segment's bytes are in hand
- A failed or abandoned PUT whose staged data is reachable from the index, or one that changes the previous object
- A retry that redoes a staging step or a commit that may already have committed

## Decisions made with the user

1. **Root objects** (the user's proposal): the segment tree's root lives in a KV object allocated at the start of
   staging and used in place, so it never moves. The temporary state of the upload in progress lives in that object
   and is removed when no longer needed (at the commit). A1 is amended accordingly
2. **Aspen fix for deleted hosts**: a TKVL finalization action whose root's host object is deleted retries forever
   (confirmed in `RootManager.readRootState`: only a deleted root node reads as empty, a failed host read fails the
   action, and both `retryUntilSuccessful` and `FinalizerRunner` restart it). It is Aspen's to fix, at the top of
   `../aspen/Todo.txt`; A4 frees no root object, so it does not wait for the fix

## Approaches

For where the segment tree's root lives, three were considered:

- **Chosen: a root object per object** (decision 1). No move, no forwarding, Aspen's own `KVObjectRootManager`. It
  costs one allocation per large PUT and one read more per large GET, negligible beside two or more 8 MiB segments
- Rejected: A1's original plan, the root in the in-flight entry, moved to the index entry at commit, with a
  root manager that follows the in-flight entry's tombstone to the index entry. More code in `EntryRootManager`,
  and tests that must land splits after the commit
- Rejected: rebuilding the tree at commit, hosted by the index entry. Simple for one PUT, but A6's Complete cannot
  rebuild a large upload's tree in one transaction, so A6 would face the move anyway
- Rejected: committing only once the staged tree's finalization actions are done. Aspen gives a client no way to
  wait for them, and a split can chain splits of upper tiers

## Constraints

- Everything in A1, A2, A3 and `CLAUDE.md` (public Aspen API, quiet syntax, crash-only, own protobuf formats, no
  host-side code beyond what hosts already load: `KVObjectRootManager` is Aspen's)
- One update per object per transaction: the commit writes the root object once (the staging key's removal); tree
  node writes and root changes go to node objects and, for a new tree root, to the root object only in split
  finalization transactions of their own
- `SizeLimits`: a transaction gives a store at most 32 MiB; a segment is at most 8 MiB
- The in-flight tree and the cleanup queue both keep their roots in the gateway's state object: no transaction may
  create the initial node of both (two writes of the state object). The start inserts into the in-flight tree only;
  the commit and the failure transaction write an in-flight key that already exists, so only the queue's initial
  node can be created there

## Design

### Packages

| Package | Adds |
|---|---|
| `objects` | `RootObjects` (the root object's keys and format), `Staging` (the large PUT's steps), the segment reader that streams a tree's segments; `ObjectStore.put` dispatches by size, `get` serves trees |
| `gateway` | the in-flight entry format through `Gateway.inFlight` (A2 left it to A4) |

### The root object

A KV object from the bucket's index allocator (A1: tree nodes and small metadata never go to the data allocator).
Fixed keys:

- **Tree**: the encoded `Root` of a DataObjectTKVL (`TreeKind.DataObjects`, ByteArray ordering), kept by
  `KVObjectRootManager(treeKey = Tree, pointer = root object)`. Key: the segment's byte offset, 8 bytes big-endian.
  Value: the encoded `DataObjectPointer`. Nodes from the bucket's index allocator
- **Staging**: present only while the upload is in progress: `StagingState { bucket, creation_id, key, write_id,
  gateway_id, started_millis }`. Removed by the commit. A root object without it belongs to a committed object
- Room is left (protobuf and key numbering only) for A6 (part table pointer) and Phase 2 (a copy's reference count is
  the root object's own Aspen refcount)

The root object is identified by the write id in its staging state until the commit, and by the index entry naming
it after.

### Index entry

`IndexValue.ObjectEntry.data` gets a third case, **tree** (field 10): `TreeData { root_object, segment_size,
uniform }`. A4 writes `uniform = true` always. Fields 11 to 19 stay for A6 (part count, part table).

### In-flight entry

Key: the write id (16 bytes). Value: `InFlightEntry { oneof kind { ObjectUpload object = 1; } }` with
`ObjectUpload { root_object }`; A6 adds part uploads and Complete's builds. A tombstone form
(`InFlightEntry.Tombstone { finished_millis, committed }`) marks a finished upload until its purge, `committed` telling
the commit's tombstone from the failure transaction's (my call). The in-flight tree
removes keys only through tombstones (A1), so its inserts are `replaySafe`. A purge entry for an in-flight
tombstone is a new `CleanupEntry.PurgeInFlight { gateway_id, write_id }`.

### Cleanup entries

- **FreeObject** `{ root_object }`: frees every segment of the tree, the tree's nodes, then the root object (A7)
- **PurgeInFlight**, above
- A3's **FreeData** stays for single segments

### Segments

- The tree's nodes come from the bucket's index allocator through a `NodeAllocator` for `TreeKind.DataObjects`,
  of a node size fixed by the service (`NodeAllocator.fittingNodeSize` within `nodeSizeLimit`), with a test seam for
  a small node size so that tests reach several tiers with few segments (my call)
- Segment size as in A3: `min(dataAllocator.maxObjectSize, 8 MiB)`. A PUT whose `length` exceeds it is large; one of
  `n = ceil(length / segmentSize)` segments has `n - 1` full segments and a last one of `length - (n - 1) *
  segmentSize` bytes, allocated through `FinalSegmentAllocator`. The others come from the data allocator
- One segment per staging transaction (my call): 8 MiB is a quarter of the per-store limit, and more per
  transaction would raise the per-request buffer for no gain in throughput, since the next segment is read from the
  body while this one commits

### PUT of a large object

1. As A3 step 1: settled read of the record (`NoSuchBucket`), refuse a precondition (`NotImplemented`). The length
   picks the path: up to one segment, A3's; beyond, this one
2. Read segment 0 from the body (exactly `segmentSize` bytes)
3. **Start**, one transaction:
   - allocate segment 0 from the data allocator with its bytes
   - build the tree's root with segment 0 as its only entry (`Root.create` with initial content, kind
     DataObjects: it allocates the initial node in this transaction)
   - allocate the root object holding Tree and Staging
   - insert the in-flight entry at the write id: `requireDoesNotExist` and `tx.replaySafe` (A1's tombstone argument
     for the in-flight tree)
   - Retry after `TransactionOutcomeUnknown`: a settled read of the in-flight entry. Present (this write id's): the
     start committed, and its root object is the one it names. Absent: it did not; start again
4. **Staging steps**, for segments 1 to `n - 2`, one transaction each: allocate the segment with its bytes and
   `set(offset, pointer, requireDoesNotExist = true)` in the tree. The tree has one writer; its node writes require
   the node's revision (the pin). While a step commits, the next segment is read from the body (read-ahead of one)
   - Retry: a settled `get(offset)` of the tree. Present: the step committed. Absent: it did not; run it again
   - Every transaction of the PUT retries aborts and collisions without bound, with the client's backoff, as A3's
     do (my call). A step can collide with a split finalization of the tree updating the node it writes; the
     start with another start creating the in-flight tree's first node (`InitialNodeAlreadyExists`). A retry
     allocates afresh: an attempt that did not commit allocated nothing, and one that did is recognised first
5. Read the last segment, then await `digests`. A failed body or digest, or digests whose length differs, go to
   Failure (below)
6. **Commit**, one transaction, with A3's write-path retry structure:
   - `prepareGuardLive(bucket)` (A2's guard)
   - allocate the last segment through `FinalSegmentAllocator`, `set` it into the tree
   - read the index key (write path) and write the entry (`tree` data): over an entry or a tombstone,
     `requiredRevision` (as A3); absent, `requireDoesNotExist`. No `replaySafe` is needed: the transaction is pinned
     by the next bullet
   - delete the root object's Staging key under its `KeyRevision` (the pin; the root object's only write)
   - tombstone the in-flight entry under its `KeyRevision` and queue its purge (`TombstonePurgeDelay`)
   - queue free data for the replaced entry's data: FreeData for a segment, FreeObject for a root object, due
     after `dataGracePeriod`. The queue entries go in one `prepareQueueAll`
   - Retry after `TransactionOutcomeUnknown`: a settled read of the root object's Staging key. Gone: the commit
     committed (nothing else removes it while the request lives), success, with the info the request computed, even
     if the key was overwritten since (no 500, unlike A3). Present at the revision the attempt required: it did not
     commit; run it again. `HostEntryGone` is mapped as in A3
7. The answer is the `ObjectInfo` of the entry written (`etag = md5Hex`)

`n = 2` has no staging steps: the start holds segment 0 and the commit segment 1.

### Failure

The failure transaction runs only once the commit is known not to have committed. If the commit's outcome cannot
be established (the recognition read fails), the request fails `ServiceUnavailable` without it, and the in-flight
entry is left for A7, which finds the root object's Staging key and so knows (my call).

Any failure after the start committed (body error or cancel, digest mismatch, `IncompleteBody`, the guard's
`OperationAborted` or `NoSuchBucket`, an error that stops retrying): one transaction tombstones the in-flight entry
under its `KeyRevision` as read live (the pin: a commit that tombstoned it makes this fail), queues its purge and queues FreeObject for the root object, due at once (no reader
can have seen it). The request then fails with the original error. If this transaction cannot commit (it is retried
like the others; a crash ends it), the in-flight entry stays for A7's cleanup of abandoned entries. Its retry after
Unknown: the in-flight entry is a tombstone. A failure before the start commits stages nothing and has nothing to
clean. The body is cancelled on every failure path.

### GET of a large object

- Settled reads of the record and the entry, `select` and `partNumber` as in A3 (a large object is its own part 1)
- The tree is read through a `KVObjectRootManager` whose `readWith` is a settled reader (A1: an object's tree is
  metadata), opened per request so its deadline starts then
- The served range `[first, last]` covers segment keys `(first / s) * s` to `(last / s) * s`, `s` the entry's
  segment size. The stream yields one buffer per segment, in order: for each, a settled `get` of its key in the tree,
  then a read of the slice it contributes. A slice smaller than the segment is read with `readRange` when the data
  pool supports it, falling back to a whole read and a slice on `RangeReadNotSupported` (my call). A3's single-segment
  GET gets the same `readRange` use
- Read-ahead of one segment: while the consumer holds one buffer, the next is read. `cancel()` stops reading
- A segment missing from the tree, or of a size the entry contradicts, fails the stream (`IllegalStateException`,
  which the core turns into a broken connection mid-body)
- The entry may be written before the tree's split finalization actions land: a read descends stale upper tiers
  and walks right along tier 0, so GET needs no handling for it (an invariant of Aspen's TKVL, tested here)
- A replaced or deleted object's root object and segments are freed only after `dataGracePeriod` (A7), so a GET in
  flight keeps reading them; past that, the stream fails and clients guarding with `If-Match` see a 412 on retry

### HEAD, DELETE, DeleteObjects

- HEAD reads the entry only
- DELETE of an entry with `tree` data queues FreeObject for its root object (due after `dataGracePeriod`) beside the
  tombstone's purge, in the same `prepareQueueAll`. A PUT replacing it does the same

### `AspenBackend`

No change beyond `ObjectStore`'s: `putObject` no longer refuses large objects. The library already refuses PUTs
above `MaxPutBytes` with `EntityTooLarge` before the backend sees them.

### Tests

- Sizes, with a small data pool `maxObjectSize` (or a test seam for segment size) so that many segments stay cheap:
  segment size + 1, exactly 2 and 3 segments, 2 segments + 1 byte, and enough segments to split the tree several
  tiers deep, with the split finalization actions still pending at commit and landing after it (GET correct before
  and after)
- GET: whole; ranges within one segment, across a boundary, the first and last byte, the whole object; `partNumber=1`;
  ranges on a single-segment object still served (now by `readRange`)
- Buffering: a PUT and a GET of many segments never hold more than two segments (a counting body and consumer)
- Overwrites: large over small, small over large, large over large queue the right FreeData or FreeObject; a PUT over
  a tombstone
- DELETE of a large object queues FreeObject and the purge
- Retry: the start, a staging step and the commit each reported Unknown (`net.reportCommitAsUnknown`) commit once,
  stage once and queue once; a commit reported Unknown whose key was overwritten before the retry's read answers
  success
- Failure: a body error after the start, a digest mismatch, a client cancel, a bucket deleted (or marked deleting)
  during staging: the in-flight entry is a tombstone, FreeObject is queued, the previous object is unchanged, the
  error is the right one
- `PinAudit` over all of it; the conformance suites against `AspenBackend`; over HTTP, a PUT and ranged GET of an
  object of several segments with a SigV4-signed, `aws-chunked` body

## Left to the builder

- Protobuf layouts and field numbers within the ranges above, class names, the root object's key numbers
- How segment 0 and the last segment are read from the body (a bounded `ByteStream` read into one buffer)
- The test seam for a small segment size, if a pool's `maxObjectSize` cannot be set small in the fixtures
- Whether the start's retry reads the in-flight entry or the root object (either proves the start committed)

- Until A7, staged data of a failure transaction that could not commit, or of a crashed gateway, leaks (as A2's
  and A3's queued entries wait for A7)

## Carried to later chunks

- A6: part uploads stage exactly as here, with an in-flight entry of the part kind and the part record naming the
  root object; Complete builds its tree in a new root object
- A7: drains FreeObject (segments, tree nodes, root object, in that order; a root object may be freed while a split
  of its tree is pending, which the Aspen fix makes harmless) and PurgeInFlight, and frees the in-flight
  entries a crashed gateway left (each live one names a root object still holding its Staging key: the commit removes
  that key and tombstones the entry in one transaction). Depends on the Aspen fix
- A9: concurrent large PUTs on one gateway insert into its in-flight tree at random keys (write ids), so they spread;
  their commits and failures append to its cleanup queue's right end, as A3's writes do
