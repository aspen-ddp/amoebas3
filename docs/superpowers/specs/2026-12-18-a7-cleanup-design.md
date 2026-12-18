# A7: GC and cleanup

Date: 2026-12-18. Status: approved. Chunk A7 of `2026-12-16-s3-server-design.md`; builds on A1
(`2026-12-17-a1-aspen-backend-design.md`) and A2 to A6, which this design follows and does not repeat. It amends A1's
"Draining" section where noted.

## Intent

A2 to A6 queue cleanup entries in each gateway's cleanup queue, and leave in-flight entries behind when a gateway
crashes or a failure transaction cannot commit. Nothing drains them yet, so every DELETE, overwrite, aborted or
completed upload, deleted bucket and crashed upload leaks storage, and tombstones pile up in the index and slow
listings (A5). A7 makes each gateway drain its own queue and free its own abandoned in-flight entries, so that the
data of what clients deleted or abandoned is freed, safely, after its due time.

## Goals

- Every kind of `CleanupEntry` is drained: `FreeBucket`, `PurgeTombstone` (index and uploads tree), `FreeData`,
  `FreeObject`, `PurgeInFlight`, `FreeTree`, `FreeUploadRemainder`
- No entry is handled before its due time; entries are taken in key order (due time first)
- A queue entry is removed only in the transaction that finishes its work, under its `KeyRevision` (the pin)
- Every step of every handler may run any number of times, so a crash or a `TransactionOutcomeUnknown` at any point is
  recovered by running the entry again from the start
- Abandoned in-flight entries (live `ObjectUpload` and `Assembly` entries no live request owns) are freed, while the
  gateway runs and after it restarts
- A deleted bucket's uploads tree has its part data freed, not only its nodes (A6's note)
- A6's deferred notes: `FreeUploadRemainder.taken` is decoded with part numbers 1 to 10000 required, and tree parts are
  freed with the same rule as `Uploads.partDataCleanup`
- Every transaction passes `PinAudit`

## Non-goals

- Taking over the queue, tasks and in-flight tree of a gateway that never starts again (decided with the user: a
  backlog item, `Backlog.txt` "Failure detection of down gateways, and take-over of their cleanup"). A7 drains only a
  gateway's own queue and in-flight tree, from that gateway
- Repack (A6b)
- The queue's right-end insert contention (A9)
- Reclaiming a deleted bucket's name memory or anything in process only

## Anti-goals

- Freeing anything still referenced, or readable within its grace period
- A queue entry removed before its work is done (a leak with no record of it)
- An entry that cannot be handled (does not parse, or keeps failing) blocking the entries after it
- The in-flight sweep freeing the staging of a request that is still running

## Decisions made with the user

1. **Approach 1 below**: an in-process drainer with handlers that can run again, no durable tasks
2. **Down gateways are out of scope**, kept as a backlog item (above)
3. **Aspen's gone-host fix is in** (Aspen `a31f42f`): a `KVObjectRootManager` whose host object is proven deleted reads
   as an empty tree that cannot be written, so a root object may be freed while a split of its tree is pending

## Approaches

- **Chosen: an in-process drainer with handlers that can run again.** The gateway starts a loop that reads the queue's
  lowest keys, waits until they are due, and runs each entry's handler. A handler's steps each decide from a fresh read
  (an object proven deleted is skipped, a tree already gone reads as gone, a record already deleted is passed over),
  and its last transaction deletes the queue entry. A crash or an unknown outcome means the entry is run again. The
  queue is durable already, and what remains of the structure being freed records how far the work got. A crash in
  the middle of a large free costs repeated reads
- Rejected: A1 as written, a durable task per gateway draining the queue and a `SteppedDurableTask` per free larger
  than one transaction, recording progress in task objects. Exact progress, but a task object per large free, a second
  record of what the queue already records, and more executor machinery to test
- Rejected: approach 1 with durable tasks for `FreeBucket` and `FreeUploadRemainder` only. Two mechanisms for one job

## Freeing an object

`Frees.free(pointer)` frees one Aspen object (a segment, a node, a root object, a part table, a state object), and is
the building block of every handler:

1. Read its metadata (`client.readMetadata`). `InvalidObject` with `provesDeletion`: already freed, done. Any other
   failure: the step fails (the entry is retried later)
2. One transaction: `setRefcount(pointer, refcount as read, refcount 0)`. Its `RefcountUpdate` is the pin. A collision
   (another free of the same object, which happens: see `FreeBucket`) is retried from step 1

Several objects may be freed in one transaction (a batch, within `SizeLimits`); each `RefcountUpdate` pins it. An
object is freed only once nothing refers to it, so "proven deleted" can only mean "freed by an earlier run, or by
another entry freeing the same object", never "lost". Object ids are never reused, so a proof of deletion stays true.

## Freeing a tree

- A segment tree in a root object (`FreeObject`, `FreeTree`, a part's tree): `RootObjects.tree(...)` with no settled
  reader, then `deleteTree`, with a callback that frees each entry's segment (`FreeObject`) or none (`FreeTree`), then
  the root object freed (`Frees.free`). Aspen's `deleteTree` deletes each list from its head's right, keeping the head
  for last, and tolerates nodes already deleted, so a rerun resumes. A root object proven deleted reads as an empty
  tree (Aspen's fix): a rerun after the root object was freed finds nothing to do. The callback frees a segment before
  its key is removed, so a rerun may meet a segment already freed, which `Frees.free` skips
- A bucket's index or uploads tree (`FreeBucket`): its root is in a registry entry that no longer exists, so its
  `EntryRootManager` reads it as gone. `FreeBucket` carries the roots as they were when the bucket was removed. A new
  `RecordedRootManager` in `tree` reads the root from those bytes and writes nothing: `prepareRootUpdate` stages
  nothing (the tree is being destroyed; the last `deleteTree` transaction then commits empty or is skipped), and a
  root node proven deleted reads as an empty tree, so a rerun after the deletion finished does nothing. It is never
  persisted, so it needs no type registration (my call). If `deleteTree`'s final root update cannot work over it, the
  builder deletes the nodes through the same list deletion `deleteTree` uses

## The drainer

`CleanupDrainer`, one per started gateway, in package `gateway`, started by `Gateway.start` when it resumes the
executor (with `resume = false`, by the caller, as `executor.resumeTasks()` is), stopped by `Gateway.stop`:

- **Loop.** A settled read of the queue from its lowest key, up to `cleanupBatch` entries (default 64, my call) whose
  due time is at or before now. Each is handled, at most `cleanupParallelism` at a time (default 4, my call; entries
  are independent). When none is due, it waits until the earliest due time seen or `cleanupPollInterval` (default
  5 s), whichever comes first. Entries queued by this process with an earlier due time are found at the next poll
- **Clock.** Due times are compared with the gateway's clock, `System.currentTimeMillis` unless a test sets another
- **Unknown outcomes.** A handler's transactions do not recognise their own commits: after `TransactionOutcomeUnknown`
  the entry is simply handled again, from the start, as every step decides from a fresh read. A handler whose last
  transaction did commit finds its entry gone when it rereads the queue, and the queue read skips it
- **Failures.** A handler that fails (an object read failing without proof, a timeout, a bug) leaves its entry. The
  drainer logs it, remembers its key in process with a next-attempt time (backoff from 5 s doubling to 5 min, my
  call), and goes on past it. Entries that do not parse (`IllegalStateException`, as every parse in amoebas3 fails),
  or that name another gateway's in-flight tree, are logged as errors and skipped in the same way, never deleted: a
  damaged or newer entry is kept for a fixed build to handle. The memory of skipped keys is lost on restart, which
  retries them all once
- **Settled reads.** The queue and records are read settled where the handler decides from them (as every write path
  does, A1); the write's own requirements catch a stale read

## Handlers

Each ends with one transaction that deletes the queue entry under its `KeyRevision`, together with the handler's
last write where it has one.

| Entry | Handling |
|---|---|
| `PurgeTombstone` (index) | Settled read of the bucket record by name. Absent, or another `creation_id`: drop the entry (the bucket was deleted, `FreeBucket` frees its trees). Otherwise read the key on the write path. A tombstone with this `delete_id`: one transaction deletes it under its `KeyRevision` and deletes the queue entry. Anything else (absent, an object, a later tombstone with its own entry): drop the entry. `HostEntryGone`: drop |
| `PurgeTombstone` (uploads) | The same over the uploads tree, the tombstone being an `Ended` upload record whose `end_id` is `delete_id` |
| `PurgeInFlight` | `gateway_id` must be this gateway's (else skipped as above). The key holds a tombstone: delete it under its `KeyRevision` with the queue entry. Anything else: drop |
| `FreeData` | Free every segment, in batches; the last batch's transaction deletes the queue entry |
| `FreeObject` | Free the tree with its segments, then one transaction frees the root object and deletes the queue entry (a root object already proven deleted: the entry alone) |
| `FreeTree` | As `FreeObject` without the segments |
| `FreeUploadRemainder` | Decode `taken`: a bit set past part 10000 makes the entry unparsable. Settled read of the bucket record: absent or of another `creation_id`, drop the entry (`FreeBucket` frees the uploads tree's part data). Then walk the part records of `0x02 \|\| upload_id` on the write path, a batch at a time. For each: a tree part's tree is freed first (with its segments unless taken); then one transaction per batch deletes the batch's records under their `KeyRevision`, frees each record's own objects (a segment part's segment unless taken; a tree part's root object) and, for the last batch, deletes the queue entry. Once the upload record is `Ended` no part can commit (A6), so the walk sees the final set. `HostEntryGone`: drop |
| `FreeBucket` | Walk the uploads tree from its recorded root: every part record's data is freed whole, segments included, whether its upload is live, aborted or completed (below). Then the index tree: an object entry found (none should be: the bucket was empty) has its data freed as a DELETE would queue it. Then both trees' nodes, then, in the transaction that deletes the queue entry, the state object |

### `FreeBucket` and the parts of completed uploads

A completed upload's part records may name segments that its object took. The bucket was empty when it was removed,
so that object was deleted first, and its own `FreeObject` frees those segments, due `dataGracePeriod` after its
delete. `FreeBucket` freeing them as well is harmless (`Frees.free` skips an object proven deleted, and a collision
between the two frees is retried) provided it does not run earlier than the object's own free would. So
**`FreeBucket` falls due `dataGracePeriod` after the bucket's removal** rather than 60 s (amends A2's
`FreeBucketDelay`: the delay becomes `max(FreeBucketDelay, gateway.config.dataGracePeriod)`). A `FreeUploadRemainder`
that finds the bucket gone leaves the parts to `FreeBucket`. With this, `FreeBucket` needs no knowledge of what was
taken.

## The in-flight sweep

A live (non-tombstone) in-flight entry is one whose request has not committed or failed: the commit and the failure
transaction both replace it with a tombstone under its `KeyRevision` (A4). If no live request owns it, it is abandoned.

- **Live requests.** The gateway keeps the write ids of its running staged writes (large PUTs, staged parts,
  assemblies) in process. A request adds its write id before its start transaction, and removes it once it has
  finished, whatever the outcome, after its last transaction has resolved or been given up on. One gateway runs in one
  process (`GatewayAlreadyStarted`), so an entry whose write id is not in the set belongs to no running request:
  its request ended without tombstoning it, or ran before a restart
- **Sweep.** Every `inFlightSweepInterval` (default 1 min, my call), and once at start, a settled walk of the
  in-flight tree. For each live entry whose write id is not in the set: one transaction replaces it with a failure
  tombstone (`committed = false`) under its `KeyRevision` as read (the pin), and queues its `PurgeInFlight` (due after
  `TombstonePurgeDelay`) and, due at once (nothing can have read uncommitted staging), `FreeObject` of an
  `ObjectUpload`'s root object or `FreeTree` of an `Assembly`'s (the segments belong to the parts, A6)
- **Races.** A request whose commit is still unresolved when the request gave up (`ServiceUnavailable` after an
  unknown outcome) may yet commit: whichever of the commit and the sweep commits first changes the entry, and the
  other fails its `KeyRevision` requirement. If the sweep fails that way, the entry is now a tombstone and is skipped
  at the next sweep. No minimum age is needed (my call), since the set is exact
- A sweep that finds a tombstone does nothing: its purge was queued with it

## Configuration

`GatewayConfig` gains `cleanupParallelism` (4), `cleanupBatch` (64), `cleanupPollInterval` (5 s) and
`inFlightSweepInterval` (1 min). `dataGracePeriod` exists.

## Tests

- Each handler: the happy path; every object it should free is proven deleted afterwards, and nothing else is
- Reruns: each handler interrupted after each of its steps (a test seam failing the n-th transaction or the n-th
  free), then run again, frees everything once and removes its entry
- `net.reportCommitAsUnknown` on each handler's transactions: the entry is handled again and ends removed
- Due times honoured with a test clock; key order; an entry due later than the poll is not touched
- `PurgeTombstone`: the key overwritten, deleted again (a later tombstone), the bucket deleted, the bucket deleted and
  recreated (another `creation_id`); uploads tree likewise
- `FreeUploadRemainder`: taken and untaken parts of both kinds, more parts than one batch, a bit past 10000
- `FreeBucket`: a bucket with live, aborted and completed uploads left in its uploads tree, and tombstones in its index;
  a `FreeUploadRemainder` and a `FreeBucket` of one upload, in either order
- An unparsable entry and a repeatedly failing entry do not block the entries after them
- The sweep: a gateway stopped during a large PUT, a staged part and an assembly, then restarted: their data freed; a
  running request's entry untouched; a request whose failure transaction could not commit (its entry freed while the
  gateway runs); a commit racing the sweep
- End to end: after a workload of PUTs, overwrites, DELETEs, multipart uploads (completed and aborted) and a
  DeleteBucket, with the queue drained, every data segment, tree node and root object the workload allocated is
  proven deleted except those of the objects still present (if the fixtures can enumerate a pool's objects, the
  pools' object counts return to their baseline instead)
- `PinAudit` over all of it

## Left to the builder

- Class names, file layout, batch sizes within `SizeLimits`, the test seams
- How the drainer reads the lowest keys (`foreachInRange` from the minimum, or the first node)
- Whether `Frees.free` batches reads of metadata
- `RecordedRootManager`'s details, or the fallback above

## Carried to later chunks

- The backlog: take-over of a down gateway's queue, tasks and in-flight tree
- A9: the queue's deletes join its right-end inserts as contention on the queue's nodes

## As built (2026-12-18)

Decisions taken while building, beyond the text above:

- The drainer, its handlers and the sweep are in a package of their own, `cleanup`, and the drainer is started by
  `CleanupDrainer.start(gateway, buckets, clock)`, not by `Gateway.start`, so `gateway` does not import `cleanup`.
  A8's program must call it. It stops with the gateway (`Gateway.onStop`)
- `Frees.free` retries only collisions and unknown outcomes; any other failure fails the step
- `TreeFrees.freeSegmentTree` turns a callback failure into `StopRetrying`, so the step fails. `freeRecordedTree`
  cannot: in Aspen's `KeyValueListNode.deleteList` a failing `onEntry` is retried without end, and an `InvalidObject`
  reading a list node can leave the call hanging (documented in `TreeFrees`). The drainer bounds each handler by
  `CleanupDrainer.HandlerLimit` (10 minutes): past it the entry counts as failed, the handler keeps running, and a key
  whose handler never ends stays excluded until restart
- The drainer's workers refill from fresh reads of the queue while a slow handler runs, so a slow entry holds up only
  its own worker; concurrent `drainOnce` calls are chained; the loops survive synchronous throws
- Every handler decides from settled reads; its writes go through the unsettled trees under the revision read
- `UploadRecords.walkParts` is shared by `Uploads` and `FreeUploadRemainder`; `partFrees`, the rule for one part
  record's data, by `FreeUploadRemainder` and `FreeBucket`
- `StagedRoot.commit` re-reads the in-flight entry before each retry, and fails `StagedRoot.Retired`
  (`ServiceUnavailable`, with no failure transaction) when the sweep has retired it
- The sweep takes the live set as a function (`InFlightSweep(gateway, live)`), by default `gateway.liveWrites`
- The end-to-end test compares pointers (every object the workload allocated, read from entries and records before
  each overwrite or deletion), not pools' object counts: the counts cannot return to a baseline, since the live
  objects, the queue's and the in-flight tree's nodes remain

Review notes deferred (none affects correctness):

- `InFlightSweep.sweepOnce` buffers the whole in-flight tree
- A failed settled read of the in-flight entry on a commit's retry ends the commit instead of retrying it
- An abandon after the sweep retired the write fails `IllegalStateException`, though harmless
- An unparsable value inside a tree `FreeBucket` frees leaves Aspen's retry loops running until restart, one per
  attempt
- `FreeBucket`'s delay uses the deleting gateway's `dataGracePeriod`, so `dataGracePeriod` should be the same on every
  gateway of a service
- `BucketDeletionTask` and the sweep stamp due times with `System.currentTimeMillis`, not the drainer's clock
