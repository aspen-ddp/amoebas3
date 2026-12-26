# A1: The Aspen backend's data model, write paths and their safety arguments

Date: 2026-12-17. Status: approved. Chunk A1 of `2026-12-16-s3-server-design.md` (the parent design).

**Amended 2026-12-17 (A4):** an object's or part's segment tree is rooted in a **root object** of its own, a KV
object allocated when staging starts and kept for the data's life, instead of in the entry that names the tree. The
root never moves, so the "root moves once" problem below is gone. The sections changed are marked "(amended, A4)";
`2026-12-17-a4-large-objects-design.md` builds it.

Companion to `../aspen/docs/potential_integrations/s3.md` (the outline). Where this note and the outline differ, this
note wins: it settles the outline's open questions and changes its data model in the places named below.

## Intent

Every write path of the Aspen backend has to satisfy Aspen's invariants (the pin rule, one update per object per
transaction, storing every allocated pointer) and recognise its own committed attempt after
`TransactionOutcomeUnknown`, while keeping S3's strong read-after-write consistency across gateways. These arguments
depend on each other (tombstones make inserts replay safe, which the staging and multipart paths rely on), so they
are made once, here, before A2 to A7 build them.

## Goals

- Settle the outline's open questions: the pin for a new key, whether a hit can be stale, segment size, part
  alignment, the GC grace period
- A data model that A2 to A7 can implement without revisiting Aspen's rules
- For every write path: its transactions, the pin of each, why a replay is harmless where a transaction is marked
  `replaySafe`, and how a retry after `TransactionOutcomeUnknown` recognises its own commit
- No disk wasted by partly filled segments on FSIF pools, beyond what repacking and the final segment's placement
  leave open (below)

## Non-goals

- Code. A1 is reading and writing only
- Failure detection of down gateways and take-over of their queues and tasks (`Backlog.txt`)
- Phase 2 and 3 features. The model leaves room for data-free copies and versioning but does not design them
- The implementation of `FinalSegmentAllocator` (only its interface is fixed here)
- Where the bucket registry, access-key tree and gateway registry are rooted (A2)

## Anti-goals

- Any transaction without a pin that is not provably replay safe
- A read path that can return a state older than a write whose response was already sent
- An S3 operation that waits for a background task (a PUT onto a tombstone, for instance)
- Host-side code beyond the root manager (decision 6). Hosts load amoebas3's jar for its `RootManagerFactory`
  only: no custom finalization actions, no system durable tasks; all background work runs client side, in the
  gateway. If a later chunk finds a write path that needs more host-side code, that is a decision to bring back, not
  to take in the chunk

## Decisions made with the user

1. **Tombstones.** Deleting an object, or anything else whose key a replayed insert could bring back, replaces the
   value with a tombstone instead of removing the key. A PUT onto a tombstone replaces it at once, like any overwrite.
   Tombstones are purged in the background once no transaction that could have inserted the key can be replayed
2. **Gateways are first-class.** Each gateway has a UUID and a state object holding its cleanup queue and the
   durable tasks it runs. Cleanup is drained by a durable task in the gateway that queued it
3. **Segments are full-size Aspen data objects**, sized by the data allocator's `maxObjectSize`, because FSIF stores
   every object in a slot of the pool's segment size. An object's final segment is placed by a
   `FinalSegmentAllocator` that picks a location by size
4. **An object of more than one segment is a DataObjectTKVL of segment pointers keyed by offset**, so the segment
   holding an offset is found by arithmetic when segments are uniform. (amended, A4) The tree's root lives in a
   **root object** of the object's own, allocated when staging starts, and the index entry names that object
5. **Multipart parts write their data straight into segments; their part sizes matter only while the upload is in
   progress.** Completion builds the object's tree from the parts' segments without copying data. An upload whose
   parts do not line up with segments becomes visible at once and is repacked into full segments by a background
   task (option 3 of the conversation)
6. **Tree roots live in the entries that name the trees** (amended, A4: except segment trees, below), through
   amoebas3's own root manager, so Aspen hosts
   load amoebas3's jar (`aspen host --load-jars`): TKVL split and join finalization actions run on the hosts and
   rebuild a tree's root manager from the host's type registry (`SplitFinalizationAction`,
   `JoinFinalizationAction`). This is the compelling reason for jars on hosts; AmoebaFS does the same

## Approaches considered

- **Pin for a new key.** Chosen: tombstones plus `replaySafe` (decision 1). Rejected: per-gateway pin objects
  updated by every new-key PUT (an extra write per PUT, and PUTs on one gateway collide); updating the bucket record
  (a hot spot for every PUT in a bucket); a two-transaction placeholder insert (two transactions per PUT)
- **Finding tombstones to purge.** Chosen: a cleanup queue written in the deleting transaction. Rejected: lazy
  purging by sweeps and listings (delete-heavy buckets carry runs of tombstones every listing steps over). The queue
  is per gateway rather than striped system-wide (decision 2)
- **Parts that do not line up with segments.** Chosen: visible at once, repacked in the background. Rejected:
  keeping the partly filled segments (wasted disk, no arithmetic lookup); repacking inside
  CompleteMultipartUpload (copies nearly the whole object while the client waits)
- **Where tree roots live.** Chosen: in the entry naming the tree, through a custom root manager (decision 6).
  Rejected: a small KV host object per tree for Aspen's built-in `KVObjectRootManager` (no jars, but an allocation
  per large PUT and part, and a read more per large GET); a fixed segment table of pointer blocks instead of a TKVL
  (never splits, but departs from the DataObjectTKVL and needs a searched variant for objects awaiting repack)
- (amended, A4) **Where segment trees' roots live.** Chosen: a root object per object (and per part), with
  `KVObjectRootManager`. A staged tree's root would otherwise have to move from the in-flight entry to the index
  entry at commit while split finalization actions from staging may still be pending; Aspen gives a client no way to
  wait for them, and following the move needs a forwarding root manager. The allocation and the extra read per GET
  that this approach was first rejected for are negligible beside the two or more 8 MiB segments of every object
  that has a tree. The root object also has room for in-progress state and, later, a copy's reference count

## Data model

### Gateways

- A gateway is configured with a UUID. A **gateway registry** (rooted in A2, beside the bucket registry) maps it to
  the gateway's **state object**, created on first start with `runIdempotentCreate`-style recognition
- The state object holds:
  - the root of the gateway's **cleanup queue**, a KV TKVL keyed by `(due time, random UUID)`
  - the pointer of the gateway's `SimpleTaskExecutor` executor object: the durable tasks it is running
  - the root of the gateway's **in-flight tree**, a KV TKVL keyed by staging id, holding the staging entries of
    PUTs and UploadParts in progress on this gateway (below)
- A gateway resumes its own tasks on restart. Everything in its in-flight tree that no live request owns at restart
  is abandoned and gets cleaned up (below)

### Tree roots

- A TKVL's root (`Root`: tier, ordering, node allocator, root node) is kept by its `RootManager`, which reads it and
  rewrites it when the root node splits or a root reduction runs. Aspen's `KVObjectRootManager` keeps it as the
  value of a fixed key in a fixed KV object, which only suits roots held in fixed objects: the gateway's trees (in
  its state object)
- (amended, A4) A segment tree's root is kept by `KVObjectRootManager` in its **root object**, a KV object
  allocated (from the index allocator) by the transaction that starts staging and named by the in-flight entry, then
  by the index entry or part record. While staging it also holds the staging state, removed by the commit
- Every other tree's root is a field of a value stored under a key of another KV TKVL: a bucket's index and uploads
  roots in its registry value. Keys move between nodes when their tree splits or joins, so the host is found by looking the key
  up in its tree, not by a fixed pointer. amoebas3 provides one `RootManager` and its `RootManagerFactory` for this
  ("root in an entry": the tree and key holding the value, and how to read and replace the root field in it), with
  a type UUID that never changes, registered through an `AspenTypeProvider` the hosts load
- A root update rewrites the host entry under its `KeyRevision`, so it collides with nothing but a write of that
  entry
- The root manager's encoding names the tree's owner (a bucket's creation id, an object's or part's write id). A
  missing host entry, a tombstone, or an entry of another owner reads as an empty tree, so a finalization action
  pending for a tree whose key was since deleted or reused finishes without effect (refined in A2's design)
- (amended, A4) A staged tree's root never moves: it stays in its root object from staging to the data's freeing.
  Freeing a root object while a split of its tree is pending needs Aspen to finish such actions without effect
  (`../aspen/Todo.txt`, "a TKVL finalization action retries forever once its root's host object is deleted"); A7,
  which frees them, depends on that fix
- Trees' nodes (index, uploads, in-flight, segment trees, part tables) are allocated from the bucket's or gateway's
  index allocator, never from the data allocator: an FSIF data pool would spend a full slot on each node (my call)

### Buckets

- **Bucket registry**: bucket name -> bucket record (owner, creation time, the roots of its index tree and uploads
  tree, the allocators for index, upload and data objects, and the pointer of the bucket's **state object**)
- **Bucket state object**: a small KV object per bucket holding its lifecycle state (live, or deleting with the
  deleting request's id). Content writes guard its state key (below); keeping it out of the registry keeps those
  guards off the registry nodes, so CreateBucket never collides with PUTs into other buckets (my call)
- **Index tree**, one per bucket: a KV TKVL with ByteArray ordering (S3's UTF-8 byte order). Key: the object key.
  Value (amoebas3's protobuf, never Aspen's `codec.proto`): one of
  - a **tombstone**: the time of the delete (HLC timestamp)
  - an **object entry**: size, ETag, checksums, content headers, `x-amz-meta-*`, last-modified, owner, the **write
    id** of the request that wrote it (a UUID chosen per request, used to recognise retries), and the data:
    - **inline**, for objects of at most 4 KiB (my call: larger values make index nodes hold fewer keys and listings
      slower)
    - **one segment pointer**, for objects that fit in one segment (no tree of their own)
    - **a tree**: (amended, A4) the pointer of the root object of a DataObjectTKVL of segment pointers keyed by the
      segment's offset, plus the segment
      size, a flag saying whether the segments are uniform, and for a multipart object the part count and a pointer
      to its part table (below)
- **Uploads tree**, one per bucket: a KV TKVL holding, for multipart uploads,
  - upload records keyed by `(object key, upload id)` (ListMultipartUploads' order): initiation time, owner,
    metadata, checksum algorithm and type. Removed with tombstones, like index entries
  - part records keyed by `(upload id, part number)`: size, ETag, checksum, last-modified, write id, and (amended,
    A4) the pointer of the root object of the part's own DataObjectTKVL of segment pointers (the tree it was staged
    into), so part records stay small
  - Upload ids are issued so they sort by creation (the library's contract): a time-ordered UUID in hex

### Segments and their placement

- A **segment** is an Aspen DataObject written whole at allocation and never updated. Its size is the data
  allocator's `maxObjectSize` (at most 8 MiB, the per-object cap). Every segment except an object's last is full,
  apart from those of an upload awaiting repack
- **`FinalSegmentAllocator`**: given the number of bytes the final segment holds, returns the `ObjectAllocator` to
  allocate it from, so that a few bytes do not take a full 8 MiB FSIF slot. Its implementation is left open; the
  first one may return the data allocator for every size. It is used for: an object's last segment, a single-segment
  object, and a part's last partial segment
- A request knows its last segment in advance from its declared length (`PutObjectRequest.length`, the part's
  length; the core fails a body of another length with `IncompleteBody` and nothing commits), so the final segment
  needs no extra buffering
- Pool configuration: `maxObjectSize` is `min(ida.maxObjectSize(slice), 8 MiB)`. On an erasure-coded FSIF pool
  whose slot is larger than an 8 MiB segment's share, every segment still leaves part of each slot empty: such pools
  should be configured with slots sized for 8 MiB objects (README note for operators)
- Memory: a segment is allocated with its content, so a request buffers the segments of its current transaction
  only. The transaction size limit (32 MiB per store) bounds that to a few segments per request

### Lookups

- With uniform segments, the segment holding byte `o` is the one keyed `(o / segmentSize) * segmentSize`, read with
  an exact TKVL lookup; a range's segment keys are known before any read, so they can be read in parallel
- Without (an upload awaiting repack), the segment is the one with the greatest key at or below `o`: one descent of
  the same tree
- Part boundaries (`partNumber` GET, `partsCount`): uniform parts are arithmetic from the part size; otherwise the
  **part table**, a DataObject (or small DataObjectTKVL) written at completion listing each part's size and checksum

### Reads

- A hit can be stale in the same window as a miss: stores serve applied state only, so a reader can restore the
  revision a committed but unapplied write replaces. Every read of metadata (bucket registry, index tree, uploads
  tree, an object's tree and part table) therefore uses a settled reader (`settledReaderBy(deadline)`, through
  `KVObjectRootManager`'s `readWith` for the KV trees). It costs extra only while a writer holds a lock on the
  object read. A read that reaches its deadline fails with 503 rather than serve a possibly stale state (my call:
  deadline configurable, default 10 s)
- Segments are written once, at allocation, and never change: ordinary reads
- Tombstones read as absent everywhere: GET and HEAD answer `NoSuchKey`, listings skip them

## The cleanup queue

- Entries, each with its due time in the key:
  - **purge tombstone**: tree (index or uploads tree of a bucket, or the gateway's in-flight tree), key, the
    tombstone's revision
  - **free data**: segment pointers, or (amended, A4) a root object, freed with its tree and segments (and part
    table), or with its tree but without the segments (a listed part's tree after Complete)
  - **free bucket**: a deleted bucket's trees and state object
  - **free upload remainder**: bucket and upload id; deletes the upload's remaining part records (under their
    `KeyRevision`) in batches and frees their trees and segments, or only the trees of parts a Complete listed
    (recorded in the entry)
- **Due times.** A tombstone written at HLC time `t` is due at `t + Horizon + MaxStartLead + expiry margin + skew
  margin` (20 s + 2 s + 8 s + a skew margin: about a minute; my call: 60 s). Data is due after a **grace period**,
  so GETs in flight usually finish: one configurable value, default 15 minutes, independent of object size (my call;
  multi-request downloads are protected by `If-Match`, as the outline says)
- **Writing.** The transaction that creates the garbage inserts the entry, in the queue of the gateway running it.
  The key is new and random; the transaction is pinned by its own write (below), so the queue insert needs no pin
- **Draining.** A durable task per gateway takes due entries in key order. Each entry is handled by one transaction
  that also deletes the entry under its `KeyRevision` (the pin), except where noted:
  - purge tombstone: delete the tombstone under its `KeyRevision` at the revision queued. If the key holds anything
    else (a PUT replaced it, a later delete wrote a newer tombstone with its own entry), drop the entry only
  - free data: decrement each segment's refcount to 0 (a `RefcountUpdate`, itself a pin), a batch per transaction
    within the size limits. A tree larger than one transaction becomes its own durable task, whose steps free
    batches and record progress in the task object
  - free bucket: as free data, for each of the bucket's trees (`deleteTree`) and remaining segments
- A gateway's queue appends at its right end. Concurrent deletes on one gateway insert disjoint keys (per-key
  requirements let them commit together), but node splits contend: part of the A9 benchmarks

## Why `replaySafe` on a new-key insert is sound

A new-key insert requires `DoesNotExist(k)` and writes `k`. That is no pin: if `k` is later removed, a delayed replay
of the insert could commit again and bring the old value back. With tombstones, nothing removes `k` except a
purge, and a purge waits until every transaction that could have inserted `k` before the delete is past the point
where any store would join it:

1. Any insert `T` of `k` that committed before the delete `D` started before `D`, and `D` wrote the tombstone at HLC
   time `t >= T.start`
2. A store refuses a prepare for a transaction it does not hold whose start is below its forget floor (now - horizon,
   with `MaxStartLead` and the cache watermark, `server/transaction/CLAUDE.md`). Stores that still hold `T` resolve
   it, they do not replay it, and `T` is past the expiry margin by then
3. The purge runs at `t + Horizon + MaxStartLead + expiry margin + skew margin` or later, so by then no store
   accepts a replay of `T`, and `k` becomes absent only after the replay window has closed
4. A replay that comes while the tombstone is there fails `DoesNotExist`

So every insert of a key into a tree whose keys are only ever removed through tombstones is marked
`replaySafe("tombstones: a key is absent only after its replay window closed")`. This covers the index tree, upload
records in the uploads tree, and the in-flight tree. Part records do not need it (below).

## Write paths

Notation: "pin" names the write that pins the transaction; "retry" says how a retry after
`TransactionOutcomeUnknown` (with `StopRetrying.collisionRetry()` and `mayHaveCommitted`) recognises its own commit.
Every read inside a retry closure that decides "did my attempt commit" is a settled read.

### Bucket operations

- **CreateBucket**: insert the name into the bucket registry with `Registry.prepareRegister` (its insert requires
  the registry node's revision: a pin; bucket creates are rare, so serialising them costs nothing) and allocate the
  bucket's index and uploads tree roots, whose pointers the record holds. Retry: a record with this request's
  owner and creation id (a UUID in the record) is this request's: success; another owner's: `BucketAlreadyExists`;
  the same owner's with another id: `BucketAlreadyOwnedByYou`
- **Bucket guard on writes.** Every transaction that adds content to a bucket (PUT, Complete, CreateMultipartUpload,
  UploadPart) holds a shared key guard (`Transaction.guardKeys`) on the state key of the bucket's state object at
  the revision read. Guards do not collide with each other; they collide with a write of that key and with
  whole-object requests on the state object, which nothing but DeleteBucket makes
- **DeleteBucket**: one transaction marks the bucket "deleting" (rewrite the state key under its `KeyRevision`: pin)
  and enrolls a **bucket deletion** durable task in the gateway's executor. From its commit on, every content
  write's guard fails, and requests reading the state answer `NoSuchBucket`. The request then waits for the task's
  result. The task's steps:
  1. Scan the index tree (settled) for an object entry. Uploads are discarded with the bucket (the library's
     contract), so only index entries refuse
  2. If one is found: clear the mark (pin: `KeyRevision`); result `BucketNotEmpty`
  3. Otherwise: delete the registry key under its `KeyRevision` (pin) and queue **free bucket** (its trees and state
     object) in the same transaction; result success
  - Retry of the marking transaction: the state key holds this request's id. Each task step is recorded done in the
    task object, as every `SteppedDurableTask` step is
  - A gateway that dies after marking resumes the task on restart and finishes it either way; the client got no
    answer, so either outcome is acceptable. Until take-over exists (`Backlog.txt`), a dead gateway's deletion waits
    for its restart, like the rest of its cleanup
- **HeadBucket, ListBuckets, GetBucketLocation**: reads only

### Small PUT (inline or a single segment)

One transaction, after the digests verified:

- Allocate the segment (single-segment objects, through `FinalSegmentAllocator`); its pointer goes into the entry
- Write the object entry at `k`:
  - over an object entry or a tombstone: `KeyRevision` of `k` as read (pin). If the replaced entry has data
    outside the entry, queue **free data** for it
  - `k` absent: `DoesNotExist(k)` plus `replaySafe` (argument above)
- Retry: read `k`. This request's write id: success. Absent: the attempt did not commit (a committed attempt leaves
  at least a tombstone until well after the retry; the purge waits a full replay window past the delete, which
  itself follows the commit), so retry. Anything else: this attempt may have committed and been overwritten; it
  must not be redone, and success cannot be shown, so fail with `InternalError` (500), which S3 clients retry as a
  new request (my call)

### Large PUT (more than one segment)

(amended, A4: the tree's root lives in a root object; A4's design gives the transactions in full)

- **Start**: one transaction allocates the object's root object (holding the DataObjectTKVL root and the staging
  state: bucket, key, write id) and inserts an in-flight entry (staging id: the write id; value: the root object's
  pointer) into the gateway's in-flight tree with `DoesNotExist` plus `replaySafe` (the in-flight tree uses
  tombstones)
- **Staging**: as the body streams in, each transaction allocates the next segments (the last one through
  `FinalSegmentAllocator`) and inserts their pointers into the object's tree. The tree is a DataObjectTKVL with one
  writer, so every node write requires the node's revision: a pin. Retry of a staging step: the tree already holding
  the step's offsets means it committed
- **Commit**, after the digests verified: write the object entry at `k` as in the small PUT, naming the root
  object; remove the staging state from the root object (`KeyRevision`: a pin, which makes the whole transaction
  pinned); replace the in-flight entry with a tombstone (`KeyRevision`) and queue its purge
- **Failure** before commit (body error, digest mismatch, client gone): queue **free data** for the root object
  and tombstone the in-flight entry, in one transaction
- **Abandoned** (the gateway died): on restart, the gateway frees every in-flight entry it finds, as above. Their
  owners died with the process
- Retry of the commit: the root object's staging state is gone only if the commit removed it (nothing else does
  while the request lives), so a large PUT proves its own commit even when `k` was overwritten since. No 500 is
  needed here

### Multipart upload

- **CreateMultipartUpload**: insert the upload record at `(k, uploadId)` with `DoesNotExist` plus `replaySafe`
  (the uploads tree removes upload records with tombstones). Retry: the record exists with this request's id
- **UploadPart**: stage the part's segments exactly as a large PUT stages an object: an in-flight entry naming a
  new root object and its DataObjectTKVL (amended, A4), segments allocated into it, the part's last partial segment through `FinalSegmentAllocator`.
  The commit, after the digests verified:
  - holds a shared guard on the upload record `(k, uploadId)` at the revision read. Complete and Abort rewrite that
    key (tombstone), so a part committing after either fails the guard (`NoSuchUpload`), and a replay of this
    transaction after the upload ended fails it too: that is why part records need no tombstones
  - writes the part record at `(uploadId, partNumber)`: over an earlier part (re-upload): `KeyRevision` (pin), and
    queue **free data** for the replaced part's tree; new: `DoesNotExist`. The record names the part's tree. With
    the guard, a replay can commit only while the upload is open; part records are removed only by Complete and
    Abort, which end it, so while it is open the key holds this part or a replacement and the replayed
    `DoesNotExist` fails. The transaction is pinned by the in-flight tombstone either way
  - tombstones the in-flight entry (pin) and queues its purge
  - Retry: the part record holds this request's write id
- **CompleteMultipartUpload**: validate with `Multipart.complete`. Build the object's DataObjectTKVL, in a new root
  object (amended, A4), from the listed
  parts' trees (pointers only; no data moves) and the part table, in as many transactions as the size
  limits need, each a staging step as for a large PUT (pin: the tree node revisions). Then one transaction:
  - writes the object entry at `k` (pin or `replaySafe`, as a PUT), uniform if every listed part but the last is a
    multiple of the segment size
  - tombstones the upload record (`KeyRevision`: pin) and queues its purge
  - deletes the part records (each under its `KeyRevision`) and queues **free data** for the trees of the listed
    parts (the trees only: their segments now belong to the object's tree) and for the trees and segments of parts
    not listed
  - if not uniform, enrolls a **repack** task in the gateway's executor
  - If it does not fit one transaction (thousands of part records), the part records are deleted later: the same
    transaction queues a **free upload remainder** entry (bucket, upload id), whose drain deletes the remaining part
    records in batches and frees what they hold. The upload record's tombstone already stops every reader and
    writer of the upload, and the queue entry survives a crash (my call)
  - requires every listed part record at the exact revision whose tree it copied (`deletesAtRevision`), so a
    re-upload of a listed part during the build aborts the commit. Complete then starts over from the current part
    records, and the client's ETag for that part no longer matches: `InvalidPart`, as on S3 (my call)
  - The object tree under construction has its own in-flight entry, of a kind that frees **the root object and
    tree only, never its segments** (they belong to the parts until the commit), so an abandoned or losing Complete frees nothing a part
    still owns
  - Retry, and a client's retry of Complete after the upload is gone: the object at `k` has the ETag these parts
    produce (`Multipart.retried`), as the library requires
- **AbortMultipartUpload**: tombstone the upload record (pin) and queue **free upload remainder**, which deletes
  the part records and frees their trees and segments. Retry: the record is a tombstone
- **ListParts, ListMultipartUploads**: settled reads of the uploads tree, skipping tombstones

### Repack

Superseded by `2026-12-25-repack-design.md`: copies share a root object, so the tree is replaced inside it.

A `SteppedDurableTask` in the gateway's executor, enrolled by the Complete that produced a non-uniform object:

- Steps copy the object's bytes into full segments (the last through `FinalSegmentAllocator`), building a new
  DataObjectTKVL in a new root object (amended, A4). The new segment pointers live in the new tree, whose root
  object's pointer the task object holds (allocation rule);
  each step's pin is the task object's step record
- The final step, in one transaction: rewrite the object entry under its `KeyRevision`, only if it still names the
  old tree, to name the new tree, uniform. ETag, checksums, last-modified and write id are unchanged. Queue **free
  data** for the old tree. If the entry changed (overwritten, deleted), free the new tree instead
- Readers in flight keep reading the old tree until its grace period ends

### DELETE and DeleteObjects

- **DeleteObject** of an object entry: replace it with a tombstone under its `KeyRevision` (pin); queue the
  tombstone's purge and, if the entry had data outside it, **free data**. Of a tombstone or an absent key: no write,
  success (S3's answer)
- **DeleteObjects**: the same per key, batched (one `prepareUpdates` per transaction, within the size limits). Each
  key is independent; a collision on one key retries that key
- Retry: the key holds a tombstone (whatever wrote it, the object is gone, which is what the client asked for)

## What later chunks inherit

- A2: the "root in an entry" root manager, its `AspenTypeProvider` and the jar hosts load; the gateway registry
  beside the bucket and access-key registries; bucket state objects, bucket operations and the bucket guard
- A3: the index entry format, the small PUT, tombstones, reads with settled readers, the write id
- A4: segments, `FinalSegmentAllocator`, the in-flight tree, root objects, the large PUT, range GET
- A5: listings skipping tombstones and seeking past common prefixes
- A6: the uploads tree, multipart, part table, repack
- A7: the cleanup queue and its drainer, abandoned in-flight entries, free bucket
- A9: the gateway queue's and the index tree's right-end inserts, concurrent part commits

## Left to the builder

- Protobuf field layouts, key encodings (fixed-width big-endian numbers in composite keys), class names
- The batch sizes per transaction, within `SizeLimits`
- The settled read deadline, tombstone delay and grace period defaults' configuration form
