# Shared root objects and CopyObject

Date: 2026-12-25. Status: implemented. It was item 2 of Phase 2 (`Todo.txt`).

"L" is `../async-s3-server`, "A" is this repository. "Rooted" means an object whose data is a tree of segments in a
root object (over 8 MiB, or a multipart object of several parts). "Rootless" means inline or one segment.

## Intent

Let clients copy an object, within a bucket or between buckets, without moving its data. s3fs renames, chmods and
touches files with CopyObject, and the data lake engines Phase 2 targets need it. Later items build on sharing: repack
(4) replaces the tree inside a shared root object.

## Goals

- CopyObject for every object up to S3's limit of 5 GiB, across buckets. A rooted object is copied in one transaction
- Data is freed once nothing refers to it, and never before: through races, retries, unknown outcomes and crashes
- No extra read or write in the request path of a DELETE, or of a PUT or Complete that overwrites
- Copying an object onto itself (new metadata) moves no data

## Non-goals

- UploadPartCopy (3), tags (8), permission to read the source (5), versions, encryption
- Copying many times at once from one source quickly: such copies take turns (Approaches)
- Moving data to the target bucket's data allocator

## Anti-goals

- A segment or tree belonging to two root objects (partial sharing)
- Ignoring a header the server does not support and whose effect the client relies on: it is refused

## Constraints

- Aspen's transaction rules, as in A1: a pin in every transaction, one update per object per transaction
- `Todo.txt`'s rules. Aspen's own refcounts of root objects and segments stay at 1
- No existing data: formats change in place

## Approaches

**When a reference is taken away.** The user chose the first; it changes the rule in `Todo.txt`, which had the second.

- **Chosen: in cleanup.** A delete or overwrite queues `FreeObject`, as today. When it falls due, cleanup lowers the
  count, or frees the data if it was 1. The request path is unchanged, and an entry's reference outlives the entry, so
  a copy can never revive freed data. The count reads high until cleanup runs
- In the request: exact at once, but every delete or overwrite of a rooted object also reads and writes its root
  object, and batch deletes of copies of one object collide on it

**How references are recorded.** The user chose the first.

- **Chosen: one counter** in the root object. Small and constant in size. Simultaneous copies of one source collide
  and retry, so in effect they take turns; copies of different objects do not affect each other
- One key per reference: such copies would not collide, but the root object, which a GET reads for every segment, grows
  with each copy, and finding the last reference takes a second cleanup step

If the counter proves slow, a gateway can queue its own copies of one source, with no format change.

## Behaviour

| Request | Answer |
|---|---|
| Copy, `x-amz-metadata-directive: COPY` or absent | the source's metadata; any metadata sent is ignored |
| `REPLACE` | the request's metadata only |
| Any other directive | `InvalidArgument` |
| Onto itself without `REPLACE` | `InvalidRequest` |
| Source bucket or key missing | `NoSuchBucket`, `NoSuchKey` |
| Source larger than 5 GiB, onto itself included | `InvalidRequest`, as S3: clients use UploadPartCopy (3) |
| A false `x-amz-copy-source-if-*` condition | 412 `PreconditionFailed`, never 304 |
| `If-Match`, `If-None-Match: *` | on the object replaced, exactly as on PUT |

- The copy keeps the source's ETag, checksum and parts count (so `partNumber` GETs work on it). AWS gives a copy of a
  multipart object a new, plain ETag, which would mean reading all its data. Ceph keeps it, and L's interface already
  says so
- Last-modified is the copy's time; the owner is the requester
- `x-amz-copy-source` is `[/]bucket/key`, percent-decoded (a `+` stays a `+`), with an optional `?versionId=`. The
  `versionId` is split off before decoding, so a key may hold an encoded `?`. `versionId=null` is the current object;
  another version, a source without a key, or one that does not decode is `InvalidArgument`
- Source conditions combine as on GET: `If-Match` true overrides `If-Unmodified-Since`, `If-None-Match` present
  overrides `If-Modified-Since`
- Refused with `NotImplemented`: what PUT refuses (`x-amz-tagging`, encryption, Object Lock, ...),
  `x-amz-tagging-directive: REPLACE`, `x-amz-copy-source-server-side-encryption-*`, `x-amz-copy-source-range` (it
  belongs to UploadPartCopy), and `x-amz-checksum-algorithm` unless it names the algorithm of the source's own
  full-object checksum: another would need the data read
- The reply is a `CopyObjectResult`: `LastModified`, `ETag`, and the checksum with its type, if any. At most 8 MiB is
  ever copied, so no keep-alive is needed

## Design: L

- `Router` routes a PUT with `x-amz-copy-source` and no `uploadId` to CopyObject. With `uploadId` it stays refused
- A handler parses the headers into the existing `CopyObjectRequest`. Its `selectSource` holds the source conditions,
  the 5 GiB limit and the checksum algorithm check, all of which need the source's `ObjectInfo`. The copy onto itself
  is refused before the backend is called. The request's body is not used
- `Preconditions.check` gains a way to judge the `x-amz-copy-source-if-*` headers with every failure a 412
- `StorageBackend.copyObject` keeps its `NotImplemented` default. Its scaladoc states the contract, dropping "Phase 2":
  source and `selectSource` are judged on one snapshot, which is also what is copied
- The in-memory backend copies under its lock, sharing the bytes
- The conformance suite covers the table for inline, one-segment, large and multipart objects

## Design: A

### Formats

- **Root object**, beside its Tree and Staging keys:
  - a **count** key, 1 from the root object's allocation on
  - a **layout** key: segment size and `uniform`, both known at allocation
  - a **part table** key: the pointer of a multipart object's part table, written by Complete's commit, in the root
    object's one update there (the one that deletes the Staging key)
- The count has its own key, so changing it does not collide with a write of the tree's root or the layout
- **Index entry**: `TreeData` becomes the root object's pointer alone. `parts_count` stays, as ETags and HEAD need it
- **Rootless multipart objects** (always one part, of at most 8 MiB) have no root object to hold a part table. Their
  entry holds the part's checksum itself, in place of `part_table`; its size is the object's. So they no longer
  allocate a part table, and copying the entry copies it
- Root objects of uploaded parts and unfinished uploads get the same keys. Only `FreeObject` reads the count

### Reading

A GET of a rooted object reads its root object once (settled) for the layout, or the part table, before its first
segment: one small read more than today. HEAD and listings read nothing more.

### FreeObject

`FreeObject` now means "one reference is gone". Its handler reads the root object (settled):

- **Proven deleted**: done, the entry is removed
- **Count above 1**: one transaction lowers the count by one, requiring the count key's revision, and deletes the queue
  entry under its own. Both or neither, so a reference is dropped exactly once
- **Count 1**: the tree and segments are freed as today, then one transaction frees the root object and the part table
  and ends the queue entry. The count stays 1 meanwhile, so an interrupted free starts again and finishes.
  Before freeing anything, and after reading the count, the handler reads its own queue entry again (settled) and stops
  if it is gone. Otherwise a handler still holding an entry that another process, or a commit of unknown outcome,
  already handled would take the count that entry itself lowered to 1 for its own reference, and free data in use
- **Count missing, unparsable or below 1**: `IllegalStateException`; the entry is kept, as for any damaged value

A collision with a copy, or with another gateway's cleanup, fails the handler, and the drainer tries the entry again.

`FreeTree`, and the freeing of uploaded parts, never look at the count: nothing ever shares those root objects. The
parts' *segments* are another matter (next section).

`FreeBucket` runs `FreeObject` for any object entry left in a deleted bucket's index. There should be none, and that
callback may run twice for one entry, so there a count above 1 is **not** lowered: it is logged as an error and the
data kept. That can leak data, where lowering twice could free data still in use.

### Bucket deletion and the parts of completed uploads

A completed object's tree names its parts' own segments. The part records stay until the gateway that ran the Complete
handles its `FreeUploadRemainder`, whose `taken` bitmap is the only record of which segments the object took. If the
bucket is deleted before that, the remainder is dropped and `FreeBucket` frees every part left, segments included. That
is safe today only because the object must be deleted before its bucket. With copies it is not: complete in bucket A,
copy to B, delete the object and then A, and B's object loses its data.

So a bucket is never removed while it holds part records of a completed upload:

- Complete also writes the `taken` bitmap (at most 1250 bytes) into the upload's `Ended` record
- An `Ended` record stays until its part records are gone: its purge is queued by the last transaction of
  `FreeUploadRemainder`, due `TombstonePurgeDelay` after its handling began, no longer by Complete or Abort. The
  remainder entry carries what the purge needs
- `BucketDeletionTask` gains a step between finding the bucket empty and removing its record: for each completed
  `Ended` record in the uploads tree, it deletes the upload's part records and, in the same transactions, queues the
  free of what the object did not take (`CleanupHandlers.queueParts`). The bucket is marked deleting, so no Complete can
  commit and the set is final

The step needs nothing from the gateway that ran the Complete, so a dead one does not block the deletion. Both may work
on one upload at once: records are deleted under their revisions, and either may run again. It normally finds nothing,
as remainders are due at once. `FreeBucket` then meets only parts of uploads never completed, whose segments nobody
took.

A record that does not parse never stops a deletion, as nobody should have to repair one by hand. A damaged upload
record counts as a completed upload whose object took every part: its part records go, their segments are left. A
damaged part record is deleted, or passed over by `FreeBucket`, and what it named is left. What is left leaks if no
object holds it; each case is logged as an error. Data that is damaged or cannot be read does not stop a deletion
either, as the deletion only queues its free: that queue entry alone keeps failing, skipped with backoff. (Such data of
an upload never completed fails its bucket's whole `FreeBucket` entry: the bucket is gone, but its space leaks.)

A damaged bucket state does not stop one: DeleteBucket marks the bucket over it, and a deletion refused as
BucketNotEmpty leaves it live; until then content writes fail. A deletion whose own damaged mark was marked over like
that stops (OperationAborted) unless the bucket still carries its mark or a damaged state, so it never removes a bucket
in use again. A damaged upload record is left out of listings.

A lost state (the state key, or the whole state object, proven deleted or with an unreadable pointer) counts as a
damaged one. Without a state object there is nowhere to put the mark, and none is needed: every content write guards the
state, so none can commit any more. Such a bucket stays read-only, but it can be emptied and deleted.

A bucket record that does not parse says neither whose the bucket is nor where its trees are. Listings leave it out, and
only an administrator can remove it (`bucket-delete-damaged`), losing what the bucket held and leaking its space. The
command also removes a bucket whose record parses without a usable creation id or index root, as its objects cannot be
reached; it refuses any other. A bucket whose index root alone is unreadable reads as empty, so DeleteBucket removes it
too, whatever it held.

A damaged index entry counts as an object, so DeleteBucket answers BucketNotEmpty. A client can empty the bucket as
usual: the entry is listed as an empty object, and deleting or overwriting it works, leaking what it named. Reads of it
fail.

### Why freed data is never revived or shared too late

- Every live entry naming a root object holds one of its references, and the count includes references whose
  `FreeObject` is still queued
- A copy's transaction guards the source's index entry at the revision read. If a delete or overwrite of the source
  commits first, the guard fails. If the copy commits first, the count already includes it before the source's
  `FreeObject` even exists
- So when cleanup reads a count of 1 for a queued reference, no live entry names the root object, and none can again
- Each reference is dropped only after its own grace period, so the last is dropped after all of them, and a GET in
  progress on any copy keeps the grace period it has today

### copyObject

Each attempt starts by reading the source entry (settled), and `selectSource` judges it. Retries read and judge again,
so a source deleted or changed meanwhile is answered as it now is.

One transaction then holds the target bucket live (`prepareGuardLive`), stages the target's entry (`stageEntry`, with
the request's precondition), queues the cleanup of what it replaces, and, by the source's kind:

- **Rooted**: the entry names the source's root object. The count is raised by one, requiring its revision as read in
  this attempt (settled), and the source's entry is guarded at its revision. The guard is shared, so it does not
  collide with other copies. The data stays where it is, whatever allocators the two buckets have. (Today every bucket
  of a service has the same ones)
- **Inline**: the bytes are in the entry
- **One segment**: the segment is read before the transaction, and written to a new one from the target bucket's data
  allocator, as a small PUT does. A segment that allocator cannot hold is refused `NotImplemented`; that cannot happen
  while all buckets share allocators

A rootless copy does not guard its source: it owns its bytes, and is the source as it was when read.

**Bytes are copied** only for rootless objects, as decided in `Todo.txt`: inline bytes are part of the entry, and a root
object for each one-segment object would cost every such PUT an allocation and every GET a read.

**Onto itself** (same bucket and key): the new entry takes the old one's data as it is, one-segment included. The count
does not change and no data is queued to be freed. The entry replaced must be at the revision the source was read at;
otherwise the attempt starts again. The segment still has one owner, so this is not sharing.

**Over another copy of the same data** needs nothing special: the count goes up by one, and the replaced entry's
`FreeObject` lowers it later.

### Retries and unknown outcomes

- Each copy has a write id in its entry, and recognition is PUT's (`recognisedPut`): its own write id is success; the
  state the attempt required means it did not commit, and it tries again; anything else is `InternalError`
- The count changes in the same transaction as the entry, so whatever the outcome it is counted once or not at all. A
  committed copy that was then overwritten is answered 500, and its reference is dropped by the overwrite's cleanup
- Collisions on the count retry under the client's retry strategy, with a counted site of their own (`RetryCounters`)
- Pin: rooted, the count key's revision. Rootless and onto itself, as a small PUT: the target key's revision, or
  `replaySafe` for an absent key

## Testing

- **L**: header parsing with every refusal; the source conditions and their combinations; the XML; conformance
- **A**, on the in-memory network, checking the count and which Aspen objects remain once cleanup has drained:
  - each kind of source, within a bucket and across two; the source deleted first, then the copy, and the reverse
  - ranges and `partNumber` GETs on copies of uniform, non-uniform and one-part multipart objects
  - onto itself, inline, one-segment and rooted; over another copy of the same data
  - a source deleted, overwritten or copied onto itself between a copy's read and its commit
  - several gateways copying one source at once, and dropping its copies at once: the count ends right
  - each unknown outcome, having committed and not; a `FreeObject` interrupted at each step and run again
  - two references dropped at once from a count of 2: the data is freed once
  - a deleted source bucket whose objects have copies elsewhere: the copies stay readable
  - the same with a multipart source whose `FreeUploadRemainder` has not run when its bucket is deleted, with
    one-segment and staged parts, listed and not: with the deletion interrupted and resumed, and with the remainder
    running during it
  - an `Ended` record is not purged before its part records are gone
  - `PinAudit` stays clean
- **s3-tests** added to L's Phase 2 list: `test_object_copy_{zero_size,16m,same_bucket,verify_contenttype,to_itself,
  to_itself_with_metadata,diff_bucket,retaining_metadata,replacing_metadata}`,
  `test_copy_object_{ifmatch_good,ifmatch_failed,ifnonematch_good,ifnonematch_failed}` and the unversioned
  `test_copy_object_dest_if_match`. Expected to keep failing: `test_copy_object_dest_if_none_match` (an ETag in
  `If-None-Match`, refused on writes), the tagging tests (8), and the ACL and ownership ones (5)
- **Smoke**: L's `s3fs.sh` gains rename, chmod and touch of a small and a 12 MiB file, `smoke_boto3.py` a copy. Both
  also run against A's three hosts. s3fs renames files over 512 MiB with UploadPartCopy, so those wait for item 3

## Order of work

1. A: formats, reading, `FreeObject`, and bucket deletion's new step. Clients see no change. Existing tests change only
   where they look at the formats or at when an upload's tombstone is purged
2. L: protocol, in-memory backend, conformance, pass list, smoke scripts; `publishLocal`
3. A: `copyObject`; validation on `scripts/cluster.sh`'s hosts
4. Remove item 2 from `Todo.txt`; update both `CLAUDE.md` files, and L's `README.md` and `Backlog.txt`

## Left to the builder

- Names, key and field numbers, and whether the layout and the part table share a message
- How `stageEntry` reports to a copy onto itself that the entry is not at the source's revision
- How much of PUT's retry loop the copy shares
- Error texts
