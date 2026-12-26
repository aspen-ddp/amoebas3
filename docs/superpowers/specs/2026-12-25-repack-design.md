# Repack of multipart objects

Date: 2026-12-25. Status: implemented. Item 4 of Phase 2 (`Todo.txt`), A6b in A1's terms. All work is in
this repository; async-s3-server does not change.

"Rooted" means an object whose data is a tree of segments in a root object. A tree is "uniform" when every segment but
the last holds exactly `segmentSize` bytes (8 MiB as a rule). A "slot" is what one segment takes on each store of an
FSIF pool, however few bytes the segment holds.

## Intent

Complete builds an object from its parts' own segments, so parts that do not line up with segments leave partly filled
ones. rclone's 5 MiB parts and s3fs's 10 MiB parts waste 37.5% of their slots for as long as the object lives. Repack
rewrites such an object into full segments in the background, to get that space back.

## Goals

- An object that wastes enough slots ends up in full segments, once for all its copies, with no change a client can see
- A rewrite survives crashes and restarts, and goes on from the last segment written
- Data is freed once nothing refers to it, and never before, as in the CopyObject design
- Rewriting never holds up cleanup, and its load on a gateway is bounded

## Non-goals

- Rewriting an object that wastes little: it keeps its non-uniform tree for good
- Rewriting during CompleteMultipartUpload, or merging parts in memory
- A bandwidth limit, or priorities between rewrites
- Taking over a dead gateway's rewrites (item 9)
- A `FinalSegmentAllocator` that places small segments elsewhere

## Anti-goals

- A download that fails, or returns wrong or repeated bytes, because its object was rewritten under it
- A Complete made noticeably slower or likelier to fail by rewrites that are waiting
- A segment in two objects

## Constraints

- Aspen's transaction rules, as in A1: a pin (or a `replaySafe` argument) in every transaction, one update per object
  per transaction, every allocated object's pointer stored by the transaction that allocates it
- `Todo.txt`'s rules. **Bytes are copied**: moving them is the purpose
- No existing data: formats change in place

## Approaches

**Which objects to rewrite.** The user chose the first.

- **Chosen: those wasting enough**, by a gateway setting, default 10% of the object's slots. Catches rclone and s3fs
- Every object with a non-uniform tree: every tree ends uniform, but 100 MiB parts waste only 4%, and the whole object
  would be read and written again to save it

**Where the new tree goes.** The user chose the first.

- **Chosen: a second slot in the same root object**, whose layout says which tree is live. One small transaction
  switches every copy at once, no index entry changes, and a download in progress stays on the old tree
- A separate root object whose tree root then moves into the shared one: node splits still pending against the old
  place would miss the move (why A4 keeps a tree's root where it was created)
- Replacing segments inside the live tree: needs the least spare space, but old and new boundaries rarely meet, so an
  old segment would often be only half replaced
- A1's new root object and changed index entry: predates sharing. Each copy's entry would have to change

**How rewrites wait and run.** The user chose the first. It changes `Todo.txt`, which asks for a durable task.

- **Chosen: a waiting list per gateway and a loop that works through it.** The new tree records how far a rewrite got,
  so nothing else has to
- Entries in the cleanup queue: the drainer reads it from its oldest entry, 64 at a time, and would walk past every
  waiting rewrite on every read
- A durable task per object, enrolled by Complete: each waiting object needs a task object, which Aspen allocates one at
  a time and lists in one executor object of limited size, so a large rclone sync would slow its Completes and could
  make them fail

## What qualifies

Complete knows its parts' sizes and the segment size before it builds anything:

- slots used: the sum over the listed parts of `ceil(partSize / segmentSize)`
- slots needed: `ceil(objectSize / segmentSize)`
- it qualifies if `(used - needed) / used` is above 0 and at least the setting

A uniform tree wastes nothing, so it never qualifies. An object without a root object never does. The setting is judged
at Complete, by the gateway that runs it; changing it later affects only later Completes. At 100% nothing qualifies,
which turns repack off: for operators whose data pool has no fixed slots, where rewriting gains almost nothing.

## Formats

- **Root object**: a second tree key, beside the first. `RootLayout` gains which of the two is live. It starts as the
  first, and only the switch below changes it. An object is rewritten at most once, so the second slot is never reused
- **Root object, the rewrite key**: present from a qualifying Complete's commit until the switch. Names the waiting list
  and the key of the object's entry in it, so that any gateway can cancel the rewrite
- **Waiting list**: a tree keyed as the cleanup queue is (due time, then a random UUID), in a KV object of its own that
  the gateway's state object names, allocated when the gateway is registered. It cannot be rooted in the state object
  beside the cleanup queue: a tree's first insert updates the object holding its root, and Complete inserts into both.
  With both trees empty, that is two updates of one object, which Aspen refuses
- **Waiting list entry**: the root object's pointer, the object's size, and the ids of the bucket's index and data
  allocators as Complete had them. The root object holds none of these, and the bucket may be deleted while a copy
  elsewhere lives on
- **New cleanup entry, `FreeReplacedTree`**: the root object's pointer. Frees the tree a rewrite replaced

## The reference

The rewrite holds one reference of its own in the root object's count, so nothing can free the data under it:

- The root object of a qualifying object is allocated with the count 2: one for the index entry, one for the rewrite.
  Until Complete commits this has no effect: an abandoned assembly is freed by `FreeTree`, which ignores the count
- Complete's commit adds the waiting list entry, due two of the gateway's `dataGracePeriod`s later (30 minutes by
  default). From then on the entry holds the reference. The `FreeObject` of an object deleted or overwritten within one
  grace period of its upload, and not copied, falls due first, so the rewrite is normally cancelled (below) before it
  begins. A drainer running late can let one begin, which costs only work and space.
  *Amended 2026-12-26: this was one grace period, but a `FreeObject` falls due a grace period after the delete, so
  always after such a rewrite*
- The switch removes the rewrite key and hands the reference to the `FreeReplacedTree` entry it queues, which drops it
  once the old tree is freed

**Deleting an object cancels its rewrite.** When `FreeObject` finds the count 2 and the rewrite key present, the two
references left are its own and the rewrite's: no index entry names the object, and none can again (CopyObject's
design). One transaction then lowers the count to 1 under its revision, removes the rewrite key, removes the waiting
list entry under its revision, and replaces the `FreeObject` entry with one due at once, which frees everything. So a
deleted object's space is freed when it is today, however many rewrites wait and even if the gateway that was to rewrite
it is gone. Without this, its data would be held until the loop came to its entry.

The waiting list may be another gateway's. That is safe because every write a rewrite makes requires its entry
unchanged.

Copies made at any time need nothing special: they raise the count and share the root object.

An object deleted later than a grace period after its upload may still be rewritten for nothing, partly or whole, until
its `FreeObject` falls due. Accepted: it costs only work, and space until then. *Amended 2026-12-26, with the due time.*

## The loop

One per gateway, started with its other background work, after the settle period. It takes due entries in key order, at
most `repackParallelism` at a time, and looks again when a rewrite ends, when the next entry falls due, or after
`cleanupPollInterval`. An entry whose rewrite fails is left in place and skipped with the drainer's backoff (5 s
doubling to 5 min), without holding up the entries after it. Sharing code with the drainer is up to the builder.

A rewrite, for one entry:

1. **Look.** Settled reads of the entry and the root object. The entry gone: the rewrite was cancelled or finished
   elsewhere, and this one ends, which is no failure. The same goes for any later step that fails because the entry is
   gone
2. **Find the place to go on from.** The second slot absent: offset 0. Otherwise the offset after its highest key. Only
   the last segment is short, so every key is a multiple of the segment size
3. **Copy**, one transaction per new segment. The bytes come from the old tree, through the stream that serves
   downloads, from that offset on. The transaction allocates the segment and puts its pointer in the new tree, which the
   first one also creates in the second slot. Each requires its offset absent, and guards the waiting list entry at its
   revision, so nothing is written once the entry is gone. The last segment goes through `FinalSegmentAllocator`
4. **Switch**, one transaction: the layout rewritten under its revision (the pin) to name the second slot, uniform; the
   rewrite key removed; the waiting list entry deleted under its revision; `FreeReplacedTree` queued, due after
   `dataGracePeriod`

The pin of a copying step is the tree node's revision. The first step has none, but is replay safe: the slot it requires
absent is never removed while the root object exists. After an unknown outcome a step is recognised by its offset in the
new tree, and the switch by the layout.

ETag, checksums, last-modified, the part table and the count are untouched by the switch. A segment that cannot be read,
or is of another length than the tree says, fails the rewrite, and the object stays as it was. Content is not checked
against the stored checksums, as downloads do not check it either.

Memory: each rewrite holds at most the segment being written and the two its source stream buffers, about 24 MiB.
Space: the old and new data exist together until the old tree is freed, a grace period after the switch.

## Cleanup

- **`FreeReplacedTree`**: by a settled read of the root object. Proven deleted: done. A count above 1: the old tree is
  freed with its segments, then one transaction lowers the count under its revision and ends the entry. A count of 1:
  handled exactly as `FreeObject` handles it, its check that the entry is still queued included
- The old slot's key stays, as an empty tree: what Aspen's tree deletion leaves. Removing it could trip a node split
  still pending on it, and it costs each GET only some hundred bytes
- **`FreeObject`** cancels a rewrite as above. On the last reference it frees the trees in both slots, whichever is
  live. An empty or absent one is nothing to free. This covers a rewrite that stopped halfway
- `FreeTree`, `FreeUploadRemainder` and bucket deletion do not change. The parts' segments stay marked as taken, and
  belong to the old tree until `FreeReplacedTree` frees them

## Downloads

- A GET reads the layout once, at its start, and reads the tree that was live then, to its end
- Today a download lasts as long as its client takes, and that must stay so. If a lookup or a segment read fails and the
  root object now names the other slot, the stream goes on in that tree, at the next byte it owes the client. If the
  layout has not changed, the failure stands
- The next byte will usually fall inside a new segment. `SegmentStream` cuts a segment by the range's start, not by the
  position reached, so it would send bytes twice: it must cut by the position
- UploadPartCopy reads its source through the same stream and gains the same

## Settings

| `serve` option | Meaning | Default |
|---|---|---|
| `--repack-min-savings` | the least share of an object's slots, in percent (0 to 100), a rewrite must save | 10 |
| `--repack-parallelism` | how many objects the gateway rewrites at once | 2 |

`Gateway.describe`, and the command that prints it, also report how many rewrites wait.

## Testing

On the in-memory network, checking the bytes, the count and which Aspen objects remain once everything has drained:

- what qualifies: part sizes on both sides of the threshold, uniform parts, a non-uniform tree that saves no slot, 0 and
  100 percent
- an object rewritten: whole, range and `partNumber` GETs, HEAD and listing equal before and after; the tree uniform;
  one whose data ends up in a single segment; a last segment exactly full
- copies made before, during and after a rewrite; all deleted in each order
- the object deleted or overwritten while waiting, during the copy, just before the switch, and between the switch and
  `FreeReplacedTree`; its bucket deleted too, with and without a copy in another bucket
- a crash after each step, and each unknown outcome, having committed and not: the restarted gateway goes on where it
  was
- two processes rewriting one entry at once: one result, and nothing left over
- a download begun before the switch and still reading after the old tree is freed: every byte once
- an unreadable segment: the object stays readable outside that segment, other rewrites go on, and deleting it cancels
  the rewrite
- a new gateway whose first write is a qualifying Complete
- an object deleted while many others wait before it: freed after its grace period, also by another gateway than the one
  that was to rewrite it, and with that one stopped
- many entries waiting: never more than the limit run, and cleanup is not held up
- an abandoned assembly with the count 2 is freed
- `PinAudit` stays clean

On `scripts/cluster.sh`'s hosts: s3-tests' pass lists and the rclone and s3fs smoke tests still pass; and, with a short
grace period, an object uploaded in 5 MiB parts reads back the same before, during and after its rewrite, and takes
fewer slots. How long the rewrite took is recorded here.

Measured by `scripts/repack.sh` on 2026-12-26, with three hosts and the gateway on one machine (Intel Core i9-12900K, 24
threads, 62 GiB of memory, Samsung 990 PRO NVMe SSD, ext4): an object of 200 MiB in 5 MiB parts went from 40 segments
to 25, and its rewrite was over 6.0 to 6.2 s after falling due (6.4 to 6.6 s in a second run), the wait for the loop's
next look included, while two clients read the object and a copy of it without a pause. In the second run one more GET of
the whole object, begun 46 s before the switch and read at 256 KiB a second, had 182 of its 200 MiB unread when the old
tree was freed, and then read the rest, without a retry: its bytes matched. The rewrite counts the segments of both trees by walking them
before the switch, and the gateway logs the counts; the slots taken in the stores were not measured.

## Order of work

1. Formats, both slots in `FreeObject`, and the stream that changes trees. Clients see no change
2. The waiting list, Complete's part, the loop, `FreeReplacedTree` and cancelling
3. Settings, `describe`, validation on real hosts
4. Remove item 4 from `Todo.txt`, and add the waiting list to what item 9 adopts; amend A1's "Repack"; update
   `CLAUDE.md` and `README.md` (the settings, and when to turn repack off)

## Left to the builder

- Names, key and field numbers, and package
- What the loop and the drainer share
- How the stream notices that it must change trees, and what becomes of its read-ahead then
- How the slots used on real hosts are counted
- Log texts
