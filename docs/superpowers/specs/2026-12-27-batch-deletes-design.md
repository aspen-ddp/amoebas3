# Faster batch deletes

Date: 2026-12-27. Status: implemented 2026-12-28 (see Results). It was item 13 of `Todo.txt`.

"Decided" marks what the user decided, "shown" what was proposed to the user, who did not object, "my call" a choice
made while writing this, open to correction.

## Intent

DeleteObjects deletes its keys one transaction each, 16 at once. Every one of them appends to the end of the gateway's
one cleanup queue, a single shared object that takes 20 to 25 commits a second on this drive. So 1,000 keys take 35 s,
and every other write that queues cleanup waits behind them meanwhile.

amoebas3 is a general-purpose system, with no workload to favour: the solution should be balanced, for the best overall
performance (decided). So a batch delete must become fast by using the shared queue less, not by taking more of it.

## Measured first

The item asked for a measurement on NVMe before any change. On 2026-12-27, on the development desktop (i9-12900K,
Samsung 990 PRO, three hosts on that one drive), `scripts/bench.sh delete-objects --concurrency 1 --repeat 1`, random
keys, 1 KiB objects, one run each:

| Storage | DeleteObjects of 1,000 | p50 of a request | Single DELETEs, 16 at once |
|---|---|---|---|
| NVMe | 25.0 keys/s | 34.7 s | 29.0 keys/s |
| tmpfs, no flush cost | 672 keys/s | 1.3 s | 404 keys/s |

- It is still slow on NVMe, so the change is called for. A server drive with power-loss protection flushes faster than
  this one (10 to 30 ms, by A9's results), and should be between the rows
- The keys are random, so the collisions are mostly at the queue's end, not in shared index nodes as the item supposed.
  A9 found the same. Batching therefore pays for any keys, not only neighbours: `bulk-delete` deleted 1,013 to 1,858
  neighbouring keys a second in runs of 20,000, and 218 to 824 scattered ones over all runs

## Goals

- One DeleteObjects of 1,000 keys commits about 10 transactions, not 1,000
- Every key keeps its own permission check, condition and result. One that fails, or keeps failing, neither fails nor
  long delays the others
- What a client may conclude from an answer is the same as for a single DELETE, also after an unknown outcome
- Requests beside a large DeleteObjects wait less than today
- Lifecycle runs behave as they do now

## Non-goals

- Single DELETEs and overwrites: they stay at the queue's rate. Several cleanup queues per gateway are an item of their
  own in `Todo.txt` (decided), measured after this one, which changes the load on the queue
- Combining the deletes of different requests (approach C)
- Changes to Aspen, async-s3-server or any stored format. None is needed
- A faster drain, or slowing clients down when cleanup is behind. See "Risks"

## Anti-goals

- A key answered as deleted that is not, or an error that says nothing happened when it did
- An object deleted that its condition, judged on that very object, would have kept
- A large delete that is quick because it crowds others out

## Approaches

- **A. Batches within one request (decided).** Up to 100 keys a transaction, one transaction after another. Fewest
  commits and least new machinery. Single DELETEs gain only from the freer queue
- **B. Several cleanup queues per gateway.** Lifts the limit for all writes that queue cleanup, but a DeleteObjects
  still needs a transaction per key, so at most as many times faster as there are queues. Reaches into the stored
  format, the drainer, caretaking and gateway removal. A later item
- **C. Deletes of different requests combined in the gateway.** Helps concurrent single DELETEs too, but one stuck key
  then delays strangers' requests, and overwrites gain nothing. Dropped

## A request, step by step

`ObjectStore.deleteMany` keeps its signature and what it refuses as a whole: NotImplemented for a version, and
NoSuchBucket, both before anything is deleted.

1. The distinct keys are sorted in index order, so neighbours share a batch, and cut into batches of up to
   `BulkDelete.MaxBatch` (100). Results go back in request order, one for each mention
2. Batches run one after another, one transaction in flight per request (shown). Two at once would collide at the queue
   and take turns away from others
3. For each attempt at a batch: read the bucket's record; read the batch's keys; judge them; delete those that pass in
   one transaction
4. Keys set aside on the way (below) are finished at the end, by the code of a single DELETE

A request naming one key goes straight to the single DELETE.

**Reads** are settled. Each batch is read just before its transaction, not all keys at the start, so few change in
between. A batch's keys are cut into at most 16 runs of neighbours, read at the same time (`BulkDelete.held` on each),
through one tree, whose upper nodes are read once. Today's requests read up to 16 keys at once too.

**Judging** follows the single DELETE, for each mention of a key:
- `authorize` on the record just read, through an `AccessCheck` of the mention's own. The record itself is read with
  `Authorize.Always`, as today; `UncheckedReadsSuite` keeps allowing that in `ObjectStore` only
- An absent key or a tombstone: success, whatever the condition, and no write
- A damaged entry counts as an empty object, so that a bucket can always be emptied (`parseOrDamaged`)
- Otherwise the condition, on the entry whose revision the transaction then requires

**A key mentioned several times** is judged on the one entry read, its mentions in request order: those refused, or
whose condition is false, get their error; the first that passes deletes the object; those after it find nothing, and
succeed unless refused. An error is final. The deleting mention and those after it are answered once the delete is
settled.

**The transaction** is `BulkDelete`'s: a tombstone for each key, requiring the revision read (the pins), and the batch's
shared cleanup. Neither the bucket nor its record is guarded, as for a single DELETE. If no key of a batch needs a
write, there is no transaction.

## When a batch fails

After an abort, an unknown outcome or a stale tree, the record and the batch's keys are read again. A key is *uncertain*
from the first attempt at it whose outcome is unknown, and stays so: an attempt found not committed by a read may still
commit after it. For each key still undecided, by the write id of the object the attempt was to delete (a change of ACL
or tags moves the revision but keeps the write id):

| Found | Every attempt aborted | Uncertain |
|---|---|---|
| The same object | judged again | judged again |
| Nothing, or a tombstone | success | success |
| Another object | judged again, as it is now | success without a condition; with one, InternalError, unless there is proof |

The last cell is what a single DELETE answers, as it cannot know whether it deleted the object its condition held on. A
batch sometimes can, as a transaction deletes all of its keys or none. Each attempt gets a delete id of its own (my
call; `BulkDelete` keeps one per batch today), and each key keeps the ids of its attempts with unknown outcomes. A
tombstone with such an id proves that its attempt committed, so every key that was in it was deleted: success, with a
condition too. This works across halves, as they keep the ids.

There is no proof of the opposite. A key that still holds its object proves nothing about the others: the attempt may
commit after that key is read and before the next one is, and an object written since would then be deleted wrongly.

The ids also replace `BulkDelete`'s rule that a changed item needs a new delete id, and mend its counts: an object
proven deleted counts as deleted, though another was written over it since.

**The single DELETE has a gap here** (found in the code, not seen to happen): having found its object still there after
an unknown outcome, it forgets the uncertainty. If the first attempt commits only then, and a client writes a new
object, the second attempt aborts and the third deletes the new object. It gets the same rule: once uncertain, always
uncertain (my call).

If the bucket was deleted, or deleted and created again, since an attempt with an unknown outcome, the keys of that
attempt succeed, their objects being gone either way, as today. After an abort the keys are judged on the new bucket, or
get NoSuchBucket. Batches already done keep their results.

**So that one key does not hold up the rest:**
- A key found changed (another object, or the same one with another revision) that must still be deleted is set aside at
  once: it is being written to, and would fail the batch again
- A batch that fails twice is halved, down to single keys, as `BulkDelete` does today. That finds the keys whose nodes
  are stale on different stores
- A key that fails twice alone is set aside
- A key whose read failed is set aside, unless an attempt at it has an unknown outcome: it then gets the read's error,
  as a single DELETE would answer

Keys set aside are finished by the single DELETE's code, at most `DeleteConcurrency` (16) at once, each for as long as a
single DELETE tries today. It takes over the mention's `AccessCheck` and, for an uncertain key, the record and write id
of the attempt, so it recognises what that attempt did, and a later refusal is ServiceUnavailable and not AccessDenied
(`AccessCheck.unlessUncertain`). For several mentions of the key, it works through the undecided ones in order, until
one gets an answer other than a refusal or a false condition. That decides the later ones, which delete nothing more:
after a success they succeed unless the bucket's record, read once more, refuses them; after a failure they get the same
error (my call).

A failed read of the bucket's record gives every undecided key of the batch that error; the next batch reads it anew.

## Shared code

One engine deletes for clients and for lifecycle runs (shown): the transaction, the reading again, recognition, and
halving stay in `BulkDelete`. It reports what became of each key instead of counts, and its caller supplies what
differs:

| | Lifecycle run | DeleteObjects |
|---|---|---|
| Starts from | entries already read and judged | keys |
| Judges by | the rules | permission and condition, per mention |
| A damaged entry | never deleted | deleted as an empty object |
| A changed key | judged again in its batch | set aside |
| A single key that fails | given up after 5 attempts | set aside after 2 |
| Before each new attempt | asks whether the run may go on | nothing |
| Guards besides | the rules' key | none |

Lifecycle runs keep their behaviour, but for the delete ids and the better count above. How the caller supplies these is
the builder's choice.

`RetryCounters` counts a client's failed batches under a site of its own, `object.deleteMany`, and those of keys set
aside under `object.delete`.

## Risks

- **Clients may delete faster than the drainer purges.** A drain ran at 45 to 936 tombstones a second, a batch delete
  may exceed that, and nothing slows clients. A long burst then leaves tombstones for a while: listings skip over them,
  lifecycle runs pause (`cleanupLag`), and data is freed later. Before, the queue's rate hid this. The bench records the
  drain; if a burst leaves a backlog that matters, it goes to `Backlog.txt` with the figures
- **Scattered keys touch up to 100 index nodes in one transaction**, which is more likely to meet two nodes stale on
  different stores. Halving bounds the damage. Aspen's repair work, under way, removes the cause
- **A long transaction holds its index nodes longer** than a single delete does, so writers of those nodes may retry.
  The bench below shows it

## Verification

Tests on Aspen's in-memory fixtures, with `PinAudit` clean:
- 250 keys commit in 3 transactions; results are in request order; the drained index and queue are empty
- In one batch: a refused key, a false condition, an absent key, a damaged entry and plain ones each get their answer
- Several mentions of a key: a false condition before and after the deleting mention, a refused mention, 50 mentions
- A key overwritten, or given new tags, between read and commit: the others go in the next attempt, and it is judged as
  it is then. A condition that no longer holds keeps the object
- An unknown outcome that committed, and one that did not; then with a key overwritten since, with and without a
  condition, and with and without another key's tombstone as proof
- An attempt that commits only after a read found its keys unchanged, one of them then overwritten: the new object
  stays. The same for a single DELETE
- A key that fails always at first, then no longer: the other keys are deleted before it is
- The bucket deleted, and deleted and created again, between batches and after an unknown outcome
- The existing suites of `BulkDelete`, `ObjectStore`, lifecycle and the conformance suite pass

On `scripts/cluster.sh`'s hosts, on this desktop's NVMe drive:
- `delete-objects` at 1, 4 and 8 clients. Target at 1 client: at least 250 keys a second, ten times today's
- A new bench pattern, `delete-beside`: 4 clients sending single DELETEs, alone and beside a client sending
  DeleteObjects of 1,000 without a pause. Measured before and after the change: beside it, single DELETEs must be faster
  than before
- `bulk-delete`, once, to show that lifecycle deletion is not slower beyond the spread of earlier runs
- s3-tests' pass lists, and the rclone and mc smoke tests

Done also means that `CLAUDE.md` and the scaladoc describe this, the figures are recorded here, and item 13 is removed
from `Todo.txt`.

## Results

Measured on 2026-12-28, on the desktop and drive above, the old code (0f5b156) and the new back to back, with hosts and
client on one Aspen commit (4cace695). Keys a second, each figure one run, but where two are given:

| Bench | Before | After |
|---|---|---|
| `delete-objects`, 1 client | 41.7 and 33.3, p50 22 s | 1,201 and 1,484, p50 0.6 to 0.7 s |
| Its control, 16 single DELETEs at once | 44.9 and 44.8 | 43.2 and 44.8 |
| `delete-objects`, 4 clients | no request ended in 120 s | 748, p50 5.1 s |
| `delete-objects`, 8 clients | invalid: the bench's gateway lost its stamp | 608, p50 11.6 s |
| `delete-beside`: 4 single DELETEs at once, beside a batch client | 9.5 and 5.6, p50 0.42 and 0.70 s | 34.1 and 16.3, p50 0.11 and 0.21 s |
| The batch client beside them | 38.4 and 23.7 | 363 and 165 |
| The same single DELETEs alone | 41.1 and 22.4 | 39.9 and 13.5 |
| `bulk-delete`, neighbouring keys | 1,824 | 1,869 |
| `bulk-delete`, scattered keys | 1,299 | 949 |
| Drain after the neighbouring keys, tombstones | 544 | 749 |

- Every target is met. More batch clients at once do not add up, as their batches collide at the queue's end
- Figures vary much between runs. The second repeat of `delete-beside` was slower on both sides, alone and beside a
  batch. A first run of `delete-objects` at 1 client gave 812 after, with 29.8 for its control; before, 41.7 and 45.2
- `bulk-delete` of scattered keys was slower after, in one run each, and not repeated. It is above the earlier runs (218
  to 824). The p50 of a transaction was no higher (40 ms, before 44), the p99 was (479 ms, before 275), and the review
  found no work added on that path: likely noise, not proven
- The old code's runs at 4 and 8 clients shared the machine with other programs (2 to 4 cores), and were not repeated.
  The other runs in the table saw about one core of that
- The hot side's retries in `delete-beside` include the batch client's, so they are not compared
- The drain is slower than one client's batch deletes: see `Backlog.txt`
- On the same hosts, `smoke.sh rclone`, `smoke.sh mc` and `lifecycle.sh` pass (its surviving gateway deleted 9,820
  objects at 2,137 a second), and s3-tests has no regression from its pass lists

## Left to the builder

Names, how the engine is parameterised, whether `deleteMany` moves to a class of its own, and the order of work, except
that `delete-beside` comes first, for its measurement of today's code.
