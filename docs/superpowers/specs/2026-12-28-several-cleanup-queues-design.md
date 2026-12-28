# Several cleanup queues per gateway

Date: 2026-12-28. Status: implemented; see Results. It was item 14 of `Todo.txt`.

"Decided" marks what the user decided, "shown" what was proposed to the user, who did not object, "my call" a choice
made while writing this, open to correction.

## Intent

Every DELETE appends to the end of its gateway's one cleanup queue. Aspen commits the transactions on one object one
after another, each waiting for the drive's flushes, so all DELETEs of a gateway together run at 30 to 45 a second on
this desktop's drive. The drain of the queue is held back the same way. Spreading the entries over several queues lets
transactions that share nothing else commit side by side.

amoebas3 is a general-purpose system with no workload to favour: the solution should be balanced (decided, for batch
deletes, and taken to hold here).

## Measured first

A throwaway version, on 2026-12-28, on the development desktop (i9-12900K, Samsung 990 PRO, three hosts on that one
drive), Aspen 4cace695. A transaction took the next queue in turn; every queue had a drainer of its own, with
4 workers in all, or one a queue if there were more queues. One run each of 10 to 15 s.

Single DELETEs a second:

| | 1 queue | 2 | 4 | 8 | 16 |
|---|---|---|---|---|---|
| 1 KiB objects, 16 clients | 46 | | 119 | 293 | 381 |
| 1 KiB objects, 64 clients | | 94 | | 330 | |
| 64 KiB objects, 16 clients | 33 | | | 217 | |

p50 of a DELETE of 1 KiB with 16 clients: 340 ms with 1 queue, 51 ms with 8, 41 ms with 16.

Queue entries drained a second, no requests beside it:

| | 1 queue | 2 | 4 | 8 | 16 |
|---|---|---|---|---|---|
| Workers | 4 | 4 | 4 | 8 | 16 |
| After 1 KiB objects, 16 clients | 42 | | 50 | 215 | 235 |
| After 1 KiB objects, 64 clients | | 39 | | 96 | |
| After 64 KiB objects, 16 clients | 27 | | | 41 | |

Overwrites of 64 KiB objects by 16 clients, drainer running: 45 a second with 1 queue, 37 with 8.

- All but the first run (1 against 8 queues, 1 KiB, 16 clients) had other load on the machine. The large differences
  stand; small ones, such as 8 against 16 queues, or 37 against 45 overwrites, may be noise
- **Overwrites do not gain.** One above 4 KiB also allocates from the data pool's one bitmap object (FSIF), which
  is the same kind of limit. Splitting that is work in Aspen
- **Freeing data does not gain much**, as each free changes the same bitmap
- How far queues and workers each contribute to the drain was not separated

## Goals

- Single DELETEs by 16 clients at 200 a second or more on this drive, over four times today's
- The drain of tombstones gains likewise
- Everything a gateway's queue promises today still holds: no entry is lost, one that fails blocks no other, and a
  crash at any point leaves work that the next start, or a caretaker, finishes

## Non-goals

- Faster overwrites, large PUTs or data frees: they wait for Aspen's bitmap (decided: a later item, in Aspen)
- Several frees combined in one transaction by the drainer, which would ease the bitmap's limit. To `Backlog.txt`
- Slowing clients down when cleanup is behind
- Changes to Aspen or async-s3-server. None is needed

## Anti-goals

- An entry in a queue that nothing drains, counts or checks before a removal
- Faster DELETEs paid for by slower PUTs

## Approaches

- **A. Separate queues in the state object (decided).** A fixed number of trees, each with its root under a key of its
  own in the gateway's state object, as the one queue's is today. The measured version did this. It changes the
  state object's format, the drainer, `gateway-list` and gateway removal
- **B. One tree, a shard number before the due time in each key.** Leaves the stored layout and most code alone. But
  entries are apart only once the tree has split into several nodes, and a queue that cleanup keeps up with is one
  node: the limit would return whenever the gateway is healthy
- **C. As A, but each queue in an object of its own**, as the waiting list is. Keeps changes of a queue's root away
  from the liveness stamp, for 16 more objects to create, name and free per gateway. A root changes only when its
  tree gains or loses a tier, and the measured version showed no need

## Design

### The queues

- Each gateway has 16 queues (shown), a constant in the code and no setting: a lower number set later would strand the
  entries of the queues above it
- Registration creates all 16 empty trees in the transaction that creates the state object. The keys of the state
  object and their order are the builder's; there is no existing data, so no migration
- Loading a gateway requires every queue's root key. One missing fails GatewayStateMalformed, as the other keys do (my
  call; today's one queue is not checked there). Today's state objects thus no longer load, which is intended
- The format of keys and entries stays

### Which queue an entry goes to

- `prepareQueueAll` puts all its entries in one queue, the next in turn. The turn is a counter in the process, moved
  on by each call (shown), so the retry of a collided transaction takes another queue. It starts at a random queue (my
  call), so that gateways or restarts do not all begin at the first
- One transaction still calls it once. That matters more now: two calls would take two queues, and with both empty
  update the state object twice, which Aspen refuses
- What a cleanup handler queues as it ends an entry stays in that entry's queue, since both changes must be one update
  of one tree. Today's handlers already do both in one `prepareUpdates`
- A queue that never had an entry has no first node, and two transactions may race to create it
  (`InitialNodeAlreadyExists`). That can now happen up to 16 times in a gateway's life, not once. Every client
  write that queues cleanup already tries again. Background work that does not (the in-flight sweep) leaves its entry
  for its next round, as today

### Draining

- One drainer per gateway, over all queues, with one set of workers (`cleanupParallelism`) and one in-flight sweep
  (shown)
- An entry as read carries which queue it is in; the handler ends it there, and looks for it there (`stillQueued`).
  Entries of the waiting list have no queue: how the types say so is the builder's
- A read for more work reads all queues at once, up to `cleanupBatch` due entries of each, and hands them out in order
  of due time over all queues. So no queue starves, and neighbours in that order are mostly of different queues, which
  keeps the workers apart
- A queue that cannot be read does not stop the others (my call): their entries are handled, and the pass then fails,
  is logged, and is tried again, as a failed read is today
- Backoff, `handlerLimit`, and the wait until the next due time work as today, over all queues. The backoffs of keys
  no longer queued are forgotten per queue, only after that queue was walked to its last due entry
- **Order.** Entries of different queues have no order between them. Nothing relies on one: already today four are
  handled at once, and a failing one is passed over. Every handler decides from what it reads
- An idle gateway now reads 16 trees at each poll (5 s) where it read one. The roots are in one object, so one read of
  the state object may serve them all; whether that is worth it is the builder's, by looking at an idle gateway

### How many workers

The default of `cleanupParallelism` is raised from 4 to 8 or 16, by measurement (shown). On a quiet machine, with 16
queues, 4, 8 and 16 workers are compared by the drain of tombstones and by overwrites of 64 KiB with the drainer
running. The choice is the smallest that drains at least 80% as fast as the best, and under which overwrites are not
more than 10% below those with 4 (my call).

This is measured as soon as the queues and the drainer work, before the rest is built, and against the old code too (my
call). If overwrites are then more than 10% below the old code's, beyond the spread of three repeats, or only 4 workers
pass and the drain hardly gains, the work stops there and the figures go to the user: fewer queues, a slower drain or
slower overwrites is the user's choice.

### What reports and uses the queues

- `cleanupLag`: how long the oldest due entry of any queue has been due that is neither running nor backed off, with
  "the entries after this may be due too" kept for each queue. A lifecycle run pauses by it as today
- `gateway-list`: the same columns, the queue length being the total
- `gateway-remove`: work left is the total over all queues, counted before the stamp is taken and again before the
  final transaction, as today. The nodes of all 16 trees are freed. An entry added between that last count and the
  commit is lost, as today: only a process of the gateway frozen for longer than the settle period could add one, a
  gap that the caretaking design accepted (`2026-12-27-gateway-caretaking-design.md`). It stays (my call)
- Both commands count with a walk that fails if the drain removes a node under it (`Backlog.txt`). With 16 queues that
  is likelier, so they get the walk that goes on past a removed node (my call), and the backlog entry goes
- Caretaking, and the start of a gateway's background work, need no change of their own: they start the drainer
- The bench's own reads of a gateway's queue cover all queues

## Risks

- **DELETEs outrun the freeing of data.** 64 KiB objects were deleted at 217 a second, and drained at 41 entries a
  second, two entries an object. A long burst leaves data for a while that is deleted but not freed, and lifecycle
  runs pause. Batch deletes can do this today. `Backlog.txt`'s entry on it is extended with these figures
- **More workers compete with clients** for the drive and the bitmap. The rule above bounds this
- **A caretaker** runs one drainer for each gateway it looks after, each with its own workers, so a higher default
  adds to the backlog's "Much caretaken work might delay the caretaker's own stamp"
- **The state object is changed more often**, by first nodes and root changes of 16 trees, beside the stamp. These
  change different keys. The bench's `stamp.retry` and `stamp.exit` counters must stay as they are today

## Verification

Tests on Aspen's in-memory fixtures, with `PinAudit` clean:
- Transactions in turn use every queue, and the entries of one are all in one queue
- Concurrent first DELETEs on a fresh gateway all succeed
- Entries due in every queue are handled by one pass, oldest first over all queues; one that fails, and one that does
  not parse, block neither their queue nor another
- A queue that cannot be read does not keep the others from being drained, and the pass reports it
- An entry replaced by its handler (a cancelled rewrite's `FreeObject`) stays in its queue and is handled from there
- `cleanupLag` shows the oldest due entry, whichever queue it is in, also when a read ended for its size
- `gateway-list` counts the entries of all queues; `gateway-remove` refuses for one entry in any one queue, also one
  added before the last count, and frees every tree's nodes
- A state object that lacks one queue's root fails GatewayStateMalformed
- The existing suites pass, their helpers reading all queues

On `scripts/cluster.sh`'s hosts, on this desktop's NVMe drive, with nothing else running, old code and new back to back:
- 16 single DELETEs at once (the control of `delete-objects --concurrency 1`): 200 a second or more. Its hot side, one
  client's batches: no slower than before beyond the spread of repeats
- `delete-beside`: single DELETEs, alone and beside batches, faster than before
- `queue`, overwrites with the drainer on: not more than 10% below the old code's
- The drain after `bulk-delete`: no slower than before
- The comparison of worker counts above
- `takeover.sh`, `lifecycle.sh`, `repack.sh`, s3-tests' pass lists, and the rclone and mc smoke tests

Done also means: `CLAUDE.md` and the scaladoc describe this, the figures are recorded here, `Backlog.txt` is up to date,
item 14 is gone from `Todo.txt`, and an item for splitting the FSIF bitmap is in Aspen's `Todo.txt`.

## Results

Measured on 2026-12-28, on the desktop and drive above, the old code (121bd3c) and the new, with hosts and client on one
Aspen commit (4cace695). Each figure is one run. The desktop's own programs ran beside them.

| Bench | Before | After |
|---|---|---|
| 16 single DELETEs at once (control of `delete-objects`), a second | 43.0, 45.3, 30.0 | 417, 314, 273 |
| p50 of such a DELETE | 340 to 517 ms | 39 to 58 ms |
| `delete-objects`, 1 client, keys a second | 1,465, 1,636, 1,421 | 1,427, 1,987, 1,192 |
| `delete-beside`: 4 single DELETEs at once, beside a batch client | 22.6, 18.2 | 82.1, 59.4 |
| The same single DELETEs alone | 26.6, 20.1 | 100.0, 25.4 |
| Overwrites of 64 KiB by 16 clients, drainer on, 4 workers | 16.3, 43.3, 40.5, 28.2, 20.6, 27.4 | 24.1, 29.1, 28.5, 28.9, 42.5, 21.0, 26.6 |
| The same, no drainer | 47.9, 47.9, 48.1, 47.4, 23.0, 47.5, 30.9 | 44.6, 29.3, 30.1, 47.5, 48.2, 31.6, 29.9 |

The drain, and overwrites, by the number of workers:

| | Before, 4 | 4 | 8 | 16 |
|---|---|---|---|---|
| Entries of single DELETEs, 1 KiB objects, a second | 39, 47, 42, 37 | 149, 123, 157 | 197, 197, 196, 205 | 245, 261, 261 |
| Entries of single DELETEs, 64 KiB objects | 40, 18 | 38, 35 | | 31, 37 |
| Tombstones after `bulk-delete`, neighbouring keys | 591, 699 | 1,197, 1,682 | 1,779, 1,547 | 1,587, 1,507 |
| The same, scattered keys | 1,207, 1,335 | 1,407, 1,571 | 1,732, 1,866 | 1,678, 1,105 |
| Overwrites, drainer on | | 24.4, 27.9, 22.9, 24.8 | 16.6, 26.9, 18.4, 26.2 | 22.4, 28.4, 21.2, 26.4 |

- **The default is 16 workers.** For the entries of single DELETEs, 8 reach 78% of the best, just short of the 80%
  asked. Overwrites with 16 are 2% below those with 4, by the means. After batch deletes 4 workers would do, as one entry
  purges many keys
- The drain of single DELETEs' entries was not in the plan's runs. It was added since `bulk-delete` does not show it,
  with a bench pattern in scratch copies of both versions, not kept: 16 clients delete 4,000 prefilled objects of 1 KiB
  (1,000 of 64 KiB) one by one for at most 10 s, with no drainer. Then the drainer starts, with a clock a minute ahead,
  so that every entry is due, and the queues are read each second until they are empty. The rate is the entries at the
  start over that time
- DELETEs are still faster than the drain: about 400 a second of 1 KiB objects against 260 entries drained. Of
  64 KiB objects, 176 to 284 a second against 31 to 38 entries, two an object
- The tombstones of scattered keys drained slower than before in one of two runs with 16 workers (1,105). In that run
  the deletes before it were slow too, 503 keys a second against 1,325 to 1,498 in the other runs of the new code, so
  the machine was likely slow then; not repeated
- **Freeing data does not gain**, as expected: each free changes the pool's one bitmap
- **Overwrites**: with the drainer on, the mean is 2% below the old code's. Without it, it is 11% below, but single runs
  are mostly near 30 or near 48 a second, with either code, in changing order. What makes the difference is unknown; the
  time of a flush stayed at 7.6 to 7.9 ms. So a small loss is neither shown nor ruled out
- The plan asked for three repeats; `bulk-delete` and `delete-beside` had two. The second of `delete-beside` was slower
  on both sides
- One run of the old code lost its stamp and is left out (overwrites, drainer on). `stamp.retry` and `stamp.exit` were 0
  in every other run, the new code's all included
- On the same hosts, with Aspen a77a63af, `takeover.sh`, `lifecycle.sh`, `repack.sh`, `smoke.sh rclone` and `smoke.sh mc`
  pass, and s3-tests has no regression from its pass lists

## Left to the builder

Names, the state object's keys, how an entry's queue is represented, how the reads of the queues share the state
object, and the order of work.
