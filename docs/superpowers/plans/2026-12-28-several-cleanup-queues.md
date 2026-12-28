# Several Cleanup Queues per Gateway: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Spread a gateway's cleanup entries over 16 queues, so single DELETEs and the drain stop waiting on one object.

**Architecture:** 16 trees rooted in the gateway's state object. Each transaction appends to the next queue in turn. One drainer reads them all, with one set of workers.

**Tech Stack:** Scala 3, Aspen's `TieredKeyValueList`, ScalaTest on Aspen's in-memory fixtures.

**Spec:** `docs/superpowers/specs/2026-12-28-several-cleanup-queues-design.md` (121bd3c). Read it and `CLAUDE.md` first.

**How to run it (my recommendation):** natively in this session, with one fresh review at the end. The tasks share the same few files, and the measurement in Task 4 decides whether the rest is built. Say so if you prefer a subagent and a review per task.

## Global constraints

- Work on `main`. No changes in `../async-s3-server`, nor in `../aspen` but for the one `Todo.txt` item of Task 6
- 16 queues, a constant and no setting. The format of keys and entries stays
- One `prepareQueueAll` per transaction. A handler's follow-ups stay in its entry's queue
- New fixture tests run under `audited` (`PinAudit`). Lines of at most 120 characters, quiet Scala 3 syntax
- One sbt at a time in this directory. Benchmarks run alone on a quiet machine
- Commits end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`

## Review focus

Cases the spec implies but does not list; each has its test in the task named:

1. One worker (`cleanupParallelism = 1`) still drains all 16 queues in one pass (Task 2)
2. A long backlog in one queue does not hold up older entries in another (Task 2)
3. A queue that cannot be read costs a pass one read deadline, not one per refill (Task 2)
4. A handler's commit of unknown outcome, in a queue other than the first, is handled again and ends removed (Task 2)
5. A gateway stopped with entries in every queue drains them all after a restart (Task 3)

Paths below are under `src/main/scala/io/github/aspen_ddp/amoebas3/`, tests under the same package in `src/test/scala/`.

### Task 1: Sixteen queues in the state object, entries that know theirs

**Files:** `gateway/Gateway.scala`, `cleanup/CleanupHandlers.scala`, `cleanup/CleanupDrainer.scala`, `gateway/GatewayRemoval.scala`, `bench/BenchGateways.scala`. Tests: `gateway/GatewaySuite.scala`, `cleanup/CleanupFixtures.scala`, and every suite that calls `cleanupQueue()`

**Produces:**
- `Gateway.CleanupQueues: Int = 16`; `Gateway.cleanupQueueKey(queue: Int): Key = Key(100 + queue)`, replacing `CleanupQueueKey`
- `gateway.cleanupQueue(queue: Int, settled: Boolean = true, deadlinePerRead: Boolean = false)`
- `Finish.Remove(from: Int, q: QueueEntry, queue: List[(CleanupEntry, Long)] = Nil)`. `QueueEntry` is unchanged, as the waiting list uses it too
- Test helper `CleanupFixtures.allQueued(gateway): Future[List[(Int, QueueEntry)]]`, by queue, then key; `queued(gateway)` keeps its type and reads all queues, in due order

- [ ] Save this plan as `docs/superpowers/plans/2026-12-28-several-cleanup-queues.md`
- [ ] Failing tests in `GatewaySuite`: "first start registers the gateway with 16 empty queues and an in-flight tree"; "a state object lacking one queue's root fails GatewayStateMalformed" (for queues 0 and 15)
- [ ] Implement: `register` creates all 16 trees; `stateIn` requires all 16 keys; `prepareFinish`, `stillQueued` and `cancelRewrite` use `from`. `prepareQueueAll` still writes queue 0, and the drainer, removal and bench still read queue 0, so behaviour does not change yet
- [ ] Move the test helpers to all queues. Run `sbt test`: all pass, but for the flaky tests `Backlog.txt` names, which must pass alone
- [ ] Commit

### Task 2: The drainer serves every queue

**Files:** `cleanup/CleanupDrainer.scala`. Test: `cleanup/CleanupDrainerSuite.scala`

**Consumes:** Task 1's names. **Produces:** no new API; `CleanupDrainer.start`, `create`, `drainOnce` and `lag` keep their signatures

- [ ] Test helper `queueIn(g, queue: Int, due: Long, entry: CleanupEntry): Future[Key]`, modelled on `queueRaw`
- [ ] Failing tests:
  - "one pass drains every queue, oldest first over all": one worker, 16 entries whose due order differs from queue order; the handling order equals the due order
  - "a failing and an unparsable entry block neither their queue nor another"
  - "a backlog in one queue does not hold up older entries of another": 3 × `cleanupBatch` entries in queue 0, one older in queue 9, which is handled first
  - "a queue that cannot be read: the others are drained, the pass fails, and the queue is read once in it"
  - "a cancelled rewrite's FreeObject stays in its entry's queue and is handled there" (queue 5)
  - "an unknown outcome in queue 7: the entry is handled again and ends removed"
  - "the lag is that of the oldest due entry of any queue, one past the end of a read included"
- [ ] Implement `readDue`: all queues read at once, up to `cleanupBatch` due entries each, merged by due time. `nextDue` and `unread` are kept per queue; a backoff records its queue and is forgotten only when that queue was walked to its last due entry
- [ ] A queue whose read fails is left out for the rest of the pass, which fails with that error once its workers end. Its last known `unread` and `nextDue` stay, so the lag does not drop
- [ ] `testOnly *CleanupDrainerSuite *FreeObjectSuite *RepackSuite *RepackerSuite *EnrollSuite`: pass. Commit

### Task 3: Transactions take the queues in turn

**Files:** `gateway/Gateway.scala`, `bench/BenchGateways.scala`, `cmdline/Main.scala`, `cmdline/Bench.scala`. Tests: `gateway/GatewaySuite.scala`, `objects/ObjectStoreSuite.scala`, `bench/PatternsSuite.scala`

**Produces:** `amoebas3 bench --cleanup-parallelism <n>`, passed on through `tuning`; default: the gateway's

- [ ] Failing tests:
  - "16 transactions use 16 queues, and the entries of one share a queue"
  - "32 concurrent first DELETEs on a fresh gateway all succeed", with 32 tombstones purged after a drain
  - "a gateway stopped with entries in every queue drains them all after a restart"
  - The bench's `dataEntries`, `queuedTombstones` and `holdsTombstones` see an entry in queue 15
- [ ] Implement: `prepareQueueAll` takes `Math.floorMod(turn.getAndIncrement(), CleanupQueues)`, with `turn` an `AtomicInteger` that starts at random. The bench reads all queues
- [ ] `sbt test`: all pass. Commit

### Task 4: Measure, and stop if it does not hold

**Files:** the spec's new "Results" section; `gateway/GatewayConfig.scala` and the `--cleanup-parallelism` help, if the default changes

- [ ] Agree on a quiet window with the other Claude session on this machine. Record the load before and after each run
- [ ] Old code: a scratch clone at 121bd3c. Both sides use one clone of Aspen at one commit, with cluster data on the NVMe drive
- [ ] Old and new back to back, 3 repeats: `delete-objects --concurrency 1`, `queue --concurrency 16`, `delete-beside --concurrency 4`, `bulk-delete --concurrency 1`
- [ ] New code with 4, 8 and 16 workers, 3 repeats: `queue --concurrency 16`, and `bulk-delete --concurrency 1` for its drain
- [ ] Choose the smallest worker count that drains at least 80% as fast as the best, with overwrites at most 10% below those with 4 workers
- [ ] **Gate.** Go on only if 16 single DELETEs at once reach 200 a second, overwrites are at most 10% below the old code's (beyond the spread of the repeats), and the drain clearly gains. Otherwise stop and bring the figures to the user
- [ ] Check that `stamp.retry` and `stamp.exit` are no higher than with the old code. Record all figures. Commit

### Task 5: `gateway-list` and `gateway-remove` over all queues

**Files:** `gateway/Gateway.scala` (`describe`), `gateway/GatewayRemoval.scala`. Tests: `gateway/GatewayRemovalSuite.scala`, `cmdline/AdminSuite.scala`

Until this task is done, both commands see queue 0 only: do not use `gateway-remove` on a build between Tasks 3 and 5

- [ ] Failing tests:
  - "gateway-list counts the entries of all queues": one entry in each, so 16
  - "one entry in any one queue refuses the removal": queues 0, 7 and 15, `GatewayHasWork` with `queued = 1`
  - "an entry added to queue 15 before the last count refuses the removal"
  - "a removed gateway's nodes are freed in all 16 trees", each queue used and drained first
  - "a count goes on past a node removed under it"
- [ ] Implement: both sum over all queues, walking with `foreach` in place of `foldLeft`; `roots` holds all 16
- [ ] `testOnly *GatewayRemovalSuite *AdminSuite *CaretakerSuite`: pass. Commit

### Task 6: Real hosts, documents, review

- [ ] `sbt test`, then one after another on the cluster: `takeover.sh`, `lifecycle.sh`, `repack.sh`, `s3-tests.sh`, `smoke.sh rclone`, `smoke.sh mc`. All pass, with no regression from the pass lists
- [ ] Bring `CLAUDE.md`, `README.md` and the scaladoc that says "the cleanup queue" up to date
- [ ] `Backlog.txt`: remove the entry on `gateway-list` and `gateway-remove` failing during a drain; add combining several frees in one transaction; extend the entries on deletes outrunning cleanup and on much caretaken work
- [ ] Remove item 14 from `Todo.txt`. Add splitting the FSIF allocation bitmap to `../aspen/Todo.txt`, once the other session's work there allows; ask before committing in that repository
- [ ] Set the spec's status to implemented. A fresh reviewer reads the whole change; fix what it finds. Commit
