# Rising Keys Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make PUTs of rising keys cheaper: TKVL nodes split at their end during an append run, a PUT of a new key
reads the index leaf once, and write paths keep their upper-tier caches between PUTs.

**Architecture:** Two Aspen changes (the split rule with split counters in `KeyValueListNode.splitPlan`; a public
`prepareUpdatesReporting` on `TieredKeyValueList`), published locally, then three amoebas3 changes (per-bucket tier
caches in `BucketRegistry`; the PUT paths staging through the new method; split counts in the bench), then a bench
run against the baseline taken first.

**Tech Stack:** Scala 3, sbt, Aspen (`../aspen`), ScalaTest, Scaffeine.

**Spec:** `docs/superpowers/specs/2026-12-19-rising-keys-design.md`

## Global Constraints

- Aspen changes are public API in `../aspen`; after them, `sbt publishLocal` in `../aspen`. amoebas3 uses only
  Aspen's public API, and puts no code under `io.github.aspen_ddp.aspen` (`AspenBoundarySuite`)
- Quiet Scala 3 syntax; Futures on an explicit ExecutionContext; lines of at most 120 characters; crash-only
- `sbt test` hermetic and passing in both repositories
- Commit on main in each repository, no branches or worktrees; never push. Commit trailer:
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`
- No change to S3 behaviour, persisted formats, or Aspen's invariants (pin rule, one update per object per
  transaction, storing the pointer of every object allocated)
- Random-key workloads must not get worse: no more splits, no worse fill
- A retry after TransactionOutcomeUnknown must still prove "not committed" from a revision a settled read confirmed
- The end split's rule is strict (below); loosening it is out of scope
- Data-object trees (`DataObjectNodeEncoding`), DELETE and the uploads tree's part records are unchanged

## Review Focus

1. A batch mixing keys above the node with keys inside its range: a balanced split, not an end split (Task 2)
2. A node read over `maxNodeSize` (left by concurrent inserts), appended past: falls back to the balanced or
   multi split, never throws where it did not before (Task 2)
3. Concurrent overwriters of one key: a stale node read is caught by the settled confirm and retried; no
   InternalError, no lost cleanup of the replaced data (Task 5)
4. A bucket deleted and recreated under the same name while its old tier cache is held: writes land in the new
   tree, never the old one (Task 4)
5. The first PUT into an empty index: reported absent, the initial node created, replay safety marked (Task 3, 5)

---

### Task 1: Baseline bench

**Files:** none changed. Output kept in `target/bench-rising-baseline/`.

- [ ] **Step 1: Run the baseline**

Run (from amoebas3, Aspen at its current main, published): `scripts/bench.sh rising-keys`
Expected: completes; `target/bench/bench.log` ends with the rising-keys table for concurrencies 1-64.

- [ ] **Step 2: Keep it**

Run: `rm -rf target/bench-rising-baseline && cp -r target/bench target/bench-rising-baseline`
Record in the ledger the commit of each repository the baseline ran on and its table's 1, 16 and 64 rows.

### Task 2: Aspen, the end split and split counters

**Files:**
- Modify: `../aspen/src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/KeyValueListNode.scala` (`splitPlan`,
  about line 633; doc of `planSplit`)
- Create: `../aspen/src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/SplitCounters.scala`
- Modify: `../aspen/src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/CLAUDE.md` (the split rule, one paragraph)
- Test: `../aspen/src/test/scala/io/github/aspen_ddp/aspen/client/tkvl/KeyValueNodePlanSuite.scala`,
  `../aspen/src/test/scala/io/github/aspen_ddp/aspen/client/tkvl/TieredKeyValueListSplitTreeSuite.scala`

**Interfaces:**
- Produces: `object SplitCounters` with `def snapshot(): SplitCounts` and
  `final case class SplitCounts(end: Long, balanced: Long, many: Long)` with
  `def -(other: SplitCounts): SplitCounts`. Process-wide `LongAdder`s; `splitPlan` increments `end` for an end
  split, `balanced` for a `planSplit` split, `many` for a `SplitMany`. Counts plans, so an aborted transaction's
  split is counted too (document that)

The rule, in `splitPlan` before `planSplit` (KV trees only; `planInsert`, `planRename` and `planBatch` all reach it):
an end split when (a) `shape.contents` is non-empty, (b) every key of `written` compares above every key of
`shape.contents` by `shape.ordering`, (c) the largest key of `shape.contents` has a `timestamp` at least as new as
every other entry's (a tie counts), and (d) it fits: the left node keeps `shape.contents` with maximum and right
pointer set to the smallest written key (the overhead `planSplit`'s `fits` computes, with `index` = the node's
entry count), and the written keys with the node's tail fit one new node. The moved keys are then exactly the
written keys; the `Split` is built by the existing `split(...)`. Otherwise everything is as today.

- [ ] **Step 1: Write the failing planning tests** in `KeyValueNodePlanSuite`, each building a `NodeShape` whose
  entries carry chosen timestamps, sized so the insert does not fit in place:
  - `"an append past a node whose largest key is newest splits at the end"`: `Split.newMinimum == newKey`,
    `newContent.keySet == Set(newKey)`, `leftOps` delete nothing
  - `"a tie for newest at the largest key counts"`: same outcome with every entry at one timestamp
  - `"an append past a node whose largest key is not newest splits balanced"`: moved keys equal what
    `planSplit` returns for the same content
  - `"a key inside the node's range splits balanced"`
  - `"a batch of keys all above the node moves them all"` (`planBatch`, three puts above the largest key)
  - `"a batch mixing keys above and inside the node splits balanced"` (Review Focus 1)
  - `"an end split that does not fit falls back"`: a node read over `maxNodeSize`; the plan equals today's
    (balanced or `SplitMany`) and does not throw (Review Focus 2)
  - `"split counters count each kind"`: `SplitCounters.snapshot()` deltas of 1 per plan kind

- [ ] **Step 2: Run them to see them fail**

Run (in `../aspen`): `sbt 'testOnly *KeyValueNodePlanSuite'`
Expected: the end-split tests and the counter test fail (or do not compile for `SplitCounters`); the balanced
ones pass.

- [ ] **Step 3: Implement the rule and `SplitCounters`** as above.

- [ ] **Step 4: Write the tree tests** in `TieredKeyValueListSplitTreeSuite`:
  - `"rising inserts one at a time fill every leaf but the last"`: 200 inserts of rising keys with values sized so
    a leaf holds about 14; every tier-0 node but the last holds as many entries as the first; leaf count at most
    `ceil(200 / first leaf's count) + 1`
  - `"random inserts rarely split at the end"`: the same 200 keys shuffled with a fixed seed; the `SplitCounters`
    delta has `end` at most a tenth of `end + balanced`
  - `"concurrent rising inserts keep every key"`: 8 writers inserting interleaved rising keys concurrently (each
    retrying its own aborts) on the in-memory network, 200 keys; every key readable, tree invariants hold (the
    suite's existing checks); prints the leaf count and `SplitCounters` deltas, asserts nothing about them

- [ ] **Step 5: Run the TKVL tests**

Run: `sbt 'testOnly io.github.aspen_ddp.aspen.client.tkvl.*'`
Expected: all pass.

- [ ] **Step 6: Commit** (in `../aspen`)

```bash
git add -A src/main/scala/io/github/aspen_ddp/aspen/client/tkvl src/test/scala/io/github/aspen_ddp/aspen/client/tkvl
git commit -m "TKVL: a node appended past at its newest key splits at its end; split counters"
```

### Task 3: Aspen, `prepareUpdatesReporting`, the gate, publish

**Files:**
- Modify: `../aspen/src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/TieredKeyValueList.scala`,
  `TierEngine.scala` (thread the assigned nodes out of `prepareUpdatesHoldingEmpty`), `ListBatch.scala` if needed
- Modify: `../aspen/src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/CLAUDE.md` (one line on the method)
- Modify: `../aspen/Todo.txt` (the split-ordering entry: note that end splits ran the gate below)
- Test: `../aspen/src/test/scala/io/github/aspen_ddp/aspen/client/tkvl/TKVLBatchSuite.scala`

**Interfaces:**
- Produces: on `TieredKeyValueList`,
  `def prepareUpdatesReporting(inserts: List[TKVLInsert], deletes: List[Key])(using t: Transaction): Future[Map[Key, Option[ValueState]]]`
  (`ValueState` is `client.KeyValueObjectState.ValueState`): stages exactly what `prepareUpdates(inserts, deletes)`
  stages, and yields one entry per insert's key: the entry as the tier-0 node the batch read held it, or `None`.
  On a tree found empty, every key is `None`. A data-object tree fails it with `UnsupportedRequirement` before
  staging anything

- [ ] **Step 1: Write the failing tests** in `TKVLBatchSuite`:
  - `"prepareUpdatesReporting reports held and absent keys"`: tree holds `a` and `c`; a batch inserting `a`, `b`,
    `c` yields `a` and `c` at the revisions `get` returns before the transaction, `b -> None`; after commit all
    three hold the new values
  - `"prepareUpdatesReporting stages the requirements of prepareUpdates"`: a `Checked` insert of a held key whose
    transaction is beaten by a competing write of that key aborts
  - `"prepareUpdatesReporting on an empty tree reports every key absent"`: creates the initial node; commits
    (Review Focus 5)
  - `"prepareUpdatesReporting fails on a data-object tree and stages nothing"`

- [ ] **Step 2: Run them to see them fail**

Run: `sbt 'testOnly *TKVLBatchSuite -- -z prepareUpdatesReporting'`
Expected: compile failure (method missing).

- [ ] **Step 3: Implement** by having `TierEngine.prepareUpdatesHoldingEmpty` also yield the targets' nodes, and
  reading each insert's key from the node assigned it (`kvNode(node).contents.get(key)`); `prepareUpdates` keeps
  its signature and behaviour.

- [ ] **Step 4: Run the TKVL tests**

Run: `sbt 'testOnly io.github.aspen_ddp.aspen.client.tkvl.*'`
Expected: all pass.

- [ ] **Step 5: The gate** (the spec's guard against the open split-ordering bug)

Run: `for i in $(seq 10); do sbt 'testOnly *TKVLBatchSuite' || break; done` then `sbt test` twice.
Expected: 10 passing runs of `TKVLBatchSuite`; both full runs pass (about 5222 tests). Any failure stops the plan:
report it rather than continuing to amoebas3.

- [ ] **Step 6: Commit and publish**

```bash
git add -A src Todo.txt
git commit -m "TKVL: prepareUpdatesReporting yields what each insert's node held"
sbt publishLocal
```

### Task 4: amoebas3, per-bucket tier caches for write paths

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebas3/bucket/BucketRegistry.scala` (`hostedTree`, about line 250)
- Modify: `CLAUDE.md` (the `bucket` row: the write-path tier caches)
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/bucket/BucketRegistrySuite.scala`

**Interfaces:**
- Produces: `hostedTree` with `settled = false` passes a `TierCache` shared per `(name, creationId(record), field)`
  from a Scaffeine cache bounded at 1024 entries; settled trees keep `TierCache.default()`. A test seam
  `private[bucket] def writeTierCache(name: String, record: BucketRecord, field: RootField): TierCache`

- [ ] **Step 1: Write the failing tests**:
  - `"write-path index trees of one bucket share a tier cache"`: `writeTierCache` twice for one record returns the
    same instance (`eq`); settled trees do not use it
  - `"a recreated bucket of the same name gets a new tier cache and writes into its new tree"`: create, PUT keys
    enough to give the index a tier 1, delete, recreate, PUT; the old cache is not the new; GET and LIST of the
    new bucket see only the new keys (Review Focus 4)

- [ ] **Step 2: Run them to see them fail**

Run: `sbt 'testOnly *BucketRegistrySuite -- -z "tier cache"'`
Expected: compile failure.

- [ ] **Step 3: Implement** as in Interfaces.

- [ ] **Step 4: Run the bucket and object suites**

Run: `sbt 'testOnly *BucketRegistrySuite *BucketDeletionSuite *ObjectStoreSuite'`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/amoebas3/bucket/BucketRegistry.scala CLAUDE.md \
  src/test/scala/io/github/aspen_ddp/amoebas3/bucket/BucketRegistrySuite.scala
git commit -m "BucketRegistry: write-path trees share a tier cache per bucket incarnation"
```

### Task 5: amoebas3, one read per PUT of a new key

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebas3/objects/ObjectStore.scala` (`write`, `IndexTarget`,
  `indexWrite`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebas3/uploads/Uploads.scala` (Complete's commit, about line 298)
- Modify: test overrides of `indexWrite` in `ObjectStoreSuite`, `LargeObjectSuite`, `InFlightSweepSuite`
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/objects/ObjectStoreSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/amoebas3/uploads/CompleteSuite.scala`

**Interfaces:**
- Consumes: `TieredKeyValueList.prepareUpdatesReporting` (Task 3); the write-path trees of Task 4
- Produces, in `ObjectStore`:
  - `private[amoebas3] def indexWrite(name: String, record: BucketRecord, insert: TKVLInsert)(using Transaction): Future[Option[ValueState]]`:
    stages `insert` (now always `Checked`) through `prepareUpdatesReporting` and yields what its node held
  - `private[amoebas3] def confirmHeld(name: String, record: BucketRecord, key: Key): Future[Option[ValueState]]`:
    the settled read of the key (today's first read), a seam tests count
  - `private[amoebas3] def stageEntry(name: String, record: BucketRecord, key: Key, value: Value)(using tx: Transaction): Future[Option[ValueState]]`:
    `indexWrite`; if it reports a held entry, `confirmHeld`, and unless its revision equals the reported one
    `tx.abortAndThrow(KeyNotAtRevision(key, reported.revision))` (an ordinary retry); yields the held entry
    (confirmed) or `None`

Each of `write`'s attempt, `IndexTarget.prepareCommit` and Complete's commit drops its first read and calls
`stageEntry`; then, as today: `write` calls `tx.replaySafe(...)` for `None` and sets
`attempted = Some((record, held.map(_.revision)))` after `stageEntry` yields; all three queue `dataCleanupOf` the
replaced entry. Test overrides of `indexWrite` that interleave a competing write keep their intent: where the
interleave must land between the node read and the commit, they override `confirmHeld` (held keys) or move their
interleave after `super.indexWrite` completes.

- [ ] **Step 1: Write the failing tests**:
  - `ObjectStoreSuite` `"a PUT of a new key does no settled read of it"`: `confirmHeld` called 0 times
  - `ObjectStoreSuite` `"an overwrite confirms the held revision once per attempt"`: 1 call; the old segment is
    queued for cleanup
  - `ObjectStoreSuite` `"an overwrite whose node read is stale retries and succeeds"`: `confirmHeld` overridden to
    commit a competing PUT of the key before its first read; the PUT succeeds, `object.put` counts one KeyChanged
    retry, the competing PUT's data is queued for cleanup (Review Focus 3)
  - `ObjectStoreSuite` `"recognition after an unknown outcome still answers from the confirmed revision"`: reuse
    the existing TransactionOutcomeUnknown test pattern for an overwrite; the PUT answers success, not InternalError
  - `CompleteSuite` `"Complete over an existing object queues its data"`, if no existing test covers it

- [ ] **Step 2: Run them to see them fail**

Run: `sbt 'testOnly *ObjectStoreSuite *CompleteSuite -- -z confirm -z "settled read" -z "queues its data"'`
Expected: compile failure (`confirmHeld` missing).

- [ ] **Step 3: Implement** as in Interfaces; update the overrides.

- [ ] **Step 4: Run the full suite**

Run: `sbt test`
Expected: all pass (about 474 tests plus the new ones).

- [ ] **Step 5: Commit**

```bash
git add -A src CLAUDE.md
git commit -m "PUTs stage the index entry through prepareUpdatesReporting: one leaf read for a new key"
```

### Task 6: Bench, split counts per point

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebas3/bench/Runner.scala` (`RunResult`, the window's snapshots)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebas3/bench/Report.scala` (table and JSON)
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/bench/RunnerSuite.scala`

**Interfaces:**
- Consumes: `SplitCounters.snapshot()`, `SplitCounts` (Task 2)
- Produces: `RunResult.splits: SplitCounts`, the delta over the measured window, as `retries` is. The table gains
  `hot end/bal` and `ctl end/bal` columns (medians, `end/balanced`, e.g. `41/3`); the JSON gains
  `"splits":{"end":..,"balanced":..,"many":..}`. The verdict is unchanged

- [ ] **Step 1: Write the failing test** in `RunnerSuite` (or `PatternsSuite`, whichever already runs a pattern on
  the in-memory cluster): `"a run records split counts over its window"`: a short rising-keys run has `splits.end + splits.balanced > 0`; the JSON line contains
  `"splits":{`

- [ ] **Step 2: Run it to see it fail**

Run: `sbt 'testOnly *RunnerSuite -- -z split'`
Expected: compile failure.

- [ ] **Step 3: Implement.**

- [ ] **Step 4: Run the bench suites**

Run: `sbt 'testOnly *RunnerSuite *PatternsSuite'`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/amoebas3/bench src/test/scala/io/github/aspen_ddp/amoebas3/bench
git commit -m "bench: report TKVL end and balanced splits per point"
```

### Task 7: Bench after, and the results

**Files:**
- Modify: `docs/superpowers/results/2026-12-18-a9-collision-benchmarks.md` (a new section "Rising keys after
  split-on-append and one read per PUT"; the verdict table's rising-keys row gains a pointer to it)

- [ ] **Step 1: Run** `scripts/bench.sh rising-keys` with nothing else loading the machine (check `uptime` first;
  wait if the load average is above 4).
Expected: completes, with split columns.

- [ ] **Step 2: Write the section**: the baseline table (Task 1) and the after table side by side per concurrency
  (keys/s, ratio, p50, retries per op), the end/balanced split counts, the versions of both repositories, and a
  one-paragraph reading: what changed at 1 writer, at 16, at 64, and whether the strict rule fires under
  concurrency (the input to any later loosening). No change to the verdict rule.

- [ ] **Step 3: Commit**

```bash
git add docs/superpowers/results/2026-12-18-a9-collision-benchmarks.md
git commit -m "A9 results: rising keys after split-on-append and one read per PUT"
```
