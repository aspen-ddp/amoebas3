# Root Updates Require the Root They Decided From — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** No TKVL root update commits unless the stored root is still the one its caller decided from; a reduction never runs on a root with a right link.

**Architecture:** `RootManager.prepareRootUpdate` gains `from: RootId` and aborts with `RootChanged` when the fresh read differs, then stages against that read's revision as today. The three callers (split growth, join reduction, `deleteTree`) pass the root they read; the finalization actions' existing retry rereads, `deleteTree` restarts. Aspen first (Tasks 1-3), then amoebas3 (Task 4).

**Tech Stack:** Scala 3, sbt, ScalaTest (`atest`), Aspen in-memory test fixtures.

**Spec:** `docs/superpowers/specs/2026-12-19-root-update-from-design.md` (amoebas3)

## Global Constraints

- Aspen at `../aspen` (from amoebas3); package `io.github.aspen_ddp.aspen.client.tkvl`. Commit on main in each repo; never push.
- Scala 3 quiet syntax; braces only where they help. Lines at most 120 characters.
- Futures on an explicit `ExecutionContext`; crash-only; `sbt test` hermetic.
- Commit trailer: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- After the last Aspen change, run `sbt publishLocal` in `../aspen` before any amoebas3 build.
- amoebas3 uses Aspen's public API only and puts no code under `io.github.aspen_ddp.aspen`.
- Root identity is compared as (tier, root object id): `ObjectPointer` equality is not relied on.
- No repair of damaged trees.

## Review Focus

1. A growth retried after `RootChanged` that now finds the tier exists must insert, not build a second root: covered by Task 1's stale-growth test asserting every node indexed.
2. A reduction after growth must leave the upper root intact: Task 1's stale-reduction test.
3. `deleteTree` racing a growth must end with an empty root, not a dangling one: Task 1's `deleteTree` test.
4. A collapse of a needless root (`collapseNeedlessRoot`) also passes `from`, so a stale collapse aborts: Task 1 covers it through `setNewRoot`; the reviewer checks both call sites.
5. A root with two entries and a right link is never reduced: Task 2.

---

### Task 1: `prepareRootUpdate(from, ...)` and its callers (Aspen)

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/RootManager.scala` (trait method, `RootId`)
- Modify: `.../tkvl/KeyValueError.scala` (`RootChanged`, beside `RootAlreadyModified`)
- Modify: `.../tkvl/KVObjectRootManager.scala` (`prepareRootUpdate`)
- Modify: `.../tkvl/SplitFinalizationAction.scala` (`createNewRoot`), `.../tkvl/JoinFinalizationAction.scala` (`setNewRoot`), `.../tkvl/TierEngine.scala` (`deleteTree`)
- Modify (forwarding wrappers): `TierEngineSuite.scala:47`, `TKVLGuardSuite.scala:371`, `JoinFinalizationActionSuite.scala:60`, `TKVLPartialGetSuite.scala:177`, `TKVLSuite.scala:512,533`, `TKVLBatchSuite.scala:741,912`; callers in `KVObjectRootManagerSuite.scala` (103, 118, 120, 225, 303, 325)
- Test: `KVObjectRootManagerSuite.scala`, `SplitFinalizationActionSuite.scala` (create if absent), `JoinFinalizationActionSuite.scala`, `TierEngineSuite.scala`

**Interfaces:**
- Produces:
  - `final case class RootId(tier: Int, root: Option[ObjectPointer])` in `RootManager.scala`, with `def matches(tier: Int, root: Option[ObjectPointer]): Boolean` comparing tier and `root.map(_.id)`.
  - `final case class RootChanged(expected: RootId, found: RootId) extends KeyValueError`.
  - `RootManager.prepareRootUpdate(from: RootId, newTier: Int, onewRoot: Option[ObjectPointer])(using tx: Transaction): Future[Unit]`; the two-argument form is removed. Contract (scaladoc): reads the root fresh; if it does not match `from`, `tx.abortAndThrow(RootChanged(from, found))` staging nothing; else stages as today against that read's revision.

- [ ] **Step 1: Write the failing tests**

In `KVObjectRootManagerSuite`:
```scala
atest("prepareRootUpdate refuses a root other than the one decided from, staging nothing"):
  // tree with a root node at tier 0; from = RootId(0, None) (stale: the tree is not empty)
  // err <- rm.prepareRootUpdate(RootId(0, None), 0, None)(using tx).failed
  // assert(err.isInstanceOf[RootChanged]); tx.result fails (aborted); rm.getRoot() still names the root node
```
Stale growth (`SplitFinalizationActionSuite`, use a racing wrapper like `JoinFinalizationActionSuite.RacingRootManager`, moved to a shared test helper `RacingRootManager.scala` in the test tkvl package if both suites need it):
```scala
atest("a growth decided from a root that changed before its update retries and indexes every node"):
  // tier-1 root R; two SplitFinalizationActions at tier 2 (new nodes A and B), A's update raced by B's growth
  // committing first (beforeFirstRootUpdate runs B to completion).
  // After both complete: stored root tier == 2, and the tier-2 root holds R's, A's and B's tier-1 nodes
  // (every tier-1 node reachable by the tier-1 links is named by exactly one tier-2 entry)
```
Stale reduction (`JoinFinalizationActionSuite`):
```scala
atest("a reduction decided from a root that grew before its update leaves the upper root"):
  // two-entry tier-1 root R the join would reduce; beforeFirstRootUpdate commits a growth to tier-2 root R2 over R
  // and a new tier-1 node. After the join completes: stored root is R2's id at tier 2 or a later root reachable
  // from it, and every tier-0 node is still indexed by an upper tier
```
`deleteTree` (`TierEngineSuite`):
```scala
atest("deleteTree racing a root growth starts over and leaves the tree empty"):
  // beforeFirstRootUpdate commits a growth to a new root; after deleteTree: getFreshRootNode yields (0, _, None)
  // and the grown root's object reads as deleted (InvalidObject.provesDeletion)
```

- [ ] **Step 2: Run to verify they fail**

Run (in `../aspen`): `sbt 'testOnly *KVObjectRootManagerSuite *SplitFinalizationActionSuite *JoinFinalizationActionSuite *TierEngineSuite'`
Expected: compile errors (`RootId`, `RootChanged` undefined) — then, after Step 3's signature alone, the three race tests fail on their assertions.

- [ ] **Step 3: Implement**

- `RootId`, `RootChanged`, the trait signature and `KVObjectRootManager.prepareRootUpdate` per Interfaces; the match check uses the same `getRData(fresh = true)` read whose revision the update requires.
- `createNewRoot`: `from = RootId(rootTier, Some(rootNode.pointer))`.
- `setNewRoot` (reached from `attempt` and `collapseNeedlessRoot`): `from = RootId(rootTier, Some(rootNode.pointer))`.
- `deleteTree`: `from = RootId(tier, Some(node.pointer))`; on `RootChanged` from its commit attempt, run the whole deletion again from `getFreshRootNode` (recursion, unbounded: each pass reads absent nodes as gone).
- Confirm `client.retryStrategy.retryUntilSuccessful` retries on `RootChanged`; if it filters exceptions, add it.
- Update the wrappers to the new signature (forward `from`).
- Scaladoc of `prepareRootUpdate` states the rule.

- [ ] **Step 4: Run to verify they pass**

Run: same command as Step 2, then `sbt 'testOnly io.github.aspen_ddp.aspen.client.tkvl.*'`
Expected: all pass.

- [ ] **Step 5: Commit** (Aspen)

```bash
git commit -am "TKVL: root updates require the root they decided from (RootId, RootChanged)"
```

### Task 2: No reduction of a root with a right link (Aspen)

**Files:**
- Modify: `.../tkvl/JoinFinalizationAction.scala` (`attempt`, the `tier == rootTier && rootNode.size == 2` branch)
- Test: `JoinFinalizationActionSuite.scala`

**Interfaces:**
- Consumes: Task 1's signature.

- [ ] **Step 1: Write the failing test**

```scala
atest("a two-entry root with a right link is not reduced"):
  // tier-1 root R with entries {AbsoluteMinimum, k} and a right link to tier-1 node S (a split whose growth has not
  // run); a JoinFinalizationAction at tier 1 for k.
  // After it completes: stored root is still R at tier 1 (no reduction), R no longer holds k, R's link still names S
```

- [ ] **Step 2: Run to verify it fails**

Run: `sbt 'testOnly *JoinFinalizationActionSuite -- -z "right link"'`
Expected: FAIL — the stored root is at tier 0.

If it passes without the change, stop: report that the gap does not reproduce, and do not add the guard (the spec makes the guard conditional on this test).

- [ ] **Step 3: Implement** — add `&& rootNode.link.isEmpty` to that branch; such a root goes to `deleteFromExistingTier`.

- [ ] **Step 4: Run** — `sbt 'testOnly io.github.aspen_ddp.aspen.client.tkvl.*'`; expected all pass.

- [ ] **Step 5: Commit** — `git commit -am "TKVL join: never reduce a root with a right link"`

### Task 3: Aspen gates, docs, `Todo.txt`, publish

**Files:**
- Modify: `SplitFinalizationAction.scala`, `JoinFinalizationAction.scala` (temporarily: `override def limitKey: Option[Any] = Some(())`)
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/CLAUDE.md`, `Todo.txt`

- [ ] **Step 1: Reproduction gate.** Add the `limitKey` override to both actions; run `sbt 'testOnly *TKVLBatchSuite'` 10 times.
Expected: 10 of 10 pass. If any fails, stop and report (the bug is not only the root race).
- [ ] **Step 2: Decide `limitKey`.** Remove the override (no production limit unless the user later asks); record in `Todo.txt` that the reproduction passed 10/10 with it, and remove the split-ordering item (its cause was the root race). Keep the other items.
- [ ] **Step 3: Docs.** In `client/tkvl/CLAUDE.md`, where root writes are described (line ~35), state: every root write names the root it replaces (`RootId`); a mismatch aborts with `RootChanged` and the action rereads; a root with a right link is never reduced.
- [ ] **Step 4: Full suite.** `sbt test` in `../aspen`; expected all pass.
- [ ] **Step 5: Commit and publish.** `git commit -am "TKVL: root race fixed; Todo and docs"`, then `sbt publishLocal`.

### Task 4: amoebas3 root managers and the tier-2 gate

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebas3/tree/EntryRootManager.scala:120` (`prepareRootUpdate`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebas3/tree/RecordedRootManager.scala:56` (signature only; still `Future.unit`)
- Modify: any amoebas3 test wrapper or caller of `prepareRootUpdate` (`EntryRootManagerSuite.scala:122`)
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/tree/EntryRootManagerSuite.scala`

**Interfaces:**
- Consumes: Task 1's `RootId`, `RootChanged`, signature (published Aspen).

- [ ] **Step 1: Write the failing tests**

```scala
atest("prepareRootUpdate refuses a root other than the one decided from, staging nothing"):
  // hosted tree with a root node; prepareRootUpdate(RootId(0, None), 0, None) fails RootChanged, the transaction
  // aborts, and storedRoot still names the root node
atest("deletes join a tier-2 tree back to tier 0"):
  // as "deletes join a tier-1 tree back to tier 0" with 60 keys (insert 0 until 60, batch 10), before tier == 2,
  // delete 5 until 60; after: tier 0, keys 0-4 kept, the rest gone, walked == 5
```
Keep the existing 40-key tier-1 test.

- [ ] **Step 2: Run to verify** — `sbt 'testOnly *EntryRootManagerSuite'`; expected compile error until Step 3.
- [ ] **Step 3: Implement** — `EntryRootManager.prepareRootUpdate(from, ...)`: in `readForWrite()`'s `Some((vs, root))` case, if `!from.matches(root.tier, root.orootObject)` then `tx.abortAndThrow(RootChanged(from, RootId(root.tier, root.orootObject)))`, else `stageRoot` as today. Update its scaladoc.
- [ ] **Step 4: Gate.** Run `sbt 'testOnly *EntryRootManagerSuite'` 10 times; expected 10 of 10 pass. Then full `sbt test`; expected all pass.
- [ ] **Step 5: Commit** — `git commit -am "EntryRootManager: root updates require the root decided from; tier-2 join test"`
