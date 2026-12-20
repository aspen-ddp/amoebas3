# Root updates require the root they decided from

Short design. Fixes a TKVL bug in Aspen that amoebas3 shares through `EntryRootManager`.

## Why

A tree's root is rewritten in three places:

- `SplitFinalizationAction.createNewRoot`: growing the tree;
- `JoinFinalizationAction.setNewRoot`: reducing it;
- `TierEngine.deleteTree`: clearing it.

Each decides from one fresh read of the root. `RootManager.prepareRootUpdate` then reads the root fresh a second time
and requires only that second read's revision, so a root changed between the two reads is overwritten unseen:

- **A stale growth** replaces a tier-1 root with another tier-1 root and drops the first one's entries.
- A growth must first split the root, which rewrites its right link, so a reduction decided before the growth already
  aborts on its delete-as-read of the root. The reduction hazards are a root replaced without being rewritten (caught
  by `from`) and a root with a right link whose growth has not committed (the join guard).
- `deleteTree` racing a growth left the grown root allocated, which `from` closes.

Leaves stay reachable through their right links, so no data is lost, but lookups walk the orphaned nodes. With end
splits, a 60-key tree in EntryRootManagerSuite never reached tier 2 (4 of 4 runs). A temporary guard fixed it, which
confirms the cause. This is very likely the cause of the split-ordering bug at the top of Aspen's `Todo.txt`.

## Goals

- No root update commits unless the stored root is still the one its caller read.
- Each root-changing action that loses this race retries against the root as it now stands.

**Non-goals:**

- No repair of trees already damaged: amoebas3 has no production data.
- No change to how splits and joins choose what to do, beyond the join guard below.

## Approaches

- **A. Compare the root by identity (chosen):** the caller passes the tier and root pointer it decided from. Callers
  already hold these, so no root manager has to expose its revision type. The root going R → R2 → R in between still
  passes, and that is harmless:
  - a growth uses only the root's pointer and minimum;
  - a reduction already holds every node it read.
- **B. Compare by an opaque host-revision token:** the tightest check, but every root manager and `getFreshRootNode`
  would carry a token. amoebas3's token, an entry revision, differs from Aspen's, a key revision.
- **C. Have the actions read the host inside their transaction:** the revision is private to each root manager, so
  this turns into B.

## Design

1. **`RootManager.prepareRootUpdate(from: RootId, newTier: Int, onewRoot: Option[ObjectPointer])`**, where
   `RootId(tier: Int, root: Option[ObjectPointer])` is the root the caller decided from. The method:
   - reads the root fresh, as today;
   - if the stored tier and pointer differ from `from`, aborts the transaction with a new `RootChanged` error (a
     `KeyValueError` beside `RootAlreadyModified`) and stages nothing;
   - otherwise stages the write against that same read's revision, as today. That requirement closes the window up to
     commit.

   The old two-argument method is removed, not deprecated: every root write must say what it replaces. The method
   changes in three implementations:
   - `KVObjectRootManager`;
   - amoebas3's `EntryRootManager`;
   - amoebas3's `RecordedRootManager`, which stays a no-op.
2. **Callers.**
   - `createNewRoot` passes `RootId(rootTier, Some(rootNode.pointer))`.
   - `setNewRoot` passes `RootId(rootTier, Some(rootNode.pointer))`.
   - `deleteTree` passes the root it read.

   `RootChanged` fails the attempt. Both finalization actions already run under `retryUntilSuccessful` and reread the
   root fresh, so a retry:
   - of a growth finds the tier now exists and inserts into it;
   - of a reduction finds the tree grew and deletes normally.

   `deleteTree` starts over from a fresh read on `RootChanged`. Nodes it already deleted read as absent, and
   `fetchRootNodes` and `deleteList` already skip absent nodes.
3. **Join guard.** A reduction runs only when the root has no right link. The `tier == rootTier && size == 2` branch
   in `JoinFinalizationAction.attempt` gains `rootNode.link.isEmpty`. A root that has split but whose growth has not
   committed yet has a right link. Reducing it would orphan its new sibling, and the pending growth would then build a
   root mixing two tiers. Identity does not catch this case, because the root has not changed yet. *(My call; the
   builder confirms it with a test before relying on it.)*
4. **Docs.** Aspen `client/tkvl/CLAUDE.md` and the `RootManager` scaladoc state the rule. Remove the `Todo.txt` item
   once its gate passes.

## Tests

Each test is written to fail first.

- **Stale growth.** A root-manager wrapper, as in `JoinFinalizationActionSuite`, commits a competing root change
  between the action's read and its `prepareRootUpdate`. The tree's final tiers must index every node.
- **Stale reduction.** The same wrapper, with the tree grown in between. The upper root must survive.
- **Join on a linked root.** A root with two entries and a right link must not be reduced.
- **`RootChanged`.** `KVObjectRootManager` and `EntryRootManager` each refuse a stale `from` and stage nothing.
- **Gates:**
  - EntryRootManagerSuite's tier-1 test goes back to 60 keys and reaches tier 2 in 10 of 10 runs;
  - the `Todo.txt` reproduction (TKVL actions given a `limitKey`, `TKVLBatchSuite`) passes 10 of 10 runs;
  - full `sbt test` passes in both repositories, after `publishLocal` in Aspen.

## Left to the builder

- Where `RootId` lives.
- How the test wrapper sequences the competing commit.
- Whether `limitKey` for TKVL's actions stays in production. Decide it from the gate and record it in `Todo.txt`.
