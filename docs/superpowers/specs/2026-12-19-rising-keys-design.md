# Rising keys: split-on-append and one read per PUT

## Intent

amoebas3 is meant to perform well under every reasonable S3 workload. A9's collision benchmarks
(`docs/superpowers/results/2026-12-18-a9-collision-benchmarks.md`) found one that does not: PUTs of rising keys
(`log/%016d`, timestamps, sequence numbers). They kept 54% of the random-key control's rate at 1 writer and 12-22%
from 8 writers on, with up to 1.9 retries per PUT, all at `object.put`.

Every rising key lands in the same index leaf, so its inserts are one object's updates, which Aspen commits one at
a time. On top of that cap the results name two costs of our own, which this work removes:

1. **Splits.** A full TKVL node splits in half (`SplitPlan.keysToMove`). With 16 KiB nodes and 1 KiB inline
   entries, the rightmost leaf splits every 6-7 PUTs, and a split takes the whole node (`FullContentLock`), aborting
   every insert in flight, which then also fail `WithinRange` against the moved boundary and retry.
2. **Reads.** A PUT reads the key with a settled `get`, then `prepareUpdates` reads the same leaf again; and each
   call builds a fresh `TieredKeyValueList` with an empty `TierCache`, so both walk down from the root.

## Goals

- Halve the splits of an append run, and leave the nodes it fills full instead of half full
- One read of the index leaf per attempt of a PUT of a new key, and no walk from the root while the upper tiers
  are cached
- Rising-keys hot point at 1 writer much closer to the control (it was 54%); fewer retries per PUT at every
  concurrency. Measured with `scripts/bench.sh rising-keys`, before and after, on the same machine

## Non-goals

- Passing the A9 70% bar from 8 writers on. One object still commits one transaction at a time; that cap is the
  separate discussion of fewer durable writes per commit (results, option 4)
- Batching concurrent inserts into one transaction (results, option 3)
- DELETE, the uploads tree's part records, data-object trees (the trees of segments): unchanged
- The open TKVL split-ordering bug in Aspen's `Todo.txt`; this work must not make it more likely, nothing more

## Anti-goals

- Random-key workloads must not get worse: no more splits, no worse fill
- No weaker PUT outcome recognition: a retry after TransactionOutcomeUnknown must still prove "not committed" from
  the revision the attempt required. More InternalErrors would be a failure even if throughput rose
- No change to S3 behaviour, persisted formats, or Aspen's invariants (pin rule, one update per object per
  transaction)

## Constraints

- Aspen changes are public API, made in `../aspen`, published with `sbt publishLocal`; amoebas3 uses only the public
  API (`AspenBoundarySuite`)
- Quiet Scala 3, Futures on an explicit ExecutionContext, lines of at most 120 characters, crash-only, `sbt test`
  hermetic in both repositories; Aspen's full suite and amoebas3's must pass
- Commits on main in each repository; nothing pushed

## Approaches

For the split rule (when a node splits at its end instead of in half):

- **Only the last node of a tier.** Never affects random keys, but misses keys rising under one prefix among
  others (`logs/app1/<t>` beside `logs/app2/<t>`)
- **Any node, when every key written is above all its keys.** Covers per-prefix runs, but a random key that lands at
  a node's end leaves a full node beside a one-entry one
- **As above, and only when the node's largest key is also its most recently written one** (the per-key timestamps
  a key-value node already stores). A cheap sign of an append run that random workloads rarely show. **Chosen**

For the PUT's single read:

1. **Aspen reports what its batch read.** A variant of `prepareUpdates` returns, per insert, the value state the
   node read held. The PUT drops its own read, inserts checked against the node as read, and learns what it
   replaced and which revision it required. **Chosen:** one leaf read for a new key; an overwrite confirms the
   revision with a settled read, so recognition is unchanged
2. **The existing `replaces` option.** No Aspen change, but it gives the held value without its revision, so
   recognition could no longer prove an attempt did not commit
3. **Keep both reads, make them cheaper** (unsettled first read, cached tiers). Smallest, but every PUT still reads
   the hot leaf twice

## Design

### Aspen: split-on-append (KV trees)

In `KeyValueListNode.splitPlan` (the single home of the split decision for `planInsert`, `planRename` and
`planBatch`), before the balanced `planSplit`:

- The node splits at its end when all of these hold:
  - every key in `written` is above every key of the node as read (`shape.contents`), by `shape.ordering`;
  - the node as read is not empty, and its largest key's `ValueState.timestamp` is the newest of its entries (a
    tie counts: a split or join gives every entry it moves its own transaction's timestamp);
  - the split fits: the left node keeps exactly its content as read, with the new maximum and right pointer
    (`fits` as `planSplit` computes it), and the written keys fit one new node.
- Then the moved keys are exactly the written keys above the node's content (the right node's minimum is the
  smallest written key). Otherwise the split is planned as today, `planSplit` then `planMultiSplit`.
- Applies to every tier of a KV tree: a split's finalization inserts the new node's pointer into the tier above,
  which is itself an append run for rising keys.
- `DataObjectNodeEncoding` (data-object trees) is unchanged; it has no per-key timestamps.

The rule is strict, and is measured before anyone loosens it (the user's decision). `ValueState.timestamp` is the
writing transaction's time, set when it is built, not when it commits: under contention a lower key whose attempt
aborted retries with a newer timestamp and commits after a higher one, and its node then splits in half. So the
end split may fire rarely from 8 writers on. To show how rarely, Aspen counts, per process, the end splits and the
balanced splits it plans (a public counter, named by the builder), and the bench reports both per point beside its
retry counts. Loosening the rule (say, the newest entry among the node's three largest keys) is a later decision
made from those numbers.

Known cost, also measured rather than prevented: a key that arrives late (below a key already committed to the new
right node) lands in the full left node and, still above all its keys, splits off a one-entry node of its own.

The open split-ordering bug (Aspen `Todo.txt`) shows when split finalization actions run one after another, which
rising keys do at every tier. Before any amoebas3 work starts, the Aspen task runs `TKVLBatchSuite` ten times and
Aspen's full suite twice with end splits on, all passing.

### Aspen: prepareUpdates reports what it read

A new public method on `TieredKeyValueList` (name the builder's), taking what `prepareUpdates` takes and returning
`Future[Map[Key, Option[ValueState]]]`: for each insert's key, the entry as the node the batch read held it (with
its revision and timestamp), or `None` if absent. KV trees only; a data-object tree fails it with
`UnsupportedRequirement` before staging anything, as guards do. The existing `prepareUpdates` keeps its signature
and behaviour. The requirement each insert stages is what it is today for its `PutRequirement`: with `Checked`, the
key's revision as read or `DoesNotExist`, both from the same node read that the map reports.

### amoebas3: one read per PUT

`ObjectStore.write`'s attempt, `ObjectStore.IndexTarget.prepareCommit` (a large PUT's commit) and Complete
Multipart Upload's commit (`Uploads`, the read-then-`indexWrite` at about line 298) stop reading the key first.
Each:

- builds its entry (it never depended on the held one), and inserts it `Checked` through the new method;
- from the reported state: when the key was absent, calls `tx.replaySafe(...)` as today and records `None` as the
  revision it required (`attempted`, for `recognisedPut`);
- when the key was held, reads it settled, as today's first read did, and requires that read's revision to be the
  one the node read reported; if they differ the node read was stale, and the attempt fails as an ordinary abort
  (the retry reads again). It then records that revision and queues the replaced entry's data for cleanup, as today.

So the revision recognition compares against, for a held entry, is one a settled read confirmed, as today: a
write-path read can miss a commit no store has applied yet, and recognising against such a revision would turn some
unknown outcomes into InternalError. An absent key is the exception: its DoesNotExist comes from the unsettled leaf
read. If another first PUT of the same key committed before that read but no store had applied it yet, and this
attempt's outcome is Unknown, recognition finds the other write's entry and answers InternalError (a retryable 500).
The old flow answered InternalError too when the other first PUT committed between its settled read and its commit;
the change adds only the commit-to-apply lag slice. This is accepted, because settling absence would restore the
second read for every new key. Proving "not committed" by comparing timestamps is unsound: a transaction's
timestamp is set when the transaction is built, not when it commits. New keys, every rising key among them, cost one leaf read; overwrites keep today's
two. A failed key check is an ordinary abort (`Checked`), which the retry already treats as "try again".
`recognisedPut` keeps its settled read.

### amoebas3: tier caches that outlive a PUT

`BucketRegistry` keeps one `TierCache` per bucket incarnation (name, creation id) and tree (index, uploads), in a
bounded Scaffeine cache, and passes it to the `EntryRootManager` of every **write-path** tree (`settled = false`).
Settled trees keep building their own (`TierCache.default()`): their reads carry a deadline fixed when the tree is
built, and they must not be routed by write-path state. A bucket's deletion or name reuse needs no invalidation:
the creation id is part of the key, a gone tree is never cached (`EntryRootManager.readRData`), and every write
still guards the bucket live (`prepareGuardLive`).

## Testing

- Aspen, `KeyValueListNode` planning: an append past a node whose newest entry is its largest splits at the end
  (left unchanged, right holds the new key); an append past a node whose largest entry is not its newest splits in
  half; a key inside the range splits in half; a batch of several keys above the node moves them all; an end split
  that does not fit falls back to the balanced one. A tree test: N rising inserts one at a time leave about N /
  (entries per node) leaves, every leaf but the last full; random inserts leave as many leaves as before. A second
  tree test runs rising inserts from several concurrent writers on the in-memory network and reports the leaf count
  and the end and balanced split counts; it asserts only that every key is present and the tree's invariants hold
- Aspen, the new method: reports held and absent keys with their revisions; stages the same requirements as
  `prepareUpdates` (a competing write of a reported key aborts); fails on a data-object tree, staging nothing
- amoebas3: the existing PUT, large PUT, Complete and recognition tests pass unchanged; a PUT over an existing key
  still queues the old data; one test asserts a small PUT of a new key reads the index leaf once per attempt
  (through a counting reader or the seam the builder prefers); a write-path tree built twice for one bucket shares
  its tier cache, and a recreated bucket of the same name does not
- Bench: `scripts/bench.sh rising-keys` before and after, reporting end and balanced splits per point, results
  appended to the A9 results document, with the number of index leaves at the end of a run if cheaply available

## Left to the builder

- Names: the new Aspen method, the cache's bound (a few hundred incarnations is plenty) and where it lives in
  `BucketRegistry`
- How the counting-read test is wired
- Whether the end split is a separate plan function or a branch in `splitPlan`
