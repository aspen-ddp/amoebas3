# Lifecycle rules

Date: 2026-12-27. Status: implemented. It was item 11 of Phase 2 (`Todo.txt`).

"L" is `../async-s3-server`, "A" is this repository. "Decided" marks what the user decided, "shown" what was proposed to
the user, who did not object, "my call" a choice made while writing this, open to correction.

## Intent

A bucket cleans up after itself: its owner says over S3 which objects expire, and which unfinished uploads are given up,
and amoebas3 deletes them. Expiry deletes in bulk (decided): it must keep up with buckets where a large part of what is
written expires, as with logs and metrics. It is the last operation of the Phase 2 outline.

## Goals

- Put, Get and DeleteBucketLifecycleConfiguration, up to S3's 1,000 rules
- Expiration by age or date, filtered by prefix, tags and size, and AbortIncompleteMultipartUpload
- The `x-amz-expiration` header on GET, HEAD, PUT, CopyObject and CompleteMultipartUpload
- One run per bucket at a time over all gateways, resumed where it stopped after a crash
- Bulk deletion, of index entries and of the cleanup that follows (decided)
- An object changed since it was judged, by a PUT or a change of its tags or ACL, is judged anew
- Once a change of the rules has been answered, nothing more is deleted by the old ones
- A request to a bucket without rules makes no more reads than today

## Non-goals

- Transitions between storage classes: refused, as there is one class
- Faster DeleteObjects: item 13, which measures first (shown). The bulk delete is written so that it can use it
- Several workers in one bucket (approach B)
- `x-amz-abort-date` and `x-amz-abort-rule-id` (my call; to `Backlog.txt`)
- An administrator's command showing runs. Each run logs a summary (my call)

## Anti-goals

- Deleting an object that no rule in force names: worse than deleting any number of them late
- Requests, or the cleanup of what clients delete, starved by a large expiry
- A bucket whose rules stop working because one gateway died, or one entry is damaged

## Approaches

- **A. One task per bucket, sequential, deleting in batches (decided).** A durable task walks the index in key order and
  replaces up to 100 expired entries by tombstones in a transaction. Keys that share an index node, which collide when
  deleted one by one, go together. If a batch takes as long as the 0.6 s a single delete took on the slow development
  disk, a bucket expires over 10 million objects a day: an estimate, to be measured early
- B. The same with several workers per bucket, each on a range of keys. Faster for one enormous bucket, but ranges must
  be split, each needs a saved position, and requests feel it more. Can be added to A
- C. The scan queues each expired object, and the cleanup drainer deletes it. Least new code, but a further write per
  object, and it floods the queue

Clean-up is batched too (shown), or the drainer, with an entry and a transaction for each purge and each free, would be
the bottleneck.

**Measured** on 2026-12-27, on the development desktop (NVMe): three hosts, one client, 1 KiB objects,
`scripts/bench.sh`.

| | Objects a second |
|---|---|
| `delete-objects` (DeleteObjects of 1,000), 2 runs | 25 and 25 |
| `bulk-delete` (100 neighbouring keys a transaction), 20,000 objects, 6 runs | 1,013 to 1,858 |
| `bulk-delete`, 80,000 objects, 1 run | 936 |
| Drain of the 20,000 tombstones, 3 runs | 534, 869 and 936 |
| Drain of 80,000 tombstones, 1 run | about 220, then stuck: 3 of 800 purges had not committed 15 minutes on |
| Rerun, 80,000 neighbouring keys, 180 s window: deletes, then drain | 906, then 259, with no purge stuck |
| Rerun, 80,000 scattered keys, 180 s window: deletes, then drain | 412, then 45: 74,200 tombstones in 1,634 s |
| With failed purges split, 80,000 neighbouring keys, 2 runs: deletes, then drain | 949, then 230; 996, then 266 |
| The same, scattered keys, 180 s window: deletes, then drain | 218, then 575 (39,499 tombstones); 530, then 622 |

No drainer ran beside the deletes. The drain was timed after them, with every purge due at once and the drainer's
default of 4 entries at a time. The deletes are far above the 115 a second that 10 million a day take, but the drain is
slower than the deletes. Purges abort (26 to 41 times in a drain of 200), and the drainer's backoff of 5 s and more then
sets the pace of the last ones. The hosts were behind with finalization actions all the while: with the allocations of
index nodes that the point's own prefill left, a load that a lifecycle run would not have, and with the removal of the
nodes that the purges emptied. The 3 purges that did not commit were aborted at each of 8 attempts in 15 minutes, while
two tail removals on the hosts were retried without end.

In the rerun 7 purges of scattered keys failed for up to 25 minutes, until repair caught up. The cause: under load,
neighbouring leaves of the index can each have one stale copy, on different stores. A transaction over one such leaf
commits; one over both gets one vote of three, and aborts until Aspen's repair has reached a leaf. A purge of up to 100
keys spans several leaves. A purge that fails is therefore split since (see "Deleting in bulk (A)").

With the split, the scattered 80,000 drained in 129 s, where 74,200 had taken 1,634 s: one run before, two since, and
how many leaves go stale differs from run to run. The handling of a purge was split 58 and 99 times in the drains of
scattered keys, 126 and 117 times in those of neighbouring ones. No purge failed more than twice; the longest took under
6 minutes from its first failure. Neighbouring keys drain no faster than before (309 s before, 348 and 301 s now). In
the first of the two runs the scattered deletes were slow, and one object could not be deleted in its five attempts. The
hosts' logs suggest the same cause: one node was stale on one store, and just then another became so on a second. A
lifecycle run leaves such an object to the next run.

## The rules in storage (A)

- `BucketSetting.Lifecycle`, `Key(3)`: a `LifecycleSettings` message, the rules in the order given and `rules_id`, 16
  random bytes chosen by each put. CreateBucket writes the key empty, as for every setting
- `BucketRecord` gets `lifecycle_id`: the `rules_id` in force, empty without rules. Every request reads the record
  anyway, so it knows without a further read whether there are rules, and which
- One transaction writes both, so they never differ. It is a policy change's (`BucketPublicAccess`): the bucket's state
  guarded live, the record and the setting's key each at the revision read, retried by `RevisionRetry`. It collides with
  other changes of the record (grants, root splits), not with content writes. A delete of absent rules writes nothing
- Rules too large for the metadata pool's objects are `InvalidRequest` (`BucketSettings.checkRoom`), which also keeps
  room for the run key below: a claim without room would be refused as a collision is, and tried for ever
- A gateway caches parsed rules under their `rules_id` (Scaffeine, 256 buckets). An id never names other rules, so the
  cache is never stale: a request goes by the id its own read of the record found. A read of the settings object that
  finds a later id uses, and caches, what it found
- **Damage.** Rules that do not parse, or are lost, fail GetBucketLifecycleConfiguration, logged; requests go without
  the header; no run starts, so nothing is deleted. A put or delete writes over what does not parse. Fields that are
  not known count as damage too, in every message: one may be a condition whose tag was corrupted, without which its
  rule would name more. A field cleanly lost is not found. A gateway remembers the id of rules that do not parse for a
  minute, so that not every request reads and logs them again; new rules have a new id, and apply at once

The settings object is read whole, so large rules slow the bucket's cross-origin requests. The limit on the request
(512 KiB, below) bounds that.

## When something expires (L)

One pure function in L's `storage` judges for both backends: rules, key, size, tags and last modification give the
earliest expiry and its rule. A second does it for an upload, from its key and start.

- **Days**: the last modification plus the days, rounded up to the next midnight UTC. A time of exactly midnight is
  rounded up too, as Ceph does, which errs towards later
- **Date**: that date, for every object that matches, those written later included
- Enabled rules only. A filter's conditions must all hold. Sizes are exclusive bounds; a tag must match in key and value
- Several rules: the earliest expiry counts. Of equal ones the first rule is named (my call)
- Expired means that the time has come or passed, by the clock of the gateway that judges

`lifecycleDay` is how long a day of a rule lasts: one day, and shorter only for tests. It scales Days and
DaysAfterInitiation, and "midnight" is then a multiple of it since the epoch. Dates and the header do not go by it: the
header always counts real days, as in Ceph.

A damaged index entry never expires. It counts as an object of 1970 (`IndexEntries.parseOrDamaged`), which every rule by
age would delete. An upload record that does not parse is left alone too.

A gateway whose clock is ahead deletes early by as much. That is accepted: clocks must be kept in step, and the README
says so.

## Runs (A)

**The run key.** The settings object gets one more key, `Key(4)`, which is not a setting: a `LifecycleRun`, written
empty by CreateBucket and freed with the bucket. It holds either
- `Running`: the run's id and the id of the gateway whose executor has its task, or
- `Done`: the day the run began (days since the epoch, of `lifecycleDay`), and the `rules_id` it went by

It lives there and not in the state object, which every content write reads.

**Who starts one.** `LifecycleScheduler`, started by `Serve` with the `Caretaker` once the gateway has settled, and only
for the gateway of the process, not for those it looks after. It looks every 96th of `lifecycleDay` (15 minutes; at
least 1 s), with some jitter: a settled walk of the bucket registry, in which each record with a `lifecycle_id` has its
run key read. A bucket is due if its last run began on an earlier day, or went by other rules. So new rules, such as a
date in the past, count within minutes, and otherwise each bucket has one run a day, soon after midnight UTC, when
objects fall due.

**Claiming.** One transaction: the bucket guarded live, the gateway guarded registered
(`Gateway.prepareGuardRegistered`), the run key set to `Running` at the revision read, and a `LifecycleTask` enrolled in
the gateway's executor. Of two gateways one wins, and the other leaves the bucket. A claim whose
transaction aborts, or has an unknown outcome, is made again only while the run key is unchanged: the run that changed
it may be over by then, and must not be followed by a second one. The claim is given what makes a run due, and asks it
of the run key that its transaction requires. A gateway claims only while it runs fewer than `lifecycleParallelism` runs
(default 2), and goes through the due buckets in random order, so that gateways share them. Those that a look found no
room for follow as runs end, without another walk. A claim that has not ended after a minute no longer holds up the
others; it may still commit, and its run is then one more than the limit if its place was taken. A known limit: one that
hangs for good in its transaction, whose reads of trees have no deadline, keeps its place among the gateway's runs, and
its bucket from this gateway, until the gateway restarts. A look that skips such a bucket logs a warning.

A run dated later than tomorrow means that a gateway's clock is wrong. The bucket counts as due, and a warning names it.

**After a crash** the task is still enrolled: the gateway's next start resumes it, or its caretaker. `gateway-remove`
refuses a gateway with tasks left. A run key that does not parse, or names a gateway no longer registered, counts as no
run, logged.

**The task** is a `DurableTask` of its own, not a `SteppedDurableTask`, as it has no fixed number of steps. Its state:
the gateway's id, the bucket's name and creation id, the run's id, the `rules_id` it goes by, the day it began, and its
position (which walk, and the last key done).
1. It reads the bucket's record and its settings object. It ends, writing nothing, if the bucket is gone or another
   incarnation, or the run key no longer names this run. With other rules than its own, or none, it finishes, as its
   position means nothing for them
2. It walks the index, then the uploads, from its position
3. It finishes: the run key becomes `Done`, at its revision

The position is saved every 1,000 entries passed over or 30 s, whichever comes first, in a transaction that requires the
position's key at its last revision. Lost progress is harmless: what was deleted is gone, and the rest is judged again.
Two processes may run the task at once, as after a take-over. Both are safe, as every deletion requires what it judged,
and the one whose save fails reads the task again and goes on from there, or ends if the task is finished.

**What is walked.** Only the keys under the prefixes of the enabled rules, overlapping ones merged, by settled reads
each with its own deadline. A rule for `tmp/` does not read the rest of the bucket. A walk without rules for it is
skipped.

**A run that cannot go on**, as when a node of the index is lost, must not hold one of the gateway's runs for ever. A
read that fails is tried again for 10 minutes (my call); then the run is logged as an error and finishes as `Done`, so
that the bucket is tried again the next day. If writing `Done` fails for as long, the run no longer counts as one of the
gateway's, but goes on trying. A known limit: writes read their trees without a deadline, as everywhere, so a node lost
between a run's settled read and its write can still hang the run, and hold its place until the gateway restarts.

## Deleting in bulk (A)

A class of its own in `objects`, `BulkDelete`, takes entries of one bucket with the revisions they were read at.

**One transaction** replaces up to 100 entries by tombstones, each requiring its revision (the pin), and queues their
cleanup. All tombstones of a batch share one delete id, except those of entries taken at a new revision after a failure
(below), which get a new one. As for a single delete, the bucket is not guarded.

The expiry adds a guard: the `Lifecycle` key of the settings object at the revision the rules were read at
(`guardKeys`, shared, so runs and requests do not collide on it). A put or delete of the rules writes that key, so once
it has committed no deletion by the old rules can. The run then ends as `Done` with the old id, and the bucket is due
again at once.

**Its cleanup**:
- `PurgeTombstone.key` becomes `repeated keys`: one entry purges many tombstones of one delete id. Its handler reads the
  keys (settled), and deletes those that still hold its tombstone, each under its revision, in the transaction that ends
  the entry. Keys that moved on are left. If that transaction fails, the same handling purges the keys in halves, down
  to single ones, each group committed by itself; the entry ends once no key is left
- `FreeData` already takes many segments: those of the batch go together
- `FreeObject` stays one for each reference to a root object, as each lowers its count: several for one that copies
  share
- A cleanup entry is cut at 4 KiB (my call), as it must fit a 16 KiB node of the queue beside others. One that holds a
  single item may be larger

Purges fall due after `TombstonePurgeDelay` and frees after `dataGracePeriod`, as today.

**When a batch fails.** An abort or an unknown outcome: its keys are read again and judged again, so what changed
meanwhile is spared unless it has expired as it is now, and what was deleted is passed over. No entry is deleted twice,
since each is only ever deleted at the revision it was judged at. A deletion whose outcome was unknown is recognised by
the delete id of its tombstone, for the counts alone. After two failures the batch is halved, down to single entries;
one that fails five times is logged and left to the next run. Attempts are spaced by the client's retry strategy. A read
that fails skips nothing: see above.

**Uploads** are aborted one at a time by the transaction of AbortMultipartUpload, requiring the record as judged, with
the same guard on the rules. A Complete that came first wins.

## Pacing (A)

- A run has one transaction under way at a time, where one DeleteObjects request has up to 16, and a gateway has at most
  `lifecycleParallelism` runs
- A run pauses while the gateway's cleanup is behind: while the oldest due entry that the drainer is not backing off
  from is more than 1 minute overdue. The drainer knows this from its own reads and shows it on the `Gateway`. Entries
  that keep failing do not count, or one damaged entry would stop expiry for good. A run saves its position before it
  pauses
- What a run queues falls due only `dataGracePeriod` later, so it may queue that much before it notices: accepted

Known limit: many expiring copies of one object still free slowly, as their `FreeObject` entries collide
(`Backlog.txt`).

## Storage interface (L)

- `LifecycleConfiguration(rules)` and `LifecycleRule`, in `storage`, with the two functions above
- `getBucketLifecycle`, `putBucketLifecycle` and `deleteBucketLifecycle`, each request with `authorize`; defaults as for
  CORS (none, and `NotImplemented`)
- `ObjectInfo` gets `expiration: Option[ObjectExpiration]` (the time and the rule's id), set by the backend in what GET,
  HEAD, PUT, copy and Complete answer. Listings leave it out
- `InMemoryBackend` implements the calls and a run as of a given time. `StandaloneServer` runs it periodically, and gets
  `--lifecycle-day`

## The three calls (L)

`GET`, `PUT` and `DELETE` of a bucket's `?lifecycle`, for the owner alone. The actions are
`s3:GetLifecycleConfiguration` and, for PUT and DELETE, `s3:PutLifecycleConfiguration`. PUT checks access before it
reads the body, as PutBucketCors does.

- PUT: `200`, empty. It replaces all rules. A rule without an `ID` gets a random one
- GET: `200`, the rules in the order given, a rule's prefix where it was given (in `Filter` or, the old form, in the
  rule); without rules `404` `NoSuchLifecycleConfiguration`
- DELETE: `204`, also without rules

| Found in the body | Answer |
|---|---|
| Over 512 KiB, not XML, another root, no rule, an unknown element, one given twice | `MalformedXML` |
| A `Status` other than exactly `Enabled` or `Disabled`; neither `Filter` nor `Prefix`, or both; no action | `MalformedXML` |
| A `Filter` with more than one element outside `And`; an `Expiration` without exactly one of `Days`, `Date` and `ExpiredObjectDeleteMarker`; a number or date that does not parse | `MalformedXML` |
| Over 1,000 rules; the same tag key twice in a filter; a `GreaterThan` size not below the `LessThan` size | `InvalidRequest` |
| `AbortIncompleteMultipartUpload` or `ExpiredObjectDeleteMarker` with a tag; `AbortIncompleteMultipartUpload` with a size | `InvalidRequest` |
| An `ID` over 255 characters or used twice; days below 1; a `Date` that is not midnight UTC | `InvalidArgument` |
| `Transition` or `NoncurrentVersionTransition` | `NotImplemented`, saying there is one storage class |

An empty `Filter` or prefix means every object. `ExpiredObjectDeleteMarker` and `NoncurrentVersionExpiration` are
accepted, kept and shown, and do nothing: a bucket without versions has neither, and S3 takes them there too (my call).
They begin to count when Phase 3 brings versions. `x-amz-transition-default-minimum-object-size` is ignored.

## The header (L and A)

`x-amz-expiration: expiry-date="Fri, 23 Dec 2012 00:00:00 GMT", rule-id="..."`, the id URL-encoded. It goes on
successful GET (ranges included), HEAD, PUT, CopyObject and CompleteMultipartUpload if a rule would expire the object.
Whoever may read the object sees it, and so the rule's id, as on S3.

It never fails or changes a request: rules that cannot be read mean no header, logged. A request to a bucket with rules
makes one settled read more if the gateway has not cached them. A PUT answers by the rules its read of the record found.

## Settings (A)

| `GatewayConfig` | `serve` | Default |
|---|---|---|
| `lifecycleParallelism` | `--lifecycle-parallelism` | 2; 0: this gateway starts no runs |
| `lifecycleDay` | `--lifecycle-day`, described as for tests only; must be the same on every gateway | 1 day |

The batch size, the limits of a pause and the intervals of saving are constants, which tests can change. `serve` logs a
warning when `lifecycleDay` is not one day, as objects then expire far too soon.

## Tests

- L, unit: the judging function (midnight, exactly midnight, dates, each filter and their combinations, several rules,
  disabled ones, a short day); every row of the body table; the header, its encoding, and its absence
- L, conformance, a new area trait. The suite asks the backend for a run as of a given time, so no test waits. Put, get,
  replace, delete; each call's check; expiry by each filter; uploads; the header; rules gone with the bucket
- A: a PUT, and a change of tags, between judging and commit, both of which win; a change of the rules during a run,
  with no deletion after its answer; two gateways claiming at once; a run stopped and resumed, by the gateway's next
  start and by a caretaker; the task run by two processes; a bucket deleted during a run; damaged entries, rules and run
  keys; a batch that keeps failing; a pause and its end; an index node that stays unreadable, whose run ends; cleanup
  entries cut at their size; a purge of which some keys moved on; the number of reads of requests with and without rules
- `scripts/lifecycle.sh`, on three hosts with a short day: 10,000 objects expire while others stay, one gateway being
  killed during the run. It prints objects deleted per second, and how long the queue took to drain. A first measurement
  is made as soon as the bulk delete exists, before the rest is built on it
  Measured on 2026-12-27 on the development desktop (NVMe), in 3 runs, each with 9,820 of 10,020 objects left at the
  kill: the other gateway went on 29 to 32 s after it and deleted those at 1,454 to 1,546 a second. The queues were at 0
  65 to 70 s after the last object was gone, 60 s of which a purge waits, and 101 to 108 s after the rule was set
- s3-tests: the server runs with a day of 10 s (`lc_debug_interval`; at 15 s the longest tests near their timeout of 120
  s) and with `TZ=UTC`, as one header test compares with local time. These join the Phase 2 list, all named
  `test_lifecycle_...`: `set`, `get`, `delete`, `get_no_id`, `expiration`, `expiration_date`, `expiration_days0`,
  `expiration_header_put`, `expiration_header_head`, `expiration_header_tags_head`, `expiration_header_and_tags_head`,
  `id_too_long`, `same_id`, `invalid_status`, `set_date`, `set_invalid_date`, `set_noncurrent`, `set_deletemarker`,
  `set_filter`, `set_empty_filter`, `set_multipart`, `multipart_expiration`; and `test_lifecyclev2_expiration`
- Not on the list: tests that need versions or transitions, and `expiration_tags1` and `tags2`, whose filters have
  several elements outside `And`, which AWS documents as wrong

Done also means both `README.md` and `CLAUDE.md` files and the Phase 2 section of the outline are current, what is left
open is in `Backlog.txt`, and item 11 is removed from `Todo.txt`.

## Left to the builder

Names of types and files not given here, messages, where rules are parsed in L, and how a run's summary is logged.

Not confirmed against AWS: which error code each bad body gets (its documentation gives the rules, not the codes;
s3-tests confirm those for ids, status and days), whether it refuses a size filter with
`AbortIncompleteMultipartUpload`, and whether it generates missing ids, which s3-tests expect.