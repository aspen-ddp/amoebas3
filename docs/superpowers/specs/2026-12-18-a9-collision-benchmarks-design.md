# A9: Collision benchmarks

## Intent

amoebas3 is meant to be general-purpose and to perform well under every reasonable workload (the user). Aspen's
transactions collide when they touch the same object, and a collision costs a retry. The earlier chunks left five
places where ordinary S3 workloads concentrate writes on a few objects. A9 measures each of them on real Aspen hosts
and decides, from the numbers, whether any needs a change. It is a general check before Phase 1 is called done, not
tuning for one workload.

## Goals

- An `amoebas3 bench` command that drives each contention pattern and its spread-out control at rising concurrency,
  with one gateway and with two, and reports throughput, latency and retries per write site
- Retry counters at amoebas3's retry sites, so a slowdown can be traced to the tree that collided
- One end-to-end check with warp against the HTTP endpoint, so the bench's numbers are known to match what a real
  client sees
- A results document with the numbers and, for each pattern, the verdict: fine, or a change is called for

## Non-goals

- Changing how amoebas3 writes. A pattern the numbers condemn is brought to the user with options; its fix is
  designed then, as its own step
- Absolute performance targets, comparisons with other S3 servers, tuning Aspen's hosts or pools
- Read performance, except where warp's mixed run shows it in passing
- Making the bench part of `sbt test` beyond a quick check that every pattern runs

## Anti-goals

- Numbers that measure the load generator or the HTTP stack instead of Aspen's contention
- A verdict from one noisy run: every point is run long enough, and repeated, to show its spread
- Bench code that changes the gateway's behaviour: the counters observe; they never alter a retry

## Constraints

- The project's rules hold (CLAUDE.md): Aspen's public API only, Futures on an explicit ExecutionContext, quiet
  Scala 3 syntax, `sbt test` hermetic, crash-only, commit on main
- Object data lives on an FSIF pool (below)
- The bench runs against the three-host cluster of A8's `scripts/cluster.sh`; the in-memory test cluster has no
  network or disk delay, so its collision rates mean nothing
- The gateway's own retries are what is measured: the bench calls the same backend operations the HTTP layer calls
  (`AspenBackend`), with the client's retry strategy unchanged

## Approaches

- **A. A Scala bench command, an Aspen client, against the cluster (chosen, with B as a check).** The command starts
  its gateways in its own process and calls `AspenBackend` directly. HTTP parsing and signing cost the same for a
  hot pattern and its control, so leaving them out sharpens the comparison without biasing it. Needs retry counters
  in amoebas3, without which the cause of a slowdown is invisible
- **B. An S3 load tool (warp) or a boto3 script against the endpoint.** The most realistic and the least code, but
  it sees only throughput, its own overhead can hide differences, and it cannot set up the cleanup-queue or
  two-gateway cases. Kept as the end-to-end check
- **C. Benchmarks on the in-memory test cluster.** Dropped: no real latency, so no real collision rates

The user chose A, with one warp run as the end-to-end check.

## Where object data lives

Object data (segments) must be stored on an FSIF pool (the user), as it would be in production; the benchmarks are
meaningless otherwise, since FSIF and RocksDB stores commit at different costs. A8's `scripts/cluster.sh` creates one
RocksDB pool and puts everything on it. amoebas3 needs no change: `service-create --data-allocator` already sends
segments to a second pool, and only segments come from the data allocator (index trees, upload trees, root objects
and the gateway's trees all come from the index allocator, which suits FSIF: KeyValue objects are inefficient on it).

`cluster.sh up` therefore creates, over the same three devices:
- `validation-pool`, as now (RocksDB, replication 3/2/2): the service's metadata
- `validation-data`, FSIF, random-access-reed-solomon width 3, read 2, write 2, the default cell size (the
  user: the IDA FSIF is built for), `--max-object-size` 8 MiB (so the bucket's segment size is amoebas3's largest,
  `MaxSegmentSize`) and `--segment-count` set by a flag (default 65536 per store). A slot holds one object however
  small, so the count is the number of segments the pool holds, and a benchmark run writes many thousands; and the
  pool's allocation bitmap keeps 1024 slots per key, so 4096 slots would put every allocation on 4 keys, a
  collision hotspot of its own, where 65536 spreads them over 64. The data file grows only as slots are used (the
  device journal zero-fills 1 GiB per device at creation)

and creates the service with `--data-allocator validation-data`. s3-tests and the smoke runs then run on this layout
too; A9 reruns both once to confirm they still pass.

Disk: the machine has about 130 GB free. Each pattern bounds what it leaves behind: large PUTs reuse a fixed set of
keys, so overwritten data is freed by the drainer (a short `dataGracePeriod` for the bench's gateways), and the bench
stops a point, reporting it, if the data pool refuses an allocation for lack of space.

## The patterns

Each pattern runs against a control that differs only in spreading its writes. Sizes are the bench's defaults,
overridable by flags.

| # | Pattern (hot) | Control (spread) | Contended object |
|---|---|---|---|
| 1 | PUT of small objects (1 KiB, inline) under ever-increasing keys (`log/<zero-padded counter>`) | the same under random keys | the right-end node of the bucket's index tree: inserts, splits, slice-size limits |
| 2 | UploadPart: `c` writers uploading parts of one upload (1 MiB parts, part numbers rising) | `c` writers, each uploading parts of its own upload | the upload's node in the uploads tree (part records are adjacent keys) |
| 3 | Overwrite of 64 KiB objects (not inline, so each overwrite queues a data free) with the drainer running and a short `dataGracePeriod`, so entries come due and are deleted during the point | the same writes with the drainer not started | the gateway's cleanup queue, appended at its right end and deleted from by the drainer |
| 4 | DeleteObjects of 1000 keys per request, `c` requests at once | single DELETEs of the same keys, `16c` at once (`DeleteObjects` runs `DeleteConcurrency` = 16 per request, so both have the same transactions in flight) | none by design: one transaction per key |
| 5 | PUT of large objects (4 segments), `c` writers on one gateway | the same `c` writers split over 4 gateways | the gateway's in-flight tree (random keys: expected to spread) and the queue's right end |

Pattern-specific calls (mine, from the builder check):
- Pattern 2 measures UploadPart only. Complete rejects every part but the last below 5 MiB (`Multipart.MinPartSize`),
  and 5 MiB parts would bury the uploads-tree update under the data write; the bench aborts its uploads at the end of
  each point. Complete's cost is a single transaction per upload and is not a contention pattern
- Pattern 3 uses `GatewayConfig.dataGracePeriod` (already configurable) set to a few seconds, not the tombstone purge
  delay, which is a fixed 60 s safety constant (`IndexEntries.TombstonePurgeDelay`) and stays untouched
- Pattern 4 cannot show what batching keys into one transaction would gain without a batched version, and A9 does
  not build one. It shows whether DeleteObjects' per-key throughput and retries match single DELETEs'; batching is
  called for only if they do not

Patterns 1 and 2 also run with two gateways in the process writing the same bucket (or upload), each with its own
writers: the index tree and the uploads tree are shared by every gateway, the queue and in-flight tree are not.

Concurrency: 1, 2, 4, 8, 16, 32, 64 writers. Each point runs for a fixed duration after a warm-up (defaults: 5 s
warm-up, 30 s measured), three times.

## The command

`amoebas3 bench <pattern> [--gateways 1|2] [--concurrency 1,2,4,...] [--duration 30s] [--warmup 5s] [--repeat 3]
[--size ...] [--out <dir>]`, plus the usual client arguments (`--config`) and `--service`. `bench all` runs every
pattern in order.

- It creates a fresh bucket per run (`bench-<pattern>-<run id>`) owned by an access key it adds, and its gateways
  under names `bench-<run id>-<n>`, registered as any gateway's name. The bucket and gateways are left behind (the
  cluster is wiped by the next `cluster.sh up`)
- Pattern 3 needs the drainer running: its gateway is started with a short stamp interval so the settle period ends
  within the warm-up, and the control holds the drainer off by not starting it
- Each operation is timed from the call to its completion. A failed operation (anything but success) is counted and
  reported; it is not retried by the bench
- Output: a table on stdout per pattern (concurrency × hot/control: ops/s, p50/p99 latency, retries per op by site,
  failures) and the raw points as JSON lines in `<out>/<pattern>.jsonl` (default `target/bench/`)

## Retry counters

A process-wide registry of named counters, incremented where amoebas3 retries:

- each `WriteRetries.retried` and `client.retryStrategy.retryUntilSuccessful` call site in amoebas3 names its site
  (e.g. `index.put`, `index.delete`, `upload.part`, `upload.complete`, `queue.drain`, `inflight.commit`), and its
  failure handler counts the attempt's failure under that site and the failure's kind (abort, unknown outcome, key
  changed, other)
- the liveness stamp counts its 25 ms retries and any exit (A8's unproven watch item: whether these retries win
  against the sweep's guards on real hosts)

The counters are plain atomic longs, read by the bench before and after each point. They cost nothing measurable and
stay in production code; `serve` does not expose them (a metrics endpoint is not in A9).

Splits and other work Aspen's hosts do on their own are not seen by these counters. Where a pattern is slow with few
amoebas3 retries, the hosts' slow-operation lines (`../aspen/docs/diagnosing-slow-operations.md`) are the next place
to look; the results document notes it.

## The warp check

`scripts/warp.sh` brings up the cluster (as `s3-tests.sh` does, taking it down on exit), runs warp's `put`, `get` and
`multipart` benchmarks against the endpoint at concurrency 16 for 60 s each, and keeps warp's output in
`target/warp/`. Exit 77 if warp is not installed (as the smoke scripts do). The check passes when warp's `put`
throughput is within a factor of two of the bench's pattern-1 control at the same concurrency and object size: the
two then measure the same thing, and the HTTP stack is not the bottleneck. Anything else goes in the results as a
finding.

## The verdict

For each pattern, from the medians of its repeats:

- **Fine** when, at every concurrency, the hot run keeps at least 70% of its control's throughput, and its retries
  per operation exceed its control's by less than 1 (retries both sides see alike, from the liveness stamp, the
  drainer, the frees and the allocators, are not the hot run's)
- **Call for a change** when it does not; the results name the site that collided and the concurrency at which the
  ratio fell

Pattern 4 has no hot object; the same rule applies to its keys per second against the control's. "Fine" answers A3's
deferred batching question with no.

## Results document

`docs/superpowers/results/2026-12-18-a9-collision-benchmarks.md` (or the date of the run): the cluster used, the
command lines, the tables, the warp check, the verdict per pattern, and the stamp-retry observation. Any pattern
called for a change is then brought to the user with options.

## Left to the builder

- The exact site names and the counter registry's shape
- The bench's internal structure (one workload per pattern over a shared runner is the obvious one)
- How the bench feeds request bodies (generated bytes; streaming as the backend expects)
- warp's installation (a release binary or `go install`) and its exact flags
- The quick hermetic test: each pattern for a moment at concurrency 2 on the in-memory cluster, checking it runs and
  reports, not what it measures
