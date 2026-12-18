# A9 Collision Benchmarks Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Measure amoebas3's five write-contention patterns against spread-out controls on real Aspen hosts with
object data on an FSIF pool, check the numbers end to end with warp, and record a verdict per pattern.

**Architecture:** Process-wide retry counters at every amoebas3 retry site; a `bench` package (a closed-loop runner,
five workloads, a reporter) behind an `amoebas3 bench` command that starts its own gateways and calls
`AspenBackend` directly; `scripts/cluster.sh` gains an FSIF data pool; `scripts/bench.sh` and `scripts/warp.sh`
run against the cluster; the results go in a results document.

**Tech Stack:** Scala 3, Aspen client API, async-s3-server's `StorageBackend` types, bash, warp (minio).

**Spec:** `docs/superpowers/specs/2026-12-18-a9-collision-benchmarks-design.md`

## Global Constraints

- Aspen's public API only; no code under `io.github.aspen_ddp.aspen` (`AspenBoundarySuite`)
- Quiet Scala 3 syntax; Futures on an explicit ExecutionContext (the client's `clientContext`); lines ≤ 120 chars
- `sbt test` stays hermetic: no test needs the cluster, warp or the network
- The counters observe only: no retry decision changes
- Object data (segments) on the FSIF pool `validation-data`: random-access-reed-solomon width 3, read 2, write 2 (default
  cell size), `--max-object-size 8388608`, `--segment-count` default 65536; metadata stays on `validation-pool`
- Concurrency points 1, 2, 4, 8, 16, 32, 64; warm-up 5 s, measured 30 s, 3 repeats (defaults, overridable)
- Verdict: "fine" when, at every concurrency, hot ops/s ≥ 70% of control ops/s and hot retries per op minus control
  retries per op < 1
- Commit on main, trailer `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`; never push

## Review Focus

1. A point whose every operation fails (a missing bucket, a full data pool) must be reported as invalid, not as a
   fast run with 0 latency: test in Task 2 (`a point whose failures exceed 1% is invalid`)
2. Warm-up operations must not be counted, and counters must be read as deltas over the measured window only, or
   the first point's numbers include gateway start-up: test in Task 2 (`warm-up operations are not counted`)
3. Two gateways in one process must not share a `Gateway` id or be started twice (`GatewayAlreadyStarted`): test in
   Task 3 (`two-gateway runs start distinct gateways`)
4. Pattern 2's shared upload must roll to a new upload before part number 10000, or long runs end in failures:
   test in Task 3 (`the shared upload rolls over at the part limit`)
5. `cluster.sh up` on a machine where the FSIF pool cannot be created must fail loudly, not fall back to the
   RocksDB pool: checked in Task 5 (the script dies on `create-pool` failure, as it does today)

---

### Task 1: Retry counters

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebas3/RetryCounters.scala`
- Modify: `objects/WriteRetries.scala`, and every retry site below; `gateway/Liveness.scala` (stamp retry);
  `cleanup/CleanupDrainer.scala` (step failure)
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/RetryCountersSuite.scala`

**Interfaces:**
- Produces:
  ```scala
  object RetryCounters:
    enum Kind { case Aborted, Unknown, KeyChanged, Other }
    def kindOf(err: Throwable): Kind
    def count(site: String, err: Throwable): Unit
    def count(site: String, kind: Kind): Unit
    /** wraps a retryUntilSuccessful failure handler: counts, then delegates */
    def counting(site: String)(onFailure: Throwable => Future[Unit]): Throwable => Future[Unit]
    def snapshot(): Map[(String, Kind), Long]
    def delta(before: Map[(String, Kind), Long], after: Map[(String, Kind), Long]): Map[(String, Kind), Long]
  ```
  `WriteRetries.retried(client, site: String)(recognise)(attempt)` — `site` added as a second parameter of the
  first list.
- `kindOf`: `TransactionAborted` → Aborted; `TransactionOutcomeUnknown` → Unknown; `KeyNotAtRevision`,
  `KeyAlreadyExists`, `InitialNodeAlreadyExists`, `StaleWritePath` → KeyChanged; anything else → Other.
  Counters are `ConcurrentHashMap[(String, Kind), LongAdder]`.

Site names (one per call site; the scaladoc of `RetryCounters` lists them):

| Site | Where |
|---|---|
| `object.put` | `ObjectStore.scala` put's `retryUntilSuccessful` (≈199) |
| `object.delete` | `ObjectStore.scala` delete's (≈304) |
| `staging.start`, `staging.step` | `Staging.scala` ≈208, ≈232 |
| `staged.commit`, `staged.fail` | `StagedRoot.scala` ≈152, ≈167 |
| `upload.create`, `upload.complete`, `upload.abort`, `upload.part` | `Uploads.scala` ≈98, ≈196, ≈369, ≈476 |
| `assembly.start`, `assembly.step` | `Assembly.scala` ≈106, ≈135 |
| `bucket.create`, `bucket.delete` | `BucketRegistry.scala` ≈84, ≈170 |
| `frees.free` | `Frees.scala` ≈39 |
| `gateway.register`, `service.create`, `keys.add`, `keys.update`, `keys.remove` | `Gateway.scala` ≈164, `Service.scala` ≈81, `AccessKeys.scala` ≈67/84/101 |
| `drain.step` | `CleanupDrainer.handleBounded`: each handler failure (counted with `kindOf`) |
| `stamp.retry` | `Liveness`: each 25 ms retry (`Kind.KeyChanged`) |
| `stamp.exit` | `Liveness`: an exit because the stamp could not be held (`Kind.Other`) |

- [ ] **Step 1: Write the failing tests**

```scala
class RetryCountersSuite extends AmoebaS3Suite:
  atest("counting counts each failure under its site and kind, then delegates"):
    val before = RetryCounters.snapshot()
    val handler = RetryCounters.counting("test.site")(_ => Future.unit)
    for
      _ <- handler(new TransactionAborted(...))       // build as other suites do
      _ <- handler(new KeyNotAtRevision(...))
      _ <- handler(new RuntimeException("x"))
    yield
      val d = RetryCounters.delta(before, RetryCounters.snapshot())
      d(("test.site", Kind.Aborted)) shouldBe 1
      d(("test.site", Kind.KeyChanged)) shouldBe 1
      d(("test.site", Kind.Other)) shouldBe 1

  atest("WriteRetries counts an aborted attempt under its site and still succeeds"):
    // attempt fails once with TransactionAborted, then answers 7
    ... result shouldBe 7; delta(("test.retried", Kind.Aborted)) shouldBe 1

  atest("an index PUT collision counts under object.put"):
    // two PUTs of one key from 8 concurrent writers in a loop until object.put's delta > 0, bounded at 200 rounds
    ... delta.keys.map(_._1) should contain ("object.put")
```

(Use a unique site name per test: the registry is process-wide.)

- [ ] **Step 2: Run, expect compile failure** — `sbt 'testOnly *RetryCountersSuite'`
- [ ] **Step 3: Implement `RetryCounters` and wire every site in the table** (wrap each `onFailure` with
  `RetryCounters.counting(site)`; `WriteRetries` counts inside its own `onFailure`)
- [ ] **Step 4: Run** `sbt 'testOnly *RetryCountersSuite *LivenessSuite *CleanupDrainerSuite'` — PASS
- [ ] **Step 5: Add a CLAUDE.md layout mention** (root package row: `RetryCounters`) and commit
  `git commit -m "RetryCounters: counts of retried failures per write site"`

### Task 2: The bench runner and reporter

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebas3/bench/Runner.scala`, `bench/Report.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/bench/RunnerSuite.scala`

**Interfaces:**
- Produces:
  ```scala
  final case class BenchSettings(concurrency: List[Int] = List(1, 2, 4, 8, 16, 32, 64),
                                 warmup: FiniteDuration = 5.seconds, duration: FiniteDuration = 30.seconds,
                                 repeat: Int = 3, gateways: Int = 1, out: os.Path = os.pwd / "target" / "bench")
  /** One side of a point: `op(writer)` is one operation of writer `writer` (0 until concurrency) */
  trait Variant:
    def name: String                                    // "hot" or "control"
    def setup(concurrency: Int): Future[Unit]           // before warm-up; not timed
    def op(writer: Int): Future[Long]                   // the number of keys it handled (1 usually); 0: no more work,
                                                        // the writer stops (delete-objects running out of keys)
    def teardown(): Future[Unit]                        // after the point; not timed
  final case class Point(pattern: String, variant: String, gateways: Int, concurrency: Int, run: Int,
                         ops: Long, keys: Long, failures: Long, seconds: Double,
                         p50Millis: Double, p99Millis: Double,
                         retries: Map[(String, RetryCounters.Kind), Long], invalid: Option[String]):
    def opsPerSecond: Double; def keysPerSecond: Double; def retriesPerOp: Double
  object Runner:
    def point(pattern: String, variant: Variant, gateways: Int, concurrency: Int, run: Int,
              settings: BenchSettings)(using ExecutionContext): Future[Point]
  object Report:
    def jsonLine(p: Point): String
    /** per concurrency: medians over repeats of hot and control, the ratio, retries/op, and the verdict */
    def table(points: Seq[Point]): String
    def verdict(points: Seq[Point]): Verdict      // Fine | ChangeCalledFor(reasons: List[String]) | Invalid(...)
  ```
- Closed loop: `concurrency` writers, each issuing its next `op` when the last completes. Operations completing
  before `warmup` ends are not counted; the counter snapshot is taken at measure start and end; writers stop issuing
  at `warmup + duration` and the point waits for in-flight ops (not counted if they end after the window).
  Latencies of counted ops kept in an array, percentiles from the sorted array.
- A point is invalid (`invalid = Some(reason)`) when failures exceed 1% of operations (stopped early at that moment)
  or no operation completed. `verdict` treats any invalid point as `Invalid`. Hot and control runs alternate per
  repeat (hot 1, control 1, hot 2, ...) — the caller's loop, documented on `Runner`.
- Ratio uses `keysPerSecond` (equal to ops/s except DeleteObjects).

- [ ] **Step 1: Write failing tests** (fake `Variant`s, no Aspen):
  - `warm-up operations are not counted`: an op taking 10 ms, warmup 200 ms, duration 500 ms, concurrency 1 →
    `ops` between 40 and 55
  - `a point whose failures exceed 1% is invalid`: an op that always fails → `invalid` defined, and the point ends
    well before `warmup + duration`
  - `retries are the counters' delta over the window`: op counts `RetryCounters.count("fake.site", Aborted)` once
    per call → `retries(("fake.site", Aborted)) == ops` (± the ops in flight at the edges: allow ≤ concurrency)
  - `verdict: 70% of control is fine, 69% calls for a change; retries per op of 1 calls for a change`: built from
    hand-made `Point`s
  - `jsonLine` round-trips the fields as JSON numbers and strings (check with a regex per field)
- [ ] **Step 2: Run, expect failure** — `sbt 'testOnly *RunnerSuite'`
- [ ] **Step 3: Implement** `Runner` and `Report` (hand-written JSON; no new dependency)
- [ ] **Step 4: Run** — PASS
- [ ] **Step 5: Commit** `bench: the closed-loop runner and its report`

### Task 3: The five workloads and the bench's gateways

**Files:**
- Create: `bench/BenchGateways.scala`, `bench/Patterns.scala` (one `Variant` pair per pattern)
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/bench/PatternsSuite.scala` (in-memory, `AmoebaS3Suite`)

**Interfaces:**
- Consumes: Task 2's `Variant`, `BenchSettings`; `Gateway.start`, `Liveness`, `CleanupDrainer.start`,
  `BucketRegistry`, `AspenBackend`
- Produces:
  ```scala
  final class BenchGateways(client: AspenClient, serviceName: String, count: Int, drainer: Boolean):
    def start(): Future[Unit]           // count gateways, fresh random ids, each with a forced Liveness; when settled,
                                        // `executor.resumeTasks()` and, if drainer, CleanupDrainer.start
    def backend(writer: Int): AspenBackend   // writer i uses gateway i % count
    def stop(): Unit
  object BenchGateways:
    def config(serviceName: String, id: UUID): GatewayConfig  // stampInterval 500.millis, dataGracePeriod 5.seconds,
                                                              // cleanupPollInterval 1.second; defaults otherwise
  object Patterns:
    val names: List[String] = List("rising-keys", "one-upload", "queue", "delete-objects", "large-puts")
    def apply(name: String, client: AspenClient, serviceName: String, gateways: Int)
        : (Variant, Variant)                                   // (hot, control)
  ```
- Each point creates a fresh bucket `bench-<pattern>-<8 hex of a random UUID>` (owner `amoebas3-bench`) in `setup`
  and starts its own `BenchGateways` there (stopped in `teardown`); bodies are one shared random payload per size,
  given as `ByteStream` chunks of 64 KiB, digests `BodyDigests(length, md5, None)` computed once.
- The `exit` given to `Liveness` fails the point (records the reason) rather than halting the process.

| Pattern | Hot `op(w)` | Control `op(w)` | Gateways (hot / control) | Drainer (hot / control) |
|---|---|---|---|---|
| `rising-keys` | PUT 1 KiB at `log/%016d` of a shared `AtomicLong` | PUT 1 KiB at a random UUID key | `gateways` / `gateways` | on / on |
| `one-upload` | UploadPart 1 MiB into the shared upload, next part number from a shared counter; at 10000 a new shared upload | UploadPart 1 MiB into writer `w`'s own upload, rolling likewise | `gateways` / `gateways` | on / on |
| `queue` | PUT 64 KiB at `k%04d` of a random n < 1000 | the same | 1 / 1 | on / off |
| `delete-objects` | DeleteObjects of the next 1000 keys from a prefilled queue (answers 1000 keys) | DELETE of the next key | 1 / 1, control at `16 × c` writers | on / on |
| `large-puts` | PUT 32 MiB (4 segments) at `w%02d-%d` of j mod 4 | the same | 1 / 4 | on / on |

- `one-upload` teardown aborts every upload of the point. `delete-objects` setup prefills `--keys` (default 20000)
  1 KiB objects at random keys with 64 writers; its op answers the keys it deleted; the point ends when the keys run
  out or the window ends; `concurrency` for the control is `16 × c` (the Runner is called with it — the pattern
  exposes `controlConcurrency(c: Int): Int`, identity for the others).
- `rising-keys` and `one-upload` run with `gateways` 1 and 2; the others ignore `--gateways`.

- [ ] **Step 1: Write failing tests** (each: settings concurrency `List(2)`, warmup 100 ms, duration 500 ms,
  repeat 1, sizes overridden small where the pattern allows — `Patterns.apply` takes an optional
  `sizes: Sizes` with the table's defaults):
  - `every pattern runs: hot and control points are valid` — for each name, both points have `ops > 0`, no invalid
  - `two-gateway runs start distinct gateways` — `BenchGateways(..., 2, ...)` gives backends over 2 distinct ids
  - `the shared upload rolls over at the part limit` — with a test-only part limit of 3, 10 ops of `one-upload`
    hot succeed and use ≥ 3 uploads
  - `the queue control starts no drainer` — after the control point, the gateway's queue holds every queued entry
- [ ] **Step 2: Run, expect failure** — `sbt 'testOnly *PatternsSuite'`
- [ ] **Step 3: Implement**
- [ ] **Step 4: Run** — PASS, then `sbt test` — all pass
- [ ] **Step 5: Commit** `bench: the five patterns and their gateways`

### Task 4: The `bench` command

**Files:**
- Create: `cmdline/Bench.scala`
- Modify: `cmdline/Main.scala` (command), `cmdline/AmoebaS3Args.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/cmdline/MainSuite.scala`

**Interfaces:**
- `amoebas3 bench <pattern|all> --service <name> [--gateways 1|2] [--concurrency 1,2,4] [--duration 30s]
  [--warmup 5s] [--repeat 3] [--keys 20000] [--out <dir>]` plus `clientArgs`
- `Bench.run(client: AspenClient, service: String, patterns: List[String], settings: BenchSettings,
  out: PrintStream): Future[Int]` — for each pattern (and for `all`, `rising-keys` and `one-upload` once with 1 and
  once with 2 gateways), every concurrency and repeat, hot then control; appends each point's `jsonLine` to
  `<out>/<pattern>.jsonl` as it completes, prints `Report.table` per pattern, then a summary line per pattern
  `<pattern>: fine | change called for: <reasons> | invalid: <reasons>`. Exit code 0 always when it ran (the
  verdict is data), 1 on a setup failure. Ends by printing the `stamp.retry` and `stamp.exit` totals.

- [ ] **Step 1: Failing tests** in `MainSuite`: `bench parses its options` (all flags → `AmoebaS3Args` fields);
  `bench rejects an unknown pattern` (usage error naming the five patterns and `all`)
- [ ] **Step 2: Run, expect failure**
- [ ] **Step 3: Implement**; the command name and description `"Runs the collision benchmarks against a service"`
- [ ] **Step 4: Run** `sbt 'testOnly *MainSuite *AspenBoundarySuite'` — PASS
- [ ] **Step 5: Commit** `amoebas3 bench`

### Task 5: Object data on an FSIF pool; `scripts/bench.sh`

**Files:**
- Modify: `scripts/cluster.sh`, `CLAUDE.md` (Validation section), `README.md` if it describes the cluster
- Create: `scripts/bench.sh`

- `cluster.sh up` adds, after `validation-pool`:
  `create-pool --config "$client" validation-data random-access-reed-solomon 3 2 2 bootstrap --backend fsif
  --max-object-size 8388608 --segment-count "$segment_count"` (flag `--segment-count N`, default 4096) and creates
  the service with `service-create ... --data-allocator validation-data validation validation-pool`; dies on
  either failure. `status` lists both pools.
- `scripts/bench.sh [bench args]`: `cluster.sh up`, then `./amoebas3 bench <args> --service validation --config
  target/cluster/aspen-client-config.yaml`, output also to `target/bench/bench.log`; takes the cluster down on exit
  (trap), as `s3-tests.sh` does.

- [ ] **Step 1: Run `scripts/cluster.sh up`, then `./amoebas3 gateway-list ...`** and an `aws s3 cp` of a 20 MiB
  file through the endpoint; check with `ls -la target/cluster/*/storage-devices/dev0` that FSIF stores exist and
  their data files grew. `scripts/cluster.sh down`
- [ ] **Step 2: Rerun `scripts/s3-tests.sh`** — exit 0, pass-listed failures 0; **and `scripts/smoke.sh` for each
  of aws-cli, boto3, mc, mountpoint-s3, rclone, restic, s3fs** — each 0 (or 77 when not installed)
- [ ] **Step 3: `scripts/bench.sh rising-keys --concurrency 1,4 --duration 5s --warmup 2s --repeat 1`** — a table
  and `target/bench/rising-keys.jsonl` with 4 lines
- [ ] **Step 4: Commit** `Validation cluster: object data on an FSIF pool; scripts/bench.sh`

### Task 6: `scripts/warp.sh`

**Files:** Create `scripts/warp.sh`; modify `CLAUDE.md` (Validation section)

- Finds `warp` on PATH (or `$WARP`), exit 77 if absent. `cluster.sh up --key <id>:<secret>` (as s3-tests does,
  keys from async-s3-server's `scripts/lib/keys.sh`), creates bucket `warp` through warp itself, then
  `warp put`, `warp get`, `warp multipart` with `--host 127.0.0.1:<port> --access-key --secret-key --concurrent 16
  --duration 60s --obj.size 1KiB` (put/get) and the multipart defaults, `--noclear` off; output in `target/warp/`;
  cluster down on exit.
- Install warp for this machine: the latest release binary from `github.com/minio/warp/releases` into
  `~/.local/bin` (no root). Record the version in the results.

- [ ] **Step 1: Install warp; run `scripts/warp.sh`** — three result summaries in `target/warp/`
- [ ] **Step 2: Commit** `scripts/warp.sh: the end-to-end check`

### Task 7: The runs and the results document

**Files:** Create `docs/superpowers/results/2026-12-18-a9-collision-benchmarks.md` (date of the run)

- [ ] **Step 1: `scripts/bench.sh all`** (defaults; about 3 h: record the start and end)
- [ ] **Step 2: `scripts/warp.sh`**; the check compares warp `put` ops/s at 16 with the `rising-keys` control at 16,
  1 gateway (both 1 KiB at random keys)
- [ ] **Step 3: Write the results document**: machine (cores, memory, disk), cluster layout, Aspen and amoebas3
  commits, warp version, command lines, each pattern's table, the verdict per pattern (by the Global Constraints
  rule), the warp check (within a factor of two or not), `stamp.retry`/`stamp.exit` totals, and, for a slow pattern
  with few amoebas3 retries, what the hosts' slow-operation lines show
- [ ] **Step 4: Commit** `A9 results`; bring any pattern whose verdict calls for a change to the user with options
