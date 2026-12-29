# Application Validation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Smoke scripts that take DuckDB, PyArrow, Delta, Iceberg, Spark `s3a`, Loki and Thanos through their full life
cycle on amoebas3, with what they find recorded and fixed.

**Architecture:** One shell script per application in async-s3-server's `scripts/smoke`, over a small shared library,
with the logic of the Python clients in a `.py` file beside it, as `boto3.sh` and `smoke_boto3.py` are. Each runs
against the in-memory server by itself, and against three real hosts through amoebas3's `scripts/smoke.sh`.

**Tech Stack:** bash, `uv`, Python 3.13, Java 21, the applications at the versions below.

**Spec:** `docs/superpowers/specs/2026-12-29-application-validation-design.md`

## Global Constraints

- L is `/home/rakis/devel/async-s3-server`, A is `/home/rakis/devel/amoebas3`. Work on `main` in each; commit there
- Python clients at `duckdb==2.0.1`, `pyarrow==27.0.0`, `pyspark==4.3.0`, `deltalake==1.7.0`, `pyiceberg==0.12.0`
- Loki, Thanos and Prometheus come from the PATH; their scripts print the versions
- Scripts print `PASS <client>`; exit 77 with a `SKIP <client>: ...` line if a needed program is missing
- Bucket `smoke-<client>`; removed at the end, on failure too. Unfinished uploads left on success are a failure
- Read back in a fresh process without local state. Compare with values the script computed itself
- Every wait has a deadline; servers use free loopback ports. No script sets an EXIT trap (`standalone_on_exit`)
- Nothing is written outside the temporary directory, but for the caches of `uv` and Ivy
- At most about three minutes per script against the in-memory server, downloads aside
- Never make a check pass by retrying, or by turning off what it checks
- Lines of at most 120 characters. No Docker

## Rules for what is found

- Every bug goes into `ValidationFindings.txt` at A's root, never `Backlog.txt`, one entry each: a title line, then
  indented `Seen:` (script, and which server), `Cause:` (as far as known), `State:` (`open`, or `fixed in <repo>
  <commit>`)
- Fails against the in-memory server too: the fault is L's or the script's. Fails only on real hosts: A's or Aspen's
- A fix gets a failing test first: L's conformance suite if every backend must behave so, else a suite of the repository
  at fault. After a fix in L: `sbt publishLocal` there, then A's affected suites
- **Stop and tell the user** if a fix needs a new persisted format, a new S3 feature or a change in Aspen. Leave the
  check in, failing, and the entry `open`

## Running things

- Scripts against the in-memory server each start their own server, so several may run at once, three or four at a time
- `scripts/smoke.sh`, `scripts/cluster.sh` and `scripts/s3-tests.sh` share `target/cluster`: only one at a time
- `scripts/lib/test-standalone.sh` counts server processes: run nothing else beside it

## Review Focus

1. A run after one that was killed, on a server that kept the bucket: the script empties it and passes (Task 1)
2. Ctrl-C or a failed check midway: no server process stays, and the bucket is gone (Task 1)
3. Partition values with a space, `=`, `/`, `%` or non-ASCII letters: read back as they were (Task 2)
4. A dataset or table with no rows: reads as empty, with its schema (Tasks 2 and 3)
5. No network on a first run, so extensions or jars cannot be fetched: fails saying so, no hang (Tasks 2 and 5)

---

### Task 1: Shared library for application scripts

**Files (L):**
- Create: `scripts/lib/clients.sh`, `scripts/lib/smoke_bucket.py`, `scripts/lib/test-clients.sh`

**Interfaces:**
- Consumes: `standalone_start`, `standalone_mktemp`, `standalone_on_exit`, `REPO_ROOT`, `SMOKE_ACCESS_KEY/SECRET_KEY`
- Produces, for scripts that source `clients.sh` after `standalone.sh`:
  - `clients_start`: `standalone_start` with the smoke key and base domain `localhost`; exports `AWS_ACCESS_KEY_ID`,
    `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` and `AWS_DEFAULT_REGION` (`us-east-1`), config files `/dev/null`, no profile
  - `clients_need CLIENT PROGRAM...`: prints `SKIP CLIENT: PROGRAM not installed` and exits 77
  - `clients_bucket NAME`: makes the bucket, emptying one that is there; registers its removal on exit
  - `clients_keys NAME [PREFIX]`: prints the keys, one per line, sorted
  - `clients_pass CLIENT`: fails, naming them, if the bucket has unfinished uploads; stops the servers; removes the
    bucket; prints `PASS CLIENT`
  - `clients_port VAR`: a free loopback port
  - `clients_server NAME COMMAND...`: starts it in the background, output to `$work/NAME.log`; stopped on exit, its last
    40 log lines printed if the script fails
  - `clients_stop NAME`: SIGTERM and wait, SIGKILL after 30 s
  - `clients_wait_http NAME URL SECONDS`: until 200; returns 1, saying so, if NAME exits or time runs out
  - `clients_python DEPS FILE [ARG...]`: `uv run --no-project --quiet --python 3.13` with each word of DEPS as
    `--with`, running `python -I FILE`
- `smoke_bucket.py create|empty|delete|keys|uploads NAME [PREFIX]`, on boto3 and `$S3_ENDPOINT`

- [ ] **Step 1: Write `test-clients.sh`**, in the style of `test-standalone.sh`, with these cases:
  - `keys`: put `b`, `a/x y`; `clients_keys` prints `a/x y`, `b`
  - `leftover-bucket`: a bucket with an object and an unfinished upload is there; `clients_bucket` empties it of both
  - `unfinished-upload-fails`: `clients_pass` exits nonzero and names the key
  - `removed-on-failure`: one server outlives two runs (`S3_ENDPOINT` set); the first makes a bucket and `exit 3`; the
    status is 3 and the bucket is gone
  - `no-orphan`: a `clients_server` of `python3 -m http.server` is gone after a failure, and after SIGINT to the script
  - `log-on-failure`: a server that prints `boom` and exits; `clients_wait_http` returns within 2 s, output has `boom`
  - `wait-deadline`: a server that never answers 200, limit 2 s: returns 1 within 5 s
  - `skip`: `clients_need x no-such-program` exits 77 and prints the `SKIP` line
- [ ] **Step 2: Run it.** `scripts/lib/test-clients.sh`. Expected: every case fails, as `clients.sh` is missing
- [ ] **Step 3: Write `clients.sh` and `smoke_bucket.py`.** Hooks run last registered first: servers must stop before
  the bucket goes, whatever order the script called things in, so register one hook that does both
- [ ] **Step 4: Run both self-tests**, one after the other. Expected: `PASS` for every case, exit 0
- [ ] **Step 5: Commit** (L): `Smoke scripts: a library for applications`

### Task 2: DuckDB and PyArrow

**Files (L):** Create `scripts/smoke/{duckdb,pyarrow}.sh`, `scripts/smoke/smoke_{duckdb,pyarrow}.py`

**Interfaces:** Consumes Task 1's functions. Each `.py` takes a subcommand, `write` or `read`, so that reading is
another process

- [ ] **Step 1: Write `smoke_duckdb.py` and `duckdb.sh`.** `home_directory` and `extension_directory` are in `$work`;
  a `CREATE SECRET` of type `s3` with `URL_STYLE 'path'`, `USE_SSL false`. Checks:
  - `write`: 200,000 rows `(id, region, amount)`, `region` one of `north`, `a b`, `x=y`, `50%/z`, `Zürich`, with
    `COPY ... (FORMAT parquet, PARTITION_BY (region))`; and `big.parquet`, over 20 MiB of random data. Its ETag, by
    boto3's `head_object`, ends in `-N` with N at least 2
  - `read`: `read_parquet('s3://smoke-duckdb/sales/**/*.parquet', hive_partitioning = true)`: count and sum of `amount`
    for each region and in all; `WHERE region = 'x=y' AND id < 1000`; an aggregate over one column of `big.parquet`
  - A `COPY` of no rows reads back as 0 rows with the same column names
  - A failed `INSTALL httpfs` ends the script with `cannot fetch DuckDB's httpfs extension`
- [ ] **Step 2: Write `smoke_pyarrow.py` and `pyarrow.sh`.** `S3FileSystem` with `scheme="http"` and
  `endpoint_override`. Checks:
  - `write`: the same rows and regions through `pyarrow.dataset.write_dataset`, hive partitioning; a file of 24 MiB
    through `open_output_stream`, its ETag as above; an empty table
  - `read`: the counts and sums, with a column projection and a filter; the file's SHA-256; a read of 1,000 bytes at
    offset 10,000,000 with `open_input_file`; the empty table's schema
  - Files: `create_dir("smoke-pyarrow/empty")` then `get_file_info` says `Directory`; `move` of a file: source
    `NotFound`, target has the bytes; `delete_file`; `delete_dir` of the dataset leaves no key under it
- [ ] **Step 3: Run both, at the same time.** `scripts/smoke/duckdb.sh`, `scripts/smoke/pyarrow.sh`. Expected: `PASS`
- [ ] **Step 4: Show that the checks can fail.** Change one expected sum in each; expected: nonzero exit, no `PASS`,
  bucket gone. Change it back
- [ ] **Step 5: On real hosts**, one after the other (A): `scripts/smoke.sh duckdb`, `scripts/smoke.sh pyarrow`.
  Expected: `PASS`. Follow "Rules for what is found" for anything else
- [ ] **Step 6: Commit** (L): `Smoke scripts: DuckDB and PyArrow`

### Task 3: Delta

**Files (L):** Create `scripts/smoke/delta.sh`, `scripts/smoke/smoke_delta.py`

**Interfaces:** Consumes Task 1. Subcommands `create`, `append WRITER`, `verify`, `maintain`, `final`

- [ ] **Step 1: Write them.** Storage options: `AWS_ENDPOINT_URL`, `AWS_ALLOW_HTTP=true`, `aws_conditional_put=etag`.
  Never `AWS_S3_ALLOW_UNSAFE_RENAME` or a locking provider. Table `s3://smoke-delta/events`, columns `writer`, `n`,
  `payload`. Checks:
  - `create`: an empty table reads as 0 rows with its schema. Then a boto3 PUT with `If-None-Match: *` over
    `_delta_log/00000000000000000000.json` answers 412
  - Eight `append` processes at once, five commits each of 100 rows. `CommitFailedError` alone may be tried again, at
    most 50 times; any other error fails. Each writes the `(writer, n)` it had acknowledged to a file in `$work`
  - `verify`: 4,000 rows, every acknowledged `(writer, n)` exactly once; the log's versions are 0 to 40 without a gap
  - `maintain`: delete `writer = 0`; `optimize.compact()`; the table at version 40 still has 4,000 rows; then
    `vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False)` returns at least 40 files, and none of
    them is still a key
  - `final`, a new process: 3,500 rows, none of writer 0
- [ ] **Step 2: Run it** three times at once, against three servers. Expected: `PASS` each. It is a race: one pass
  proves little
- [ ] **Step 3: Show that the check can fail**: drop one acknowledged pair from the read rows; expected: it is named
- [ ] **Step 4: On real hosts, twice**: `scripts/smoke.sh delta`. Expected: `PASS`
- [ ] **Step 5: Commit** (L): `Smoke scripts: Delta, with eight writers`

### Task 4: Iceberg

**Files (L):** Create `scripts/smoke/iceberg.sh`, `scripts/smoke/smoke_iceberg.py`

**Interfaces:** Consumes Task 1. Dependency `pyiceberg[sql-sqlite,pyarrow]==0.12.0`. Subcommands `write`, `read`,
`drop`. The SQLite catalog in `$work` is the one thing that they share

- [ ] **Step 1: Write them.** `SqlCatalog` with warehouse `s3://smoke-iceberg/wh`, `s3.endpoint`, `s3.region`. Checks:
  - `write`: create `smoke.events (id long, name string)`; append 1,000 rows; delete `id < 100`; `update_schema` adds
    `score double`; append 500 rows with it. Snapshot ids are written to `$work`
  - `read`: 1,400 rows now, `score` null in 900 of them; 1,000 rows at the first snapshot
  - `drop`: `maintenance.expire_snapshots().by_id(first).commit()`, after which that snapshot is not listed and the
    1,400 rows still read; note the current data files and metadata file; `purge_table`; none of those is still a key
- [ ] **Step 2: Run it.** Expected: `PASS`. If `purge_table` leaves files that the current metadata does not name, that
  is PyIceberg's, not a finding: say so in a comment
- [ ] **Step 3: Show that a check can fail**, as in Task 2
- [ ] **Step 4: On real hosts**: `scripts/smoke.sh iceberg`. Expected: `PASS`
- [ ] **Step 5: Commit** (L): `Smoke scripts: Iceberg`

### Task 5: Spark

**Files (L):** Create `scripts/smoke/spark.sh`, `scripts/smoke/smoke_spark.py`

**Interfaces:** Consumes Task 1. Subcommands `write-classic`, `write-magic`, `read`, `overwrite`, each a new session

- [ ] **Step 1: Write them.** `JAVA_HOME` is `$SPARK_JAVA_HOME`, else the first of `/usr/lib/jvm/java-21-*`,
  `java-17-*`, else SKIP. `local[4]`, driver memory 2g, no Python UDFs, UI off, bound to 127.0.0.1, local and warehouse
  directories in `$work`. Package `org.apache.spark:spark-hadoop-cloud_2.13:4.3.0`. `fs.s3a`: `endpoint`,
  `endpoint.region`, `path.style.access=true`, `connection.ssl.enabled=false`. Committers:
  - classic: `fs.s3a.committer.name=file`, `fs.s3a.committer.magic.enabled=false`, Spark's own
    `SQLHadoopMapReduceCommitProtocol` and `ParquetOutputCommitter`
  - magic: `fs.s3a.committer.name=magic`, `fs.s3a.committer.magic.enabled=true`,
    `org.apache.spark.internal.io.cloud.PathOutputCommitProtocol` and `BindingParquetOutputCommitter`

  Checks:
  - Each write: 100,000 rows in 8 tasks, partitioned by `day` (4 values). `_SUCCESS` is empty for the classic committer,
    and JSON whose `committer` is `magic` for the magic one
  - `read`: count and sum per day for both; no key holds `_temporary` or `__magic`
  - `overwrite`: `partitionOverwriteMode=dynamic`, classic committer, one day of the classic dataset with 10 rows; that
    day has 10 rows, the others are as before
  - Packages that cannot be fetched: the script says `cannot fetch Spark's s3a jars`. Try it with an empty
    `spark.jars.ivy` directory and the JVM's HTTP and HTTPS proxies set to `127.0.0.1:1`
- [ ] **Step 2: Fetch the jars**: the first run, about 700 MB, in the background. Expected: `PASS`; note a second run's
  time, which must keep the three minutes
- [ ] **Step 3: Show that a check can fail**: expect `magic` of the classic write; expected: it fails
- [ ] **Step 4: On real hosts**: `scripts/smoke.sh spark`. Expected: `PASS`
- [ ] **Step 5: Commit** (L): `Smoke scripts: Spark over s3a`

### Task 6: Loki

**Files (L):** Create `scripts/smoke/loki.sh`, `scripts/smoke/smoke_loki.py` (`push`, `expect`, on the standard library)

**Interfaces:** Consumes Task 1

- [ ] **Step 1: Write them.** Tried with Loki 3.7.11 on 2026-12-29, on local disk: one process with an in-memory ring,
  schema v13, store `tsdb`, index period 24h, `common.storage.s3` (`s3forcepathstyle`, `insecure`),
  `ingester.lifecycler.min_ready_duration: 0s`, `reject_old_samples: false`, `analytics.reporting_enabled: false`.
  Ready after about 10 s. Without `POST /flush` before the stop, chunks never leave its disk. Steps and checks:
  1. Start with `retention_enabled: false`. Push 1,000 numbered lines of now in five streams, flush, wait for chunks
     (`fake/`) to appear; note the keys. Push 200 lines of three days ago in a stream of its own, flush; the new keys
     are the old chunks
  2. Stop, delete Loki's data directory, start again: a query over four days gives exactly the 1,200 lines
  3. Stop, delete the directory, start with `retention_enabled: true`, `retention_period: 24h`,
     `compaction_interval: 5s`, `apply_retention_interval: 5s`, `retention_delete_delay: 1s`,
     `delete_request_store: s3`. Within 150 s the old chunks' keys are gone (Loki sweeps once a minute, so 60 to 70 s
     are normal), and today's index is a `-compactor-` file
  4. The 1,000 lines still read, the old stream gives none, and the other chunks' keys are all there
- [ ] **Step 2: Run it.** Expected: `PASS`, in under three minutes
- [ ] **Step 3: Show that a check can fail**: expect one line more; expected: it fails, and Loki's log is printed
- [ ] **Step 4: On real hosts**: `scripts/smoke.sh loki`. Expected: `PASS`
- [ ] **Step 5: Commit** (L): `Smoke scripts: Loki, with retention`

### Task 7: Thanos

**Files (L):** Create `scripts/smoke/thanos.sh`, `scripts/smoke/smoke_thanos.py` (`samples`, `expect`, standard library)

**Interfaces:** Consumes Task 1

- [ ] **Step 1: Write them.** Tried with Thanos 0.42.5 and Prometheus 3.17.0 on 2026-12-29, on local disk. Object
  storage config: `type: S3`, `insecure: true`, `bucket_lookup_type: path`. Steps and checks:
  1. Prometheus scrapes itself each second, `external_labels: {smoke: new}`,
     `--storage.tsdb.min-block-duration=10s --storage.tsdb.max-block-duration=10s`, with `thanos sidecar`. Within 90 s
     a block with its `meta.json` is in the bucket (34 s when tried). Note a time inside it and `up`'s value there.
     Stop both
  2. `samples`: `smoke_value{series="a"}` = i and `{series="b"}` = 2i at each minute i of a day, from midnight UTC four
     days ago. `promtool tsdb create-blocks-from openmetrics`, then `thanos tools bucket upload-blocks
     --label='smoke="old"'`: 12 blocks. Step 1's wait can go on beside this
  3. `thanos store` with an empty directory and `thanos query`: both series at five times of the day, and `up` at the
     noted time. Stop them
  4. `thanos compact --consistency-delay=0s --delete-delay=0s --downsampling.disable`: exit 0; of the 12, the first 8
     are gone, and two blocks of level 2 are there. A store with a new directory gives the values of step 3
  5. The same with `--retention.resolution-raw=1d`, twice (the first run only marks the blocks): no block labelled
     `old` is left, the sidecar's still answers
- [ ] **Step 2: Run it.** Expected: `PASS`, in under three minutes
- [ ] **Step 3: Show that a check can fail**: expect a wrong value; expected: it fails, and the store's log is printed
- [ ] **Step 4: On real hosts**: `scripts/smoke.sh thanos`. Expected: `PASS`
- [ ] **Step 5: Commit** (L): `Smoke scripts: Thanos, with Prometheus`

### Task 8: Everything once more, and the documents

**Files:**
- Modify (L): `README.md`, `CLAUDE.md`. Modify (A): `README.md`, `CLAUDE.md`, `Todo.txt`, `scripts/smoke.sh` (usage
  comment). Create (A): `ValidationFindings.txt`, if no task has. Modify: `../aspen/docs/potential_integrations/s3.md`

- [ ] **Step 1: All 15 smoke scripts against the in-memory server**, four at a time. Expected: `PASS` each; name SKIPs
- [ ] **Step 2: All 15 on real hosts.** One `scripts/cluster.sh up --key` with the smoke key, then the scripts with its
  `S3_ENDPOINT`, three at a time, Spark alone; `down` at the end, whatever happens. A failure is run again alone: if
  it passes then, that is a finding about load, not a pass
- [ ] **Step 3: `scripts/s3-tests.sh`**, alone. Expected: no regressions; note `passed of total`
- [ ] **Step 4: If L or A changed beyond scripts**, `sbt test` in the repository that did
- [ ] **Step 5: Documents.** L: the seven scripts, what they need, `clients.sh`, the pass rate and its date. A: a Status
  entry with the applications, their versions and the pass rate; `CLAUDE.md`'s smoke and findings lines.
  `ValidationFindings.txt` says so if nothing was found. The outline: Phase 2 finished, validated with which
  applications; Velero not run
- [ ] **Step 6: `Todo.txt`.** No finding waits for the user: remove item 12. One does: item 12 stays and names it, and
  no document calls Phase 2 finished
- [ ] **Step 7: Commit** in L, A and aspen (that one file only)
