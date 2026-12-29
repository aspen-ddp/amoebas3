# Application validation

Date: 2026-12-29. Status: implemented. It was item 12 of `Todo.txt`, the last of Phase 2.

"Decided" marks what the user decided, "shown" what was proposed to the user, who did not object, "my call" a choice
made while writing this, open to correction. "L" is async-s3-server, "A" is this repository.

## Intent

Phase 2 of the outline (`../aspen/docs/potential_integrations/s3.md`) set out to serve data lake engines and
observability stacks. Its features are all built, but checked only by s3-tests and by general clients (boto3, rclone,
restic and the like). This item runs the applications themselves on amoebas3, before any real deployment, so that what
they trip over is found and fixed now.

## Goals

- A smoke script for each of DuckDB, PyArrow, Spark `s3a`, Delta, Iceberg (both, decided), Loki and Thanos, which takes
  the application through its full life cycle with small data (decided)
- Every script passes against L's in-memory server and, through `scripts/smoke.sh`, on three real hosts
- What the scripts find is recorded in `ValidationFindings.txt` (decided), and fixed where that needs no design of its
  own
- The final s3-tests pass rate recorded, and `README.md` and the outline's Phase 2 section up to date

## Non-goals

- Measuring speed, or large data. The benchmarks and warp do that
- Killing hosts or gateways under an application. `scripts/takeover.sh` and `scripts/lifecycle.sh` do that
- Delta or Iceberg through Spark: Iceberg has no runtime for Spark 4.3 yet (shown). A later item, if wanted
- Velero, which the outline also names: it needs a Kubernetes cluster, and `Todo.txt` does not ask for it (my call)
- New S3 features. An application that needs one from Phase 3 is recorded, not served

## Anti-goals

- A script that passes without the application having used S3: data read back from a local cache or disk
- A script made to pass by turning off the very behaviour it is there to check, or by retrying until it works
- S3 behaviour bent to suit one application, where AWS behaves otherwise

## Approaches

- **1. Round trips.** Write, read back, compare, delete. Quick, but repeats calls that boto3 and s3-tests cover
- **2. Each application's full life cycle, with small data (decided).** Adds what the applications do in the background:
  renames, racing commits, compaction, retention, bulk deletes. More setup, mostly shortened timers for Loki and Thanos
- **3. The applications' own S3 test suites**, such as Hadoop's `s3a` integration tests. Deepest, but needs source
  checkouts and Maven, assumes AWS features left out here, and is not what the item asks for

## Design

### Where, and the rules for every script

- The scripts are `scripts/smoke/{duckdb,pyarrow,spark,delta,iceberg,loki,thanos}.sh` in L, beside the present ones, in
  their form: they source `lib/standalone.sh`, use the `SMOKE_*` key, print `PASS <client>`, and exit 77 with a `SKIP`
  line if a program they need is missing. A's `scripts/smoke.sh` then runs them unchanged but for its usage comment.
  So a failure on real hosts that the in-memory server does not show points at A (shown)
- Each uses a bucket of its own, `smoke-<client>`, made at the start. At the end, on failure too, its unfinished uploads
  are aborted, its objects deleted, and the bucket removed. On success the script fails if unfinished uploads were left
  behind by an application that should have finished them
- Every check compares with values the script computed itself, not only with the application's exit status
- Reading back is done by a fresh process with no local state, so that it can only come from S3
- Every wait has a deadline. Servers listen on free loopback ports and are stopped on exit. If the script fails, the
  end of their logs is printed
- AWS configuration of the user is kept out, as in `boto3.sh`. Nothing is written outside the script's temporary
  directory, but for the caches of `uv` and Ivy
- Python clients run through `uv` at pinned versions (shown): `duckdb` 2.0.1, `pyarrow` 27.0.0, `pyspark` 4.3.0,
  `deltalake` 1.7.0, `pyiceberg` 0.12.0. Loki, Thanos and Prometheus are the programs on the PATH, which cannot be
  pinned: the script prints their versions. Written against Loki 3.7.11, Thanos 0.42.5 and Prometheus 3.17.0
- What several scripts need (bucket made and removed, a server started and waited for) goes into a file in
  `scripts/lib` (my call). `registry.sh` has its own copy; moving it over is the builder's choice

### What each script does

- **duckdb**: with the `httpfs` extension, writes a partitioned Parquet dataset with `COPY`, one file of it large
  enough for multipart. A new process reads it by glob with a filter on the partition and one on a column, and compares
  counts and sums. `httpfs` is downloaded by DuckDB on first use, into the temporary directory
- **pyarrow**: with `pyarrow.fs.S3FileSystem`, writes a partitioned dataset and one file over the multipart threshold;
  reads it back with column and row filters; lists, moves and deletes files and directories, among them an empty one
- **spark**: `local[*]` with the `s3a` connector (`spark-hadoop-cloud` 2.13, version 4.3.0, through `--packages`).
  Writes partitioned Parquet with the classic, renaming committer and again with the magic one, and checks for each
  that the committer meant was the one used. Reads both back in a new session. Then overwrites one partition
  dynamically, with the classic committer, as the S3A ones are not known to support it, and checks that the others
  stayed. No `_temporary` or `__magic` objects may be left
- **delta**: with `deltalake`, creates a table with conditional PUT as the commit's protection
  (`aws_conditional_put=etag`, no DynamoDB, no unsafe rename). Eight processes append at once, several commits each.
  A commit the library gives up as a conflict may be tried again by the script. At the end every acknowledged append is
  there exactly once, and the log's versions have no gap. Then a delete, compaction, a read of an old version, and a
  vacuum without retention, after which the current version still reads whole and the vacuumed files are gone from S3
- **iceberg**: with PyIceberg and an SQLite catalog in the temporary directory. Create, append, delete rows, add a
  column, append again, read the current and an old snapshot, expire snapshots if this version can, drop the table with
  its files. No concurrent writers: the catalog, not S3, settles those (shown)
- **loki**: one process with everything in it, chunks and index (TSDB) in S3. Pushes streams with known lines, some
  with timestamps older than the retention, and flushes. Loki is stopped and started again with an empty data
  directory, and must answer a query with exactly the lines pushed. Then its compactor, with shortened intervals,
  compacts the index, and retention removes the old lines: their chunks are gone from S3, the recent lines still read
- **thanos**: Prometheus, scraping itself, with the sidecar, which uploads a real block. As Prometheus cuts blocks only
  every two hours, its block duration is shortened, or, if that proves impractical, the sidecar uploads blocks that
  `promtool` made in Prometheus's directory. Beside it several blocks of old samples with known values, made by
  `promtool tsdb create-blocks-from openmetrics`, are uploaded with `thanos tools bucket upload-blocks`. The store
  gateway, with an empty directory, and a querier must give the known values. `thanos compact`, with no delays, merges
  the old blocks and deletes the sources; a fresh store gateway gives the same values. Then retention removes them

Exact settings, data sizes and assertions are the builder's. A script should take no more than about three minutes
against the in-memory server, downloads aside. If an application cannot do one of these steps on any S3 server, the step
is dropped and the script says why.

### Java for Spark

`spark.sh` uses `$SPARK_JAVA_HOME`, or else a Java 21 or 17 under `/usr/lib/jvm`, and skips if there is none (my call).
The machine's default is Java 25, which Spark 4.3 is not known here to support. The first run downloads about 700 MB of
jars, nearly all the AWS SDK; later ones use Ivy's cache.

### What is found

- Every bug found goes into `ValidationFindings.txt`, at the root of this repository, not into `Backlog.txt` (decided),
  whichever repository or application is at fault: what was seen, with which script and on which server, the cause as
  far as known, and whether it is open or fixed, with the commit. That fixed ones are listed too is my call
- A wrong answer of the protocol is fixed in L, with a test there: in the conformance suite if every backend must behave
  so. A fault of the Aspen backend is fixed here, with a test here. After a fix in L, `sbt publishLocal` there
- What AWS would do decides what is right, where its documentation says or a client's own code shows it
- A fix that would need a design of its own (a new persisted format, a new S3 feature, a change in Aspen) is not made
  here: it stays open in `ValidationFindings.txt`, and the user is told and decides whether it comes first
- A script whose application hits such a gap keeps the check, and fails, until the user has decided
- While such a gap is undecided the rest is finished, but item 12 stays in `Todo.txt`, naming the gap, and no document
  calls Phase 2 finished (my call)

### The end

- All smoke scripts, old and new, run on real hosts once more after the last fix, and so does `scripts/s3-tests.sh`
- The s3-tests pass rate goes into L's `README.md` (402 of 998, 40.3%, before this item) and this repository's. The
  outline is given the state of Phase 2 as finished, and which applications were run
- L's `CLAUDE.md` and `README.md` describe the new scripts; `CLAUDE.md` and `README.md` here name them. Item 12 leaves
  `Todo.txt`

## Left to the builder

- The order of the scripts. Those of the Python clients are the quickest to have, and Delta's the likeliest to show
  a fault in conditional writes
- Whether a script's logic is in Python or in shell

## Constraints

- Three hosts on one desktop, with 62 GiB of memory: Spark's heap is kept small enough to run beside them
- No Docker on the machine, and none needed
- Work is committed on `main`, in each repository
