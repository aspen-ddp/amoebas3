# A8 Program and Validation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The `amoebas3` program (service and key administration, named gateways serving S3 with a liveness stamp
that makes two processes on one gateway harmless), and ceph `s3-tests` plus the client smoke scripts run against it on
three real Aspen hosts.

**Architecture:** A new `cmdline` package holds a `CommandLineProgram` (`Main`), its args, the administrative commands
as plain functions over an `AspenClient`, and `Serve` (gateway start, HTTP listener, then background work after a
settle period). The gateway package gains name registration (`GatewayNames`) and the stamp (`Liveness`); the in-flight
sweep guards its retirements on the stamp. Validation is bash: async-s3-server's runner learns an external endpoint and
an exceptions file; amoebas3 adds a three-host cluster script and wrappers.

**Tech Stack:** Scala 3.7.3, Aspen client and `cmdline` toolkit, async-s3-server core and netty, ScalaPB, scopt,
bash, Python 3 stdlib (report), `uv`.

**Spec:** `docs/superpowers/specs/2026-12-18-a8-program-validation-design.md` (and `CLAUDE.md` for the project rules)

## Global Constraints

- Quiet Scala 3 syntax, Futures on an explicit `ExecutionContext`, lines at most 120 characters
- Aspen's public API only; no code under `io.github.aspen_ddp.aspen`; `AspenBoundarySuite` forbids `aspen.cmdline.*`
  wildcard imports and any use of `aspen.cmdline.Main` / `AspenArgs` (import `Command`, `CommandLineProgram`,
  `ClientSession`, `CommandSupport` members by name)
- Every transaction passes `PinAudit`; one update per object per transaction (extra requirements on an object another
  part of the transaction may update go through `tx.guardKeys`)
- Persisted formats in `src/main/protobuf/amoebas3.proto`; never change an existing field or type UUID
- Crash-only: a process stops by exiting; there is no clean shutdown
- `sbt test` stays hermetic: nothing in it reaches the network, Python or external tools
- Name registry namespace for gateway names: `amoebas3-gateways/<service-uuid>`; a name matches `[A-Za-z0-9._-]{1,64}`
- Stamp: `StampKey = Key(5)` in the gateway state object, holding `GatewayStamp`; `stampInterval` default 5 s
- Not-forced start: watch `2 × max(own interval, recorded interval)`; settle period `3 × max(own interval, replaced
  stamp's interval)`; a holder exits when no stamp of its committed for `2 × stampInterval`, or when the stamp changed
  under it
- `serve` defaults: `--host 0.0.0.0`, `--port 9000`; prints exactly `listening on <host>:<port>`
- Commits on `main`, full `sbt test` passing before each, message ending
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. async-s3-server commits likewise on its `main`. Never push

## Review Focus

1. A gateway killed with `kill -9` and restarted at once without `--force` serves immediately, stamps after the watch,
   and starts its background work after the settle period; it does not refuse itself (its old stamp is still). Task 3
   tests a restart over a still stamp.
2. Aspen unreachable, or the service missing, at `serve`: exits non-zero with a readable error within the read
   deadline, before stamping. Task 3 tests a missing service.
3. The port already in use: `serve` exits non-zero before it stamps, so it has done nothing to a running holder.
   Task 3 tests a bound port.
4. `key list` and `gateway list` never print a secret. Task 4 asserts the secret is absent from the output.
5. An invalid gateway name (empty, 65 characters, `a/b`) is refused before any transaction. Task 1 tests it.

---

## File Structure

| File | Responsibility |
|---|---|
| `src/main/protobuf/amoebas3.proto` | + `GatewayStamp` |
| `gateway/GatewayNames.scala` | name validation, namespace, lookup, list; `InvalidGatewayName`, `GatewayNameTaken` |
| `gateway/Gateway.scala` | name registered in `register`'s transaction; `stampGuard`; `describe` for listings |
| `gateway/GatewayConfig.scala` | + `gatewayName: Option[String] = None`, `stampInterval: FiniteDuration = 5.seconds` |
| `gateway/Liveness.scala` | the watch, stamping, exit rules, settle callback |
| `cleanup/InFlightSweep.scala` | retire transaction guarded by `gateway.stampGuard` |
| `credentials/AccessKeys.scala` | + `list()` |
| `cmdline/Admin.scala` | service, key and gateway commands as `AspenClient => Future[String]` functions |
| `cmdline/Serve.scala` | `serve`'s whole start sequence, behind seams |
| `cmdline/AmoebaS3Args.scala`, `cmdline/Main.scala` | the program |
| `amoebas3` (repo root) | launcher, as `../amoebafs/amoebafs` |
| `scripts/cluster.sh`, `scripts/s3-tests.sh`, `scripts/smoke.sh`, `scripts/s3-tests/exceptions.txt` | validation |
| `../async-s3-server/scripts/lib/keys.sh`, `lib/standalone.sh`, `s3-tests/run.sh`, `s3-tests/report.py` (+ tests) | external endpoint, exceptions |

(Scala paths are under `src/main/scala/io/github/aspen_ddp/amoebas3/`; tests mirror them under `src/test/...`.)

---

### Task 1: Named gateways

**Files:**
- Modify: `amoebas3.proto` (add `GatewayStamp` now, used in Task 2), `gateway/Gateway.scala`, `gateway/GatewayConfig.scala`
- Create: `gateway/GatewayNames.scala`
- Test: `gateway/GatewayNamesSuite.scala`

**Interfaces:**
- Produces:
  - `message GatewayStamp { bytes process_id = 1; int64 interval_millis = 2; int64 written_millis = 3; }` (process id:
    16 UUID bytes)
  - `GatewayConfig(..., gatewayName: Option[String] = None, stampInterval: FiniteDuration = 5.seconds)` (new fields
    last, so existing call sites compile)
  - `object GatewayNames`:
    - `def namespace(serviceId: UUID): String` = `s"amoebas3-gateways/$serviceId"`
    - `def validate(name: String): Either[String, String]`
    - `def lookup(service: Service, name: String): Future[Option[UUID]]`
    - `def list(service: Service): Future[List[(String, UUID)]]`
  - `case class InvalidGatewayName(name: String, why: String) extends Exception`
  - `case class GatewayNameTaken(name: String) extends Exception`: the name was registered by another process between
    the lookup and the registration
  - `Gateway.start` with `config.gatewayName = Some(n)`: on a first start (register path) the same transaction does
    `client.prepareRegisterId(GatewayNames.namespace(service.id), n, id)`; `KeyAlreadyExists` from it fails
    `GatewayNameTaken(n)` (claim released, as today). On the load path the name is not touched. An invalid name fails
    `InvalidGatewayName` before any read
  - `def resolveName(client: AspenClient, serviceName: String, name: String): Future[(UUID, Boolean)]` in
    `GatewayNames`: the registered id and `true`, or a new random id and `false` (not yet registered). Callers start
    with `gatewayId = id, gatewayName = Some(name)`; on `GatewayNameTaken` they resolve again (now registered)

Verify first: what `client.getRegisteredId` does for an absent name (amoebafs's `SimpleFileSystem.load` maps
`NoSuchElementException` to "not found") and whether its read is settled; `lookup` maps absence to `None` and a retry
after `TransactionOutcomeUnknown` must find the registration this call committed.

- [ ] **Step 1: Failing tests** in `GatewayNamesSuite extends AmoebaS3Suite`:
  - `validate accepts letters, digits, '.', '_' and '-' up to 64 characters`; refuses `""`, 65 `a`s, `"a/b"`,
    `"a b"`, `"é"`
  - `a first start registers the name, and a later start of the name finds the same id`: resolve → `(id, false)`;
    start; stop the gateway (`Gateway.stop`); resolve → `(id, true)`; `GatewayNames.list` is `List(name -> id)`
  - `two first starts of one name: one registers, the other fails GatewayNameTaken and then resolves the winner`:
    two resolves before either start, two starts with different ids; exactly one succeeds; the loser's resolve
    returns the winner's id
  - `an invalid name fails InvalidGatewayName before any transaction` (PinAudit sees no transaction)
  - `registration passes PinAudit`
  - `a gateway started without a name is not listed`
- [ ] **Step 2:** `sbt 'testOnly *GatewayNamesSuite'` fails to compile
- [ ] **Step 3:** Implement the interfaces above
- [ ] **Step 4:** `sbt 'testOnly *GatewayNamesSuite *GatewaySuite'` passes, then full `sbt test`
- [ ] **Step 5:** Commit "Gateways: names in a per-service namespace of Aspen's name registry, registered with the gateway"

### Task 2: The liveness stamp and the guarded sweep

**Files:**
- Create: `gateway/Liveness.scala`
- Modify: `gateway/Gateway.scala` (`StampKey`, `stampGuard`), `cleanup/InFlightSweep.scala`
- Test: `gateway/LivenessSuite.scala`, `cleanup/InFlightSweepSuite.scala` (new tests)

**Interfaces:**
- Consumes: `GatewayStamp` (Task 1), `GatewayConfig.stampInterval`
- Produces:
  - `Gateway.StampKey = Key(5)` (`private[amoebas3]`)
  - `Gateway.stampGuard: Option[SharedKeyGuard.Item]` (`private[amoebas3]`, volatile): `None` until this process's
    first stamp commits, then `Some(Present(StampKey, <revision this process last wrote>))`
  - `final class Liveness(gateway: Gateway, force: Boolean, exit: String => Unit,
    clock: () => Long = () => System.currentTimeMillis())`:
    - `def start(onSettled: () => Unit): Future[Unit]`: runs the watch (unless `force` or there is no stamp), then
      writes the first stamp and keeps stamping every `stampInterval`; calls `onSettled` once after holding the stamp
      for the settle period. The future completes when the first stamp commits; it fails `GatewayRunning(id)` when
      the watch sees the stamp move (and `exit` is then called with the refusal message, which names the gateway and
      `--force`)
    - After calling `exit` Liveness stops stamping (in tests the process lives on). `exit` is called, once, with a
      message when: the stamp transaction fails on the stamp key's revision or a read
      finds another process id (taken over), or no stamp of this process committed for `2 × stampInterval`
  - `case class GatewayRunning(id: UUID) extends Exception`
  - `Liveness.read(service: Service, stateObject: KeyValueObjectPointer): Future[Option[(GatewayStamp, ObjectRevision)]]`
    (used by Task 4's listing)
  - `InFlightSweep`'s retire transaction calls `tx.guardKeys(gateway.stateObject, None, List(g))` when
    `gateway.stampGuard` is `Some(g)`; a failure from that guard is "taken over": logged at warn, entry left, never an
    error of the sweep

Stamp transaction: `tx.update(stateObject, None, None, List(KeyRevision(StampKey, last)), List(Insert(StampKey, ...)))`
on later stamps; the first stamp requires the revision the watch read, or `KeyValueUpdate.DoesNotExist(StampKey)` when
there was none (with `force`: the revision read just before writing). A stamp that fails for another reason is retried
at the next tick. Ticks run on the client's `backgroundTaskManager` or a daemon scheduler of Liveness's own (builder's
choice); tests use intervals of 100 to 300 ms.

- [ ] **Step 1: Failing tests** in `LivenessSuite`, each with `stampInterval = 200.millis` and an `exit` that records
  its message:
  - `a first start stamps at once and settles after three intervals`: `start` completes before 200 ms; `onSettled`
    not called at 500 ms, called by 900 ms; the stored stamp holds this process id and `interval_millis = 200`
  - `a start over a still stamp stamps after the watch`: write a foreign stamp, never move it; `start` completes
    after ≥ 400 ms; no `exit`
  - `a start over a moving stamp is refused`: a second Liveness (another id) holding the gateway; a non-forced start
    fails `GatewayRunning`, `exit` called with a message containing `--force`, the holder untouched (no `exit`)
  - `the watch waits on the longer of the two intervals`: holder interval 400 ms, starter 100 ms; starter refused
  - `--force takes over at once and the old holder exits within one interval`: forced start completes < 200 ms; old
    holder's `exit` called within 400 ms with a message saying it was taken over; the forced one's `onSettled` comes
    ≥ 3 × 400 ms after its stamp (replaced stamp's interval)
  - `a holder whose stamps cannot commit exits after two intervals` (make its stamps fail: e.g. a test hook that fails
    the stamp transaction); `exit` called between 400 and 800 ms after the last commit
  - `stamps pass PinAudit`
- [ ] **Step 2: Failing tests** in `InFlightSweepSuite`:
  - `a sweep of a taken-over process retires nothing`: gateway A stamps (stampGuard set); another Liveness writes a
    foreign stamp; A's sweep over an abandoned entry returns 0 and the entry stays live
  - `a sweep without a stamp is unguarded as before` (existing tests keep passing unchanged)
- [ ] **Step 3:** `sbt 'testOnly *LivenessSuite *InFlightSweepSuite'` fails
- [ ] **Step 4:** Implement
- [ ] **Step 5:** Those suites pass; full `sbt test`
- [ ] **Step 6:** Commit "Gateways: a liveness stamp; a taken-over process's sweep retires nothing"

### Task 3: Serve

**Files:**
- Create: `cmdline/Serve.scala`
- Test: `cmdline/ServeSuite.scala`

**Interfaces:**
- Consumes: Tasks 1-2; `CleanupDrainer.start(gateway, buckets)`; `AspenBackend(gateway, buckets)` (the
  `private[amoebas3]` constructor, sharing one `BucketRegistry` with the drainer); `AspenCredentialProvider(new
  AccessKeys(service), config.credentialCacheTtl)`; `S3Handler(S3Config(region, publicEndpoint), provider, backend)`;
  `NettyServer.start(handler, NettyServerConfig(host, port))`
- Produces:
  - `final case class ServeOptions(serviceName: String, gatewayName: String, host: String = "0.0.0.0",
    port: Int = 9000, region: String = "us-east-1", publicEndpoint: Option[String] = None, force: Boolean = false,
    gateway: GatewayConfig => GatewayConfig = identity)` (the last applies the duration flags)
  - `final class Serving(val gateway: Gateway, val server: NettyServer, val liveness: Future[Unit],
    val settled: Future[Unit])`
  - `object Serve`: `def start(client: AspenClient, options: ServeOptions, out: PrintStream,
    exit: String => Unit): Future[Serving]`. Order: validate and resolve the name (retry once on
    `GatewayNameTaken`); `Gateway.start(resume = false)`; build handler; bind; print `listening on host:port` (the
    bound port) to `out`; then `Liveness.start(onSettled = () => { executor.resumeTasks(); CleanupDrainer.start })`.
    `exit` is passed to Liveness; a failure before binding fails the returned future (after stopping the gateway)
  - `Serve.halt: String => Unit`: logs the message at error, flushes, `Runtime.getRuntime.halt(3)`. Only `Main` uses it

- [ ] **Step 1: Failing tests** in `ServeSuite` (small intervals via `options.gateway`; a recording `exit`):
  - `serve answers requests before its background work starts`: a PUT and a GET over HTTP succeed while
    `settled` is not complete
  - `the drainer and tasks start only after the settle period`: a cleanup entry due at once is still in the queue
    before `settled`, gone after it
  - `a write of the first process survives a forced start of the second`: process A serving (settled) holds a
    staged PUT in flight (the existing held-commit helpers, e.g. `HeldCommitUploads`, keep it open); B starts the same
    name with `force = true`; A's `exit` is called within A's interval; A's write is released and commits (B has not
    settled, so nothing of B's swept it, and A's own sweep cannot retire under B's stamp); then B settles. (In a test
    A's process lives on after `exit`; in production `Serve.halt` ends it, and its unfinished writes are then
    abandoned in fact)
  - `a non-forced start of a running gateway is refused and exits`: `exit` called with `--force` in the message;
    the running one unaffected
  - `a restart over a still stamp serves at once` (Review Focus 1)
  - `a missing service fails before binding` (Review Focus 2): the future fails, nothing listens, no stamp written
  - `a port in use fails before stamping` (Review Focus 3)
  - `the listening line names the bound port` with `port = 0`
- [ ] **Step 2:** fails to compile
- [ ] **Step 3:** Implement
- [ ] **Step 4:** `sbt 'testOnly *ServeSuite'`, then full `sbt test`
- [ ] **Step 5:** Commit "serve: a named gateway answers at once; its tasks and drainer start after the settle period"

### Task 4: Administrative commands

**Files:**
- Modify: `credentials/AccessKeys.scala` (+ `list()`), `gateway/Gateway.scala` (+ `describe`)
- Create: `cmdline/Admin.scala`
- Test: `credentials/AccessKeysSuite.scala` (new test), `cmdline/AdminSuite.scala`

**Interfaces:**
- Produces:
  - `AccessKeys.list(): Future[List[(String, Boolean)]]`: id and enabled, in id order
  - `case class GatewaySummary(name: Option[String], id: UUID, stampAgeMillis: Option[Long], queueLength: Long)`;
    `Gateway.describe(service: Service, clock: () => Long): Future[List[GatewaySummary]]`: every gateway in the
    registry, names joined from `GatewayNames.list`, without starting any
  - `object Admin`, each returning the text to print:
    - `createService(client, name, indexAllocator: String, dataAllocator: Option[String]): Future[String]`
      (allocator by name or UUID, resolved as `amoebafs`'s `CreateCommand` does)
    - `listServices(client): Future[String]`
    - `createKey(client, service): Future[String]` (prints id and secret: the only command that shows a secret),
      `addKey(client, service, id, secret)`, `setKeyEnabled(client, service, id, enabled: Boolean)`,
      `removeKey(client, service, id)`, `listKeys(client, service)`
    - `listGateways(client, service, clock): Future[String]`: one line per gateway: name or `-`, id, stamp age in
      seconds or `never`, queue length
- [ ] **Step 1: Failing tests**: `AccessKeysSuite`: `list returns ids and enabled state in id order`. `AdminSuite`:
  `createService then listServices shows it`; `createKey's output holds an id and secret that authenticate`
  (`AccessKeys.get`); `listKeys shows ids and enabled state and never a secret` (Review Focus 4: the secret string is
  not a substring of the output); `disable then listKeys shows it disabled`; `removeKey then listKeys omits it`;
  `listGateways shows a named gateway's name, id, stamp age and queue length, and '-' for an unnamed one`; errors
  (unknown service, unknown key, existing key) come back as failed futures whose message is printable
- [ ] **Step 2:** fails; **Step 3:** implement; **Step 4:** suites pass, full `sbt test`
- [ ] **Step 5:** Commit "Commands: services, access keys and gateways, as functions over a client"

### Task 5: The program and its launcher

**Files:**
- Create: `cmdline/AmoebaS3Args.scala`, `cmdline/Main.scala`, `amoebas3` (launcher, executable)
- Modify: `CLAUDE.md` (layout row for `cmdline`; the launcher; Task 7's scripts are documented in Task 7),
  `README.md` (creating a service and keys, serving a gateway, the stamp and `--force`)
- Test: `cmdline/MainSuite.scala`

**Interfaces:**
- Consumes: `Admin`, `Serve`, `ServeOptions`
- Produces: `object Main extends CommandLineProgram[AmoebaS3Args]("amoebas3")` with commands, in this order:
  `serve`, `service-create`, `service-list`, `key-create`, `key-add`, `key-disable`, `key-enable`, `key-remove`,
  `key-list`, `gateway-list`. (Hyphenated single words: `CommandLineProgram`'s commands are flat. The spec wrote
  `service create`; this is the same command set in the toolkit's shape.)
  - `serve <service> <gateway-name>` flags: `--host`, `--port`, `--region`, `--public-endpoint`, `--force`,
    `--stamp-interval`, `--read-deadline`, `--credential-cache-ttl`, `--data-grace-period`, `--delete-bucket-wait`,
    `--deleted-bucket-memory`, `--cleanup-parallelism`, `--cleanup-batch`, `--cleanup-poll-interval`,
    `--in-flight-sweep-interval`, plus `clientArgs` and `networkCacheDirOption`. Durations parse with
    `scala.concurrent.duration.Duration(String)` and must be finite and positive
  - `serve` creates the client with `createAspenClient(session, networkCacheDir, StaticTypeRegistry.factories)`,
    starts its IO thread, `configureLogging()`, awaits `Serve.start` with `exit = Serve.halt`, prints the error and
    returns 1 on failure, otherwise blocks forever
  - The admin commands run through one helper like amoebafs's `with_filesystem` (`awaitAndReport`)
  - Launcher `amoebas3`: a copy of `../amoebafs/amoebafs` with `program=amoebas3`,
    `main_class=io.github.aspen_ddp.amoebas3.cmdline.Main`, cache `target/amoebas3-classpath`
- [ ] **Step 1: Failing tests** in `MainSuite` (parsing only, through the program's parser; no system):
  `serve parses its positional arguments and every flag into ServeOptions and GatewayConfig`;
  `serve refuses --port 70000, a negative or infinite duration, and a missing gateway name`;
  `key-add takes service, id and secret`; `every command has a description in --help`;
  `AspenBoundarySuite` still passes (no `aspen.cmdline.Main` use)
- [ ] **Step 2:** fails; **Step 3:** implement, launcher included
- [ ] **Step 4:** suites pass, full `sbt test`; `./amoebas3 --help` lists the ten commands; `./amoebas3 serve --help`
  lists the flags
- [ ] **Step 5:** Commit "The amoebas3 program and its launcher"

### Task 6: async-s3-server: an external endpoint and an exceptions list

Repository `../async-s3-server`, on its `main`.

**Files:**
- Create: `scripts/lib/keys.sh`: `SMOKE_ACCESS_KEY`, `SMOKE_SECRET_KEY` (moved from `standalone.sh`) and
  `S3TESTS_MAIN_KEY/_SECRET`, `S3TESTS_ALT_KEY/_SECRET`, `S3TESTS_TENANT_KEY/_SECRET` (moved from `run.sh`,
  same values)
- Modify: `scripts/lib/standalone.sh`, `scripts/s3-tests/run.sh`, `scripts/s3-tests/report.py`,
  `scripts/s3-tests/test_report.py`, `scripts/lib/test-standalone.sh`, the library's `CLAUDE.md`/README where they
  describe the scripts

**Interfaces:**
- `standalone_start`: with `S3_ENDPOINT` set (`http://host:port`) it starts nothing, sets `S3_PORT` from it and leaves
  `S3_ENDPOINT`; the EXIT trap then stops nothing
- `run.sh`: `S3TESTS_EXCEPTIONS=<file>` (optional) passed to `report.py --exceptions <file>`: lines `node-id  # reason`;
  blank and `#` lines ignored
- `report.py --exceptions`: excepted tests are removed from the pass list before regressions are computed; the report
  prints `excepted: N`; an excepted test that passed is printed under `excepted but passing (the list can shrink)` and
  does not change the exit status; an exception naming a test not on the pass list is an error (exit 2)
- [ ] **Step 1: Failing tests**: `test_report.py`: an excepted failing test is not a regression; an excepted passing
  test is listed and exit is 0; an exception not on the pass list exits 2; comments and blank lines ignored.
  `test-standalone.sh`: with `S3_ENDPOINT=http://127.0.0.1:1`, `standalone_start` starts no JVM (`pgrep`) and sets
  `S3_PORT=1`
- [ ] **Step 2:** `python3 -I -m unittest scripts/s3-tests/test_report.py` and `bash scripts/lib/test-standalone.sh`
  fail
- [ ] **Step 3:** Implement
- [ ] **Step 4:** both pass; `scripts/smoke/aws-cli.sh` still passes against its own standalone server (if the AWS CLI
  is available; otherwise say so)
- [ ] **Step 5:** Commit in async-s3-server "Scripts: run against an external endpoint (S3_ENDPOINT); s3-tests
  exceptions; keys in one file"

### Task 7: The cluster, s3-tests and smoke runs on real hosts

**Files:**
- Create: `scripts/cluster.sh`, `scripts/s3-tests.sh`, `scripts/smoke.sh`, `scripts/s3-tests/exceptions.txt`
- Modify: `CLAUDE.md` (a "Validation on real hosts" section), `README.md`

**Interfaces:**
- Consumes: `./amoebas3` (Task 5), the library's `scripts/lib/keys.sh`, `run.sh`, smoke scripts (Task 6); Aspen's
  `../aspen/aspen` launcher and `scripts/stability/cluster.sh` as the model for bootstrapping hosts
- `scripts/cluster.sh up [--key ID:SECRET ...]`, `down`, `status`. `$AMOEBAS3_CLUSTER_DIR` (default
  `target/cluster`), `$ASPEN_DIR` (default `../aspen`), `$ASYNC_S3_DIR` (default `../async-s3-server`).
  `up`: wipe the directory; `sbt package`; three hosts on loopback with one device each; into each host's
  `jars/a8/` copy amoebas3's jar and every jar on amoebas3's runtime classpath that Aspen's own classpath lacks
  (async-s3-server's core and netty among them); start hosts with `--load-jars=a8`; a pool over the three devices
  (IDA left to the builder); `service-create validation <pool>`; `key-add` each `--key`; `serve validation validation
  --port 0` in the background; wait for its `listening on` line; print `S3_ENDPOINT=http://127.0.0.1:<port>`. A
  failure anywhere in `up` kills what it started and exits non-zero. `down` kills the gateway and the hosts by their
  pid files
- `scripts/s3-tests.sh [pytest args]`: sources `keys.sh`; `cluster.sh up` with the three s3-tests keys;
  `S3_ENDPOINT=... S3TESTS_EXCEPTIONS=scripts/s3-tests/exceptions.txt "$ASYNC_S3_DIR/scripts/s3-tests/run.sh"`;
  `cluster.sh down` on exit however it ends; exit status of `run.sh`
- `scripts/smoke.sh <client>` (`aws-cli`, `boto3`, `mc`, `rclone`, `restic`, ... as the library has them): the same
  around `$ASYNC_S3_DIR/scripts/smoke/<client>.sh` with the smoke key
- [ ] **Step 1:** Write the scripts with `set -euo pipefail`, resolving the repo root from their own location
- [ ] **Step 2:** `scripts/cluster.sh up --key a:b` then `status` then `down`: the endpoint answers `ListBuckets` with
  the AWS CLI (or `curl` for a 403 without credentials), and after `down` no host or gateway process remains (`pgrep`)
- [ ] **Step 3:** Plant a failure in `up` (e.g. `ASPEN_DIR=/nonexistent`): exits non-zero, nothing left running
- [ ] **Step 4:** `scripts/s3-tests.sh` full run. For each pass-listed test that fails: if it is an amoebas3 bug that
  can be fixed within this chunk, fix it (TDD, its own commit, full `sbt test`); otherwise add it to
  `exceptions.txt` with a one-line reason. Repeat until the run exits 0. Record the pass rate and the exception count
- [ ] **Step 5:** Each smoke script available on this machine passes through `scripts/smoke.sh`; list the ones skipped
  for a missing client
- [ ] **Step 6:** Docs: how to run `cluster.sh`, `s3-tests.sh`, `smoke.sh`; what `exceptions.txt` means
- [ ] **Step 7:** Commit "Validation: s3-tests and client smoke runs against amoebas3 on three real Aspen hosts" with
  the pass rate and exception count in the message body
