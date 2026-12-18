# A8: The amoebas3 program and validation

Date: 2026-12-18. Status: approved. Chunk A8 of `2026-12-16-s3-server-design.md`; builds on A1 to A7,
which this design follows and does not repeat.

## Intent

amoebas3 has a complete backend, but nothing runs it: there is no program, no gateway is ever started outside tests,
nothing calls `CleanupDrainer.start` (so nothing drains), and the backend has only been exercised on Aspen's in-memory
test system. A8 ships the `amoebas3` program that an operator uses to create a service, manage its access keys and
serve S3 from a named gateway, and validates the whole stack, real Aspen hosts included, with ceph's `s3-tests` and
the client smoke scripts.

## Goals

- An `amoebas3` program built on Aspen's `CommandLineProgram`, with a `./amoebas3` launcher script like `amoebafs`'s
- Commands:
  - `service create <name> <index-allocator> [--data <allocator>]`: creates a service (`Service.create`); the data
    allocator defaults to the index allocator. Allocators are named or given by UUID, as in `amoebafs create`
  - `service list`: the services registered (Aspen's name registry, `Service.RegistryNamespace`)
  - `key create <service>` (prints a new id and secret), `key add <service> <id> <secret>`,
    `key disable <service> <id>`, `key enable <service> <id>`, `key remove <service> <id>`, `key list <service>`
    (ids and enabled state, never secrets) over `AccessKeys`
  - `gateway list <service>`: each gateway's name, UUID, the age of its liveness stamp, and its cleanup queue's length
  - `serve <service> <gateway-name>`: runs the named gateway's S3 endpoint
- Named gateways (decided with the user): a gateway is started by name. Its first start registers the name with a new
  UUID; every later start with that name finds the same UUID, so its cleanup queue, in-flight tree and tasks carry over
  restarts
- A liveness stamp with `--force` (decided with the user): a running gateway stamps its state object every few
  seconds, and `serve` refuses to start a gateway whose stamp is moving unless given `--force`
- `serve` answers requests as soon as its gateway is loaded, with no wait for the stamp; the background work that could
  harm another process running the same gateway (task resumption, the drainer and its sweep) starts only after a
  settle period by which any such process must have exited. It prints one `listening on host:port` line, as the
  standalone server does
- Validation against real Aspen hosts (approach A below): an amoebas3 cluster script and `s3-tests` and smoke scripts
  that reuse async-s3-server's runner, pass list and smoke scripts
- The bar (decided with the user): every test on async-s3-server's Phase 1 pass list passes against amoebas3 on real
  hosts, or appears in amoebas3's exceptions list with a one-line reason. A later run fails if a test that should pass
  does not

## Non-goals

- Take-over of a down gateway's queue and tasks (`Backlog.txt`). The stamp is its first half, but nothing here watches
  other gateways' stamps
- Running the conformance suite against real hosts. It runs in `sbt test` on Aspen's in-memory system already
  (`AspenConformanceSuite`), and stays there
- A configuration file of amoebas3's own; TLS (an operator puts a proxy in front, with `S3Config.publicEndpoint`);
  packaging, a fat jar, service units, multi-machine deployment scripts
- Removing a gateway or renaming one
- Collision benchmarks (A9)

## Anti-goals

- `sbt test` reaching the network, Python or external tools: everything here that needs real hosts is a script
- A second copy of the s3-tests runner, cleanup shim, report or pass list in amoebas3
- A restart that waits before serving
- One process's sweep freeing another process's running write, or two processes running one task, when one gateway is
  started twice
- Two processes silently running one gateway because the operator started a name twice

## Approaches

For the validation script (the program has one sensible shape, a `CommandLineProgram` like `amoebafs`):

- **A. The library's runner takes an external endpoint (chosen).** async-s3-server's `run.sh` and smoke scripts skip
  starting their in-memory server when `S3_ENDPOINT` is set, and `run.sh` takes an exceptions file subtracted from the
  pass list. amoebas3 brings up its own cluster and gateway, and calls them. One runner and one pass list; amoebas3 owns
  its servers' lifecycle; the cluster can stay up for manual poking
- B. Copy the runner into amoebas3: no library change, but the shim, report and pass list drift, and tests added to
  the Phase 1 list never reach amoebas3
- C. The runner calls a launcher hook amoebas3 supplies: lifecycle stays in the runner, but tearing down three hosts and
  a gateway through a hook is more machinery than an endpoint, and the cluster cannot outlive a run

For gateway identity (decided with the user, C of three): a state directory holding the UUID was simplest to run but
orphans the gateway's work silently when the directory is lost; an explicit `--gateway <uuid>` hides nothing but is
unfriendly; named gateways were chosen. For the risk names bring, starting one name twice, a liveness stamp was chosen
over leaving it to the operator, since the stamp is also the backlog's heartbeat.

## Design

### Named gateways

- Gateway names are registered in Aspen's name registry, in a namespace per service:
  `amoebas3-gateways/<service-uuid>`, name -> gateway UUID. (This is a refinement of what was said in the conversation,
  "beside the UUID entries in the service's gateway registry": the registry's UUID keys are raw 16 bytes, so no key
  prefix is safely disjoint from them, while the name registry needs no change to the service's layout.) My call
- A name is 1 to 64 characters of letters, digits, `-`, `_` and `.`. My call
- `serve` looks the name up. If it is not registered, it registers it with a new UUID in the same transaction that
  registers the gateway (`Gateway.register`'s transaction gains the `prepareRegisterId`). A name taken meanwhile by
  another process (`KeyAlreadyExists`) is looked up again and treated as registered. A retry after
  `TransactionOutcomeUnknown` finds its own registration by the lookup
- `GatewayConfig.gatewayId` stays a UUID: the name is resolved to it before `Gateway.start`. A gateway registered by
  UUID only (tests) has no name, and `gateway list` shows it as `-`

### The liveness stamp, and an overlap that does no harm

Decided with the user: a start never waits. Restarting a troubled gateway is routine, so `serve` answers requests at
once, and instead the work that could hurt another process running the same gateway is held back until that process
must be gone. Only the gateway's background work can hurt another process: its in-flight sweep retires every live entry
whose write id is not in its own process's `liveWrites` (so it would free a running write of the other process), and its
task resumption and drainer would run what the other is running. Requests themselves may overlap: two processes serving
one gateway's requests is no worse than two gateways.

- A new key in the gateway's state object, `StampKey` (`Key(5)`), holds a `GatewayStamp` (in `amoebas3.proto`): the
  stamping process's random id (a UUID made at each `serve` start), its `stampInterval` in milliseconds, and the
  writer's wall-clock time in milliseconds (information for `gateway list` only)
- The stamp holder rewrites it every `stampInterval` (default 5 s), in a transaction requiring the key's revision it
  last wrote (that requirement is the pin). Two ways for a holder to stop, each by exiting the process at once
  (crash-only), behind a seam tests replace:
  - its stamp transaction fails because the key changed, or a read finds another process's id: it was taken over
  - no stamp transaction of its has committed for `2 × stampInterval`: it can no longer show it is alive, so it must
    not keep working while another process may start
- Starting, without `--force`: the process serves at once but does not stamp. It reads the stamp, waits
  `2 × max(its own interval, the interval recorded in the stamp)`, and reads it again. If the stamp's revision moved,
  another process is running the gateway: it exits non-zero with a message naming the gateway and `--force`. Otherwise
  (no stamp, or a still one) it writes its stamp and becomes the holder. A first start, with no stamp, stamps at once
- Starting with `--force`: it writes its stamp at once, over whatever is there. A live old holder exits at its next
  stamp, within one of its intervals
- The settle period: the holder starts its background work, `executor.resumeTasks()` and `CleanupDrainer.start` (whose
  loop runs the in-flight sweep), only after it has held the stamp for `3 × max(its interval, the replaced stamp's
  interval)`. By then an old holder has exited by one of the two rules above, so its running writes are abandoned in
  fact and its tasks are run by one process. The exception is a process frozen longer than that window, which no
  timing rule can catch; the next rule covers the sweep against it
- The sweep's retiring transaction also requires the stamp key's revision as this process last wrote it. A process
  that has been taken over, frozen or not, cannot retire anything: its retire fails, and its next stamp makes it exit
- A process that exits without having held the stamp (refused, or failed before stamping) has run no background work
- A residual of serving at once: while a second process watches the stamp (or before its forced first stamp commits),
  the holder's sweep may retire that second process's running large writes, which no `liveWrites` of the holder's
  names. They fail `Retired` (503, ServiceUnavailable) and their staging is queued for cleanup; no data is lost
- A process frozen past the settle window may, once it resumes, re-run a task step or a drainer step the new holder
  has run. That is acceptable: Aspen's task executor tolerates a step run twice, and A7's cleanup handlers decide each
  step from settled reads, so any step may run again
- `gateway list` shows the stamp's age by the local clock, as information only

### serve

- Flags: `--host` (default `0.0.0.0`) and `--port` (default 9000), `--public-endpoint`, and one flag per
  `GatewayConfig` duration or count (`--data-grace-period`, `--read-deadline`, ...), plus `--stamp-interval` and
  `--force`. Durations are written as Scala durations (`15min`, `30s`). The client options (`--config`, `--system`,
  `--bootstrap-host`, `--network-cache-dir`) are Aspen's. My call
- Order: resolve or register the name (a process that loses a race for a first registration, `KeyAlreadyExists`,
  treats the name as registered and so takes the "registered" path below, stamp check included);
  `Gateway.start(resume = false)`; build the `S3Handler` over `AspenBackend` and `AspenCredentialProvider`; bind the
  Netty server; print `listening on host:port`; then, in the background, the stamp check, stamping, and after the
  settle period the tasks and the drainer
- A failure before the listener binds exits non-zero with the error on stderr; a refusal after it exits non-zero too
- Logging as `amoebafs serve` configures it (`configureLogging`)

### The cluster and validation scripts (amoebas3)

- `scripts/cluster.sh up|down|status`, modelled on Aspen's `scripts/stability/cluster.sh`:
  - `up`: bootstraps three hosts on loopback with one device each under `$AMOEBAS3_CLUSTER_DIR` (default
    `target/cluster`), installs `amoebas3`'s jar and async-s3-server's `core` and `netty` jars into each host's
    `jars/<version>/` and starts the hosts with `--load-jars=<version>`; creates a pool over the three devices, a
    service, and the keys a caller names; starts `amoebas3 serve` for gateway `validation` on an ephemeral port and
    prints its endpoint
  - `down`: kills the gateway and the hosts (crash-only) and leaves their directories; `up` after `down` wipes them
  - It finds Aspen at `$ASPEN_DIR` (default `../aspen`) and async-s3-server at `$ASYNC_S3_DIR` (default
    `../async-s3-server`)
- `scripts/s3-tests.sh`: `cluster.sh up` with the three s3-tests keys, then the library's `run.sh` with `S3_ENDPOINT`
  and `S3TESTS_EXCEPTIONS=scripts/s3-tests/exceptions.txt`, then `cluster.sh down` on exit however it ends
- `scripts/smoke.sh <client>`: the same around the library's smoke script for that client
- `scripts/s3-tests/exceptions.txt`: one pass-listed test per line with `# reason`. Expected to start empty; each entry
  is a known gap, not a convenience

### The library change (async-s3-server)

- `scripts/lib/standalone.sh`: with `S3_ENDPOINT` set (`http://host:port`), `standalone_start` starts nothing and sets
  `S3_PORT` and the host from it
- The three s3-tests keys move from `run.sh` into `scripts/s3-tests/keys.sh`, which amoebas3's script sources to create
  the same keys
- `run.sh` reads `S3TESTS_EXCEPTIONS`: listed tests are removed from the pass list before the report; the report says
  how many were excepted. An excepted test that passes is a warning, not a failure, so a flaky test on real hosts can be
  excepted; the warning says the list can shrink. My call
- Its own tests (`test_report.py`, `scripts/lib/test-standalone.sh`) cover both

### Documentation

- `CLAUDE.md`: a `cmdline` row in the layout table; how to run the cluster and validation scripts
- `README.md`: creating a service and keys, serving a gateway, the stamp and `--force`

## Testing

- Unit and integration tests in `sbt test` on Aspen's in-memory system: name registration (first start, restart,
  concurrent first starts of one name, retry after `TransactionOutcomeUnknown`); the stamp (moving stamp refused,
  still stamp started, the wait uses the recorded interval, `--force`, a forced-out holder exits, a holder whose stamps
  fail exits, its transactions pass `PinAudit`); the overlap (a second process on one gateway: no background work
  before the settle period, a running write of the first process survives the second's start, a taken-over process's
  sweep retires nothing); the command-line parsing of every command
- Exiting the process is behind a seam, so a test sees the forced-out gateway's exit without exiting the JVM
- The scripts are run by hand; the s3-tests run's result and the exceptions list are committed

## Left to the builder

- Class and file names in a new `cmdline` package
- How long `cluster.sh up` waits for hosts and the gateway, and its ports
- The pool's IDA on three devices
- Whether `key create`'s secret format follows `AccessKeys.create`'s (it should, unless that is unsuitable to print)
