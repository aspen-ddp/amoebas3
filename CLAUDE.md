## Project Overview

amoebas3 is an S3-compatible object store whose data lives in Aspen. It implements the `StorageBackend` interface of
the async-s3-server library on Aspen, and ships the `amoebas3` program that serves it. It is written in Scala 3.

- `docs/superpowers/specs/2026-12-16-s3-server-design.md`: the design, the split between the two repositories, and the
  chunks of work (A0-A9 here, L0-L11 in async-s3-server)
- `../aspen/docs/potential_integrations/s3.md`: the data model on Aspen and the feature phases

## Aspen
- Aspen is a library here: `sbt publishLocal` in an Aspen checkout (normally `../aspen`) publishes its classes and its test
  fixtures. **Rerun it after every Aspen change**, or this repository keeps building against the old jars
- This is an ordinary user of Aspen, with no special access to its internals. If something needed is `private[aspen]`, it
  has to become public API in Aspen. Do not put code in a package under `io.github.aspen_ddp.aspen`.
  `AspenBoundarySuite` enforces this, and that neither Aspen's server nor the `aspen` program is used
- Aspen's invariants apply to every transaction. Read its root `CLAUDE.md` first (the pin rule, one update per object per
  transaction, storing the pointer of every object allocated), then `client/CLAUDE.md` and `client/tkvl/CLAUDE.md` under
  its `src/main/scala/io/github/aspen_ddp/aspen/`
- Shared libraries (scaffeine, scribe, scopt, os-lib, netty) come with Aspen, in its versions. `build.sbt` lists only
  what Aspen does not bring

## async-s3-server
- Also a library here, the same way: `sbt publishLocal` in `../async-s3-server`. **Rerun it after every change there**
- Its `core` (HTTP abstraction, routing, SigV4, the `StorageBackend` interface) and `netty` (the server adapter) are
  compile dependencies; its `testkit` is a test dependency only
- `StorageBackendConformance` in the testkit is the behaviour every backend must have; the Aspen backend runs it
- S3 behaviour is not changed for convenience: error codes, ETags and listing order are what clients depend on. Fixes to
  the protocol belong in async-s3-server, not here

## Layout
Package root: `src/main/scala/io/github/aspen_ddp/amoebas3/`

| Package | Holds |
|---|---|
| (root) | `RetryCounters` (process-wide counts of retried failures per write site, for benchmarks), `StaticTypeRegistry` (every type amoebas3 registers with Aspen), `AmoebaS3TypeProvider` (exposes them to hosts) and `S3Errors` (a failure to its S3 error) |
| `service` | `Service` (create, load by name; its root object and trees) and its errors |
| `accounts` | `Accounts` (the service's accounts tree: a record under each account's id and an entry under its name, written together; create, find by name or id, list, rename; `prepareGuardLive`, which every new key and bucket guards its account with), `AccountRemoval` (marks the account, scans for buckets, takes the mark back if it owns one, else records `no_buckets` in it, after which the removal only finishes; then deletes the keys and the account) and `AccountIds` (ids as records hold them; a malformed one reads as `Unknown`, 32 zero bytes, which is nobody's and gives no rights) |
| `credentials` | `AccessKeys` (the service's access-key tree; each key belongs to an account, guarded live as the key is added; `removeAll`, for an account's removal) and `AspenCredentialProvider` (the library's `CredentialProvider` over it, which gives a key's account; a key without a sound one does not authenticate) |
| `gateway` | `Gateway` (register, load, state object, `waitingList` (the KV object of its list of rewrites, allocated at its registration), `InFlightEntries` (the in-flight tree's entries: an upload's root object, an `Assembly`'s, or a tombstone), cleanup queue of `FreeBucket`, `PurgeTombstone`, `FreeData`, `FreeObject`, `FreeReplacedTree`, `PurgeInFlight`, `FreeTree` and `FreeUploadRemainder` entries, task executor; in process, the bucket deletions it runs, a memory of recently deleted buckets, and the staged writes running (`trackingWrite`, `liveWrites`), which the in-flight sweep spares), `Gateway.describe` (each gateway of a service as a `GatewaySummary`: name, id, stamp age, queue length, waiting rewrites), `GatewayConfig`, `GatewayNames` (gateway names in a per-service namespace of Aspen's name registry, registered with the gateway on its first start), `Liveness` (the liveness stamp in the state object: the watch or `--force`, the stamping, the exit when it cannot hold it, the settle period before background work, and the gateway's `stampGuard`, the stamp key's revision as last written) and `GatewayRunning` (a watched start refused) |
| `tree` | `EntryRootManager` (a tree's root kept in an entry of another tree), `RootField` and `PerReadSettledReader` (a settled reader giving each read its own deadline, for walks), `TreeListing` (a listing page walked from a tree through the library's pager, seeking past common prefixes; under `IndexListing` and `UploadListing`), `RecordedRootManager` (a deleted bucket's tree, its root held as recorded, for its destruction only), `FirstNodeRace` (a write's retry of `InitialNodeAlreadyExists`: another write created the first node of a tree it read empty), `RevisionRetry` (the rule by which an administrator's change of an entry is tried again after an unknown outcome: only while the entry is at the revision the uncertain attempt required, so that it never undoes a later change) |
| `bucket` | `AccessCheck` (one request's check: the library's `authorize`, called on what each bucket record the request reads says of access (`Buckets.access`: owner, grants, the policy's rules and the public access block); it remembers the incarnation it passed, so a request under way finishes, and a bucket recreated under the name is judged anew; `unlessUncertain`: never AccessDenied once an attempt may have committed), `BucketGrants` (an administrator's changes of the grants in a bucket's record, under its revision; a change whose outcome is unknown is made again only while the record is unchanged), `BucketRegistry` (create, for a live account; `get`, a request's way to a record, which takes its `AccessCheck`, and `getRevised`, the same with the record's revision, for a request that changes the record; `getUnchecked`, for background work and grants; list, delete; `removeDamaged`, for an administrator, of a bucket whose record no longer leads to its objects or names no owner, `Buckets.isDamagedRecord`; listings leave out a record that does not parse; the bucket guard), `Buckets` (record and state layout), `BucketSetting` (the settings of a bucket, each a value under its key of the bucket's settings object, a KV object of its own whose pointer is in the record; CreateBucket allocates it with every key, empty meaning not set; `Cors`, and `Policy`, the text of the bucket's policy), `BucketSettings` (`read`: two settled reads, of the record and then the object; `write`: one transaction that guards the bucket live and rewrites the setting's key at the revision read, so changes collide with no content write, retried by `RevisionRetry`; nothing is cached; a value that would not fit the metadata pool's objects it refuses itself, InvalidRequest, before the transaction, as Aspen's stores refuse an oversized update of an existing KV object as they do a collision, which would be retried for ever; a lost object or damaged pointer fails both, logged, and blocks neither writes nor the bucket's deletion), `CorsRecords` (the value of the CORS setting, a `CorsSettings`; without rules it is empty, not set), `BucketPublicAccess` (a bucket's policy and its public access block, which its owner sets over S3. The policy's rules and the block are in the record, on which every request is judged, so neither costs a read; the policy's text is `BucketSetting.Policy`. A policy change writes rules and text in one transaction, so they never differ, and the block is judged on every attempt, on the very record the transaction requires (`Authorization.takesPolicy`), as `AccessCheck` does not judge again what it passed; a block change writes the record alone. Both collide with other changes of the record (grants, root splits), not with content writes, and are retried by `RevisionRetry`. A put of a policy needs a sound live state and room in the record, half a registry node shared with the grants; a removal and every block change guard the state as found, damaged or lost included, and a block change checks no room, so that an owner can always close a bucket that is not being deleted. A damaged or lost text fails GetBucketPolicy alone, the rules staying in force), `PublicAccessRecords` (the rules and the block as the record holds them), `BucketDeletionTask` (finds the bucket empty, deletes its completed uploads' part records, queueing what is to be freed, through `CleanupHandlers.queueParts`, so `FreeBucket` never frees a segment an object, or a copy of it in another bucket, took, then removes the record; an upload or part record that does not parse never keeps the bucket: what it may name is leaked, and logged; nor does data that cannot be freed, or a bucket state that is damaged or lost (`StateAt`)); `delete` waits a bounded time, write-path trees (`settled = false`) of a bucket incarnation share one `TierCache` per tree (`writeTierCache`; at most 256 kept), settled ones a fresh one, `answeringGone` maps `HostEntryGone` on write paths (`whyGone`, or `StaleWritePath` to try again) |
| `objects` | objects of any size: inline, one segment, or a tree of segments in a root object (uniform, or a multipart object's non-uniform one), which copies share: the root object counts the references to it (one per index entry naming it, one per `FreeObject` or `FreeReplacedTree` queued, and one for a rewrite waiting or running), and its Aspen refcount stays 1. It has two slots for a tree (`TreeSlot`), its layout naming the live one: only a rewrite (`repack`) fills the second and switches to it, at most once. `IndexEntries` (the index entry format: tombstone or object entry, inline up to 4 KiB; of a root object only the pointer; a damaged one counts as an empty object for listings, deletes and overwrites, `parseOrDamaged`, so that a client can always empty a bucket, and fails reads), `ObjectStore` (put, copy, get, head, delete, delete many, list; each makes its request's `AccessCheck` and reads the bucket's record through it, DeleteObjects one per key; PUT and copy share the retry `retriedPut`; a write's condition is judged in `stageEntry`, on the value its commit requires, for small and large PUT and Complete alike, and before that, to save work, in `checkEarly`; a delete's on the entry its settled read returned, whose revision the tombstone requires), `ObjectCopy` (CopyObject: the target's bucket is checked first, then the source's, before anything of the source is read; one more reference to a root object, counted in it by the transaction that writes the entry, with the source's entry guarded; inline bytes and single segments are copied; onto itself the data stays), `IndexListing` (a listing page: walks the index tree into the library's pager, skipping tombstones and seeking past common prefixes), `Staging` (a large PUT or part, staged across transactions; its commit's own write is a `StagingTarget`'s), `StagedRoot` (what a tree built across transactions in a root object shares: its in-flight entry, its commit and its failure transaction), `SegmentStream` (a read of a range of segments, one ahead; a read that fails goes on in the other tree, at the next byte owed, if the object was switched to it), `SegmentReader` (segments of a given length cut from such a stream, or from a request's body), `RootObjects` (the keys of a root object: the tree in each slot, the staging state, the reference count, the segment layout and which slot is live, the part table's pointer and, while a rewrite waits or runs, the rewrite key, which names its waiting list entry), `PartTables` (a multipart object's part table), `FinalSegmentAllocator` (the allocator of an object's final segment) and `WriteRetries` (the retry, with recognition, of writes whose keys only their request writes) |
| `uploads` | multipart uploads in each bucket's uploads tree: `UploadKeys` (key encodings, upload ids), `UploadRecords` (upload and part records, their cleanups; a completed upload's `Ended` record says which parts' segments its object took, and stays until its part records are gone), `Uploads` (create, upload part, complete, abort, list parts and uploads; a Complete's condition is judged through `ObjectStore`, and its failure answered only if a settled read finds the upload still live at the revision read, else Complete starts again), `Assembly` (Complete's build of the object's tree from its parts' segments; an object that wastes enough slots (`Repacks.qualifies`) gets the count 2, and the commit adds its waiting list entry), `UploadListing` (a ListMultipartUploads page) |
| `cleanup` | the drainer of a gateway's own cleanup queue: `CleanupDrainer` (passes over the due entries in key order, a failing or unparsable entry skipped with backoff, never blocking those after it; its loop also runs the sweep; started by `CleanupDrainer.start`, not `Gateway.start`), `CleanupHandlers` (one per entry kind, each step deciding from settled reads, so any step may run again; the last transaction deletes the entry under its `KeyRevision`; `FreeObject` drops one reference to a root object, and frees the data, the trees in both slots, only with the last; it cancels a rewrite whose reference is the only other one left; `FreeReplacedTree` frees the tree a rewrite replaced, then drops the reference it took over; `freeParts` frees an upload's part records and what its object did not take; `queueParts` does so for a bucket's deletion, queueing the frees; `FreeBucket` frees a deleted bucket's trees, then its state and settings objects), `Frees` (an object freed by its refcount to 0; proven deleted is done), `TreeFrees` (a tree of segments, or a deleted bucket's tree, freed), `InFlightSweep` (live in-flight entries no running write owns retired, their data queued; each retirement guarded by the gateway's `stampGuard`, so a taken-over process retires nothing) |
| `cmdline` | the `amoebas3` program (`Main`, over Aspen's `CommandLineProgram`; `AmoebaS3Args`): `Serve` (`serve`: resolves the gateway's name, starts it, binds the listener (`--base-domain`: the domains under which the hostname may name the bucket), and in the background takes the liveness stamp and, after the settle period, starts the tasks, the drainer and the repacker; `Serve.halt` is its production exit) and `Admin` (service, account, access key, grant, gateway and damaged-bucket commands, as functions over a client). The launcher `./amoebas3` runs `Main` from the classpath it exports from sbt (cached in `target/amoebas3-classpath`) |
| `repack` | the rewriting, in the background, of multipart objects whose parts left partly filled segments into full ones, once for all copies: `Repacks.qualifies` (which objects: those of whose slots a rewrite saves at least `repackMinSavings` percent; 100 turns it off), `WaitingList` (a gateway's list of `RepackEntry` in due order: each falls due two `dataGracePeriod`s after its Complete, so that the `FreeObject` of an object deleted within one comes first. In a KV object of its own: Complete inserts into it and the cleanup queue in one transaction, which two empty trees rooted in one object would refuse), `Repack` (one rewrite: each step's transaction writes a segment into the tree of the root object's second slot, resumed after its highest key; the switch makes that slot live, removes the entry and queues `FreeReplacedTree`; every transaction requires the entry unchanged, so a cancelled rewrite writes nothing more) and `Repacker` (the gateway's loop over its due entries, at most `repackParallelism` at once, a failing one skipped with the drainer's backoff; started by `Serve` with the drainer) |
| `backend` | `AspenBackend`, the library's `StorageBackend` over a gateway (CopyObject included; UploadPartCopy is the library's default, `getObject` streamed into `uploadPart`: the bytes are copied, the part is staged as any other, and a source freed under a copy longer than `dataGracePeriod` fails it, and so does a grant on the target revoked between `listParts` and `uploadPart`; every request naming a bucket, but CreateBucket and a preflight, is checked on the settled read of its record that it makes anyway, a CopyObject between two buckets making one more; a bucket's CORS rules are its `Cors` setting, through `BucketSettings`, and rules that do not parse fail `getBucketCors` until a put or delete writes over them; the library looks them up, with `Authorize.Always`, as a browser has no account, for every request with an `Origin` to a bucket, preflights included: up to two settled reads, the record and then the settings object, that a request without an `Origin` does not make; a missing bucket costs one, and a preflight refused before storage none; a bucket's policy and block go to `BucketPublicAccess`; the library serves an unsigned request only for the reads a policy can allow, judged as any other by its `authorize`, and refuses every other operation itself), and the error mapping to `S3Error` |

Every request that names a bucket, but CreateBucket and a preflight, is checked. It reads the bucket's record only
through `BucketRegistry.get`, `getRevised` or `prepareGuardLive`, with an `AccessCheck` made from its `authorize`, before
anything else of the bucket; `prepareGuardSame` then holds the incarnation it was checked on. Only background work, the
registry itself and the administrator's grants use `getUnchecked`; `UncheckedReadsSuite` lists the files that may. The
rules of who may do what are the library's (`Authorization`), those of unsigned callers and of a bucket's policy
included. Damage never reads as public

Aspen hosts run amoebas3 code: `EntryRootManager`'s finalization actions execute on them. Every host must therefore be
started with `aspen host --load-jars=<version>`, with amoebas3's jar in `<host-directory>/jars/<version>/` beside the
jars of what Aspen does not bring (async-s3-server's), or one fat jar; the host finds `AmoebaS3TypeProvider` through
`ServiceLoader`. Tests register the same types on their in-memory hosts through `AmoebaS3Suite.userTypeFactories`

`docs/superpowers/specs/` has the dated designs, `docs/superpowers/plans/` the implementation plans.

## Building and Testing
- `sbt test`, or `sbt 'testOnly *TestName -- -z "test substring"'` for one test
- Tests run a whole Aspen system in memory with Aspen's fixtures (`IntegrationTestSuite`, `TestNetwork`, `LaggingStores`,
  `PinAudit`), which come from its test jar
- `DependenciesSuite` fails when either library is missing or was published without a class this build needs

## Validation on real hosts
`sbt test` never leaves the JVM; these scripts run amoebas3 on three real Aspen hosts (processes on loopback) and are
run by hand. They need `../aspen` (`$ASPEN_DIR`) compiled, and `../async-s3-server` (`$ASYNC_S3_DIR`) for its runner,
keys and smoke scripts.
- `scripts/cluster.sh up [--segment-count N] [--key ID:SECRET ...]` wipes `target/cluster` (`$AMOEBAS3_CLUSTER_DIR`),
  runs `sbt package`, starts three hosts loading amoebas3's jars (`--load-jars=a8`), creates two pools over their
  devices (`validation-pool`, replication, for metadata; `validation-data`, FSIF with the random-access-reed-solomon
  IDA, width 3, read/write threshold 2, objects up to 8 MiB and N slots per store, default 65536, for object data),
  service `validation` with, for each `--key`, an account named after the key id (which must be a valid account name)
  and the key, and gateway `validation`, which also takes a bucket from the hostname under `localhost`
  (`--base-domain localhost`), and prints `S3_ENDPOINT=http://127.0.0.1:<port>`. It first copies the last run's logs and
  heap dumps (not its storage) to `target/cluster.prev`; hosts dump their heap on OutOfMemoryError, and
  `AMOEBAS3_HOST_HEAP` sets their `-Xmx` (default 2g) and `AMOEBAS3_HOST_CACHE_MB` their object cache (default a
  quarter of the heap, as Aspen's own default); `AMOEBAS3_SERVE_ARGS` adds options to the gateway's `serve` (e.g.
  `--data-grace-period 20s`). `status` shows what runs; `down` kills the gateway and the hosts, keeping their
  directories and logs. The cluster can stay up for manual poking with
  `./amoebas3 ... --config target/cluster/aspen-client-config.yaml`
- `scripts/bench.sh [bench args]` brings up such a cluster, runs `./amoebas3 bench <args> --service validation` against
  it (output also in `target/bench/bench.log`, the command's files under its `--out`) and takes it down on exit
- `scripts/s3-tests.sh [pytest args]` runs ceph's s3-tests through async-s3-server's `scripts/s3-tests/run.sh` against
  such a cluster, which it takes down on exit; it fails if a test on the library's pass lists (Phase 1 and Phase 2) does
  not pass, unless the test is in `scripts/s3-tests/exceptions.txt`. The runner's output is in
  `$ASYNC_S3_DIR/target/s3-tests/`
- `scripts/smoke.sh <client>` runs the library's smoke script for one client (`rclone`, `restic`, `mc`, `registry`, ...)
  likewise; exit 77 means the client is not installed (`registry`, a Docker registry keeping its layers in amoebas3,
  needs `docker-registry` or `registry`, `skopeo` and `uv`)
- `scripts/accounts.sh` checks accounts and grants on such a cluster with two accounts and boto3: every call of the second
  on the first's bucket refused, then what `read`, `write` and `read-write` each allow and refuse, a revocation that
  refuses the very next GET, and `account-remove` refused while the account owns a bucket. Exit 77 means `uv` or boto3 is
  not available
- `scripts/repack.sh` checks repack on such a cluster, with a grace period of 20 s: an object of 40 parts of 5 MiB, and a
  copy of it, read back the same before, during and after their rewrite into 25 segments, and once the old tree is
  freed. It prints how long the rewrite took. Exit 77 means `uv` or boto3 is not available
- `scripts/warp.sh` runs MinIO's warp (`put` and `get` of 1 KiB objects, then `multipart`; 16 concurrent, 60 s each;
  `DURATION`, `CONCURRENT` override) against such a cluster, which it takes down on exit; warp creates its bucket
  `warp` itself. Summaries are in `target/warp/<benchmark>.txt`, warp's data files beside them. Exit 77 means warp
  (`$WARP`, or on the PATH) is not installed
- `scripts/s3-tests/exceptions.txt`: pass-listed tests that are known gaps of amoebas3 on real hosts, one
  `node-id  # reason` per line. Each entry is a gap to close, not a convenience: a fix removes its line. An excepted test
  that passes is reported as a warning, saying the list can shrink

## Development Rules
- Prefer Scala 3 "quiet mode" syntax. Braces should still be used when they clearly enhance readability
- Prefer indented if/then/else syntax. Avoid single lines e.g. "if a == 1 then value" unless it enhances readability
- Use Scaffeine for caching and os-lib for filesystem operations
- Concurrency is `scala.concurrent.Future` with an explicitly supplied `ExecutionContext`
- Never buffer a request or response body whole: bodies stream with backpressure end to end
- Crash-only: there is no clean shutdown process
- Persisted formats are in `src/main/protobuf/amoebas3.proto`, which must not import Aspen's `codec.proto`. Aspen values in
  them are bytes in the encodings Aspen defines. A type's UUID must never change
- Aspen's `cmdline` toolkit (`CommandLineProgram`, `ClientSession`) is a work in progress; treat it as unstable
