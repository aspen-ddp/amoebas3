# A2 Services, Registries and Buckets Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A named amoebas3 service in Aspen with access keys, gateways, buckets and the "root in an entry" root manager, serving CreateBucket/HeadBucket/ListBuckets/DeleteBucket through async-s3-server.

**Architecture:** Small modules (`service`, `credentials`, `gateway`, `tree`, `bucket`, `backend`) over Aspen's public client API, composed by `AspenBackend`. Tests run a whole Aspen system in memory (`IntegrationTestSuite`) with amoebas3's types on its hosts.

**Tech Stack:** Scala 3.7.3, Aspen 0.6-SNAPSHOT (TKVL, SimpleTaskExecutor, SteppedDurableTask), async-s3-server 0.1-SNAPSHOT, ScalaPB, Scaffeine, ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-17-a2-registries-buckets-design.md` (the design), built on `docs/superpowers/specs/2026-12-17-a1-aspen-backend-design.md` (A1). Read both, and `CLAUDE.md`'s required Aspen guides, before Task 2.

## Global Constraints

- Work on `main`; commit per task; never push without the user's word (async-s3-server included)
- Public Aspen API only; nothing under `io.github.aspen_ddp.aspen` (`AspenBoundarySuite`)
- Every transaction pinned or `replaySafe` with an argument from the design; `PinAudit.unpinned` empty in every suite that writes
- Every metadata read goes through `client.settledReaderBy(readDeadline.fromNow)`; a `ReadTimeout` from it becomes `S3Error.ServiceUnavailable` at the backend
- Persisted formats in `src/main/protobuf/amoebas3.proto`, never importing Aspen's `codec.proto`; Aspen values as bytes
- Type UUIDs (generate once with `uuidgen`, then never change): `EntryRootManager`, `BucketDeletionTask`
- Name registry namespace: `"amoebas3"`
- Defaults: read deadline 10 s; credential cache 10 s
- Tree orderings: bucket registry, access-key tree, index tree, uploads tree: `ByteArrayKeyOrdering`; gateway registry: `ByteArrayKeyOrdering` over the 16 UUID bytes; cleanup queue: `ByteArrayKeyOrdering` over `(dueMillis: 8 bytes BE, UUID: 16 bytes)`
- Every tree's nodes come from the service's or bucket's index allocator
- Quiet syntax; Futures on `client.clientContext`

## Review Focus

- A key or bucket name with non-ASCII UTF-8 (`"bücket"` is invalid for S3, but access key ids and later object keys are arbitrary bytes): keys are encoded as UTF-8 bytes, never via platform charset. Test in Task 3 (access key id `"ÄKEY"` round-trips)
- ListBuckets over more buckets than one TKVL node holds: all returned, in name order. Test in Task 6 (create 300 buckets with a small node size)
- Two gateways of one service creating the same bucket name concurrently: exactly one wins, the other gets `BucketAlreadyOwnedByYou` or `BucketAlreadyExists`. Test in Task 6
- A DeleteBucket racing a guarded content write: either the write commits and the delete refuses `BucketNotEmpty`, or the write fails `OperationAborted`; never both succeed. Test in Task 7
- A gateway restarted with a deletion task mid-way finishes it exactly once (bucket gone, one `FreeBucket` queue entry). Test in Task 7

---

### Task 1: `OperationAborted` and `ServiceUnavailable` in async-s3-server

**Files (in `../async-s3-server`):**
- Modify: `core/src/main/scala/io/github/aspen_ddp/asyncs3/s3/S3Error.scala`
- Test: the suite that already tests `S3Error` rendering (find with `grep -rl "BucketNotEmpty" core/src/test`)

**Interfaces:**
- Produces: `S3Error.OperationAborted(message: String = "A conflicting conditional operation is currently in progress against this resource. Try again.")` code `OperationAborted`, status 409; `S3Error.ServiceUnavailable(message: String = "Please reduce your request rate.")` code `ServiceUnavailable`, status 503

- [ ] **Step 1: Write failing tests** asserting code, status and the rendered XML `<Code>` of both, in the existing error suite's style
- [ ] **Step 2: Run** `sbt "core/testOnly *<that suite>"` — Expected: compile FAIL, `OperationAborted` not a member
- [ ] **Step 3: Add both case classes** beside `BucketNotEmpty`
- [ ] **Step 4: Run** `sbt test` there — Expected: all pass
- [ ] **Step 5: Publish and commit there:** `sbt publishLocal`; `git commit -am "S3Error: OperationAborted (409) and ServiceUnavailable (503), for amoebas3's bucket deletion and read deadlines"` (with the Co-Authored-By line). Do not push

### Task 2: Formats, test base, and the service

**Files:**
- Modify: `src/main/protobuf/amoebas3.proto`
- Create: `src/main/scala/io/github/aspen_ddp/amoebas3/service/Service.scala`, `service/ServiceErrors.scala`
- Create: `src/test/scala/io/github/aspen_ddp/amoebas3/AmoebaS3Suite.scala` (test base), `service/ServiceSuite.scala`
- Delete: `src/main/scala/io/github/aspen_ddp/amoebas3/AmoebaS3.scala` and its assertion in `DependenciesSuite` (replace with `classOf[service.Service]`)

**Interfaces:**
- Produces proto messages: `AccessKeyRecord { string secret = 1; int64 created_millis = 2; bool disabled = 3; }`, `BucketRecord { string owner = 1; int64 created_millis = 2; bytes creation_id = 3; bytes index_allocator = 4; bytes data_allocator = 5; bytes index_root = 6; bytes uploads_root = 7; bytes state_object = 8; }`, `BucketState { oneof state { Live live = 1; Deleting deleting = 2; } }` (`Deleting { bytes request_id = 1; }`), `IndexValue { oneof value { Tombstone tombstone = 1; ObjectEntry entry = 2; } }` (`Tombstone { int64 deleted_millis = 1; }`, `ObjectEntry {}` reserved for A3), `CleanupEntry { oneof entry { FreeBucket free_bucket = 1; } }` (`FreeBucket { bytes index_root = 1; bytes uploads_root = 2; bytes state_object = 3; }`)
- Produces: `object Service { def create(client: AspenClient, name: String, indexAllocator: ObjectAllocator, dataAllocator: ObjectAllocator): Future[Service]; def load(client: AspenClient, name: String, readDeadline: FiniteDuration = 10.seconds): Future[Service] }`
- Produces: `class Service` with `val client: AspenClient`, `val id: UUID`, `val name: String`, `val root: KeyValueObjectPointer`, `val readDeadline: FiniteDuration`, `def indexAllocator: Future[ObjectAllocator]`, `def dataAllocatorId: ObjectAllocatorId`, `def indexAllocatorId: ObjectAllocatorId`, and `def tree(t: ServiceTree, settled: Boolean = true): TieredKeyValueList` where `enum ServiceTree(val key: Key) { case Buckets, AccessKeys, Gateways }` (fixed keys in the root object; settled trees use `KVObjectRootManager(..., readWith = Some(client.settledReaderBy(readDeadline.fromNow)))`, write paths `settled = false`)
- Produces: `ServiceNameTaken(name)`, `NoSuchService(name)` (exceptions)
- Produces test base: `abstract class AmoebaS3Suite extends IntegrationTestSuite` with `userTypeFactories = StaticTypeRegistry.factories` (Task 5 creates it; until then `Nil`), `def newService(name: String = "s3-test"): Future[Service]` (both allocators: `PoolObjectAllocator` on the radicle pool, as AmoebaFS's suites), `def audited[A](f: PinAudit => Future[A]): Future[A]` asserting `unpinned` empty at the end

- [ ] **Step 1: Write failing tests in `ServiceSuite`:** `"create then load by name finds the same root and trees"` (ids equal; all three trees empty); `"a second create of the name fails ServiceNameTaken"`; `"load of an unknown name fails NoSuchService"`; `"create is pinned"` (`audited`)
- [ ] **Step 2: Run** `sbt "testOnly *ServiceSuite"` — Expected: compile FAIL
- [ ] **Step 3: Implement** the proto messages and `Service` per the design's "The service": one `client.transact` allocating the root (fixed keys: id, name, both allocator ids, three empty `Root.create(...).encode()`), `prepareRegisterId("amoebas3", name, id)`, `prepareRegisterObject(id, root)`. Retry recognition `recognisedCreate(name, id): Future[Boolean]` = the name registered to `id`. `KeyAlreadyExists` from the registry -> `ServiceNameTaken`
- [ ] **Step 4: Run** `sbt test` — Expected: PASS
- [ ] **Step 5: Commit** `"A2: protobuf formats, test base, named services"`

### Task 3: Access keys and the credential provider

**Files:**
- Create: `credentials/AccessKeys.scala`, `credentials/AspenCredentialProvider.scala`
- Test: `credentials/AccessKeysSuite.scala`

**Interfaces:**
- Consumes: `Service.tree(ServiceTree.AccessKeys, settled)`
- Produces: `class AccessKeys(service: Service)` with `def create(): Future[Credentials]` (20-char id `[A-Z0-9]`, 40-char secret base64-alphabet, `SecureRandom`), `def add(id: String, secret: String): Future[Unit]`, `def setEnabled(id: String, enabled: Boolean): Future[Unit]`, `def remove(id: String): Future[Unit]`, `def get(id: String): Future[Option[AccessKeyRecord]]`; errors `AccessKeyExists(id)`, `NoSuchAccessKey(id)`
- Produces: `class AspenCredentialProvider(keys: AccessKeys, cacheTtl: FiniteDuration = 10.seconds) extends CredentialProvider`

- [ ] **Step 1: Write failing tests:** `"add then lookup returns the credentials"`; `"add of an existing id fails AccessKeyExists"`; `"a disabled key looks up None once the cache time passed"` (cacheTtl 100 ms); `"a removed key looks up None"`; `"a missing key is not cached: added later, it works at once"`; `"a non-ASCII key id round-trips"` (`"ÄKEY"`); `"create returns a 20-character id and 40-character secret that look up"`; `"every write is pinned"` (`audited`)
- [ ] **Step 2: Run** `sbt "testOnly *AccessKeysSuite"` — Expected: compile FAIL
- [ ] **Step 3: Implement.** `add`: `prepareSetPinned(Key(id.getBytes(UTF_8)), record, PutRequirement.MustNotExist)`; retry recognition: the record holds this call's secret. `setEnabled`/`remove`: `KeyRevision` of the record as read (`TKVLInsert(requiredRevision = ...)` / `deletesAtRevision`). Provider: Scaffeine cache of hits only, `expireAfterWrite(cacheTtl)`
- [ ] **Step 4: Run** `sbt test` — Expected: PASS
- [ ] **Step 5: Commit** `"A2: access keys and the credential provider"`

### Task 4: Gateways

**Files:**
- Create: `gateway/Gateway.scala`, `gateway/GatewayConfig.scala`
- Test: `gateway/GatewaySuite.scala`

**Interfaces:**
- Consumes: `Service`
- Produces: `final case class GatewayConfig(serviceName: String, gatewayId: UUID, readDeadline: FiniteDuration = 10.seconds, credentialCacheTtl: FiniteDuration = 10.seconds)`
- Produces: `object Gateway { def start(client: AspenClient, config: GatewayConfig): Future[Gateway]; def lookup(id: UUID): Option[Gateway] }` (process-wide map, filled before `resumeTasks()`)
- Produces: `class Gateway` with `val service: Service`, `val id: UUID`, `val stateObject: KeyValueObjectPointer`, `val executor: SimpleTaskExecutor`, `val config: GatewayConfig`, `def cleanupQueue(settled: Boolean = true): TieredKeyValueList`, `def inFlight(settled: Boolean = true): TieredKeyValueList`, `def prepareQueue(entry: CleanupEntry, dueMillis: Long)(using Transaction): Future[Unit]` (key `(dueMillis BE, random UUID)`, `requireDoesNotExist = true`, no pin of its own: the caller's transaction is pinned)

- [ ] **Step 1: Write failing tests:** `"first start registers the gateway with an empty queue and in-flight tree"`; `"a restart loads the same state object and executor"`; `"two gateways of one service have separate state"`; `"registration is pinned"`; `"lookup finds a started gateway by id"`
- [ ] **Step 2: Run** `sbt "testOnly *GatewaySuite"` — Expected: compile FAIL
- [ ] **Step 3: Implement** per the design's "Gateways": registration transaction allocates the state object (fixed keys: gateway id, the two empty roots, executor object pointer from `indexAllocator.allocateKeyValueObject(Map())`) and `prepareSetPinned` of id -> state pointer in the gateway registry; recognition: the registry maps the id to a state object holding the id. After commit (and on load): `SimpleTaskExecutor(client, indexAllocator, executorPointer, resume = false)`, register in the map, `executor.resumeTasks()`
- [ ] **Step 4: Run** `sbt test` — Expected: PASS
- [ ] **Step 5: Commit** `"A2: gateways, their state objects and task executors"`

### Task 5: `EntryRootManager`, the type registry and provider

**Files:**
- Create: `tree/EntryRootManager.scala`, `tree/RootField.scala`, `StaticTypeRegistry.scala`, `AmoebaS3TypeProvider.scala`, `src/main/resources/META-INF/services/io.github.aspen_ddp.aspen.client.AspenTypeProvider`
- Modify: `AmoebaS3Suite.scala` (`userTypeFactories = StaticTypeRegistry.factories`)
- Test: `tree/EntryRootManagerSuite.scala`, `TypeProviderSuite.scala`

**Interfaces:**
- Produces: `enum RootField(val id: Int) { case BucketIndex extends RootField(1); case BucketUploads extends RootField(2) }` with `def read(value: Value, client: AspenClient): Option[(UUID, Root)]` (owner id and root; `None` for a tombstone or an undecodable value) and `def write(value: Value, root: Root): Value` (A2: both over `BucketRecord`; the owner id is its `creation_id`)
- Produces: `class EntryRootManager(client: AspenClient, host: RootManager, hostKey: Key, field: RootField, ownerId: UUID, val cache: TierCache = TierCache.default(), readWith: Option[ObjectReader] = None) extends RootManager`; `object EntryRootManager extends RootManagerFactory` (fixed `typeUUID`; `createRootManager(client, data)` decodes the host manager through `client.typeRegistry.getType[RootManagerFactory]` with `NoCache`)
- Produces: `object StaticTypeRegistry { val factories: List[RegisteredTypeFactory] }` (`EntryRootManager`; Task 7 adds `BucketDeletionTask`); `class AmoebaS3TypeProvider extends AspenTypeProvider` returning it

- [ ] **Step 1: Write failing tests** (use a bucket-shaped fixture: a `BucketRecord` under a key of a test KV tree in the service root, with an empty index root, and a small node size so splits come quickly):
  - `"inserts split the hosted tree several tiers deep and the record's root follows"` (after 2000 inserts and `waitForTransactionsToComplete()`: every key readable through a fresh manager; `RootField.read` of the record shows tier >= 2)
  - `"deletes join it back down"` (all keys deleted; root tier back to 0 after settling)
  - `"a missing host entry reads as an empty tree"`, `"a tombstone host reads as an empty tree"`, `"an entry of another owner reads as an empty tree"`
  - `"a host entry deleted with a split pending leaves no finalization action retrying"` (delete the record right after a splitting insert; `waitForTransactionsToComplete()` completes)
  - `"a host entry recreated with a new owner before a pending split runs is left untouched"` (new record, new empty root: still empty after settling)
  - `"root updates are pinned"` (`audited`)
  - `TypeProviderSuite`: `"ServiceLoader finds AmoebaS3TypeProvider and it lists EntryRootManager with its fixed UUID"`
- [ ] **Step 2: Run** `sbt "testOnly *EntryRootManagerSuite *TypeProviderSuite"` — Expected: compile FAIL
- [ ] **Step 3: Implement** per the design's root manager section. Reads: `host` tree lookup of `hostKey` with the reader, `RootField.read`; owner mismatch, absent or tombstone -> `Root` with no node (`readRootState` with that first state). Writes (`prepareRootUpdate`, `createInitialNode`): fresh host read with the client, `RootField.write`, `TieredKeyValueList(client, host).prepareUpdates(List(TKVLInsert(hostKey, newValue, requiredRevision = Some(rev))), Nil)`; `createInitialNode` as `SimpleFileRootManager` (abort if a node exists; `RootManager.updateInitialRoot`). A missing/foreign host on a write path: `prepareRootUpdate` stages nothing. `encode`: host manager type UUID + its encoding, host key, field id, owner id (length-prefixed, big-endian)
- [ ] **Step 4: Run** `sbt test` — Expected: PASS
- [ ] **Step 5: Commit** `"A2: EntryRootManager, StaticTypeRegistry and the AspenTypeProvider hosts load"`

### Task 6: Bucket registry: create, head, list, guard

**Files:**
- Create: `bucket/BucketRegistry.scala`, `bucket/Buckets.scala` (record and state helpers)
- Test: `bucket/BucketRegistrySuite.scala`

**Interfaces:**
- Consumes: `Service.tree(ServiceTree.Buckets, ...)`, `EntryRootManager`, `RootField`
- Produces: `class BucketRegistry(service: Service)` with `def create(name: String, owner: String): Future[BucketInfo]`, `def get(name: String): Future[Option[BucketRecord]]`, `def list(owner: String): Future[Vector[BucketInfo]]`, `def indexTree(name: String, record: BucketRecord, settled: Boolean = true): TieredKeyValueList`, `def uploadsTree(...)` (same shape), `def readState(record: BucketRecord): Future[(BucketState, ObjectRevision)]` (settled), `def prepareGuardLive(name: String)(using Transaction): Future[BucketRecord]` (fails `NoSuchBucket`, or `OperationAborted` while deleting)

- [ ] **Step 1: Write failing tests:** `"create then get returns the record with owner and creation time"`; `"create of a taken name: same owner BucketAlreadyOwnedByYou, other owner BucketAlreadyExists"`; `"two concurrent creates of one name: exactly one succeeds"`; `"list returns the owner's buckets in name order"` and `"list returns all of 300 buckets in order"`; `"get of an unknown name is None"`; `"prepareGuardLive: a test write guarded on a live bucket commits"`; `"prepareGuardLive on a deleting bucket fails OperationAborted"` (state set by the test); `"create is pinned"`; `"create's recognition finds its own record by creation id"`
- [ ] **Step 2: Run** `sbt "testOnly *BucketRegistrySuite"` — Expected: compile FAIL
- [ ] **Step 3: Implement** per the design's "Buckets": one transaction allocating the state object (`Live`), two empty `Root`s (ByteArray ordering, nodes from the index allocator), `prepareSetPinned(name, record, MustNotExist)`. Guard: settled read of the state key, then `tx.guardKeys(stateObject, None, List(SharedKeyGuard.Item.Present(stateKey, rev)))`
- [ ] **Step 4: Run** `sbt test` — Expected: PASS
- [ ] **Step 5: Commit** `"A2: bucket registry, state objects and the bucket guard"`

### Task 7: DeleteBucket through `BucketDeletionTask`

**Files:**
- Create: `bucket/BucketDeletionTask.scala`
- Modify: `bucket/BucketRegistry.scala` (add `delete`), `StaticTypeRegistry.scala`
- Test: `bucket/BucketDeletionSuite.scala`

**Interfaces:**
- Consumes: `Gateway.lookup`, `Gateway.executor`, `Gateway.prepareQueue`, `BucketRegistry`
- Produces: `def delete(name: String, gateway: Gateway): Future[Unit]` on `BucketRegistry` (fails `NoSuchBucket`, `BucketNotEmpty`, `OperationAborted`); `object BucketDeletionTask extends DurableTaskFactory` (fixed UUID), task state keys: gateway id, bucket name, creation id, request id

- [ ] **Step 1: Write failing tests:** `"deleting an empty bucket removes it and queues one FreeBucket entry"`; `"a bucket holding only tombstones deletes"` (test inserts `IndexValue.Tombstone` keys); `"a bucket holding an entry refuses BucketNotEmpty and is live again"` (test inserts `IndexValue.ObjectEntry`); `"a second delete while deleting fails OperationAborted"`; `"the name can be created again after delete"`; `"a gateway restarted after the mark finishes the deletion exactly once"` (enroll, stop the gateway before the task runs — `resume = false` start in the test — restart, `completed`, one queue entry); `"a guarded write racing the delete: never both succeed"` (run both concurrently 20 times); `"every transaction is pinned"`
- [ ] **Step 2: Run** `sbt "testOnly *BucketDeletionSuite"` — Expected: compile FAIL
- [ ] **Step 3: Implement** per the design: marking transaction rewrites the state key (`KeyRevision`) to `Deleting(requestId)` and `executor.prepareTask(BucketDeletionTask, state)`; await the inner Future; result `Some(BucketNotEmpty)` -> fail with it. Steps: (1) settled record read (absent or other creation id -> done); settled scan of the index tree for an `ObjectEntry`; (2) found -> state back to `Live` (`KeyRevision`); (3) none -> `deletesAtRevision` of the registry key plus `gateway.prepareQueue(FreeBucket(...), now)`
- [ ] **Step 4: Run** `sbt test` — Expected: PASS
- [ ] **Step 5: Commit** `"A2: DeleteBucket through a durable task in the gateway"`

### Task 8: `AspenBackend`, conformance, HTTP end to end, docs

**Files:**
- Create: `backend/AspenBackend.scala`
- Test: `backend/AspenBucketConformanceSuite.scala`, `backend/AspenBackendHttpSuite.scala`
- Modify: `CLAUDE.md` (Layout table: the six packages; the jar on hosts), `README.md` (create: what amoebas3 is, deploying the jar with `aspen host --load-jars`, erasure-coded FSIF slot note from A1)

**Interfaces:**
- Consumes: everything above
- Produces: `class AspenBackend(gateway: Gateway) extends StorageBackend`: `createBucket`, `deleteBucket`, `headBucket`, `listBuckets` implemented; all others `Future.failed(S3Error.NotImplemented(...))`; `ReadTimeout` -> `S3Error.ServiceUnavailable()`

- [ ] **Step 1: Write failing tests:** `AspenBucketConformanceSuite extends AmoebaS3Suite with BucketConformance` (per-test backend in `subFixtureSetup`, `settle()` = `waitForTransactionsToComplete()`, as `PerTestBackendConformanceSuite`); `AspenBackendHttpSuite`: `"a SigV4-signed CreateBucket through the Netty server succeeds with a key from AccessKeys"`, `"an unknown access key is refused InvalidAccessKeyId"`, `"a settled read past its deadline answers 503"` (deadline 1 ms on a bucket whose registry node a test transaction holds locked, or the narrowest way the fixtures allow)
- [ ] **Step 2: Run** `sbt "testOnly *AspenBucketConformanceSuite *AspenBackendHttpSuite"` — Expected: compile FAIL
- [ ] **Step 3: Implement** `AspenBackend`, then the docs
- [ ] **Step 4: Run** `sbt test` — Expected: PASS, every suite
- [ ] **Step 5: Commit** `"A2: AspenBackend over HTTP, bucket conformance, README"`
