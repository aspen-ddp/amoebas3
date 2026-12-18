# A2: Services, registries and buckets

Date: 2026-12-17. Status: approved. Chunk A2 of `2026-12-16-s3-server-design.md`; builds on the approved A1
note `2026-12-17-a1-aspen-backend-design.md` (A1 below), which this design follows and does not repeat.

## Intent

Lay the foundations every later chunk hangs objects on: a named amoebas3 service in Aspen, its access keys, its
gateways, its buckets, and the root manager that keeps tree roots inside entries. A2 is also where that root manager
first runs on Aspen hosts, the riskiest new piece A1 introduced, so it is proven here before objects depend on it.

## Goals

- A service can be created and loaded by name; a gateway registers itself in it and loads its state on restart
- Access keys can be added, disabled and removed, and the library authenticates against them through a
  `CredentialProvider`
- CreateBucket, HeadBucket, ListBuckets and DeleteBucket work over HTTP against an in-memory Aspen system, and the
  library's `BucketConformance` suite passes against the Aspen backend
- The "root in an entry" root manager splits and reduces a bucket's trees correctly with its finalization actions
  running on the hosts, and amoebas3's jar exposes it to hosts through an `AspenTypeProvider`
- Every write path below passes `PinAudit` and recognises its own commit after `TransactionOutcomeUnknown`

## Non-goals

- Objects, listings of objects, multipart (A3 to A6); the operations answer `NotImplemented` until then
- The cleanup queue's drainer and abandoned in-flight cleanup (A7). A2 creates the gateway's empty queue and
  in-flight tree, and queues **free bucket** entries that nothing drains yet
- The `amoebas3` program and its commands (A8): A2 provides the library functions they will call
- Take-over of down gateways (`Backlog.txt`)
- Per-bucket allocator choice; `LocationConstraint` is accepted and ignored

## Anti-goals

- Anything that breaks A1's arguments: an unpinned transaction not provably replay safe, a stale read of a registry,
  host-side code beyond the root manager
- A disabled or removed access key that keeps working beyond the credential cache's expiry
- A bucket that reports success to DeleteBucket while holding an object, or that loses content written before the
  delete

## Decisions made with the user

1. **Named services**, as AmoebaFS names file systems: each gateway's config names the service it serves; bucket
   names are unique within a service
2. **Access-key secrets are stored as they are** in Aspen (SigV4 needs the secret itself). Anyone who can read Aspen's
   objects can read every object anyway
3. The project, its program and its namespace are **amoebas3** (no hyphen)
4. **DeleteBucket runs as a durable task** enrolled with the "deleting" mark (A1)

## Approaches

One sensible way, set by A1 and AmoebaFS: an `AspenBackend` implementing `StorageBackend`, composed of small
modules (service root, access keys, gateway, bucket registry, root manager), tested on Aspen's in-memory system with
amoebas3's types registered on its hosts. Building the bucket operations into one class was rejected: A3 to A7 each
build on a different module.

## Constraints

- Everything in A1, and `CLAUDE.md`'s rules (public Aspen API only, quiet syntax, crash-only, own protobuf formats)
- Tests use `IntegrationTestSuite`, overriding `userTypeFactories` with amoebas3's types so its hosts run the root
  manager's finalization actions, as AmoebaFS's suites do

## Design

### Packages (proposed; names are the builder's)

| Package (under `io.github.aspen_ddp.amoebas3`) | Holds |
|---|---|
| `service` | `Service` (create, load by name), the service root object's layout, `ServiceConfig` |
| `credentials` | `AccessKeys` (add, disable, remove, lookup) and `AspenCredentialProvider` |
| `gateway` | `Gateway` (register, load, state object, task executor), `GatewayConfig` |
| `bucket` | `BucketRegistry`, `BucketRecord`, bucket state objects, `BucketDeletionTask`, the bucket guard |
| `tree` | `EntryRootManager` and its factory |
| `backend` | `AspenBackend`, the `StorageBackend` |
| (root) | `StaticTypeRegistry` (every type amoebas3 registers) and `AmoebaS3TypeProvider` |

Persisted formats go in `src/main/protobuf/amoebas3.proto`. Type UUIDs are fixed once chosen.

### The service

- **Create** (`Service.create(client, name, indexAllocator, dataAllocator)`), one transaction, as AmoebaFS's
  `SimpleFileSystem.create`:
  - allocate the **service root**, a KV object from the index allocator, holding under fixed keys: the service's
    UUID and name, the index and data allocator ids (`ObjectAllocatorId`), and the roots of three empty KV trees
    kept by Aspen's `KVObjectRootManager` in the root object itself: the **bucket registry**, the **access-key
    tree** and the **gateway registry**. Their nodes come from the index allocator
  - register the name: `prepareRegisterId("amoebas3", name, serviceUUID)` and
    `prepareRegisterObject(serviceUUID, rootPointer)`. Registry inserts require the node's revision: the pin
  - Retry: the name registered to this call's UUID is success; to another UUID, the name is taken
- **Load** (`Service.load(client, name)`): `getRegisteredId`, then `getRegisteredKeyValueObject`. Every tree is read
  through `KVObjectRootManager` with `readWith = settledReaderBy(deadline)` (A1: all metadata reads are settled)
- Allocator ids are recorded per bucket when it is created, so changing the service's defaults later (not in A2)
  never moves an existing bucket

### Access keys

- Tree keyed by the access key id (UTF-8), value `AccessKeyRecord`: secret, creation time, status (active or
  disabled)
- **Add** (`AccessKeys.add(id, secret)`, and `create()` generating an AWS-style 20-character id and 40-character
  secret from a secure random source): insert with `PutRequirement.MustNotExist` and the node's revision, as
  `Registry.prepareRegister` does. A plain `DoesNotExist` insert would let a replay bring back a removed key, and key
  changes are rare, so serialising the node's writers costs nothing. Retry: the record holding this call's secret is
  success
- **Disable / enable**: rewrite under `KeyRevision` (pin). **Remove**: delete under `KeyRevision` (pin)
- **`AspenCredentialProvider.lookup(id)`**: a settled read of the key; active -> its credentials, disabled or absent
  -> `None`. Hits are cached for a configurable time (default 10 s) with Scaffeine; misses are not cached, so a new
  key works at once. That bounds how long a disabled or removed key keeps working on another gateway
- The bucket owner is the access key id that created it (A1, parent design). Phase 1 gives every active key full
  access

### Gateways

- `GatewayConfig`: service name, gateway UUID, settled-read deadline (default 10 s), credential cache time
- **Register on first start**, one transaction: allocate the gateway's **state object** (KV, index allocator) holding
  the gateway's UUID, the roots of its empty **cleanup queue** and **in-flight tree** (KV trees kept by
  `KVObjectRootManager` in the state object), and the pointer of a new `SimpleTaskExecutor` executor object
  allocated as an empty KV object; insert UUID -> state object pointer into the gateway registry, pinned by the
  node's revision as above. Retry: the registry holding this UUID with a state object naming it is success. The
  executor is opened only after the commit, with `SimpleTaskExecutor(client, allocator, pointer, resume = false)`,
  as AmoebaFS's `SimpleFileSystem` does (`createNewExecutor` reads its allocation before the transaction commits,
  which cannot work inside it)
- **Start**: look the UUID up; absent -> register; present -> load the state object and open the executor with
  `resume = false`. Once the service and gateway are loaded, the gateway registers itself in a process-wide map
  keyed by its UUID, then calls `resumeTasks()`. Task factories (`DurableTaskFactory.createTask` receives only the
  client and the task's stored state) find their gateway through that map, by the gateway UUID stored in the task's
  state. Settings such as the settled-read deadline come from the gateway at run time, not from the task's state
  (my call)
- Two processes started with the same gateway UUID would share one queue and executor. Configuration must prevent
  it; A2 does not detect it (my call; the Backlog item's heartbeat would)

### The "root in an entry" root manager (`EntryRootManager`)

- A `RootManager` whose root is one field of a protobuf value stored under a key of another KV TKVL (the **host
  tree**). Its encoding: the host tree's root manager (type UUID and its own encoding, decoded through the client's
  type registry), the host key, a **field id** naming which root in the value, and the **owner id**: the identity of
  the entry that owns the tree (a bucket's creation id; from A4 on, an object's or part's write id). A2's field ids:
  bucket index tree, bucket uploads tree. A6 adds the part tree; the format leaves room.
  A4 added none: an object's segment tree is rooted in a root object of its own (A1's amendment), not in an entry
- The owner id exists because keys are reused: a bucket name can be created again at once, and an object key is
  overwritten. A finalization action still pending for the old tree must never touch the new owner's tree, so an
  entry whose owner id differs is treated exactly like a missing one (below) (my call; fixed now because the
  encoding is persisted under a type UUID that never changes)
- Reads: look the host key up through the host tree, decode the value, take the field. With `readWith`, both the
  host tree's reads and the root node's use that reader, as `KVObjectRootManager` does; `forWrites` reads with the
  client, as there
- `prepareRootUpdate` and `createInitialNode`: read the host entry fresh, replace the field, and write the entry
  back with `TKVLInsert(requiredRevision = Some(rev))` through the host tree's `prepareUpdates` (an `AtRevision`
  put: a pin, and a concurrent change of the entry aborts it). `createInitialNode` follows
  `SimpleFileRootManager`'s pattern (abort if a node exists, allocate, `RootManager.updateInitialRoot`)
- `prepareRequireEmpty` keeps the trait default (`RequireEmptyUnsupported`): nothing in amoebas3 needs it
- **A missing host entry, a tombstone, or an entry with another owner id** means the tree is gone, and the manager
  reports it as an **empty tree** (a `Root` with no node). That is the only outcome Aspen's split, join and tail
  removal finalization actions finish on without effect: any failure from the root manager is retried, and a
  `StopRetrying` makes the hosts' finalizer start over, forever. A failing root manager is therefore never an
  option. Callers never rely on the tree for existence: every bucket operation reads the bucket record (settled)
  before touching its trees, and from A3 on every object read reads the index entry first (my call)
- `EntryRootManager` is the only type hosts need. `AmoebaS3TypeProvider` (an `AspenTypeProvider`, listed in
  `META-INF/services/io.github.aspen_ddp.aspen.client.AspenTypeProvider`) returns `StaticTypeRegistry.factories`;
  hosts load it with `aspen host --load-jars`. README documents deploying the jar

### Buckets

- **Bucket registry**: KV TKVL in the service root, ByteArray ordering, key: bucket name. Value `BucketRecord`:
  owner, creation time (ms), creation id (UUID), index and data allocator ids, the index tree's and uploads tree's
  roots (each hosted here, through `EntryRootManager`), and the pointer of the bucket's **state object**
- **State object**: a KV object (index allocator) with one state key: `live`, or `deleting(request id)`
- **CreateBucket**, one transaction: allocate the state object (`live`); build empty roots for the index tree
  (ByteArray ordering) and uploads tree, nodes from the index allocator; insert the record with
  `PutRequirement.MustNotExist` and the registry node's revision (pin; bucket creates are rare). Name taken: same
  owner -> `BucketAlreadyOwnedByYou`, otherwise `BucketAlreadyExists`. Retry: a record with this call's creation id
  is success
- **HeadBucket**: settled read of the record. **ListBuckets**: settled scan of the registry, the owner's buckets in
  name order. Both ignore the state object: a bucket exists until its registry key is deleted
- **Bucket guard** (`BucketRegistry.prepareGuardLive(bucket)(using tx)`), used by every content write from A3 on:
  reads the state key (settled); `deleting` -> fail `OperationAborted` (409, S3's answer for a conflicting operation
  in progress; my call, rather than `NoSuchBucket`, since the delete may still fail with `BucketNotEmpty`. The
  library lacks it: see Library changes); `live`
  -> a shared guard (`Transaction.guardKeys`) on the state key at the revision read. A2 builds and tests it with a
  test-only content write
- **DeleteBucket** (A1): one transaction rewrites the state key to `deleting(request id)` under its `KeyRevision`
  (pin) and enrolls a `BucketDeletionTask` in the gateway's executor (`prepareTask`); the request waits for the
  task's `completed`. A `SteppedDurableTask`:
  The task's state: gateway UUID, bucket name, the bucket's creation id, the request id.
  1. read the bucket record: if absent or of another creation id, the deletion already finished (result success);
     scan the index tree with a settled reader for an entry that is not a tombstone (A2 has no entries yet; the
     scan is real so A3 needs no change)
  2. found: rewrite the state key to `live` (pin); result `BucketNotEmpty`
  3. none: delete the registry key under its `KeyRevision` (pin) and insert a **free bucket** entry into the
     gateway's cleanup queue (its trees and state object), due `FreeBucketDelay` (60 s) later; result success
  - Retry of the marking transaction: the state key holds this request's id. A retry that finds it (the executor's
    follow-up read after an unknown outcome failed) answers `ServiceUnavailable`: the task is enrolled and runs when
    the gateway next resumes its tasks. A request for a bucket already `deleting` (another request's id) answers
    `OperationAborted`
  - The deletion task's type (a `DurableTaskFactory`) is in `StaticTypeRegistry`; hosts load it with the rest but
    never run it

### `AspenBackend`

- `AspenBackend(client, service, gateway)` implements `StorageBackend`: the four bucket operations as above; every
  other operation fails `NotImplemented` until its chunk
- Settled reads past their deadline fail with S3's `ServiceUnavailable` (503; see Library changes)
- Futures run on `client.clientContext` (the backend owns its `ExecutionContext`, as the library requires)

### Library changes

async-s3-server's `S3Error` lacks two codes A2 needs: `OperationAborted` (409, "A conflicting conditional operation
is currently in progress against this resource") and `ServiceUnavailable` (503, which clients retry). A2 adds both
there with their tests, runs its `publishLocal` and commits in that repository; pushing it waits for the user's word,
as every push does

### Tests

- Service create and load; a second create of the name fails; gateway register, restart loads the same state
- Access keys: add, lookup, disable (lookup `None` after the cache time), remove; a removed key is not brought back
  by anything A2 does; the credential provider through a SigV4-signed HTTP request (Netty adapter) end to end
- `BucketConformance` from the testkit against `AspenBackend`, a fresh Aspen system per test where the suite needs it
- DeleteBucket: refuses `BucketNotEmpty` with a test-inserted live entry and returns the bucket to `live`; succeeds
  on an empty bucket and on one holding only tombstones; a gateway restarted after the mark finishes the deletion
  from its executor; the guard fails `OperationAborted` while `deleting`, and a guarded test write committed before
  the mark makes the deletion refuse
- `EntryRootManager`: enough inserts into a bucket's index tree to split the root several tiers deep and joins back
  down, with the finalization actions on the hosts; the record's root field follows; a bucket deleted with a
  finalization action pending leaves no action retrying forever, and a bucket recreated under the same name before
  that action runs is left untouched by it (owner id)
- `PinAudit` over every write path; the `AmoebaS3TypeProvider` is found by `ServiceLoader` and lists
  `EntryRootManager` with its fixed UUID (amoebas3's is the first `AspenTypeProvider` among Aspen's applications)
- Retry recognition: drive each write path's retry closure with `mayHaveCommitted` after its attempt committed
  (directly, where the fixtures cannot produce `TransactionOutcomeUnknown`)

## Left to the builder

- Class and package names, protobuf layouts, fixed key values in the service root and state objects
- How the conformance suite is wired (shared or per-test system)
- The access key id and secret alphabet details (AWS style)

## Carried to later chunks

Constraints A2's code relies on, or leaves open, that later chunks must keep:

- **Mapping HostEntryGone on write paths (A3+).** *Done in A3 (see its design).*
  A write into a bucket tree that fails `HostEntryGone` maps it after
  a settled re-read of the bucket's record: no record -> `NoSuchBucket`, a record whose state is `deleting` ->
  `OperationAborted`. `AspenBackend.toS3Error`'s direct `HostEntryGone` -> `OperationAborted` is a fallback only
- **Two roots of one registry leaf in one transaction.** One transaction cannot update two roots held in the same
  registry leaf (e.g. a bucket's index and uploads roots, both in its record): the second `stageRoot` fails
  `MultipleDataUpdatesToObject`, on every retry
- **FreeBucket due times.** The cleanup-queue drainer must honour an entry's due time. `BucketDeletionTask` queues
  FreeBucket `FreeBucketDelay` (60 s) after the record's removal, past any settled read in flight (deadline 10 s)
  that may still read the bucket's state object or trees (`prepareGuardLive` reads the record, then the state object);
  a drainer that frees early breaks that
- **The test helper `guardedWrite`.** `BucketDeletionSuite.guardedWrite` declares its transaction `replaySafe`, which
  holds only for the test's never-deleted keys. Real write paths must not copy it: they carry their own pin
- **DeleteBucket has no time bound yet.** *Done in A3 (see its design).*
  A failing step of `BucketDeletionTask` retries forever, and the inspect
  step's emptiness scan runs under a single 10 s read deadline however large the index is. A3 must bound how long
  the request waits for the task, and the scan
- **TKVL scans swallow callback failures.** Aspen's `TieredKeyValueList.foreach` (and its range and fold variants)
  logs a callback that throws or returns a failed future and carries on with the next key; only a failed read fails
  the walk. A scan must not parse or validate inside its callback and expect a throw to fail the call: collect the
  raw values and decide after the walk (as `BucketRegistry.list` does), or record the outcome in a variable the
  callback sets (as `BucketDeletionTask`'s emptiness scan does, counting an unparsable value as an entry)
