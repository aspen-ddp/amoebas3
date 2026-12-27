# Take-over of Dead Gateways Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** When a gateway goes down, another one runs its background work until it returns, and an administrator can retire a gateway for good.

**Architecture:** Every serving gateway watches the others' liveness stamps. When one stands still, a survivor takes that stamp, marked as a caretaker's, and starts the dead gateway's tasks, drainer, sweep and repacker in its own process. A returning gateway takes a marked stamp back at once. `gateway-remove` takes the stamp the same way, checks that no work is left, and deletes the gateway.

**Tech Stack:** Scala 3, sbt, ScalaTest, ScalaPB, Aspen; bash, Python with boto3 (through uv).

**Spec:** `docs/superpowers/specs/2026-12-27-gateway-caretaking-design.md`

## Global Constraints

- Work on `main` in both repositories, and never push. End commits with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- `../aspen` changes only in Task 1, and `../async-s3-server` not at all. Run `sbt publishLocal` in `../aspen` after Task 1
- Every transaction has a pin, or a `replaySafe` with its argument, and updates each object at most once. New suites run their operations under `audited`
- A transaction cannot guard a key of an object and also change that object's refcount
- `takeOverAfter` defaults to 1 minute. A gateway is dead when its stamp stays at one revision for `max(takeOverAfter, 3 × the interval it records)`, by the watcher's monotonic clock and never by `written_millis`
- A look runs every `takeOverAfter / 4`, with ±10% jitter, and takes over at most one gateway
- The settle period stays `3 × max(own interval, replaced stamp's interval)`
- Trouble with a caretaken gateway never ends the caretaker's process
- Formats change in place, with no migration. No type's UUID changes
- Code follows `CLAUDE.md`: quiet syntax, indented if/then/else, lines up to 120, scaladoc stating the contract
- `sbt test` passes at the end of every task. `Backlog.txt` lists the tests that fail now and then
- Paths: `A` = `src/main/scala/io/github/aspen_ddp/amoebas3`, `AT` = the same under `src/test`, `P` = `../aspen/src/main/scala/io/github/aspen_ddp/aspen`

## Review Focus

1. One gateway's state object is damaged or unreadable: the others are still watched and taken over (Task 5)
2. Aspen is unavailable for longer than `takeOverAfter`, then returns: no live gateway is taken over because its reads failed meanwhile (Task 5)
3. A gateway is removed between a look and the take-over: it is not registered again (Tasks 3 and 5)
4. `gateway-remove` with an unknown name, or on a service's only gateway while work is left: a message that says what to do (Task 7)
5. `gateway-remove` is interrupted after it took the stamp, then run again: the second run succeeds (Task 7)

---

### Task 1: Aspen can unregister an id

**Files:** modify `P/client/registries/{Registry,NamespacedUUIDRegistry}.scala`, `P/client/AspenClient.scala`, `P/client/internal/BaseAspenClient.scala`, `P/client/CLAUDE.md` ("Name registries"); test `NamespacedUUIDRegistrySuite.scala` in Aspen's tests

**Produces:**
- `AspenClient.prepareUnregisterId(namespace: String, name: String, objectId: UUID)(using tx: Transaction): Future[Unit]`
- It fails `NoSuchElementException` if the name is not registered, and `Registry.OtherRegistration(key, existing)` if it names another id. Neither stages anything
- `Registry.prepareUnregister(key: Key, value: Value)(using Transaction): Future[Unit]`: a settled read, then `prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> revision))`, which is the pin

- [ ] **Step 1: Write the failing tests**

```scala
atest("prepareUnregister removes the name, which can then be registered to another id")
atest("prepareUnregister of a name registered to another id fails and leaves it")   // Registry.OtherRegistration
atest("prepareUnregister of an unknown name fails NoSuchElementException")
atest("prepareUnregister pins the node it deletes from")                            // as the registerObject pin test
```

- [ ] **Step 2:** In `../aspen`, run `sbt 'testOnly *NamespacedUUIDRegistrySuite'`. Expected: does not compile
- [ ] **Step 3:** Implement the calls above
- [ ] **Step 4:** Run the suite again (PASS), then Aspen's `sbt test` (PASS), then `sbt publishLocal`
- [ ] **Step 5:** Commit in `../aspen`: "Name registries: unregister an id"

### Task 2: The stamp names a caretaker, and Liveness can hold it as one

**Files:** modify `src/main/protobuf/amoebas3.proto`, `A/gateway/{Liveness,Gateway}.scala`, `A/cmdline/Serve.scala`, `A/bench/BenchGateways.scala`; test `AT/gateway/{LivenessSuite,StampFixtures}.scala`

**Produces:**
- Proto: `GatewayStamp` gains `bytes caretaker = 4;` (16 UUID bytes of the gateway whose process looks after this one; empty in the gateway's own stamp)
- `enum StampRole { case Own(force: Boolean); case Caretaker(by: UUID, over: Option[ObjectRevision]) }` in `Liveness.scala`. It replaces the constructor's `force`: `Liveness(gateway, role, exit, clock)`
- `Liveness.caretakerOf(stamp: GatewayStamp): Option[UUID]`
- `case class GatewayRemoved(id: UUID)` and `case class StampMoved(id: UUID)`, both exceptions
- `StampFixtures.foreignStamp(gateway, interval, caretaker: Option[UUID] = None)`

**Behaviour:**
- `Own(false)`: a stamp found marked, before the watch or at its end, is taken at once. If the first write fails and the stamp is marked, it is tried again over the new revision; if it is unmarked, the start is refused as today
- `Caretaker`: no watch. The first stamp requires `over`; if the stamp has moved, `start` fails `StampMoved` and calls no `exit`. A stamp lost later calls `exit`, which the owner makes stop only that gateway. It counts as `caretaker.exit`, not `stamp.exit`
- Every first stamp also guards `Gateway.IdKey` at the revision just read (`tx.guardKeys` with `SharedKeyGuard.Item.Present`). If the key is absent, or the state object is proven deleted, `start` fails `GatewayRemoved`; `Own` calls `exit` first, with a message saying that the gateway was removed

- [ ] **Step 1: Write the failing tests** in `LivenessSuite`

```scala
atest("a start over a caretaker's stamp takes it at once, and settles three intervals later")
  // interval 400 ms: startedIn should be < 800L; the stored stamp has no caretaker; exits.calls 0
atest("a caretaker's stamp written during the watch is taken, not refused")
atest("a caretaker that stamps between the read and the first stamp does not refuse the start")
atest("of two starts over a caretaker's stamp one runs and the other is refused")          // GatewayRunning
atest("a caretaker stamps at once with its id, and its exit is called when the gateway returns")
atest("a caretaker whose stamp moved before its first stamp fails StampMoved without exit")
atest("a caretaker whose stamps cannot commit exits after two intervals")
atest("a first stamp over a state object without its id fails GatewayRemoved, also with --force")
  // both: exits.calls 1, and no stamp key is written
atest("a first stamp over a deleted state object fails GatewayRemoved")
```

- [ ] **Step 2:** Run `sbt 'testOnly *LivenessSuite'`. Expected: does not compile
- [ ] **Step 3:** Implement. The callers pass `StampRole.Own(options.force)` and `StampRole.Own(force = true)`; `Serve.watch` treats `GatewayRemoved` as it does `GatewayRunning`, since `exit` was already called
- [ ] **Step 4:** Run `sbt 'testOnly *LivenessSuite *ServeSuite *BenchSuite'`. Expected: PASS
- [ ] **Step 5:** Commit: "Liveness: a stamp may be a caretaker's, and a removed gateway cannot stamp"

### Task 3: One start of background work, late tasks included, and a load that never registers

**Files:** create `A/gateway/BackgroundWork.scala`; modify `A/gateway/{Gateway,GatewayConfig}.scala`, `A/cmdline/{Serve,Main}.scala`; test `AT/gateway/GatewaySuite.scala`, `AT/cmdline/{ServeSuite,MainSuite}.scala`

**Produces:**
- `GatewayConfig.takeOverAfter: FiniteDuration = 1.minute`, and `serve --take-over-after <duration>` through `durationOption`
- `BackgroundWork.start(gateway: Gateway, buckets: BucketRegistry): Unit`: `resumeTasks()`, then `executor.takeOverTasksEvery(gateway.config.takeOverAfter)`, `CleanupDrainer.start` and `Repacker.start`. It replaces `Serve.startBackground`
- `Gateway.start(..., register: Boolean = true)`: with `false`, an id the registry does not hold fails `GatewayRemoved(id)` and writes nothing

- [ ] **Step 1: Write the failing tests**

```scala
// GatewaySuite
atest("a start that may not register fails GatewayRemoved for an unknown id, and registers nothing")
// ServeSuite
atest("a bucket deletion enrolled by a slow process after this one loaded the gateway is finished")
  // enrolled through OtherProcess.of(...) after serve returned, that process stopped before its first step;
  // takeOverAfter = 500.millis; the bucket's record is gone within 20 s
// MainSuite: extend the flags and defaults tests
  // --take-over-after 30s gives takeOverAfter = 30.seconds; the default is 1.minute; 0s is refused
```

- [ ] **Step 2:** Run `sbt 'testOnly *GatewaySuite *ServeSuite *MainSuite'`. Expected: does not compile
- [ ] **Step 3:** Implement
- [ ] **Step 4:** Run the same suites. Expected: PASS
- [ ] **Step 5:** Commit: "Background work starts in one place, and finds tasks enrolled late"

### Task 4: DeleteBucket's mark requires a registered gateway

**Files:** modify `A/gateway/Gateway.scala`, `A/bucket/BucketRegistry.scala`, `A/S3Errors.scala`; test the suite covering `BucketRegistry.delete`

**Produces:** `Gateway.prepareGuardRegistered()(using Transaction): Future[Unit]`: a settled read of the state object, then a guard of `IdKey` at that revision. It fails `GatewayRemoved(id)` if the key is absent or the object is proven deleted. `S3Errors` maps `GatewayRemoved` to `ServiceUnavailable`

- [ ] **Step 1: Write the failing test**

```scala
atest("a DeleteBucket through a removed gateway answers ServiceUnavailable and leaves the bucket live")
  // IdKey deleted from the state object first; it fails within 5 s, so it is not retried;
  // a PUT into the bucket through another gateway then succeeds
```

- [ ] **Step 2:** Run it. Expected: FAIL, as the bucket is marked deleting
- [ ] **Step 3:** Call it in `delete`'s marking transaction, beside `BucketDeletionTask.prepare`, on every attempt
- [ ] **Step 4:** Run `sbt 'testOnly *bucket*'`. Expected: PASS
- [ ] **Step 5:** Commit: "DeleteBucket: a removed gateway cannot mark a bucket"

### Task 5: The caretaker

**Files:** create `A/gateway/Caretaker.scala`; modify `A/gateway/Gateway.scala` (`registeredGateways` becomes `private[gateway]`), `A/cmdline/Serve.scala`; test create `AT/gateway/CaretakerSuite.scala`

**Consumes:** `StampRole.Caretaker`, `StampMoved`, `GatewayRemoved`, `Gateway.start(register = false)`, `BackgroundWork.start`

**Produces:**
- `final class Caretaker(gateway: Gateway, background: (Gateway, BucketRegistry) => Unit = BackgroundWork.start, clock: () => Long = () => System.nanoTime() / 1000000)`
- `look(): Future[Option[UUID]]`: the gateway whose take-over this look began, if any
- `caretaken: Map[UUID, Gateway]`, those being taken over included
- `Caretaker.start(gateway): Caretaker`, whose loop runs until the gateway stops. `Serve` calls it right after `BackgroundWork.start`, in the settled callback

**Behaviour:**
- Remembered per gateway: the stamp's revision (or its absence) and when it was first seen. A failed read, or a stamp that does not parse, is logged and leaves both as they were
- Taking over: `Gateway.start` with `gateway.config.copy(gatewayId = id, gatewayName = None)`, `resume = false`, `register = false`; then `Liveness` as `Caretaker(gateway.id, seen)`; `background` once settled
- The caretaken gateway's `exit` stops that gateway and drops it from `caretaken`. `StampMoved` and `GatewayRemoved` do the same, logged at info. Any other failure also backs off, from `CleanupDrainer.FirstBackoff` doubling to `MaxBackoff`
- `gateway.onStop` stops the loop and every caretaken gateway

- [ ] **Step 1: Write the failing tests** (stamp interval 200 ms, `takeOverAfter` 1 s; the fake `clock` where timing is the point)

```scala
atest("a gateway that stamps is never taken over")
atest("a still stamp is taken over after takeOverAfter, and not before")
atest("a stamp that records a long interval is given three of them")
atest("a gateway that never stamped is taken over")
atest("a dead gateway's queue, abandoned upload, bucket deletion and waiting rewrite are finished")
atest("of two caretakers one takes a dead gateway; a look takes over one of two dead gateways")
atest("a slow gateway's running upload fails Retired and its late queue entry is handled")
atest("a commit racing the caretaker's sweep either commits or is retired, never both")
atest("a caretaker that dies leaves both gateways to a third")
atest("a caretaker that loses the stamp stops that gateway only, and can take it over again later")
atest("a gateway with a damaged state object does not keep another from being taken over")   // Review Focus 1
atest("reads that fail for longer than takeOverAfter do not make a live gateway dead")      // Review Focus 2
atest("a gateway removed between the look and the take-over is not registered again")       // Review Focus 3
```

- [ ] **Step 2:** Run `sbt 'testOnly *CaretakerSuite'`. Expected: does not compile
- [ ] **Step 3:** Implement
- [ ] **Step 4:** Add to `ServeSuite`: `atest("a gateway restarted under caretaking serves, without --force, and gets its work back")`. The caretaker's `caretaken` becomes empty, the restarted process's `exit` is never called, and an entry queued afterwards is drained by it
- [ ] **Step 5:** Run `sbt 'testOnly *CaretakerSuite *ServeSuite'` three times. Expected: PASS each time
- [ ] **Step 6:** Commit: "Gateways look after those that are down"

### Task 6: gateway-list shows the caretaker

**Files:** modify `A/gateway/Gateway.scala` (`GatewaySummary`, `describe`), `A/cmdline/Admin.scala`; test `AT/cmdline/AdminSuite.scala`

**Produces:** `GatewaySummary.caretaker: Option[String]`, after `stampAgeMillis`: the caretaker's name, or its id if it has none. A line reads `name id age caretaker queue waiting`, with `-` for no caretaker

- [ ] **Step 1:** Change the existing `listGateways` test to expect `s"- $unnamedId never - 0 0"` and `s"gw-a $namedId \\d+s - 2 3"`. Add one gateway stamped by caretaker `gw-a` (shows `gw-a`) and one stamped by an unregistered id (shows the id)
- [ ] **Step 2:** Run `sbt 'testOnly *AdminSuite'`. Expected: FAIL
- [ ] **Step 3:** Implement, and run it again. Expected: PASS
- [ ] **Step 4:** Commit: "gateway-list: who looks after a gateway"

### Task 7: gateway-remove

**Files:** create `A/gateway/GatewayRemoval.scala`; modify `A/cmdline/{Admin,Main,AmoebaS3Args}.scala`; test create `AT/gateway/GatewayRemovalSuite.scala`, modify `AT/cmdline/{AdminSuite,MainSuite}.scala`

**Consumes:** `prepareUnregisterId` (Task 1), `StampRole.Caretaker` (Task 2), `Gateway.start(register = false)` (Task 3)

**Produces:**
- `final case class GatewayWork(queued: Long, inFlight: Long, waiting: Long, tasks: Long)` with `isEmpty`
- `case class GatewayHasWork(id: UUID, work: GatewayWork)`, `NoSuchGateway(nameOrId: String)` and `GatewayReturned(id: UUID)`: exceptions whose messages can be printed
- `GatewayRemoval(service: Service, id: UUID, stampInterval: FiniteDuration = 5.seconds).run(): Future[Unit]`
- `Admin.removeGateway(client, service, gateway): Future[String]`, answering `Removed gateway <name or id>`
- Command `gateway-remove <service> <gateway>`, after `gateway-list`; in `Main.Changes` with `gateway-list`, and in `Main.Unlimited`

**Steps of `run`:**
1. Count the work by settled walks, a task being pending if its object holds `SimpleTaskExecutor.TaskTypeKey`. Any left: `GatewayHasWork`, whose message gives the four counts and says that a running gateway of the service will finish them, within about three data grace periods after a multipart upload
2. Read the stamp. Unmarked: wait `2 × max(own, recorded interval)` and read again; moved and still unmarked: `GatewayRunning`
3. `Gateway.start(resume = false, register = false)`, then `Liveness` as `Caretaker(random id, seen)`; wait until settled, starting no background work; then `gateway.stop()`
4. One transaction, retried on a collision, each attempt reading and counting anew. It requires the stamp's revision while the stamp is this process's (else `GatewayReturned`), takes `sharedLockRevision` on the executor object, and guards `Absent(TaskTypeKey)` on each task object. It deletes the registry entry at its revision, the name through `prepareUnregisterId`, and every key of the state object under its `KeyRevision`. An attempt after an unknown outcome that finds the gateway unregistered has succeeded
5. `TreeFrees.freeRecordedTree` for the three roots read in 4, then `Frees.free` of the state object, the waiting list's object, the executor object and the task objects

- [ ] **Step 1: Write the failing tests** in `GatewayRemovalSuite` (stamp interval 200 ms)

```scala
atest("an idle gateway is removed: unregistered, its name free, every object and node of it freed")
atest("the name can be served again, by a new gateway")
atest("a gateway that stamps is refused, GatewayRunning, and keeps running")
atest("a gateway under caretaking with nothing left is removed, and its caretaker stops looking after it")
atest("each kind of work refuses the removal and is counted")   // queue, in-flight tombstone, waiting, task
atest("work added while the stamp settles refuses the removal, and a caretaker takes the gateway back")
atest("a task enrolled between the count and the commit makes the removal fail GatewayHasWork")
atest("a gateway that returns before the commit wins: GatewayReturned, and it serves on")
atest("a process that loaded the gateway before its removal can neither stamp nor mark a bucket")
atest("a removal interrupted after its first stamp succeeds when run again")                // Review Focus 5
```

- [ ] **Step 2:** `AdminSuite`: by name, by id, and an unknown name failing with a one-line message that names it; with work left and no other gateway, the message says that a running gateway must finish it (Review Focus 4). `MainSuite`: twenty commands, the arguments, and `Unlimited shouldBe Set("account-remove", "gateway-remove")`
- [ ] **Step 3:** Run `sbt 'testOnly *GatewayRemovalSuite *AdminSuite *MainSuite'`. Expected: does not compile
- [ ] **Step 4:** Implement, and run them again. Expected: PASS
- [ ] **Step 5:** Commit: "gateway-remove retires a gateway"

### Task 8: Three hosts, and the documents

**Files:** create `scripts/takeover.sh`; modify `scripts/{cluster,bench,repack}.sh`, `CLAUDE.md`, `README.md`, `Todo.txt`, `Backlog.txt`, the spec's status

**Produces:** `scripts/cluster.sh gateway-start <name>` (prints its `S3_ENDPOINT`) and `gateway-kill <name>` (`kill -9`). Files are `gateway-<name>.{pid,out,hprof}`; those of `validation` keep their names. `down` kills every gateway, and `status` shows them

- [ ] **Step 1:** Extend `cluster.sh`. `bench.sh` starts its cluster with `--take-over-after 30d` added to `AMOEBAS3_SERVE_ARGS`. In `repack.sh`, check that the last column is still read correctly
- [ ] **Step 2:** Write `takeover.sh`, in the style of `repack.sh` (exit 77 without uv or boto3), with `--data-grace-period 20s --take-over-after 15s`:
  1. Start gateway `second`. Through it, run large PUTs, a multipart upload whose object is due a rewrite, deletes of large objects, and a DeleteBucket of a bucket with many tombstones; `gateway-kill second` while they run
  2. Within 5 minutes `gateway-list` shows `second` under `validation` with a queue of 0 and no rewrites waiting; the bucket answers 404; completed objects read back with the same SHA-256
  3. `gateway-start second` without `--force`: it serves, is still running after 30 s, and `gateway-list` shows no caretaker for it
  4. `gateway-remove` is refused while it runs; after `gateway-kill second`, and once its work is done, it succeeds, and `gateway-list` no longer shows it
- [ ] **Step 3:** Run `scripts/takeover.sh`, `scripts/repack.sh` and `scripts/s3-tests.sh`. Expected: each exits 0
- [ ] **Step 4:** Update the documents. `CLAUDE.md`: the `gateway`, `cmdline` and `bucket` rows, and the new script. `README.md`: caretaking, `--take-over-after`, retiring a gateway, the new `gateway-list` column, and the repack section's sentence about gateways that are gone for good. Remove item 10 from `Todo.txt` and "Failure detection of down gateways" from `Backlog.txt`; set the spec's status to implemented
- [ ] **Step 5:** Run the whole `sbt test`. Expected: PASS
- [ ] **Step 6:** Commit: "Take-over of dead gateways: validated on three hosts; docs"

---

