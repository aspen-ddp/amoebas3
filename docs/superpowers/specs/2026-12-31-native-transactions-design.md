# Native transactions

Date: 2026-12-31. Status: approved.

"L" is `../async-s3-server`, "Q" is `../aspen-sqlite`, "A" is this repository. "Decided" marks what the user decided,
"shown" what was proposed to the user, who did not object, "my call" a choice made while writing this, open to
correction.

## Intent

A Scala application on Aspen can change S3 objects in the same Aspen transaction as its own data: update an aspen-sqlite
database, log a system event and put an object, all stored or none. Today aspen-sqlite's README has to recommend a
durable task that uploads after the commit. The HTTP interface cannot do better, as a request is a transaction of its
own.

The application is a gateway of the service: it has the same cleanup, durable tasks and liveness as `serve`, and every
S3 change it makes passes the same checks as a request signed by its access key.

## Goals

- Puts, deletes and copies, several in one transaction, over any keys and buckets (decided)
- The access, versioning, Object Lock, ACL, tag, condition and size rules of HTTP, by the same code
- Works in any Aspen transaction, whoever creates and commits it: aspen-sqlite's, or the application's own
- More kinds of change can be added without changing the API or the combining step's shape (decided)
- HTTP requests behave and cost as they do now

## Non-goals

- Content over one segment (decided: large files are left out). So no staging ahead of the transaction. See "Later"
- Changing tags, ACLs, retention or holds of existing objects; completing uploads; creating buckets. See "Later"
- Deleting buckets and changing their settings: administration, for which there is HTTP
- Changes that see each other: a copy of an object put by the same transaction is refused (shown)
- Moving HTTP's own writes to the new step (approach 2)
- Protection from the application itself. It has Aspen access, so the access key bounds what it does through this API,
  not what it could do past it

## Anti-goals

- Part of a transaction's S3 changes committed, or the application's changes without them
- A second set of rules that drifts from HTTP's
- A version destroyed that `VersionPlan` would keep

## Approaches

1. **A combining step beside the HTTP code (decided).** It checks, reads and plans all changes, then stages them
   together. It shares the rules with HTTP, whose retry code stays as it is. The price is a second caller of the rules
2. **One engine for both.** One path to maintain, but tested retry and recognition code is rewritten before anything new
   works
3. **amoebas3 owns the transaction and calls the application.** Ruled out: aspen-sqlite creates its transaction too, so
   the two could not be combined

## What the application writes

```scala
val process = Await.result(GatewayProcess.start(client, options, exit), 1.minute)   // at start-up
val s3 = process.as(accessKeyId)

db.transact: (conn, tx) =>
  given Transaction = tx
  given ExecutionContext = db.sqlContext
  for
    results <- s3.prepare(
      Put("contracts", "42/signed.pdf", pdf, tags = signedTags),
      Move("drafts" -> "42.pdf", "archive" -> "42.pdf"),
      Require("contracts", "42/terms.pdf", Requirement.Matches(etag)))
    _ <- client.prepareSystemEventLogEntry(event)
  yield
    updateContractRow(conn, results.head)                    // the new object's ETag and version id
```

Names are my call. Everything public is in a new package, `transact`; the rest stays `private[amoebas3]`.

### The changes

| Change | Options | Needs the right to |
|---|---|---|
| `Put(bucket, key, bytes)` | condition, metadata, tags, ACL, lock | what a PutObject needs |
| `Copy(from, to)` | source version, condition, new metadata or tags, ACL, lock | what a CopyObject needs |
| `Delete(bucket, key)` | version, condition, governance bypass | what a DeleteObject needs |
| `Move(from, to)` | those of `Copy`, but no source version | both: it is a `Copy` and a `Delete` of the source |
| `Require(bucket, key, requirement)` | `Exists`, `Absent`, `Matches(etag)`, `Version(id)` | what a HeadObject needs |

- `Require` changes nothing. The transaction commits only if the current object is still as it was judged (shown).
  `Absent` holds over a delete marker, and needs the right to list, as HTTP refuses to say that a key is missing
  without it. `Version` means that this version is the current one
- A `Move` in a bucket that keeps versions leaves a delete marker over the source, whose versions stay. Without
  versioning the source is gone
- A copy's source may be of up to 5 GiB, CopyObject's own limit, however many segments it has. `Copy` onto itself is allowed only where CopyObject allows it

### Rules of `prepare`

- **Once per transaction**, with up to 100 changes (`BulkDelete.MaxBatch`; my call). The cleanup queue and each tree can
  be updated only once in a transaction. A second call aborts it with IllegalStateException, also from another session
  of the same gateway
- **The commit must start within a minute** of `prepare` (my call). After that a timer aborts the transaction, with a
  failure that says so. See "Between `prepare` and the commit"
- **A key is written by one change at most** (shown); a `Move` writes two keys. Else InvalidRequest. A key that is
  written may also be the source of copies and have a `Require`. A copy takes the object as it was before, so it must
  come before the change that writes its source: `Copy(doc, old)` and then `Put(doc)` keeps the old content, while a
  copy after the write is InvalidRequest, unless it names a version (my call, made for the plan)
- **Every change is judged on the objects as they were before the transaction** (shown), and each key is read once, so
  all that is said of it goes by one state
- **All or nothing**: if any change is refused, `prepare` aborts the transaction and then fails. An application that
  swallows the failure cannot commit the rest
- The bytes given must not be modified until the transaction ended
- It answers one result per change, in order: an `ObjectInfo` without its expiration, a `DeleteResult`, or what a
  `Require` found. They hold only once the transaction committed. Each run of a block gives new version ids

### Failures

| Failure of `prepare` | Meaning | Run the block again? |
|---|---|---|
| `ChangeRefused(index, change, error: S3Error)` | A rule refuses it: access, condition, lock, size, no such source | No |
| `S3Conflict(cause)` | Something changed between two reads, as an abort at commit would tell | Yes |
| Anything else | A read timed out, damage, misuse | No |

HTTP retries on the same failures as `S3Conflict` stands for: `KeyNotAtRevision`, `KeyNotAbsent`, `KeyAlreadyExists`,
`InitialNodeAlreadyExists`, `StaleWritePath`, `StaleRecord`, and guards that contradict each other after a stale read.

A commit that aborts means a conflict too, which whoever commits retries. **After an unknown outcome** nothing here
runs again by itself, as a put might be made twice. The S3 changes and the application's are stored together or not at
all, so a record of the application's that the transaction writes, under an id chosen before, proves that it committed
(aspen-sqlite's head remembers its last 64 commits). That there is none proves nothing, as the transaction may still
commit: a rerun must write the same record and require that it is absent, so that one of the two commits at most. In an
aspen-sqlite database what is found is final once a later commit to it succeeded. `run` has no such record; where a
repeat matters, `transact` with one is used. This API has no recognition of its own (my call).

### Without aspen-sqlite

`s3.transact(body: Transaction => Future[T])` (my call) runs `body` in a new transaction and commits it. It runs again
after an abort or `S3Conflict`, for up to 10 s, and after nothing else: Aspen's `transactUntilSuccessful` would repeat
a refusal for ever, and rerun after an unknown outcome.

`s3.run(changes*)` (my call, made for the plan) does the same for a transaction of S3 changes alone. If they write
nothing, as a delete of a missing key, there is nothing for a replay to repeat, so it marks the transaction
`replaySafe`. Only it can know that: in `transact` such a transaction, without a pin of the application's, is refused
by Aspen (`UnpinnedTransaction`).

### Reads

`s3.get`, `head`, `list` and `listVersions` are ordinary requests of the key's account, outside the transaction (shown).
A block that decides something by one adds a `Require`.

## The access key

- `as(accessKeyId)` takes the id alone (my call). The secret would prove nothing: the process can read every secret of
  the service. An id must therefore come from the application's configuration, never from its users
- The key is looked up through `AspenCredentialProvider` at each `prepare` and each read, so one that was disabled or
  removed stops working within `credentialCacheTtl` (10 s), as over HTTP. That is then InvalidAccessKeyId
- An application may hold sessions for several keys
- Each `prepare` makes new `AccessCheck`s. Every bucket is checked on the record that the transaction goes by

## The process

`GatewayProcess` is `Serve.start` without its listener: it resolves the name, starts the gateway, takes the liveness
stamp and, once settled, starts the background work, the `Caretaker` and the `LifecycleScheduler`. `Serve` becomes that
plus the listener. An application may ask for the listener too, and then serves S3 from the same process (my call).

- Each running process needs a gateway name of its own. Two with one name are refused, as today
- If the stamp is lost the process must end: `exit` defaults to `Serve.halt`. An application that gives its own must end
  the process in it
- Work left behind by a process that died is finished by the service's other gateways, or by its own next start

## How `prepare` works

1. Validate every change without a read: names, key length, metadata and tag sizes, retention dates, the number of
   changes, keys written twice, copies of what is written here
2. Guard each written bucket live, once (`prepareGuardLive`), with a check that applies those of all its changes. A
   bucket that is only read from is read and checked (`BucketRegistry.get`), but one with an `Absent` is guarded live
   too: else it could be deleted and created again, and the key put into the new one, before the commit
3. Read each key once, settled, and what its plan needs (`VersionReads`); of copy sources, the segment or root object
4. Judge conditions and `Require`s on that state, and have `VersionPlan` plan every write and delete. Locks, stale
   records and room in the index are judged as `VersionStore` does it
5. Stage, once per object:
   - new segments for puts of over 4 KiB, and for copies of one-segment sources
   - per bucket, one update of the index and one of the versions tree (`VersionStore.stage` takes many plans)
   - per root object copied, one change of its count, by the number of copies
   - shared guards of what was judged but is not written: copy sources, `Require`d keys, and the keys of deletes that
     find nothing to delete
   - a shared guard of the lifecycle rules' key of each written bucket (below)
   - one `prepareQueueAll` of all cleanups

**Copy sources are always guarded** (my call). HTTP does not guard one whose bytes it copies, but here the application
may record the copy beside other data, so it must be of the object as it is at the commit. A source deleted or
overwritten by the same transaction needs no guard: that write requires its revision.

**A delete that finds nothing is guarded too** (my call), for the same reason: the application may record that the
object is gone, so an object put before the commit must make it abort. Its answer is what HTTP's would be.

**The move of a large object** adds a reference by the copy, and queues the drop of the old one by the delete. The count
is changed once, by the copy; the drop is the cleanup's, later.

**The pin.** Aspen refuses a transaction that a replay could apply twice. A write over an existing key is a pin. For a
put at an absent key, `prepare` marks the transaction `replaySafe`, as PUT does. That holds for the application's part
too: the key stays present, or a tombstone, until the replay window has closed, so a replay of the whole fails. A
`prepare` that writes nothing, as it only requires or finds nothing to delete, marks nothing, and the application's part
must have a pin. aspen-sqlite's always has. A delete marker put at an absent key is a write as a put is, and is marked.

**First nodes** (found while building it). The first entry of a bucket's tree also writes the tree's root into the
bucket's record, and the records of two buckets may be in one node, which a transaction updates once. So if one
transaction would make the first nodes of several trees, `prepare` gives all but one of them an empty node beforehand,
each in a small transaction of its own, once nothing is refused any more. S3 shows nothing of it, and it stays if the
application's transaction aborts. In a bucket whose tree has no node yet, "nothing is there" is guarded by the bucket's
record, so until the first object any change of the record, a grant too, makes such a transaction run again.

**Size.** Aspen allows 32 MiB per store and transaction. An erasure-coded data pool gives each store a part of every
segment, a replicated one all of it. A transaction over that fails as it is committed (`TransactionSizeLimitExceeded`,
or aspen-sqlite's `CommitTooLarge`). A put over the bucket's segment size is EntityTooLarge.

### Between `prepare` and the commit

Over HTTP that is a moment. Here the application decides, so what `prepare` went by could be long out of date:

- **Versioning.** A plan for a bucket without versioning destroys what it replaces. PutBucketVersioning does not touch
  what content writes guard, but it does write the lifecycle rules' key anew, for just this reason: lifecycle runs guard
  it. `prepare` does so too, at the revision read before the bucket's record is read. A change of versioning or of
  lifecycle rules then aborts the transaction, a conflict. Other content writes do not collide with it. A bucket whose
  settings object is lost or cannot be read fails `prepare`, as it could not be guarded (my call); HTTP still serves it
- **Object Lock settings** are held the same way: turning Object Lock on, or changing the default retention, writes that
  key anew too. Else a version could be stored without the retention that was in force by then, and without the room
  for a lock
- **Access, policy and ACL settings** are judged at `prepare`, and changes made after it do not stop the commit, as HTTP
  lets a request that passed finish (my call). So a revoked grant can still be used for a minute
- **Locks of versions** are in their entries, whose revision the transaction requires
- **Times** are those of `prepare`: last-modified, retention dates, and when cleanup is due. The due times of freed data
  get the minute added, so that no reader loses any of `dataGracePeriod`

### Room for more kinds

Inside, each kind of change says which keys and buckets it reads, and then, from what was read, what it contributes:
writes and removals per tree, guards, count changes, cleanups, and its result. The staging merges contributions and
knows no kinds. A later kind may contribute to a tree that none does today.

## Changes in the other repositories

**L.** The rules between a request's headers and `StorageBackend` are partly private to its `s3` package: the check of a
write with its ACL and lock, the judging of a read by the object's ACL, the right to a source's tags, and the limits of
keys, metadata and retention dates. L gets a public way to build and judge these requests from values and a requester
instead of headers. The HTTP operations use the same functions, so there is one set of rules. It also computes a
body's digests from bytes in memory: MD5 for the ETag and CRC64NVME, as for a PUT without a checksum.

**Q.** A block's own failure never makes `transact` run it again, so an `S3Conflict` would end the call. `SqliteOptions`
gets `isConflict: Throwable => Boolean`, false by default (my call). A block failing with what it accepts counts as
`RequirementFailed`, and is run again within `retryTimeout`. The application sets it to `S3Conflict.matches`. It holds
for `transact` over one database and over several. Neither library learns of the other. `docs/Design.md` is updated.

Neither needs a stored format changed, and nor does A.

## Testing

- **The same rules as HTTP**: a test backend whose puts, copies and deletes each go through the step behind `s3.run`
  as one change, everything else and larger bodies through `AspenBackend`, passes L's `StorageBackendConformance`
- Several changes: neighbouring keys of one leaf, several buckets, each versioning state, several copies of one root
  object, moves within and between buckets, moves of every size, a leaf that splits
- All or nothing: each kind of refusal beside the application's own write, with the failure swallowed too
- Races between `prepare` and commit, each of which must abort it: another write of each key read or written, a put
  where a delete found nothing, a lock put on, versioning turned on or suspended, a DeleteBucket. A revoked grant must
  not. A commit after the minute fails. Unknown outcomes and `LaggingStores`. `PinAudit` over all of it
- Access: another account's bucket, each grant, a key disabled, a public ACL and tags without the right
- No leaks: once the queue is drained, no object is left that nothing names
- Q: reruns, `retryTimeout`, and the default
- Real hosts: `scripts/native.sh` runs a small test application on `scripts/cluster.sh`, which moves and puts objects
  and updates an aspen-sqlite database in one transaction, is killed at random and started again. Every row must then
  match its object, both ways. aspen-sqlite is a dependency of that test only

## Order of work

1. L: requests from values
2. A: `GatewayProcess`
3. A: `prepare` with `Put`, `Delete` and `Require`
4. A: `Copy` and `Move`
5. A: `s3.transact`, the reads, and the conformance suite over them
6. Q: `isConflict`
7. The validation script, `README.md`, a guide to using the API, both `CLAUDE.md` files and aspen-sqlite's README

## Later

- Larger content, stored ahead by `Staging`'s steps and published by the transaction: a second kind of content for
  `Put`. It must outlive reruns of the block, and be freed only once the outcome is known
- Changing tags, holds, retention and ACLs; completing a multipart upload; creating a bucket
- Several versions of one key deleted by one transaction

## Left to the builder

- Names, file layout and the exact signatures, with the example above as the guide
- How a second `prepare` in a transaction is noticed
- How far `VersionStore`, `ObjectCopy` and `VersionRemovals` are split so that both callers share them, without changing
  what HTTP requests read and write
