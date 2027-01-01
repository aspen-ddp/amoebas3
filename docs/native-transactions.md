# Native transactions

A Scala application on Aspen can change S3 objects in the same Aspen transaction as its own data: all of it is stored,
or none. This guide is for the author of such an application. It assumes that you know Aspen's transactions
([Aspen's usage guide](../../aspen/docs/UsageGuide.md)), but nothing of amoebas3's inside.

Here an [amoebasqlite](https://github.com/aspen-ddp/amoebasqlite) database, the system event log and three objects
change together:

```scala
val process = Await.result(GatewayProcess.start(client, options), 1.minute)     // at start-up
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

The signed contract is stored, the draft moved to the archive, the event logged and the row updated, but only if the
terms are still those that were signed. amoebasqlite needs one option for this, see [below](#with-amoebasqlite).

The application is a gateway of the service, and every change passes the checks that a request signed with its access
key would pass: access, versioning, Object Lock, ACLs, tags, conditions and sizes.

All names are in `io.github.aspen_ddp.amoebas3.transact`. The values they take, such as `ObjectTags`, `ObjectMetadata`,
`ObjectLock` and `WritePrecondition`, are in `io.github.aspen_ddp.asyncs3.storage`. `S3Error` is in
`io.github.aspen_ddp.asyncs3.s3`, and `ByteStream`, the body of a read, in `io.github.aspen_ddp.asyncs3.http`.
`GuideSuite` compiles the examples, but not that of making a client, nor those with amoebasqlite. A whole application
that has both, small and in use, is
[`NativeApp`](../native-test/src/main/scala/io/github/aspen_ddp/amoebas3/nativetest/NativeApp.scala), which
`scripts/native.sh` runs on real hosts and kills.

## What it takes

- amoebas3 on the class path. It is not in a public repository yet: run `sbt publishLocal` in a checkout of it, after
  the same in Aspen and async-s3-server, and depend on `"io.github.aspen-ddp" %% "amoebas3" % "0.1-SNAPSHOT"`
- An `AspenClient` made with amoebas3's types, `StaticTypeRegistry.factories`, among its `userTypeFactories`:

  ```scala
  val session = ClientSession.open(os.Path("/etc/my-app/aspen-client-config.yaml"), None)
  val (client, network, _) = ClientSession.createAspenClient(session, None, StaticTypeRegistry.factories)
  network.startIoThread(client)
  ```

  `ClientSession` is in `io.github.aspen_ddp.aspen.cmdline`, the toolkit of Aspen's own programs, and may still change.
  Aspen's usage guide says how to do without it
- Aspen hosts that load amoebas3's jar, as for `serve`: see
  [Deploying](../README.md#deploying-amoebas3s-jar-on-the-aspen-hosts). If the application has types of its own for the
  hosts, its jars go into the same version directory. amoebasqlite has none, so its jar is not needed there
- A service, an account, an access key and the buckets. `./amoebas3 service-create`, `account-create` and `key-create`
  make the first three. Buckets are created over S3, by any client

## Starting the process

```scala
val options = GatewayOptions(serviceName = "my-service", gatewayName = "contracts-1")
val started: Future[GatewayProcess] = GatewayProcess.start(client, options)
```

The process is then a gateway like one that `serve` runs, without the S3 listener. It frees the data that its changes
replace, runs bucket deletions and lifecycle rules, and looks after gateways of the service that are down.

- **Each running process needs a gateway name of its own.** The first start under a name registers it, later ones load
  it. Give a process the same name each time, rather than a new one. A second process of a name that is in use ends
  itself. `gateway-remove` retires a gateway that will not return
- `start` completes once the gateway is loaded, and changes can be made from then on. `process.liveness` completes once
  the process has taken the gateway's liveness stamp, and `process.settled` once its background work runs, which takes
  up to half a minute with the default settings. Nothing needs to wait for them
- **The process ends at once if it loses its stamp**, or cannot start its background work: by default the JVM is halted
  with exit code 3, without shutdown hooks. To do something else first, such as to log it your way, give `start` a third
  argument, `exit: String => Unit`. It must end the process: another may be running the gateway by then
- If the process dies, nothing has to be cleaned up. The work it left is finished by another gateway of the service, or
  by its own next start
- `gateway` changes settings, as the options of `serve` do: `gateway = _.copy(stampInterval = 10.seconds)`.
  `dataGracePeriod` must be the same on every gateway of a service
- With `listener = Some(ListenerOptions(port = 9000))` the process serves S3 over HTTP too. `process.port` tells the
  port

## Sessions

```scala
val s3: S3Session = process.as(config.accessKeyId)
```

Reads need a session too, so a program that only reads S3 objects this way, such as one that checks them against a
database, is also a gateway, under a name that no running process has.

A session acts as the account that the access key belongs to, with that account's rights in each bucket. One can be used
by any number of threads, and an application may have several, for several keys.

**The access key id must come from the application's configuration, never from its users.** `as` asks for no secret, as
the process could read every secret of the service anyway. Whoever chooses the id chooses the account.

The key is looked up at each use, not by `as`. So an unknown id fails only then, with `S3Error.InvalidAccessKeyId`. A
key that is disabled or removed works for up to 10 s more (`credentialCacheTtl`), as over HTTP.

This bounds what the application does through the session. It is no protection from the application itself, which has
Aspen access.

## The changes

| Change | What it does | Rights, as over HTTP |
|---|---|---|
| `Put(bucket, key, bytes)` | stores the bytes as an object | those of a PutObject |
| `Copy(from, to)` | copies an object, or the version that `versionId` names | those of a CopyObject: read the source, write the target |
| `Delete(bucket, key)` | deletes an object, or for good the version that `versionId` names | those of a DeleteObject: a version by its id only by the bucket's owner |
| `Move(from, to)` | a `Copy` and a `Delete` of the source | those of both |
| `Require(bucket, key, requirement)` | changes nothing: the transaction commits only if the current object is as required, and still the one judged | those of a HeadObject; `Absent` also needs the right to list |

`from` and `to` are a bucket and a key: `"drafts" -> "42.pdf"`.

| Option | Of | Default |
|---|---|---|
| `condition` | `Put`, `Copy`, `Move`: a `WritePrecondition` on what the target holds; `Delete`: a `DeleteCondition` | none |
| `metadata` | `Put`, `Copy`, `Move` | `Put`: none; else the source's |
| `tags` | `Put`, `Copy`, `Move` | `Put`: none; else the source's, which takes the right to read them |
| `acl` | `Put`, `Copy`, `Move` | private |
| `lock` | `Put`, `Copy`, `Move`: a retention, a legal hold or both, in a bucket with Object Lock | the bucket's default retention, if any |
| `versionId` | `Copy`, `Delete` | the current version |
| `bypassGovernance` | `Delete` with a `versionId` | false; it counts only for the bucket's owner |

`condition` and `acl` are `Option`s, and so are `metadata` and `tags` of a `Copy` or a `Move`: give `Some(...)`. Tags
are made by `ObjectTags.of(Seq("state" -> "signed"))`, which answers an `Either`, `Left` for tags that S3 does not
allow. Conditions and a lock, each in a change of its own:

```scala
def onlyIf(pdf: Array[Byte], etag: String, until: Instant): List[Change] = List(
  Put("contracts", "42/signed.pdf", pdf, condition = Some(WritePrecondition.IfNoneMatch)),   // if none is there
  Put("contracts", "42/signed.pdf", pdf, condition = Some(WritePrecondition.IfMatch(etag))), // over this one alone
  Delete("drafts", "42.pdf", condition = Some(DeleteCondition(etag = Some(etag)))),
  Put("contracts", "42/signed.pdf", pdf,
    lock = ObjectLock(retention = Some(ObjectRetention(RetentionMode.Governance, until)))))
```

ETags have no quotes, and `"*"` is any object. A `DeleteCondition` may also name `lastModified` and `size`. All that
are given must hold. A legal hold is `ObjectLock(hold = Some(LegalHold.On))`.

`Requirement` is one of:

| Requirement | Holds if | Else |
|---|---|---|
| `Exists` | there is an object | `NoSuchKey` |
| `Absent` | there is none; a delete marker is none | `PreconditionFailed` |
| `Matches(etag)` | the object has this ETag, given without quotes | `PreconditionFailed`, or `NoSuchKey` if there is none |
| `Version(id)` | the current version is an object with this id, `null` if the bucket's versioning was never set | likewise |

As over HTTP, an account that may not list the bucket gets `AccessDenied` in place of `NoSuchKey`.

Some things to know:

- In a bucket that keeps versions a `Move`, or a `Delete` without a `versionId`, puts a delete marker over the object,
  whose versions stay. (While versioning is suspended, the `null` version goes, as over HTTP.) In a bucket whose
  versioning was never set the object is gone
- **A delete that finds nothing succeeds, but holds**: if somebody puts an object there before the commit, the
  transaction aborts. So the application may record that the object is gone. It writes nothing only if the bucket's
  versioning was never set, or if the delete has a `versionId` or a `condition`. Else, in a bucket that keeps versions,
  it puts a delete marker even where there is no object, as over HTTP, and answers the marker's version id
- **The `condition` of a `Delete`** without a `versionId` is judged on the current version, and refused
  (`PreconditionFailed`) if that is a delete marker. With a `versionId` it is judged on the version named. If that is a
  delete marker, the condition is not judged at all, and the marker is deleted
- **A source is held too**: a copy is of the object as it is at the commit, else the transaction aborts
- A `Copy` or `Move` of an object with tags that the account may not read is refused with `AccessDenied`. The message
  says to send the header `x-amz-tagging-directive: REPLACE`. Here that means to give `tags = Some(...)`, which may be
  `ObjectTags.Empty`
- A `Copy` onto itself needs new `metadata`, or a `versionId`, which brings that version back. A `Move` onto itself is
  refused

### Several changes at once

**Every change is judged on the objects as they were before the transaction**, whatever the order. The changes do not
see each other. So:

- A key is written by at most one change, or the later one is refused with `InvalidRequest`. A `Move` writes two keys
- A key that is written may also have a `Require`, which is judged on the object before
- A copy takes its source as it was before, so it must come before the change that writes that source. This keeps the
  old contract and replaces it:

  ```scala
  s3.run(
    Copy("contracts" -> "42/signed.pdf", "archive" -> "42/signed-old.pdf"),
    Put("contracts", "42/signed.pdf", pdf))
  ```

  The other way round it is refused with `InvalidRequest`, unless the copy names a version

### Limits

| | |
|---|---|
| Changes in one transaction | 1 to 100 |
| Size of a `Put` | one segment of the bucket: 8 MiB, or less if its data pool holds only smaller objects. More is `EntityTooLarge`; upload it over HTTP |
| Size of a copy's source | 5 GiB, as for CopyObject |
| Size of the transaction | Aspen's: 32 MiB for each store. More fails at the commit, with `TransactionSizeLimitExceeded` |

The data of puts counts for the last limit, and so does that of copied sources of one segment, as the copy gets a
segment of its own. An erasure-coded pool gives each store a part of a segment, a replicated one all of it: there four
puts of 8 MiB are too many. A larger source shares its data with its copy, and counts for next to nothing.

**Memory**: the bytes of puts and of one-segment sources are held until the transaction ended. The sources are read at
once, up to 100 of them, which is 800 MiB if each has 8 MiB, before the commit finds the transaction too large. The
bytes given to a `Put` are not copied: do not modify them until the transaction ended.

## `prepare`: changes in a transaction of yours

`s3.prepare(changes*)` judges the changes and adds them to the transaction that is given, whoever made it. They are
stored when that commits. It answers one result for each change, in order:

| Change | `ChangeResult` |
|---|---|
| `Put`, `Copy` | `Written(info)`: the new object's ETag, size, version id, ... |
| `Delete` | `Deleted(result)`: the id of the version removed or of the delete marker put, if any |
| `Move` | `Moved(info, source)`: both |
| `Require` | `Found(info)`: the object, as far as the account may see it; `None` for `Absent` |

A version id is `None` while the bucket's versioning was never set. The results hold only once the transaction
committed, and another run of the block gives new version ids. They do not say when an object expires
(`info.expiration`), even if a lifecycle rule names it.

```scala
results.head match
  case ChangeResult.Written(info) => s"${info.etag} ${info.versionId.getOrElse("null")}"
  case other => throw new IllegalStateException(s"A put is answered as $other")
```

The rules:

- **Wait for the future before you commit.** A commit that begins earlier may store some of the changes without the
  others. Aspen cannot prevent that. It is logged as an error, no more
- **Once per transaction**, with all the changes. A second `prepare`, also of another session of the process, fails with
  `IllegalStateException` and aborts the transaction
- **The commit must begin within a minute** of the call of `prepare`. After that the transaction is aborted with
  `CommitTooLate`. So do slow work before `prepare`, and wait for no user after it
- **All or nothing**: any failure of `prepare` has aborted the transaction. If the block swallows the failure, the
  commit fails all the same
- **Do not block the client's threads.** The futures of a session run on the client's `clientContext`. `prepare` itself
  computes there the MD5 and the CRC64 of each `Put`, which keeps a thread busy, for about 12 ms for 8 MiB on a fast
  machine. A client made by `ClientSession` has three threads. So a few large puts at once, in one transaction or in
  several, take all of them for that long, and whatever else the process does with Aspen waits. If that matters, do not
  make many large puts at the same time

What changes between `prepare` and the commit:

| Changed meanwhile | The transaction |
|---|---|
| An object that a change read or wrote, its tags, ACL or lock included | aborts |
| A key found without an object | aborts if there is one now |
| The versioning, the Object Lock settings (the default retention too) or the lifecycle rules of a bucket that is written | aborts |
| A bucket that is written, or has an `Absent`, is being deleted | aborts |
| Grants, policy, ACL settings, the access key | commits: they were judged by `prepare` |
| Other keys of the buckets | commits |

A transaction may also abort without any of this, as two that are made at once can collide inside Aspen.

**A bucket without objects collides more often.** Until its first object is there, the absence of a key in it is held by
the bucket's own record, and the first put changes that record. So any change of the record, such as a grant or a
policy, and any other first put abort the transaction too. The first old version that a bucket keeps is like its first
object.

### The pin

Aspen refuses a transaction that a replay could apply twice (`UnpinnedTransaction`). Changes that write something need
nothing from you: `prepare` adds a pin, or marks the transaction `replaySafe`, and that holds for all of it, your part
included.

Changes that write nothing do not: a `Require`, or the delete of a missing key in a bucket whose versioning was never
set, or with a `versionId` or a `condition`. (Where versions are kept, a plain delete writes a delete marker.) If a
transaction has no other changes, your part must have a pin. `s3.run` needs none, and amoebasqlite always has one.

### Failures

| Failure of `prepare` | Meaning | Run the block again? |
|---|---|---|
| `ChangeRefused(index, change, error)` | a rule refuses the change `index`, from 0. `error` is the `S3Error` that HTTP would answer | no |
| `S3Conflict` | something changed while `prepare` was reading | yes |
| `CommitTooLate` | the minute passed while `prepare` still ran | no |
| `S3Error.InvalidAccessKeyId` | the access key is unknown or disabled | no |
| `S3Error.InvalidRequest` | there are no changes | no |
| `IllegalStateException` | a second `prepare`, or damaged data | no |
| anything else | a read that timed out (`ReadTimeout`, or `S3Error.ServiceUnavailable` if it was of the access key), data that is lost, ... | not by itself. Nothing was stored, so you may try later |

`error.code` tells refusals apart: `AccessDenied` (also for a version that is locked), `PreconditionFailed`,
`NoSuchKey`, `NoSuchBucket`, `EntityTooLarge`, `InvalidRequest`, ... Two are peculiar:

- `OperationAborted`: a bucket that is written, or in which a key must be `Absent`, is being deleted. DeleteBucket marks
  a bucket for a moment even if it then finds objects in it, so this one may be worth another try later
- `NotImplemented`: a source of one segment does not fit a segment of the target bucket

The commit fails as every commit in Aspen does:

| Failure of the commit | Meaning | Run the block again? |
|---|---|---|
| `TransactionAborted` | something changed since `prepare`. Nothing was stored | yes |
| `ConflictingRequirements` | two reads of one Aspen object found different states, which shows only now. Rare. Nothing was stored | yes |
| `CommitTooLate` | the minute passed. Nothing was stored | no |
| `TransactionSizeLimitExceeded` | over 32 MiB for a store. Nothing was stored | no |
| `TransactionOutcomeUnknown` | it may have been stored, all of it, or not, or may still be | **only if the block excludes the first attempt**, see below |

### After an unknown outcome

Your changes and the S3 changes are stored together or not at all, so one tells of the other. Let the transaction write
a record under an id that is chosen once, before the first attempt. Then:

- **Finding the record proves that the transaction committed. Not finding it proves nothing**: the transaction may still
  commit. Who then just runs the block again may have both commit, and the changes made twice
- **A process that was killed leaves the same behind**: a commit that it had begun may still be made after its next
  start has read the old state
- **A rerun must exclude the first attempt**: it uses the same id, and the transaction itself requires that the id is
  absent. In Aspen that is an insert with `DoesNotExist`, in SQL a primary key. At most one of the two then commits,
  whichever comes first

```scala
/** Whether this call stored them: false if an earlier call with the same `id` did */
def signOnce(records: KeyValueObjectPointer, id: Key, pdf: Array[Byte]): Future[Boolean] =
  s3.transact: tx =>
    given Transaction = tx
    client.read(records).flatMap: found =>
      if found.contents.contains(id) then
        Future.successful(false)                       // stored by an earlier call: this one changes nothing
      else
        tx.update(records, None, None, List(KeyValueUpdate.DoesNotExist(id)), List(Insert(id, Array[Byte]())))
        s3.prepare(
          Put("contracts", "42/signed.pdf", pdf),
          Move("drafts" -> "42.pdf", "archive" -> "42.pdf")).map(_ => true)
```

Choose the id once, `val id = Key(UUID.randomUUID())`, and after a `TransactionOutcomeUnknown` call `signOnce` again
with the same `id`. If it answers, the changes are stored, once.

- The requirement does the work. The read before it only ends the rerun when the record is there, as an abort for the
  record would otherwise be taken for a conflict and repeated for 10 s
- If the call fails, whatever the failure, the first attempt is as unknown as before. A `ChangeRefused` can even come
  of it: it committed after the read of `records`, and the draft is gone. Call again, with the same `id`.
  To give up instead, insert the record alone, under the same requirement, in a transaction marked `replaySafe`: once
  that committed, the first attempt cannot
- Do not delete a record while an attempt with its id may be pending or may be made again: without the record, both can
  commit
- The object `records` holds only so many keys. For many records use a B+tree of your own, inserting with the
  requirement that the key does not exist

## `transact` and `run`: a transaction made for you

`s3.transact` makes a transaction, runs your block, and commits:

```scala
def sign(pdf: Array[Byte], counter: DataObjectPointer): Future[ChangeResult] =
  s3.transact: tx =>
    given Transaction = tx
    for
      state   <- client.read(counter)                  // read inside the block, so that a rerun reads it again
      results <- s3.prepare(
        Put("contracts", "42/signed.pdf", pdf),
        Move("drafts" -> "42.pdf", "archive" -> "42.pdf"))
    yield
      tx.overwrite(counter, state.revision, incremented(state.data))
      results.head
```

- After a conflict, `TransactionAborted` or `S3Conflict`, the block runs again in a new transaction, for up to 10 s.
  Then it fails with the last conflict. A `ConflictingRequirements` of the commit counts as an `S3Conflict`. **So the
  block may run several times, and must change nothing but through its transaction**
- Any other failure ends it at once, among them `ChangeRefused` and `TransactionOutcomeUnknown`
- No run begins after the 10 s, but one that is under way is not cut off
- The block must not commit

A conflict that your own code finds, such as a `KeyNotAtRevision` of your own B+tree, is not known to be one. Say so by
failing with an `S3Conflict`:

```scala
def orConflict[T](mine: Future[T]): Future[T] = mine.recoverWith:
  case err: KeyNotAtRevision => Future.failed(S3Conflict(err))
```

`s3.run` is `transact` of S3 changes alone. They need not write anything:

```scala
s3.run(Move("drafts" -> "42.pdf", "archive" -> "42.pdf"))
```

After an unknown outcome of `s3.run` there is no data of yours to look at. Where making the changes twice matters, use
`s3.transact` with a record, as in [`signOnce`](#after-an-unknown-outcome).

Do not use `transactUntilSuccessful` of the `AspenClient` around `prepare`: it would repeat a refusal for ever, and run
again after an unknown outcome.

## Reads

| | |
|---|---|
| `s3.get(bucket, key, versionId, range)` | the object: `info`, `range` and `body` |
| `s3.head(bucket, key, versionId)` | its info |
| `s3.list(bucket, prefix, delimiter, after, maxKeys)` | a page of objects, at most 1000. The next begins after `nextAfter` |
| `s3.listVersions(bucket, prefix, delimiter, afterKey, afterVersionId, maxKeys)` | the same of versions and delete markers. For the next page give both `nextAfterKey` and `nextAfterVersionId`: with the key alone, the rest of that key's versions is skipped |

They are requests of their own, judged as the account's, and fail with the `S3Error` that HTTP would answer. The body of
a `get` streams: read it to its end, or call `cancel()` on it.

```scala
def bytesOf(bucket: String, key: String): Future[Array[Byte]] =
  s3.get(bucket, key).flatMap(data => ByteStream.readAll(data.body, limit = 8 << 20))
```

They leave out what the account may not see: tags without the right to read them, likewise retention and legal hold.
The ACL is always left out. Listings leave out tags and locks for everyone: use `head` for these.

**A read is outside the transaction.** What it found may have changed by the commit. If the block decides something by
it, add a `Require`:

```scala
def archive(): Future[ObjectInfo] =
  s3.transact: tx =>
    given Transaction = tx
    for
      draft <- s3.head("drafts", "42.pdf")
      _     <- s3.prepare(
        Move("drafts" -> "42.pdf", "archive" -> s"42-${draft.etag}.pdf"),
        Require("drafts", "42.pdf", Requirement.Matches(draft.etag)))
    yield
      draft
```

If the draft was replaced between the two, this fails with `ChangeRefused`: a requirement that does not hold is a
refusal, no conflict. To have the block run again, fail with an `S3Conflict` instead.

## With amoebasqlite

amoebasqlite makes the transaction and commits it, as in the first example. It runs a block again if the commit is
refused. That the block itself met a conflict it cannot know, as `S3Conflict` is nothing of its own. Tell it, as the
store is opened:

```scala
val opened = AmoebaSqlite.open(client, "my-app", SqliteOptions(isConflict = S3Conflict.matches))
```

A block that fails with an `S3Conflict` then runs again, within `retryTimeout`. Without this the call fails with the
`S3Conflict`. `S3Conflict.matches` also finds one among the causes of a failure.

- `given ExecutionContext = db.sqlContext`, as SQL must not run on the client's threads
- amoebasqlite tells of the commit in its own terms:

  | Failure | Is |
  |---|---|
  | `DatabaseConflict` | until `retryTimeout`, other commits kept changing the database, or, rarely, the freeing of its old pages got in the way, or preparing the commit kept failing. The cause says which. Nothing was stored |
  | `RequirementFailed` | a conflict over the S3 changes, or others of yours, that lasted for `retryTimeout` |
  | `WriterTimeout` | other writers of this process kept the database for longer than `writerTimeout`, 10 s by default. Nothing was stored, so call it again |
  | `CommitTooLarge` | `TransactionSizeLimitExceeded` |
  | `CommitFailed`, caused by a `CommitTooLate` | the minute passed |
  | `CommitFailed`, caused by a `ConflictingRequirements` | a conflict that is not run again. Nothing was stored, so call it again |
  | `CommitOutcomeUnknown` | the outcome is not known. A row that the block writes under an id chosen before proves that it committed. That there is none is final only once a later commit to this database has succeeded |

- After a `CommitOutcomeUnknown`, call `transact` again with the same id, as the primary key of a row that the block
  inserts, and let the block first look for that row, and change nothing if it is there. See
  [above](#after-an-unknown-outcome)
- A block that chooses its changes by a row, such as a `Move` from the bucket that the row names, can meet a
  `ChangeRefused` though row and object never differ: an earlier transaction of unknown outcome, or of a process killed
  since, committed after the block had read the row. Read the row again. If it has changed, so may the block run again.
  If not, the refusal stands
- To compare a database with its objects after a crash, first commit something to the database. From then on no earlier
  transaction can commit, and what is read is final
- While the block runs, no other writer of this process gets at the database. A `prepare` takes several reads, so do
  what you can before `transact`
- `AmoebaSqlite.transact` over several databases works the same way. The option is that of the first database's store
