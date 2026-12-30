# Object Lock

Date: 2026-12-30. Status: implemented (see As built, at the end). The second item of Phase 3
(`../aspen/docs/potential_integrations/s3.md`), on top of `2026-12-29-object-versioning-design.md`, whose terms
(current, archived, null version, `Never`) are used here.

"L" is `../async-s3-server`, "A" is this repository. "Decided" marks what the user decided, "shown" what was proposed to
the user, who did not object, "my call" a choice made while writing this, open to correction.

## Intent

A bucket can refuse to destroy a version of an object until its retention date has passed or its legal hold is lifted.
It is what Veeam, Kasten and other immutable-backup tools need, says the outline. The guarantee: **no S3 request,
whoever signs it, destroys a version that is locked against it.** It covers S3 clients only (decided): not
administrators' commands, not a gateway whose clock is wrong, not somebody with access to Aspen.

## Goals

- Object Lock on a bucket, from its creation or later, with an optional default retention
- Retention (governance or compliance) and legal hold of each version: set by the write that makes it, or changed later
- Every permanent deletion obeys them: DELETE, DeleteObjects, lifecycle runs, and a write over a null version
- An account with a `Write` grant can lock (decided)
- A request costs no more reads or writes than today, whether or not its bucket has Object Lock
- One place decides whether a version may be destroyed

## Non-goals

- Protection from administrators, or new administrators' commands (decided: S3 clients only)
- `Deny` in bucket policies, so `test_object_lock_bypass_denied_by_bucket_policy` fails; the policy conditions on
  retention; MFA delete; S3 Batch Operations
- Turning Object Lock off: S3 cannot either

## Anti-goals

- A path that destroys a locked version because it forgot to ask
- A lock that could not be read being taken for none
- A key that can no longer be written because of a lock or of damage

## Approaches

Where a deletion is refused:

- **A. In `VersionPlan` (decided).** It is given the time and whether the request may bypass governance. Locked versions
  stay out of the plan, which names them, and each caller says so in its own way. Nothing can forget the check, and it
  covers a write that replaces a null version by an outdated record. The price: a removal can be partly refused, which
  `BulkDelete` and its callers must handle
- B. In each caller, where conditions are judged today. A known pattern, and the planner stays as it is. But the rule is
  in three places and writes need a fourth, and a path without it destroys locked data silently
- C. B, and a last check as the transaction is staged. A forgotten check is then an error, not a loss. But the rule runs
  twice, and one locked version that slips through fails its whole batch

The same in all three: the lock is in the version's own entry, for which versioning kept fields free, and the default
retention is in the bucket's record, which every write reads anyway.

## Rules (L)

Pure functions in L, beside the types, used by `InMemoryBackend` and A alike.

**A version is protected** at a time `now` if its legal hold is on, or if its retention date is after `now` and its
mode is compliance, or governance and the request does not bypass it. A legal hold and compliance know no bypass. A
delete marker is never protected.

**Changing the retention** of a version, from what it has to what is asked:

| It has | Allowed |
|---|---|
| None, or one whose date has passed | Any |
| Governance or compliance, the same mode asked, the date the same or later | Always |
| Governance, an earlier date or compliance asked | With bypass, else `AccessDenied` |
| Compliance, an earlier date or governance asked | Never: `AccessDenied` |

So governance to compliance needs the bypass even with a later date, as s3-tests expect. A date must be in the
future as the request is judged. Retention that is in force can not be removed, only shortened to a date still to come:
an empty `Retention` is `MalformedXML`, as s3-tests expect (AWS lets a bypass remove it).

**A legal hold** can be set and lifted whatever the retention.

**What a new version gets**: the retention the request names, else the bucket's default counted from the version's
last-modified time, a day being 24 hours and a year a calendar year in UTC; and the hold the request names. A copy never
takes its source's lock. The default never changes versions that exist.

**Rights** (`Authorization`):

| Action | Who |
|---|---|
| `s3:PutObjectRetention`: `PUT ?retention`, or a write that names a retention | The owner and a `Write` grant (decided) |
| `s3:PutObjectLegalHold`: `PUT ?legal-hold` with `ON`, or a write that names a hold, `ON` or `OFF` | The owner and a `Write` grant (decided) |
| The same with `OFF` in `PUT ?legal-hold`, also if no hold is on | The owner alone (shown) |
| `s3:BypassGovernanceRetention` | The owner alone (shown) |
| `s3:GetObjectRetention`, `s3:GetObjectLegalHold` | The owner and a `Read` grant |
| `s3:GetBucketObjectLockConfiguration` | The owner and any grant |
| `s3:PutBucketObjectLockConfiguration` | The owner alone |

A `Write` grant can lock any version of the bucket, whoever wrote it, just as it can tag any (shown). A grantee can
therefore make the owner keep data for as long as it likes: known, and accepted. To delete a version by its id stays the
owner's alone. So a tool that prunes its own versions needs the owner's key, or leaves that to lifecycle rules, which
Veeam says it does not support on its buckets.

`x-amz-bypass-governance-retention: true` from one who has no right to it counts as not sent (my call): tools send it
with plain deletes too, which must not fail for it.

## The API (L)

- **CreateBucket** with `x-amz-bucket-object-lock-enabled: true`: a bucket with Object Lock on and versioning `Enabled`,
  from its first moment. Creating one's own bucket again changes nothing, as today; but
  if it has no Object Lock, asking for it is `409 BucketAlreadyOwnedByYou`, also in `us-east-1` (decided after the final
  review: a `200` would let its owner believe that it locks)
- **`PUT ?object-lock`**: `ObjectLockConfiguration` with `ObjectLockEnabled` `Enabled` and at most one `Rule` with a
  `DefaultRetention`: a `Mode` and either `Days` or `Years`. It turns Object Lock on if it was off. Without a `Rule`
  there is no default from then on. A missing or other `ObjectLockEnabled`, both or neither period, or another mode:
  `400 MalformedXML`. A period below 1, or above 36,500 days or 100 years: `400 InvalidRetentionPeriod`. A bucket whose
  versioning is not `Enabled`: `409 InvalidBucketState`. `x-amz-bucket-object-lock-token` is ignored
- **`GET ?object-lock`**: the document, or `404 ObjectLockConfigurationNotFoundError`
- **`PUT ?versioning`** with `Suspended` in a bucket with Object Lock: `409 InvalidBucketState`
- **`PUT` and `GET ?retention`** (`Mode`, `RetainUntilDate` in ISO 8601) and **`?legal-hold`** (`Status` `ON`, `OFF`),
  of the current version or the `versionId` named; markers and missing versions as for `?tagging`. In a bucket without
  Object Lock `400 InvalidRequest`. GET of what the version never had: `404 NoSuchObjectLockConfiguration`. A retention
  that has passed is still shown, and so is a hold that was lifted, as `OFF`. A bad document: `MalformedXML`; a date not
  in the future: `InvalidArgument`
- **PutObject, CopyObject, CreateMultipartUpload** take `x-amz-object-lock-mode`, `x-amz-object-lock-retain-until-date`
  and `x-amz-object-lock-legal-hold`. Mode without date or the reverse, a bad value, or a date not in the future:
  `400 InvalidArgument`, before the body is read. In a bucket without Object Lock: `400 InvalidRequest`. AWS demands a
  `Content-MD5` or checksum with them; this does not (my call)
- **GetObject and HeadObject** answer these three headers for what the version has, to those with the right to see each
- **DeleteObject and DeleteObjects** take `x-amz-bypass-governance-retention`. A protected version is
  `403 AccessDenied`, in DeleteObjects as that version's own error, the others being deleted. A delete without a version
  puts its marker over a locked version as over any
- A condition of a DELETE is judged before the lock, so a false one is `412` (my call)

**`StorageBackend`** gets `getObjectLockConfiguration`, `putObjectLockConfiguration`, `putObjectRetention` and
`putObjectLegalHold`, with defaults as those of versioning; the reads go through `headObject`, as for tags. New fields:
`objectLock` in `CreateBucketRequest`; the lock asked for in the requests of PUT, copy and CreateMultipartUpload; the
retention and hold in `ObjectInfo`, a hold being on, off or never set; and in both delete requests and
`putObjectRetention` whether governance is bypassed, as a function of the bucket's access, which the backend calls on
the access that `authorize` passed. A backend that keeps no locks must refuse a request that asks for one, or it would
be lost silently.

## Format (A)

**`ObjectEntry`**: 17 `retention_mode` (`NONE` 0, `GOVERNANCE`, `COMPLIANCE`), 18 `retain_until_millis`, 19 `legal_hold`
(`UNSET` 0, `ON`, `OFF`). The live record of an upload gets the same three.

**The bucket's record** gets `object_lock`, a message whose presence says that Object Lock is on: `default_mode`,
`default_days`, `default_years`.

No migration: entries and records without the fields have no lock.

**Room.** In a bucket with Object Lock a write counts the three fields at their full length, as
`Versions.atFullLength` counts others, so that a lock put on later always fits. A version written before Object Lock was
on may be too full for one: `InvalidRequest`, as for tags.

## The planner (A)

`VersionPlan` is also given whether the bucket has Object Lock and whether the request bypasses governance; it has the
time already. What it judges is the lock in the entry, whatever the record says.

- **`Remove(ids)`**: protected versions stay, and the plan names them (`kept`). The others go as if only they had been
  asked for: if the current one stays, nothing takes its place; if it goes, a protected archived one can take its place,
  lock and all. If all stay the plan does nothing, and no transaction is made
- **`Write` and `Delete`**: in a bucket with Object Lock, which is `Enabled`, they destroy nothing. If one would destroy
  a protected version all the same, the record it goes by is from before versioning was `Enabled`: `StaleRecord`, and
  the change is made again with a fresh one. If a fresh record says the same, it is damaged, and the request fails with
  a `500`, as in the like case today

This holds for the lock at the revision the transaction requires, so a lock put on meanwhile makes it abort and be
judged again. Time only ever ends a retention, so what was judged unprotected cannot become protected without a change
of the entry.

ObjectDelete's tombstone in a `Never` bucket is written without the planner's plan. It must be judged by it first, as
its check for versions is today.

**Callers.** DELETE answers `AccessDenied` for a version kept. DeleteObjects answers it for each mention of one. The
background policies count it as spared. A lifecycle run also passes over protected versions as it reads its pages, so
that it does not plan them in vain each day; they count among the newer versions, and go in the first run after their
lock ends. After an attempt of unknown outcome a refusal is `ServiceUnavailable`, as every refusal is today.

## Requests (A)

**Writes** resolve the default from the record of each attempt. If a multipart upload named no retention, the default is
that of the bucket at the Complete, counted from it (my call). One it did name is kept even if its date has passed by
then. A lock asked for in a bucket without Object Lock is refused on the record, by CreateMultipartUpload as well.

A default that was changed while a write was under way may not count for it: as if the write had come first.

**`putObjectRetention` and `putObjectLegalHold`** are further changes of `EntryChanges`: they rewrite the entry in the
tree that holds it, at its revision, and L's rule is judged on that very entry in every attempt. The write id stays.

**`putObjectLockConfiguration`** changes the record through `RecordChanges`, guarding the bucket live. The versioning is
judged on the very record that the transaction requires; so is Object Lock by `BucketVersioning.set`. The two therefore
never pass each other.

**CreateBucket** with Object Lock makes the check of the trees' room that PutBucketVersioning makes, and fails as that
does.

**A copy** clears the source's lock (`IndexEntries.copyEntry`), then gets its own as a PUT does.

**DeleteBucket** answers BucketNotEmpty for a bucket with a locked version, as for any other version. If the bucket has
Object Lock and the root of its index or versions tree does not decode, it does so too, logged: such a tree reads as
empty, and what it led to may be locked. An administrator can still remove that bucket (`bucket-delete-damaged`).

## Damage

What cannot be read counts as locked:

- A mode that is not known, or a mode without a date or the reverse, counts as compliance without an end; a hold that is
  not known as on. Each is logged. Reads of the object go on. The lock is shown as what can be read of it. An owner
  cannot repair such a retention over S3, but can lift such a hold
- **A version that does not parse**, in a bucket with Object Lock, is not removed by a client or a lifecycle run, bypass
  or not (shown): `AccessDenied`, logged. So such a bucket may never be emptied over S3; `Backlog.txt` gets an entry for
  an administrator's command
- **A current value of an unknown version** is dropped today by a write or delete over it. With Object Lock it is
  archived instead, its bytes as they are, under an id just older than the new version's and newer than any archived one
  (my call). It is then what a damaged archived version is today. The key stays writable, and nothing is lost
- **A default retention that cannot be read** makes writes that name no retention fail with a `500`, logged, until the
  owner puts a configuration again (my call): they would else be stored unprotected

A field lost cleanly, tag and value, is not noticed, as elsewhere.

## Before all this: `VersionStore`

It has over 700 lines. A first change, of structure alone, splits it: reading (views, walks, finding a version by its
id), staging, and the two deletes; the recognition of a write after an unknown outcome is then written once. All tests
pass before and after, unchanged but for names.

## Order of work

Each stage ends with all tests passing: L's conformance tests of Object Lock are a suite of their own until A passes
them. A refuses Object Lock on a bucket until stage 5; tests turn it on through a seam.

1. L: rules, rights, API, errors, `InMemoryBackend`, conformance tests
2. A: `VersionStore` split
3. A: format, planner, single DELETE; PUT, copy, multipart; GET and HEAD
4. A: retention and hold changes, `BulkDelete`, DeleteObjects, lifecycle
5. A: bucket configuration and CreateBucket, served
6. Real hosts, documents. These say that every gateway of a service must run this version before a bucket gets Object
   Lock: an older one knows no locks, and would destroy locked versions

## Tests

- L's rules: every row of the tables, at the very moment a date passes too
- L's conformance suite: every point of the API section, with the owner and with each kind of grant
- `VersionPlan`: the random sequences of today with locks, bypasses and a moving clock. No plan ever destroys a
  protected version, and what is not protected goes
- A, by seams: a lock put on between a delete's read and its commit, for DELETE, DeleteObjects and a lifecycle run;
  Object Lock turned on under a PUT that read `Suspended`, over a null version locked since; `Suspended` against turning
  it on; an unknown outcome of each new change; the damage above
- A: DeleteObjects with locked and free versions of one key, the current one among either, over more than 100 versions
- A: the reads and objects written by each request are as many as today
- `scripts/object-lock.sh` on three hosts with two gateways, one killed amid the load: writers, lockers and deleters on
  a few keys, every request logged. No version whose lock was acknowledged is gone before its date; all that is not
  locked can be deleted; after the dates the bucket is emptied and deleted
- Smoke (L): `mc` with `retention` and `legalhold`
- s3-tests: those marked `object_lock` join the third pass list, but for the policy test above and any that also needs
  what is not served (transitions). Two that `Backlog.txt` of L names are among them

Done also means that both `README.md` and `CLAUDE.md` files, both `Backlog.txt`, `Todo.txt` and the outline are current.

## Left to the builder

Names not given here, how the library's types are cut, the classes `VersionStore` becomes, how `BulkDelete` carries what
was kept, and the seam by which tests set the clock.

Not confirmed against AWS: the upper bounds of a default retention, `NoSuchObjectLockConfiguration` for a hold never
set, and the default of a multipart upload being counted from its Complete.

## As built

Where the build differs from the above, or settles what it leaves open:

- **`x-amz-bucket-object-lock-enabled`** with a value other than `true` or `false` is `400 InvalidArgument`: a client
  must not get a bucket without locks when it asked for one with them
- **Fields that are not known count as damage.** In a bucket with Object Lock a value of the index or the versions tree
  counts as locked if it, or any message in it, has a protobuf field that is not known: a damaged tag or length may have
  hidden the lock's. A change of tags, ACL, retention or hold that would remove the last such field fails with a `500`,
  so a version with one in a tag alone cannot be tagged anew. A copy does not take such fields over. So a field added to
  these messages later has to be known to every gateway before one writes it
- **CompleteMultipartUpload** of an upload whose record has such fields, in a bucket with Object Lock, fails with a
  `500` and changes nothing: the lock asked for may be one of them. The upload can be aborted
- **A damaged version that would become current again**, as the one above it is removed, and whose bytes the index has
  no room for, makes that removal fail with a `500`. Without Object Lock its bytes are left out, as before
- **Room.** With Object Lock on, a new version must fit with a lock at full length even if it is no larger than the one
  it replaces, which is otherwise enough. So an overwrite of an entry over the limit can be `InvalidRequest`
- **A damaged retention** takes no change at all, whatever date is asked for: `AccessDenied`
- **PutObjectRetention** of unknown outcome, whose date passes before it is tried again, is `ServiceUnavailable`, though
  it may have been made
- **DeleteBucket** was to need no change, but a root that does not decode made a bucket with locked versions look empty.
  It is refused now, which costs no read (`BucketDeletionTask.hidesLocked`). As Object Lock implies versions,
  `Buckets.lacksVersions` judges the versions root of such a bucket even if its versioning was damaged to never set
- **Damage that leaves a valid entry is not noticed**, beyond a field lost cleanly: one byte can turn the hold's tag
  into the date's, grow the length of inline content over the lock, or make the entry a tombstone. The stores' checksums
  lie beneath: FSIF's CRC and RocksDB's block checksums, both checked on reads. `Backlog.txt` has a checksum over the
  entry
- **`VersionStore`** became `VersionReads`, `VersionStore` (staging), `VersionRemovals` and `WriteRecognition`. The lock
  in an entry is `EntryLocks`', the bucket's settings `BucketLocks`' and `BucketObjectLock`'s. `BulkDelete` takes locked
  versions out of a removal as it judges it, and tells its policy (`kept`). Tests set `Gateway.lockClock`; a lifecycle
  run judges locks by it too, not by the clock it judges ages by
- **s3-tests**: all tests marked `object_lock` pass but test_object_lock_bypass_denied_by_bucket_policy, which needs
  `Deny`, and test_lifecycle_cloud_transition_object_lock, which is skipped without a cloud storage class
