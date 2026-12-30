# Object versioning

Date: 2026-12-29. Status: implemented. The first item of Phase 3
(`../aspen/docs/potential_integrations/s3.md`). Where the code came to differ from what was approved, this says what the
code does; what remains open is in `Backlog.txt`.

"L" is `../async-s3-server`, "A" is this repository. "Decided" marks what the user decided, "shown" what was proposed to
the user, who did not object, "my call" a choice made while writing this, open to correction.

## Intent

A bucket can keep every version of its objects, so that an overwrite or a delete loses nothing. It is to be
general-purpose (decided): no one workload is favoured, neither many versions of few keys nor few versions of many.
Object Lock is the next project and builds on this one (decided), so its needs shape the format and the code here.

## Goals

- Get and PutBucketVersioning: never set, `Enabled`, `Suspended`, with S3's meaning of each
- Version ids and delete markers; GET, HEAD, copy, tags, ACL, attributes and DELETE of a given version
- ListObjectVersions, with prefix, delimiter and paging
- Lifecycle: `NoncurrentVersionExpiration`, `ExpiredObjectDeleteMarker`, and `Expiration` in a versioned bucket (shown)
- Any number of versions of a key
- A bucket that never had versioning costs a request no more reads, writes or index bytes than today
- One place decides what a change does to a key's versions, for Object Lock to extend

## Non-goals

- Object Lock itself, MFA delete, replication
- `s3:GetObjectVersion` and the other version actions in bucket policies (my call; to `Backlog.txt`)
- Turning versioning off again: S3 has only `Suspended`

## Anti-goals

- Losing a version that nobody asked to delete, whatever races with what. Worse than any slowness
- Plain listings that slow down as old versions pile up
- A bucket that cannot be emptied, because of damage or of its number of versions

## Approaches

The outline's "the index value becomes a version list" does not hold: an index entry has at most 12,800 bytes, key
included (`EntryRoom`), and one version's may take most of that.

- A. A history object per key: the index entry names an object that holds the recent versions, and moves to a tree of
  its own when large. This was the user's idea, adapted: it cannot be today's root object, which copies share and small
  objects lack. Isolates each key's history. But the first overwrite of every key allocates, a page of
  ListObjectVersions may need 1,000 reads more, and there are two forms of storage and a move between them
- **B. A second tree per bucket for the versions that are no longer current (decided).** The index keeps the current
  version, as today. An overwrite moves the old entry to the versions tree in the same transaction, about where it
  queues the old data's free today. One form for any number of versions; lifecycle walks that tree alone. Listing
  versions merges two trees, and deleting the current version brings the next one back
- C. All versions in the index tree. One tree, but plain listings step over old versions, and the key format and the
  room for an entry change for buckets that never use versions

## Terms

- **Current version**: what the index entry of a key holds, an object or a delete marker
- **Archived version**: one in the versions tree. S3 calls it noncurrent
- **Null version**: the one written while the bucket was not `Enabled`. A key has at most one, current or archived. Its
  id is `null`
- **Never**: the state of a bucket whose versioning was never set

## Format (A)

**The bucket's record** gets `versions_root`, the encoded Root of the versions tree, and `versioning`: `NEVER` (0),
`ENABLED`, `SUSPENDED`. A value that is not known is logged and read as `ENABLED`, which destroys nothing. CreateBucket
writes the root of an empty tree, which allocates nothing. `RootField` gets `BucketVersions(3)`. `FreeBucket` gets the
root. A bucket made before this has no such root and cannot be given versions: PutBucketVersioning answers
`InvalidRequest`.

**An index value** gets a third case, `DeleteMarker`: owner (the bucket's, whoever deletes; my call), time in ms, write
id and version.

**A version**, a message in `ObjectEntry` (field 16) and in `DeleteMarker`. Fields 17 to 19 stay free for Object Lock's
retention mode, retention date and legal hold. Field 20 of `ObjectEntry`, `unreadable`, has the bytes of a version that
does not parse and became current again (see Damage).

| Field | Meaning |
|---|---|
| `ordinal` | `max(now in ms, the ordinal of the version it replaces + 1)`: within a key, newer is always greater, whatever the gateways' clocks |
| `random` | 8 random bytes, chosen by each attempt |
| `is_null` | It is the key's null version |
| `null_version` | Only in a current version: `ordinal` and `random` of the archived null version, if there is one |
| `last_promotion` | Only in a current version: 8 random bytes, chosen anew whenever an archived version becomes current again, and else taken over from the version replaced |
| `noncurrent_millis` | Only in an archived version: when it stopped being current, the time of its successor |

An entry without this message, as all entries of a `Never` bucket, is the null version, its ordinal its last-modified
time and its random bytes zero.

**The version id** is `ordinal` and `random`, 16 bytes, as 32 lowercase hex digits; `null` for the null version. So an
id tells where its version is in the versions tree, and an id is never used again, though its key be emptied and written
anew.

**The versions tree**: `esc(key) || 0x00 0x00 || ~ordinal (8, big-endian) || random (8)`, with the `esc` of
`UploadKeys`. So keys sort as in the index and a key's versions follow newest first. The value is an `IndexValue`, an
object or a delete marker, as it was in the index but for `null_version` and `last_promotion`, cleared, and
`noncurrent_millis`, set.

**Invariant**: a key with an archived version has a current one. A tombstone in the index means that the key has no
version at all.

**Room.** The versions tree's keys have up to 2,066 bytes, so its nodes are 32 KiB: `EntryRoom`'s rule then gives an
entry about 26,000 bytes, and whatever fits the index fits there too. An allocator that cannot make nodes large enough
for that makes PutBucketVersioning fail `InvalidRequest`, so no write ever finds that it cannot archive what it
replaces. In a bucket that is not `Never`, a write counts `null_version` and `last_promotion` at their full length, as
its entry may get them later, by becoming current again. A change of an archived version's tags is held to the index's
limit too, for the same reason.

## One planner for every change (A)

A pure class, `VersionPlan` (in `objects`), decides what a change does to one key. Its input is the bucket's
`versioning`, the current value and its revision, the archived versions the change needs, with theirs, and the change:

- `Write(entry)`: a PUT, copy or Complete
- `Delete`: a DELETE without a version id, or an expiry
- `Remove(ids)`: the permanent deletion of versions, by a client or by lifecycle

Its output is what one transaction does: the new index value, what is archived, what is removed from the versions tree
at which revision, and whose data is freed. PUT, copy, Complete, DELETE, DeleteObjects and lifecycle all go through it,
so Object Lock has one place to refuse a removal. In a `Never` bucket it yields exactly what is done today.

| Current value | `Write` or `Delete` when `Enabled` | when `Suspended` |
|---|---|---|
| None, or a tombstone | The new version becomes current | The same, as the null version |
| A version with an id | Archived; the new one names the same `null_version` | Archived; an archived null version is removed and its data freed; the new one is the null version |
| The null version | Archived; the new one names it as `null_version` | Replaced and its data freed |

A `Delete` writes a delete marker as its new version, over a missing key and over another marker too, as S3 does.

`Remove`:
- Of archived versions alone: they go from the versions tree. The index is rewritten only if one is the null version, to
  clear `null_version`
- Of the current version, with or without others: the newest archived version left moves to the index, a marker or not,
  with a new `last_promotion`, and takes over `null_version` unless it is the null version itself. If none is left, the
  index gets a tombstone, with its purge, as today

**What a write replaces decides, not only what the record says.** A request that read the record as `Never` and then
finds a current value with a version message is made again with a fresh record. So a PUT under way while versioning is
turned on never destroys a version with an id. It may still replace or delete the null version, as if it had come
first: it began before PutBucketVersioning ended. The same holds for a write that read `Suspended` and commits after
`Enabled` was answered. It replaces the null version, also one that another write archived meanwhile, and no other.

**Requirements of the transaction**: the index key at the revision read whenever the plan writes it; each version
removed at its revision; and what is archived is inserted under `DoesNotExist`. That is enough for "none is left", too:
every archiving rewrites the index key. A new current version guards the bucket live and the same that was checked
(`prepareGuardSame`), a delete marker as well, as it makes the bucket non-empty; `Remove` needs no guard, as a delete
today. All changes to one tree go into one `prepareUpdates`.

**The pin** is the index key's revision or that of a version removed. A new key is replay safe as today.

**Damage.** An index value that does not parse is replaced as today, its data leaked and logged. As it may have named
the null version, the plan is then given the key's archived versions by a walk, takes the null version and the greatest
ordinal from them, and so keeps the rules. While it is current it is called `null`, whatever version it was: a DELETE of
`null` removes it, and brings back what is archived. A write over it chooses a new `last_promotion`. A DELETE by the id
of a version that is not found, and that the damaged value may be, fails with a `500`, rather than say that it is gone.

A damaged archived version is listed as an empty object under the id in its tree key, and can be deleted by that id.
When it becomes current it keeps that id: the index gets an entry with its version message, and in `unreadable` the
bytes that do not parse. From then on it is a version like any other, but for its content: it is archived and brought
back under its id, and its data is leaked when it goes. If the index has no room for the bytes they are left out. Reads
of it fail while it is current, also if some of it could be read while it was archived.

If the root of the versions tree in the bucket's record is damaged, and the bucket is not `Never`, whatever needs that
tree fails with a `500`, logged, at once: an empty tree in its place would answer that versions are gone, or deleted,
that are stored. So fail a read, tags, ACL or copy of an archived version, ListObjectVersions, a DELETE by a version's
id, and a PUT, copy, Complete or DELETE that must archive. In DeleteObjects only the keys concerned fail. The rest
works: GET, HEAD and listing of current versions, copying them elsewhere, a write of a new key, and, when `Suspended`,
one over the null version. A lifecycle run leaves archived versions, delete markers and the objects that it would
archive, logs that once, and does the rest. Nothing is lost by any of that: once the root is repaired, by hand, every
version is there.

The price is that such a bucket cannot be emptied over S3. DeleteBucket answers BucketNotEmpty while the index holds a
version; if it holds none there was none in the tree either, and the bucket goes, the tree itself leaked and logged.
Else an administrator removes it with `bucket-delete-damaged`, which counts it as damaged: all of its objects are lost
with it, and their space leaks. The current ones can be copied out before. A bucket that is `Never` has no archived
version, and is served whatever its root is: that of one made before there were versions is empty.

## Requests (A)

**Writes** in a bucket that is not `Never` first read the index key settled, as the ordinal depends on what is there.
For an overwrite that is no more than today, for a new key it is one read more. An overwrite when `Enabled` then writes
one leaf of the index and one of the versions tree, and nothing to a cleanup queue.

**Preconditions** are judged on the current version; a delete marker is no object.

**An unknown outcome.** A PUT recognises its attempt by its write id in the index, as today. If another write is there
now, it looks for the version its attempt staged in the versions tree: found, it committed. A `Delete` is recognised
likewise, its delete id being the marker's write id. A `Remove` that finds its version gone is done, as ids are never
used again.

**Reading a version by its id**:
1. The index, settled: it is the current version, or `null` and the current one or its `null_version` says which
2. Else the versions tree, settled
3. Not there: the index again. If its `last_promotion` changed since step 1, the version may have become current again:
   from the start. The same for `null` if the entry changed at all. Else it does not exist

A delete racing with a read of the version it brings back thus never makes that version seem gone, and a stream of
writes to the key does not hold the read up.

**A copy** may have a version as its source. If the two share a root object, it guards the source's entry in the tree it
was read from. A source stored inline or in one segment is copied, not guarded, as its bytes were read whole from one
version. A delete marker is no source: the backend fails `DeleteMarkerRead`, which L answers with `InvalidRequest` if
the request named the marker, else with `NoSuchKey`. The root object's reference count is as today: one for each entry
that names it, in either tree. Moving an entry changes no count. Onto itself, a copy takes over the old entry's data
only if that entry is replaced, not if it is archived: then it is an ordinary copy.

**Tags and ACL** of a version change its entry where it is, at its revision.

**DeleteObjects** goes on in batches of up to 100 changes a transaction (`BulkDelete`), as a versioned bucket is emptied
by it. Its batches hold keys with their plans instead of entries. The versions named of one key are planned together, so
the current version is replaced once however many are deleted. A key with more than 100 is done over several
transactions, the oldest first and `null` last, whatever the order of the request. A key named both with and without a
version, or more than once without in a bucket that is not `Never`, goes to the single delete, in the request's order. A
batch is also limited to 256 KiB of moved entries (my call). What cannot be done in a batch goes, as today, to the
single delete.

**ListObjectVersions** reads a page of the index, then the same key range of the versions tree, then the index again.
The index comes first, so an archiving in between shows a version twice, which is dropped, never not at all. Only a
version that became current again can be missed. So a key whose `last_promotion` or `null_version` changed between the
two reads of the index is read anew by itself, until they are unchanged over the read. Mere writes to a key never cause
that, so a busy key does not hold up a listing. A page costs about twice its index leaves: accepted (my call). A
`version-id-marker` need not exist any more, as its place is in the id. For `null` it is looked up; if it is gone, the
key is listed from its newest version again, twice rather than not at all (my call).

An archived null version under a current value that was damaged in the index is not listed, nor found by a GET of
`null`, while that value is there: both would be `null`, and a listing could not tell where to go on. A page that lists
the damaged value ends before it, so whoever deletes what each page lists gets to it. A backup made of listings misses
it without a sign.

**Plain listings** pass over delete markers as over tombstones.

**PutBucketVersioning** changes the record by `RecordChanges`, retried by `RevisionRetry`. In the same transaction it
writes the lifecycle rules' key anew, unchanged. A running expiry guards that key at its revision, so once versioning is
on, none that judged the bucket as `Never` deletes anything more. For that a run must read the bucket's record again
after the settings object, and judge by this second read: today it reads the record first, so it could pair an old state
with the new revision. Setting the state that is there writes nothing.

**DeleteBucket** finds a bucket empty if its index has only tombstones and its versions tree has no entry. The first
implies the second, unless there was damage; checking both destroys nothing that a client could still read by its id. A
versions tree whose root has no node, as that of every `Never` bucket, or does not decode (see Damage), is not read.

## Lifecycle (L judges, A carries out)

- `Expiration` by days or date, of a current object: a `Delete`, so a marker, which when `Suspended` is
  the null version and destroys the one the key had, current or archived
- `ExpiredObjectDeleteMarker: true`: a current delete marker without archived versions is removed. `Days` does the same
  once the marker is that old, as AWS documents; a `Date` too (my call)
- `NoncurrentVersionExpiration`: an archived version, marker or not, is removed once `NoncurrentDays` have passed since
  `noncurrent_millis`, rounded up to midnight as for `Days`, and at least `NewerNoncurrentVersions` archived ones are
  newer, if that is given. The filter is judged on the version itself; all archived versions count as newer, matching
  or not (my call)
- `x-amz-expiration` is sent for current versions only

A run walks the versions tree first, then the index, then the uploads, so a marker left alone by the first walk goes in
the same run. A walk that resumes within a key counts its newer versions again: at most the largest
`NewerNoncurrentVersions` of the rules, up to 100. A current version without a time or one that is damaged never
expires, as today, nor does an archived one without `noncurrent_millis`.

Deletions go through `BulkDelete` and guard the rules' key, as today.

`NewerNoncurrentVersions` is counted when a version is judged, not at the commit (my call). If a client deletes a newer
version just then, the outcome is as if the expiry had come first. Requiring all the newer versions in the transaction
would make it abort on busy keys.

## The API (L)

**Bucket versioning.** `PUT ?versioning` (the owner, `s3:PutBucketVersioning`): a `VersioningConfiguration` with
`Status` `Enabled` or `Suspended`; `MfaDelete` `Disabled` is taken, `Enabled` is `NotImplemented`. No `Status` is `400
IllegalVersioningConfigurationException`, anything else in it `MalformedXML`. `GET ?versioning` shows the `Status`, or
an empty document when `Never`.

**`GET ?versions`** (`s3:ListBucketVersions`): `Version` and `DeleteMarker` elements in one order, by key and then
newest first, `IsLatest`, `CommonPrefixes`, and paging by `key-marker` and `version-id-marker`, `NextKeyMarker` and
`NextVersionIdMarker`. `version-id-marker` without `key-marker` is `InvalidArgument`. `encoding-type` as for
ListObjects. A `Never` bucket lists its objects with the id `null`.

**`versionId`** on GET, HEAD, DELETE, `?tagging`, `?acl` and `?attributes`, in DeleteObjects, and in
`x-amz-copy-source`. The library no longer refuses it: ids belong to the backend. After the check of access:

| Case | Answer |
|---|---|
| An id that is not one | `400 InvalidArgument`; for a key of DeleteObjects as its error |
| No such version: a read, tags or ACL | `404 NoSuchVersion` |
| No such version: DELETE | `204` |
| GET or HEAD of a delete marker by its id | `405 MethodNotAllowed`, `x-amz-delete-marker: true`, `Last-Modified` |
| GET or HEAD without an id, the current version a marker | `404 NoSuchKey`, `x-amz-delete-marker: true` and `x-amz-version-id` |
| Tags, ACL or attributes of a marker | `405`; without an id `NoSuchKey` |
| A marker as a copy's source, of CopyObject or UploadPartCopy | `400 InvalidRequest`; without an id `NoSuchKey` |

Who may not list a bucket's versions gets `AccessDenied` for `NoSuchVersion`, and none of the marker headers, as for
`NoSuchKey` today.

**`x-amz-version-id`** goes on what reads or writes a version in a bucket that is not `Never`. A PUT, copy or Complete
when `Suspended` sends none, as s3-tests expect. DELETE answers the id of the marker it made, or of the version it
removed, with `x-amz-delete-marker: true` if that is a marker. A copy also sends `x-amz-copy-source-version-id`.

A DELETE's conditions apply to the version it names, or to the current one. Over a current delete marker every condition
fails, `If-Match: *` too, with `412`: there is no object, says AWS's guide on conditional deletes. (s3-tests want `*` to
succeed there; changed while building, from success.) With a condition and a key that has no version it succeeds and
writes no marker, as in an unversioned bucket. A marker named by its id is removed whatever the condition (my call).

A copy of an object onto itself without new metadata stays `InvalidRequest`, but is allowed when the source has a
`versionId`: it is how an old version is restored.

**Rights** (`Authorization`):

| Action | Who |
|---|---|
| `s3:GetObjectVersion`, `s3:GetObjectVersionTagging`, `s3:GetObjectVersionAttributes`, `s3:ListBucketVersions` | The owner and a `Read` grant |
| `s3:PutObjectVersionTagging`, `s3:DeleteObjectVersionTagging` | The owner and a `Write` grant |
| `s3:DeleteObjectVersion`: DeleteObject, or a key of DeleteObjects, with a `versionId` | The owner alone (decided) |
| `s3:PutBucketVersioning`, `s3:GetObjectVersionAcl`, `s3:PutObjectVersionAcl` | The owner alone |

With a `Write` grant one can thus overwrite and delete, but not destroy a version that has an id; the null version one
can replace, unless the bucket is `Enabled`. To delete `versionId=null` takes the owner in a `Never` bucket too, where a
`Write` grant allowed it before. A version's own ACL gives reading it as an object's does. A policy that lets everyone
read objects does not cover old versions, as on AWS.

**`StorageBackend`** gets `getBucketVersioning`, `putBucketVersioning` and `listObjectVersions`, with defaults as for
lifecycle; `versionId` in the requests that lack it; and the id of the version changed as the answer of `putObjectAcl`
and `putObjectTags`. `InMemoryBackend` implements it all.

## Order of work

Each stage ends with all tests passing. A refuses PutBucketVersioning until stage 5 is done, as a path that does not
know versions could destroy one; tests turn it on through a seam.

1. L: the calls, rights, errors, `InMemoryBackend` and the conformance tests
2. A: format, versions tree, `VersionPlan`; PUT, Complete, DELETE, GET and HEAD
3. A: ListObjectVersions, copies, tags, ACL, attributes
4. A: DeleteObjects and `BulkDelete`
5. A: lifecycle, DeleteBucket, `FreeBucket`; PutBucketVersioning served
6. Real hosts, documents

## Tests

- `VersionPlan`: random sequences of changes and state switches against a simple model, a list of versions per key, with
  the invariants checked after each: one null version at most, order, no data freed twice or never
- L's conformance suite: every row of the tables above
- A, by seams: versioning turned on under a PUT, a Complete, a DELETE and an expiry (between its reads, too); two
  writers of one key; deleting the current version against a GET by id, a listing (also of a key written all the while),
  a copy of the version coming back, and another delete; each unknown outcome, committed or not, and overwritten since;
  damage in either tree; a crash at each step of a lifecycle run; 10,000 versions of one key, and their deletion
- A: the number of reads and of objects written by each request in a `Never` bucket, equal to today's
- `scripts/versioning.sh` on three hosts: concurrent writers and deleters on a few keys with all ids recorded, one of
  two gateways killed meanwhile; then every version acknowledged and not deleted is listed and reads back, and the
  bucket empties and is deleted
- `scripts/bench.sh overwrite`: overwrites in a `Never` bucket before and after, and when `Enabled`

  Measured 2026-12-30 on three hosts on one machine: 1,000 keys of 1 KiB, 30 s a point. "Before" is 1981be9 with
  async-s3-server 85bed4a, "after" 8245fe3 with async-s3-server 8ae8ed5, both with this pattern added. Every run
  has two points at each concurrency. Three runs "before" and three "after", all points in a `Never` bucket,
  alternated. The table also has the one run of each side of an earlier series, which was stopped after them: one
  "before", and the first of the three with an `Enabled` bucket beside a `Never` one. Operations a second, from the
  slowest to the fastest point, and the mean:

  | Writers | `Never`, before | `Never`, after | `Enabled` | `Never` beside it |
  |---|---|---|---|---|
  | 1 | 31 to 49, 44 | 32 to 49, 43 | 36 to 46, 42 | 49 to 49, 49 |
  | 8 | 199 to 290, 255 | 194 to 289, 246 | 137 to 259, 218 | 198 to 280, 227 |
  | 32 | 603 to 945, 792 | 575 to 973, 732 | 485 to 706, 561 | 628 to 939, 740 |

  For a `Never` bucket no difference could be told from the noise: runs of the same code differ by up to half or more.
  A regression of the order of 10% is not excluded; at 32 writers the mean "after" is 8% lower. When `Enabled`, 32
  writers kept about three quarters of the operations of the bucket beside it in each of the three runs; with fewer
  writers the ratio varied too much to say. Two points of 8 writers were invalid and are left out, one "after" and one
  of the earlier run "before": their gateway's stamp did not commit within 4 s of the prefill
- Smoke scripts (L): `rclone` with `--s3-versions`, `mc` with `version` and `undo`
- s3-tests: those marked `versioning` that need neither Object Lock, transitions, bucket logging nor restore join the
  pass list, those of lifecycle too. `cleanup_shim.py` drops its replacement of `list_versions`

Done also means that both `README.md` and `CLAUDE.md` files and the outline are current and that what is left open is in
`Backlog.txt`.

## Left to the builder

Names not given here, the split of `VersionPlan` into files, how the pager takes several items of one key, and which
mentions of a key DeleteObjects can plan together.

Not confirmed against AWS: the error for a missing `Status`, and which error a marker as a copy's source gives.
