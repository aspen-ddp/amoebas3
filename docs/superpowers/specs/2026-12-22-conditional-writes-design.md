# Conditional writes

Date: 2026-12-22. Status: implemented. Item 1 of Phase 2 (`Todo.txt`).

"L" is `../async-s3-server`, "A" is this repository.

## Intent

Let clients make a write depend on the object it replaces: `If-None-Match: *` ("only if there is none") and `If-Match`
("only if it is still this one") on PUT and CompleteMultipartUpload, and the matching conditions on deletes. Table
formats (Iceberg, Delta, SlateDB) and lock files (Terraform's S3 backend) build their commits on these.

## Goals

- An object is never replaced or deleted against its condition, through any number of gateways. So of writers racing
  with `If-None-Match: *` at most one succeeds, and likewise with `If-Match` on one ETag when their contents differ.
  (Several may rightly succeed with `If-Match: *`, or when the content written has the ETag they ask for)
- 412 and 404 answers are decided on settled state only, never on a stale read
- No cost for writes without a condition, and no extra read in the commit of a winning `If-None-Match: *`

## Non-goals

- Recognising a client's own retry. A client whose reply was lost, and which repeats a conditional PUT that won, gets
  412 (see Approaches). Within one request the gateway still recognises its own committed attempt, as today
- `If-None-Match` with an ETag on a write. AWS documents only `*`
- Conditions on CopyObject (item 2; it reuses the check defined here), versions

## Anti-goals

- Ignoring a condition the server does not understand or cannot parse: it is refused, and nothing is written
- Answering success, or a failed condition, when the truth is unknown

## Constraints

- Aspen's transaction rules (pin, one update per object, stored pointers), as in A1 and A3-A7. This work adds no
  transaction and no write; it adds requirements the writes already make, and reads
- No existing data; no persisted format changes are needed anyway

## Approaches

How a client's retry of a write that already won is answered. The user chose the first.

- **Chosen: nothing special.** The retry sees its own object and gets 412, which is what AWS most likely does (its
  documentation is silent). Simplest; an application that needs to know reads the object back and compares
- Recognise SDK retries by `amz-sdk-invocation-id`, stored in the index entry. Costs a few bytes per object; departs
  from S3 in a way clients cannot rely on elsewhere
- That, plus a commit marker written in each conditional PUT's transaction, so that a small PUT with an unknown outcome
  whose key was since overwritten is decided rather than answered 500. Adds writes to the gateway's in-flight tree and
  cleanup queue, whose throughput is already the limit (A9), for a rare case

## Behaviour

"Missing" is an absent key or a tombstone.

| Operation | Condition | Object missing | Condition false |
|---|---|---|---|
| PUT, Complete | `If-None-Match: *` | proceeds | 412 `PreconditionFailed` |
| PUT, Complete | `If-Match: <etag>` or `*` | 404 `NoSuchKey` | 412 (never for `*`) |
| DELETE | `If-Match` (ETag or `*`), `x-amz-if-match-last-modified-time`, `x-amz-if-match-size` | 204 | 412 |
| DeleteObjects, per object | `ETag` (or `*`), `LastModifiedTime`, `Size` | `Deleted` | `Error` with code `PreconditionFailed`; other keys unaffected |

- `If-Match: *` on a write is accepted, as in ceph; AWS does not document it
- A conditional delete of a missing object succeeds, as in ceph and AWS's API reference. AWS's user guide says
  otherwise in one place
- Several delete conditions must all hold
- A lost race is judged again on the new state and answered 412 or 404. AWS sometimes answers 409
  `ConditionalRequestConflict`; amoebas3 never does
- ETags may be quoted or not. Times compare at whole seconds, as `Last-Modified` shows them
- Refused with `NotImplemented`: `If-None-Match` other than `*` and `If-Unmodified-Since` on PUT and Complete;
  `If-None-Match` and `If-Unmodified-Since` on DELETE
- Ignored: `If-Modified-Since` on PUT, Complete and DELETE (RFC 9110 gives it no meaning outside GET and HEAD); every
  condition header on DeleteObjects, whose conditions are in its XML, and on CreateMultipartUpload and UploadPart,
  which replace no object. S3 defines none there
- `If-Match` together with `If-None-Match` on a write is `InvalidRequest`: they contradict each other (today `If-Match`
  is silently dropped). An unparsable time or size is `InvalidArgument` in a header and `MalformedXML` in a
  DeleteObjects body, which then deletes nothing
- A Complete whose condition fails leaves the upload and its parts as they were: the client can complete it again with
  another condition, or abort it
- A Complete repeated after it succeeded, or while the first is still running, still answers success, whatever its
  condition: `Multipart.retried` recognises the object by its parts, as today. So Complete does not have PUT's
  lost-reply problem ("A Complete overtaken by its own repeat", below)

## Design: L

- `WritePrecondition` stays as it is; `IfMatch("*")` means any object. It gains `check(existing: Option[ObjectInfo]):
  Either[S3Error, Unit]`, the write rows of the table, which every backend uses
- A `DeleteCondition(etag, lastModified, size)`, each optional, with a like `check`. `DeleteObjectRequest` and
  `ObjectIdentifier` get an optional one, `None` by default. Results still carry the identifier sent
- `ObjectOperations`, `DeleteObjectsOperation` and `ObjectHeaders` parse the conditions instead of refusing them
- The in-memory backend implements all of it under its lock: PUT checks before reading the body and again at commit;
  Complete checks once the upload is found and its parts are valid
- `StorageBackend`'s scaladoc states the contract, replacing "Phase 2"

## Design: A

### The check at commit

`ObjectStore.stageEntry` takes the optional condition. It already reads the index leaf, stages the matching requirement
(DoesNotExist or the key's revision) and confirms a held key with a settled read. With a condition:

- **Held**: once the settled read confirms the revision, the condition is checked on that value. False: the transaction
  is aborted with the condition's error, which ends the request
- **Absent, `If-None-Match: *`**: proceeds, with no further read. If the leaf read was stale, DoesNotExist rejects the
  commit and the retry judges again
- **Absent, `If-Match`**: a settled read confirms the absence before 404 is answered. If it finds the key, the leaf read
  was stale: `KeyNotAtRevision`, an ordinary retry

So the value the condition was judged on is the value the commit requires. Small PUT, large PUT (`IndexTarget`) and
Complete (`commitComplete`) all go through it.

### Unknown outcomes

- **Small PUT**: as today. Its own write id is success; the state it required means it did not commit, and it tries
  again, judging the condition afresh; anything else is 500, never 412, since the attempt may have won and been
  overwritten
- **Large PUT, Complete**: as today, the Staging key, or the upload record, proves the commit. The condition is judged
  again only by an attempt that follows a proven non-commit
- **Delete**: today anything but the entry required counts as success. With a condition, another live entry at the key
  proves nothing, so it is 500. A tombstone or an absent key is still success

### The early check

- **PUT, any size**: after the bucket record is read and before any of the body, a settled read of the key judges the
  condition. A failure cancels the body and nothing is staged. Only conditional PUTs pay for this read
- **Complete**: after the parts are validated and before an assembly is built, for the same reason. An upload that is
  gone is answered first, by `retriedAnswer`
- The commit decides; the early check only saves work. If the state changes between them, the commit's answer stands
- A large PUT failing at commit runs `Staging`'s failure transaction (FreeObject); an assembly runs its own (FreeTree,
  never the parts' segments). Both exist

### A Complete overtaken by its own repeat

A client that times out during a long assembly sends the same Complete again, so two can run at once. The second may
read the upload as live, then find the object the first one just committed, and see its condition false. It must not
answer 412. So when a Complete's condition is false, at the early check or at commit, a settled read of the upload
record comes before the answer:

- still live, at the revision this Complete read: no Complete of the upload had committed when the condition was judged,
  and the condition's error is the answer
- anything else: Complete starts again from its first step, which answers through `retriedAnswer`

`stageEntry`'s failure must therefore reach Complete in a form it can tell from a final error; an assembly runs its
failure transaction first, as it does when it is lost (`AssemblyLost`). Only failing conditional Completes pay for the
read.

### Delete

`delete` checks the condition on the entry its settled read returned; the tombstone already requires that revision. A
collision reads and checks again. `deleteMany` passes each identifier's condition on.

## Testing

- **L**: header and XML parsing, including every refusal; the conformance suite covers the behaviour table, Complete
  leaving its upload usable, and concurrent writers on one key with exactly one winner. The tests that expect
  `NotImplemented` go
- **A**, on the in-memory network, with the existing seams (`indexWrite`, `confirmHeld`, `putPrepared`, `completeRead`,
  `completePrepared`):
  - several gateways race `If-None-Match: *`, and `If-Match` on one ETag: one winner, all others 412, for small PUT,
    large PUT and Complete (the `If-Match` writers with different contents)
  - two Completes of one upload overlap, the first committing at the `completeRead` seam or between the second's
    uploads write and index write: both answer success, with and without an assembly
  - lagging stores: a stale leaf read never yields a wrong 412 or 404
  - each row of "Unknown outcomes", with the attempt having committed and not
  - a condition that turns false between the early check and the commit; nothing staged is left behind
  - `PinAudit` stays clean
- **s3-tests**: a `phase2-pass-list.txt` in L beside Phase 1's, checked by the same runner. This item adds these ceph
  tests, run against both the in-memory server and `scripts/cluster.sh`'s hosts:
  - `test_put_object_ifmatch_{good,failed,overwrite_existed_good,nonexisted_failed}`,
    `test_put_object_ifnonmatch_{nonexisted_good,overwrite_existed_failed}`
  - `test_atomic_conditional_write_1mb`, `test_atomic_dual_conditional_write_1mb`
  - `test_delete_object_if_match`, `..._last_modified_time`, `..._size`, and the same three of `test_delete_objects_`
- Expected to keep failing, by the `If-None-Match` decision: `test_put_object_ifnonmatch_{good,failed}`,
  `test_put_object_if_match`, `test_multipart_put_object_if_match`. The variants that need versioning are Phase 3
- L's `scripts/smoke/smoke_boto3.py` gets a conditional PUT and a conditional delete

## Order of work

L first (interface, in-memory backend, conformance, pass list), then `publishLocal`, then A. Then remove item 1 from
`Todo.txt`, and update both `CLAUDE.md` files and L's `Backlog.txt`, which lists these as refused.

## Left to the builder

- Names and signatures, how the pass lists are passed to the runner, and the error text
- How a false condition is told from a final error between `stageEntry` and Complete
- Whether `stageEntry` takes the condition or a check function, as long as all three callers share it
