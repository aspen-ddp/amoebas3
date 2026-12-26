# Accounts and bucket permissions

Date: 2026-12-26. Status: implemented. It is item 5 of Phase 2 (`Todo.txt`).

"L" is `../async-s3-server`, "A" is this repository. "Decided" marks what the user decided or was shown and did not
object to; "my call" marks choices made while writing this, open to correction.

## Intent

Prepare for full S3 permissions compliance (bucket policies, user policies, perhaps real ACLs), which comes later. This
item builds what those will sit on: S3's ownership model, a check of every operation that asks S3's own question (may
this principal perform this action on this resource?), and a first, simple source of answers: per-bucket grants.

Before this item any valid key could read, write and delete in every bucket.

## Goals

- An access key belongs to an **account**. Buckets, objects and uploads are owned by accounts
- Every operation is checked. By default only a bucket's owner has access to it
- An administrator can grant another account read, write or both on a bucket, and revoke it
- A changed grant holds for every request that starts after the change, on every gateway
- No read is added to any object operation, except one to a CopyObject between two buckets
- Policies can later be added as further rules in one place, without touching the operations

## Non-goals

- Users inside accounts, bucket and user policies, real ACLs, anonymous (public) access, roles, temporary credentials
- Granting over S3. An owner gains that with bucket policies
- An S3 superuser. The administrator is whoever can run `amoebas3` commands against the Aspen system
- 12-digit AWS account numbers and ARNs. An account record can gain them with policies
- Disabling a whole account: its keys are disabled one by one

## Anti-goals

- An operation that skips the check, or a check made on another bucket than the one operated on
- Accepting a request for public or shared access and silently not providing it
- Formats that would force stored buckets or objects to be rewritten when users inside accounts arrive

## Approaches

**Who owns things.** The user chose the first.

- **Chosen: accounts, without users inside them for now.** An account's keys act like AWS root keys. Users inside
  accounts come together with the policies that make them useful. Stored ownership is final from the start
- Accounts with users now: needs a stopgap "admin" flag that policies would replace
- Flat users: the same thing under a name that would have to change

**Where the check runs.** The user chose the first.

- **Chosen: the library decides, the backend asks.** Each request carries a function from the library, which the backend
  calls on the bucket's owner and grants as it has just read them. No extra read, and the check is on the very bucket
  operated on. S3's rules live once, in L. L already works this way (`GetObjectRequest.select`). Every operation of
  every backend must make the call, so the field is mandatory and conformance covers each operation
- The library checks before calling the backend: one place, but a further settled read per request, or a cache that
  delays revocation; and the bucket may be deleted, and its name reused by another account, in between
- The backend decides alone: every backend would implement S3's rules, and later the policy language

## Behaviour

### Who may do what (decided)

"Owner" is the bucket's owner, who may always do everything. The S3 action is the name the check is asked with.

| Operation | S3 action | Allowed to |
|---|---|---|
| GetObject, HeadObject | `s3:GetObject` | read |
| GetObjectTagging | `s3:GetObjectTagging` | read |
| ListObjects (V1, V2), HeadBucket | `s3:ListBucket` | read |
| ListMultipartUploads | `s3:ListBucketMultipartUploads` | read or write |
| ListParts | `s3:ListMultipartUploadParts` | write |
| PutObject, CreateMultipartUpload, UploadPart, CompleteMultipartUpload | `s3:PutObject` | write |
| AbortMultipartUpload | `s3:AbortMultipartUpload` | write |
| DeleteObject, each key of DeleteObjects | `s3:DeleteObject` | write |
| CopyObject, UploadPartCopy | `s3:GetObject` on the source, `s3:PutObject` on the target | read there, write here |
| GetBucketLocation, GetBucketVersioning | their own names | read or write (my call: clients ask before writing) |
| DeleteBucket, Get and PutBucketAcl, Get and PutObjectAcl | their own names | owner only |
| CreateBucket | `s3:CreateBucket` | every account |
| ListBuckets | `s3:ListAllMyBuckets` | every account; it lists the buckets it owns |

- Write does not include read. A write-only account can still overwrite and delete
- Conditions follow AWS's documentation: `If-Match` on a write (`*` included), and an ETag to match on a delete, need
  `s3:GetObject` besides the operation's own action, so a write-only account cannot test an ETag. `If-None-Match: *`,
  and `If-Match: *` on a delete, do not. A size or a date to match on a delete, of which AWS says nothing, needs it as
  an ETag does (my call)
- Rights hold for the whole bucket. Who wrote an object is recorded and shown, but gives no rights: the writer of an
  object in another's bucket cannot read it without a read grant, and the bucket's owner can always read it
- Grants are made by the administrator only

### Answers

- Refused: 403 `AccessDenied`. A missing bucket is `NoSuchBucket` for everyone, as on S3
- The check comes before anything else about the bucket's content: a refused caller never learns whether a key or an
  upload exists or a condition holds, and none of its body is read. Checks of the request alone (malformed arguments)
  may come first, as today
- CompleteMultipartUpload and DeleteObjects are the exception for the body: their XML (at most 8 MiB and 1 MiB) is read
  and parsed before the check. The backend's call, which makes the check, needs what it says, and checking before it
  would take one more settled read. Nothing about the bucket is told by it
- DeleteObjects answers 200 with an `AccessDenied` error for each key refused, as S3. A missing bucket fails it whole
- CreateBucket of a name another account has: `BucketAlreadyExists`, as today
- A request without a signature stays refused as today

### Timing (decided)

- A grant or revocation holds for the next request on every gateway. A request that has passed its check finishes
- UploadPartCopy is the exception: the library's default makes three calls of the backend, and checks the target in
  two of them, before the source is read and again as the part is written. A grant on the target revoked in between
  refuses the copy, with nothing written
- A disabled or removed key works for up to `--credential-cache-ttl` (10 s), as today
- A write must never land in a bucket it was not checked against. A retry or a commit that finds another incarnation
  of the bucket (another `creation_id`) than the one checked is checked again on that one, or fails `NoSuchBucket`,
  whichever that path does now. After an attempt that may have committed, the rules for unknown outcomes stand: never
  `AccessDenied`, but `ServiceUnavailable`

### Expected owner (my call)

`x-amz-expected-bucket-owner` and `x-amz-source-expected-bucket-owner`, ignored before, are honoured: an account id
other than the bucket's owner is `AccessDenied`, for everyone. The check has the owner at hand, and ignoring a safety
header is worse than refusing. The id compared is the account's 64-digit id. CreateBucket and ListBuckets have no bucket
to compare with, and ignore the header.

### ACLs

There are no ACLs: every bucket and object answers as "private", and requests to set anything else are refused, as AWS
does for a bucket with ACLs disabled.

- **GetBucketAcl, GetObjectAcl**: an `AccessControlPolicy` with the owner and one grant, `FULL_CONTROL` to that owner
  (`CanonicalUser`). An object's owner is the account that wrote it. The bucket, or object, must exist
- **PutBucketAcl, PutObjectAcl**: succeed, changing nothing, for `x-amz-acl: private` or a body that says what GET
  answers: one grant, `FULL_CONTROL` to the owner's id, and no other owner. A grantee that also names a group or an
  email address, or whose `xsi:type` is not `CanonicalUser`, is another one. Both at once: `InvalidRequest`. A body that
  does not parse, or has an element where no ACL has one, or neither: `MalformedACLError`
- **ACL headers on CreateBucket, PutObject, CopyObject, CreateMultipartUpload**: `x-amz-acl: private` is accepted.
  Before, every value was ignored
- `x-amz-acl: bucket-owner-full-control` is also accepted for objects (my call): it is true here, and clients writing
  into another account's bucket send it, as AWS expects them to
- Everything else, every `x-amz-grant-*` header included: 400 `AccessControlListNotSupported`. An unknown `x-amz-acl`
  value: `InvalidArgument`. All refused before a body is read

Refusing the headers (my call) costs seven tests of the Phase 1 pass list, which set public ACLs and passed only because
the ACL was ignored: `test_object_raw_authenticated{,_bucket_acl,_bucket_gone,_object_acl,_object_gone}`,
`test_object_raw_get_object_acl` and `test_post_object_authenticated_request_bad_access_key`. They leave the list, with
the reason noted in it. `test_object_raw_response_headers` sets only private ACLs, and stays. The alternative, ignoring
the headers, tells a client its object is public when it is not.

## Design: L

- **`AccountId`**: a type of its own, 64 lowercase hex digits, the form of S3's canonical user ids. It replaces the
  `String` owner everywhere in the storage interface, so that no access key id is taken for an owner by mistake. Its
  text is what responses show as `ID`, and as `DisplayName` too, as today with the key id: account names are the
  administrator's and are not shown to other accounts (my call; it also needs no lookup)
- **`Credentials`** gains the account the key belongs to, so one lookup authenticates and identifies.
  `RequestContext` carries the account beside the access key id. Later, a principal inside an account goes here
- **The check**: one component of L answers (principal, S3 action, bucket, key) against a bucket's **`BucketAccess`**:
  its owner and its grants, each an account with read, write or both. The table above is its only rule for now, held as
  data in one place. The handler builds from it the function each request carries, of the shape
  `BucketAccess => Either[S3Error, Unit]`; the expected-owner check is part of that function
- **Requests**: every request naming a bucket has a mandatory `authorize` field, without a default.
  CopyObject and UploadPartCopy have a second for the source. DeleteObjects' is per key, as S3 judges each, even though
  today's answers are equal. CreateBucket and ListBuckets have none. The function is pure and may be called repeatedly
- **Contract** of `StorageBackend`: call `authorize` on the access of the bucket incarnation acted on, before anything
  else is read, revealed or changed, and before the body is read; its `Left` fails the call, cancelling the body. An
  access change that completed before a call began is seen by it
- The default `uploadPartCopy` passes the target's check to `listParts` and `uploadPart`, the source's to `getObject`.
  Both sides must be checked before any of the source is read. That the target is checked twice is part of the contract
  (Timing)
- **Router**: `?acl` on buckets and objects, GET and PUT, leaves the unsupported subresources. The ACL calls use
  `headBucket` and `headObject` with their own actions; the interface gains no ACL operation
- **InMemoryBackend** keeps grants per bucket, with a method to set them that is not part of the interface
- **StandaloneServer**: each `--key` gets an account of its own, whose id is the SHA-256 of the access key id in hex
- **Conformance**: a new area, mixed into `StorageBackendConformance`. The suite supplies two hooks: one making a fresh
  account the backend accepts as an owner (default: a random id), and one setting a bucket's grants (no default). It
  tests each operation refused to a stranger, with nothing changed and the body cancelled; each right allowing exactly
  its rows of the table; both sides of a copy; a revoked grant; a bucket recreated by another account under the same
  name; `authorize` called before NoSuchKey, NoSuchUpload and condition failures

## Design: A

### Formats

- **Accounts tree**: a fourth tree of the service root (`ServiceTree`). One tree holds two kinds of entries, told
  apart by a prefix byte: account id -> record (name, created, `removing`, `no_buckets`), and account name -> id.
  One tree, not two, because creating an account writes both entries in one transaction, and Aspen refuses first inserts
  into two empty trees rooted in one object
- `AccessKeyRecord` gains the account id
- Owners in `BucketRecord`, `ObjectEntry` and `UploadRecord.Live` become the 32 bytes of an account id
- `BucketRecord` gains its grants: account id (32 bytes), read, write. At most 100 (decided), so about 4 KB. Where the
  service's trees have small nodes there is room for fewer: a grant that would make the record larger than half a node
  of the bucket registry is refused
- Damaged values: a grant that is malformed gives no rights, and is logged; the next change of the bucket's grants drops
  it. A bucket whose owner is malformed belongs to no one: only grants give access, and deleting it is the
  administrator's. `bucket-delete-damaged` accepts such a bucket (my call). An owner of 32 zero bytes counts as
  malformed too: it is what a malformed id is shown as, and nobody's. A malformed object owner never fails a read or
  listing; it is shown as an id of zeros. A key whose account id is malformed does not authenticate

An account id is 32 random bytes, chosen at creation, permanent and never reused. Names are 1 to 64 letters, digits,
`.`, `_` and `-`, unique in the service, and can change. No name may have the form of an id, so commands take either.

### The check

Every operation but CopyObject already starts with a settled read of the bucket's record. There it builds the
`BucketAccess` and calls `authorize`, with no other read.

CopyObject today reads the source's entry, and its data if it has no root object, before the target's record, which it
reads only in its commit. Between two buckets it now reads and checks the target's record first: one settled read more
(my call). Otherwise a caller who may not write the target would learn whether the source exists and meets a condition,
and have its data read, before being refused. Within one bucket, the source's record serves both checks.

The paths that read the record again (`prepareGuardLive`, and each retry's start) compare the incarnation, as Timing
says: a request's `AccessCheck` remembers the incarnation it passed, and judges only another one. Reading a record and
authorizing are one step in the code (`BucketRegistry.get`), so that a new operation cannot take the record without
being checked. Background work, and the administrator's grant commands, have their own, unchecked way in
(`getUnchecked`), and a test keeps the list of who uses it.

A DeleteBucket that finds no bucket, but may be the retry of one answered `ServiceUnavailable` whose deletion went on,
is answered success only if its caller was allowed to delete that bucket; anyone else gets `NoSuchBucket`.

### Changing grants

A grant change rewrites the bucket's record under its revision as read (settled), which is its pin. It can collide with
a split of the index's or uploads' root, which rewrites the same record: either retries, and each keeps the other's
fields. A change is refused on a bucket that is missing, being deleted, recreated since the change began, or whose state
is damaged or lost.

After an attempt whose outcome is unknown the record is read again:

- the wanted grants present: done
- the record still at the revision that attempt required: it is tried again. The attempt has not committed, and as both
  require that revision, only one of them can
- anything else: the change fails, saying that its outcome is unknown and to check `grant-list`. Writing again could
  undo what another administrator changed since. A root split alone can cause this

### Accounts

- **Create**: both entries inserted, each required absent. Neither insert is a pin, and the pinned insert of the other
  registries takes one key only, so the transaction is pinned by the service's root object: it rewrites the tree's root
  there if it makes the tree's first node, and otherwise bumps the object's version at the revision read. Creates of
  accounts are thus serialized. After an unknown outcome, a record under this call's id means success. Without one the
  call fails, saying to check `account-list`: the account may have been made and removed since, and a removed id must
  not come back
- **Rename**: the record rewritten at its revision, the pin, the old name's entry deleted, the new one inserted. After
  an unknown outcome it goes by the rule of a grant change: the wanted name is success, an unchanged record is tried
  again, and anything else fails, saying to check `account-list`, as another rename may have followed
- **Add a key**: also guards the account's record as live. After an unknown outcome, a key of this call's account and
  secret means success, and any other key under the id that the id is taken. No key at all fails the call, saying to
  check `key-list`: the key may have been added and removed since
- **Enable, disable or remove a key**: after an unknown outcome by the rule of a grant change, saying to check
  `key-list`. For a removal no key is success, and a changed one may be another key, added since
- **Create a bucket**: also guards the owner's record as live (one settled read more; creates are rare). An owner that
  is missing or being removed is `AccessDenied`
- **Remove**: refused while the account owns a bucket. Checking and removing must not let a bucket slip in between, so:
  1. mark the record as removing: from then on no bucket or key can be added
  2. scan the bucket registry. If the account owns a bucket, make it live again and fail, naming the buckets
  3. if it owns none, record that in the mark (`no_buckets`). It stays true, as no bucket can be added under the mark
  4. delete its keys, then its two entries

  Steps 2 and 3 require the mark at the revision read before the scan, so of two removals that found different things
  only one goes on, and the other starts over. A mark with `no_buckets` is never taken back: a removal that finds it
  goes on to step 4 without a scan. So an account is live with all its keys, or it goes. A removal interrupted before
  step 3 is finished, or undone, by running it again; one interrupted later is only finished. Buckets whose owner is
  unreadable do not block it. Grants to a removed account stay and give nothing, as ids are never reused; `grant-list`
  shows the id, and `revoke` takes it. Objects it wrote in others' buckets keep its id as owner

### Commands

```
amoebas3 account-create  <service> <name>               # prints the name and id
amoebas3 account-list    <service>                      # name, id, "removing" if a removal was interrupted
amoebas3 account-rename  <service> <account> <new-name>
amoebas3 account-remove  <service> <account>            # its keys go too; refused while it owns buckets
amoebas3 key-create      <service> <account>
amoebas3 key-add         <service> <account> <key-id> <secret>
amoebas3 key-list        <service>                      # now also each key's account
amoebas3 grant           <service> <bucket> <account> read|write|read-write
amoebas3 revoke          <service> <bucket> <account>
amoebas3 grant-list      <service> <bucket>             # the owner first
```

- `<account>` is a name or an id. `key-enable`, `key-disable` and `key-remove` are unchanged
- `grant` sets the account's rights: granting `read` to one that has `write` leaves it `read` alone (my call). Granting
  to the owner is refused, and so is revoking from it, which would seem to take its access away. Revoking a grant that
  is not there succeeds
- `bench` creates an account of its own if the service has none by its name, for its buckets
- `scripts/cluster.sh --key ID:SECRET` creates an account for each key, named after the key id, which must therefore be
  a valid account name

- `account-remove` is waited for without limit, as it reads the whole bucket registry and key tree and deletes keys one
  by one. The other commands that change something get 2 minutes, those that only read 30 s. A change not answered in
  time says that it may have been made, and which list to check
- A service without an accounts tree, made before this change, is refused by every command, and by `serve`

## Testing

- **L**: the table, every operation against every combination of rights, checked as data; the ACL answers and refusals,
  headers and bodies; expected owner on both sides; a router test for `?acl`; conformance on the in-memory backend
- **A**, on the in-memory network:
  - conformance, with accounts created through the service and grants set through the grant code
  - a grant changed on one gateway is seen by the next request on another; a disabled key stops within the cache's time
  - an upload in progress when its grant is revoked finishes; a PUT whose bucket is deleted and recreated by another
    account before its commit never writes there
  - no object operation makes more settled reads than before, but the one of a CopyObject between two buckets
  - a grant change colliding with a root split of the index, both kept; every unknown outcome of each new write
  - account removal racing a bucket creation and a key addition, interrupted after each step and run again
  - 100 grants fit; the 101st is refused; damaged grants and owners
  - `PinAudit` stays clean
- **s3-tests**: `run.sh` needs each account's id for its configuration. It asks the running server (ListBuckets answers
  the caller's own id), so it works on the standalone server and on amoebas3 alike. Expected on the Phase 2 list:
  `test_bucket_acl_default`, `test_object_acl_default`, `test_bucket_acl_canned_private_to_private`,
  `test_access_bucket_private_object_private`, `test_access_bucket_private_objectv2_private` and
  `test_object_copy_not_owned_bucket`, plus any other the run shows passing for the right reason. Tests that need
  public or per-user ACLs keep failing
- **Three hosts**: the full s3-tests run, the smoke scripts, and a check with two accounts through a real client:
  refused, granted read, granted write, granted both, revoked, and the first account removed (`scripts/accounts.sh`)

## Order of work

1. L: `AccountId`, credentials, the check, requests, ACL calls, in-memory backend, conformance, standalone server,
   s3-tests runner and lists, smoke scripts; `publishLocal`
2. A: accounts tree, keys, owners in the formats, account and key commands, scripts
3. A: the check in every operation, grants, and their commands; conformance
4. Validation on three hosts
5. Remove item 5 from `Todo.txt` and correct the later items that say "user"; update both `CLAUDE.md` files and
   READMEs, and the design of 2026-12-16 where it says any key has full access

A does not compile against L's new interface until 2 and 3 are both far enough along; how to stage that is the plan's.

## Left to the builder

- Names of types, fields, keys and field numbers, and error texts
- How the check's table is represented, and how reading a record and checking it are made one step
- How a test counts settled reads
