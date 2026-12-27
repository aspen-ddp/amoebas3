# Public ACLs and Object Ownership Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let a bucket's owner make its listing, or single objects, readable by everyone or by every account through ACLs, with Object Ownership turning ACLs on or off.

**Architecture:** async-s3-server parses ACLs and ownership, and its `Authorization` judges them. A bucket's ACL is judged on its access; an object's by `JudgedRead`, on the info every read already hands the core before any data is sent. amoebas3 stores the bucket's two values in its record and an object's in its index entry.

**Tech stack:** Scala 3, ScalaTest, ScalaPB, Aspen, boto3 through `uv`.

**Spec:** `docs/superpowers/specs/2026-12-26-public-acls-design.md`. Read it with every task: its tables hold the exact statuses, codes and rules, which this plan does not repeat.

## Global constraints

- "L" is `/home/rakis/devel/async-s3-server`, "A" is `/home/rakis/devel/amoebas3`. Tasks 1 to 4 are in L, 5 to 7 in A. Commit on `main` in each; do not push
- Commit messages end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- Scala 3 quiet syntax, `if/then/else` indented, lines up to 120 characters, comments in the style of their file
- L's `core` gets no library dependency
- Damage never reads as public: an unknown ACL is private, an unknown ownership is `BucketOwnerEnforced`
- Never store an ACL that is not enforced. Public writes and named grants stay refused
- Buckets with ACLs off or ignored make no more settled reads than today
- A: every transaction is pinned; `amoebas3.proto` changes in place, with no migration
- Before Task 1, copy this plan to `docs/superpowers/plans/2026-12-26-public-acls.md` in A and commit it

Paths: in L, `CORE` is `core/src/main/scala/io/github/aspen_ddp/asyncs3`, `CORETEST` the same under `core/src/test`, `KIT` is `testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit`. In A, `AMOEBA` is `src/main/scala/io/github/aspen_ddp/amoebas3`, `AMOEBATEST` the same under `src/test`.

## Review focus

1. A public object copied onto itself to change its metadata, without an ACL header: it becomes private (Tasks 3 and 6)
2. An owner's presigned PUT with `x-amz-acl=public-read` in the URL: the object is public (Task 3)
3. An upload begun with `public-read` and completed after ACLs were turned off: it completes, and is not readable (Tasks 3 and 6)
4. PutObjectAcl on a key with spaces, `+`, `é` or `?`, percent-encoded: the right object changes (Task 3)
5. ACL bodies as SDKs send them, with no `Owner`, other prefixes for `xsi`, or whitespace: taken (Task 2)

---

### Task 1: The values and the rules (L)

**Files**
- Create: `CORE/storage/Acls.scala`, `CORE/s3/OwnershipDocument.scala`, `CORE/s3/AclHeaders.scala` (moved out of `AclOperations.scala`)
- Modify: `CORE/storage/BucketAccess.scala`, `CORE/s3/Authorization.scala`, `CORE/s3/S3Error.scala`
- Test: `CORETEST/s3/AuthorizationSuite.scala`; create `CORETEST/s3/AclHeadersSuite.scala`, `CORETEST/s3/OwnershipDocumentSuite.scala`

**Interfaces, produced**

```scala
// storage
enum CannedAcl: case Private, PublicRead, AuthenticatedRead
enum ObjectOwnership(val name: String):   // names as in S3
  case BucketOwnerEnforced, BucketOwnerPreferred, ObjectWriter
/** `bucketOwnerFullControl`: the write carried bucket-owner-full-control. PutObjectAcl never changes it. */
final case class ObjectAcl(canned: CannedAcl = CannedAcl.Private, bucketOwnerFullControl: Boolean = false)
// BucketAccess, added last:
//   acl: CannedAcl = Private, ownership: Option[ObjectOwnership] = Some(BucketOwnerEnforced)
//   def aclsEnabled: Boolean = !ownership.contains(BucketOwnerEnforced)

// s3
enum AskedAcl:
  case Served(acl: ObjectAcl)
  case Unserved(what: String, public: Boolean)   // public: only public-read-write
object AclHeaders:
  def parse(headers: Headers, onObject: Boolean): Either[S3Error, Option[AskedAcl]]
object OwnershipDocument:
  val MaxBytes: Long = 65536
  def parse(body: Array[Byte]): Either[S3Error, ObjectOwnership]
  def render(o: ObjectOwnership): Array[Byte]
enum ReadAccess: case Allowed, Refused, ByObjectAcl
object Authorization:   // added
  def reading(requester: Requester, access: BucketAccess, key: String): ReadAccess
  def objectAclAllows(requester: Requester, access: BucketAccess, acl: ObjectAcl): Boolean
  /** The rows of "What is refused" after the caller's rights. */
  def takesAsked(access: BucketAccess, asked: AskedAcl, onObject: Boolean): Either[S3Error, Unit]
  /** For a backend, on the access its change replaces. Private is always taken. */
  def takesAcl(access: BucketAccess, acl: CannedAcl): Either[S3Error, Unit]
  def takesOwnership(access: BucketAccess, ownership: ObjectOwnership): Either[S3Error, Unit]
  def shownOwner(access: BucketAccess, writer: AccountId, acl: ObjectAcl): AccountId
```

- New `S3Action`s, owner only: `GetBucketOwnershipControls`, `PutBucketOwnershipControls`
- New `S3Error`s: `InvalidBucketAclWithObjectOwnership` 400, `OwnershipControlsNotFoundError` 404
- `allows(GetObject)` stays false for `ByObjectAcl`. `allows(ListBucket)` also looks at the bucket's ACL

**Steps**
- [ ] **1. Write the failing tests.** `AuthorizationSuite`:
  - for each requester (owner, `read` grant, `write` grant, other account, unsigned), each ownership (3 and none), each bucket ACL, and `ignorePublicAcls` on and off: `allows(ListBucket)` as "What they give" says, and no other action changed by the ACL
  - `reading` is `ByObjectAcl` exactly for a requester without other rights, ACLs on, not ignored; `restrictPublicBuckets` does not matter
  - for every `S3Action`, as data over `S3Action.values`: `allows(...)` is false where `reading` says `ByObjectAcl`
  - `objectAclAllows`: `AuthenticatedRead` true for an account, false for `Anonymous`; both false once ignored or off
  - `takesAsked`: ACLs off wins over the block, the block over not served; `public-read-write` is 501 unblocked, 403 blocked
  - `takesOwnership(BucketOwnerEnforced)` is refused with a public ACL; `shownOwner`: one case per row of the ownership table
- [ ] **2. Write `AclHeadersSuite` and `OwnershipDocumentSuite`:** every canned name on bucket and object; an unknown one and two different values are `InvalidArgument`; two equal ones count once; any `x-amz-grant-*` is `Unserved`. Documents: each value round trips; no rule, two rules, two values, an unknown value or element, and text that is not XML are `MalformedXML`
- [ ] **3. Run in L** `sbt 'core/testOnly *AuthorizationSuite *AclHeadersSuite *OwnershipDocumentSuite'`. Expected: does not compile
- [ ] **4. Implement.** Keep `AclHeaders.check` for its callers until Tasks 2 and 3 replace it
- [ ] **5. Run in L** `sbt test`. Expected: all pass
- [ ] **6. Commit:** `ACLs and Object Ownership: values and rules`

### Task 2: Ownership and bucket ACLs (L)

**Files**
- Create: `CORE/s3/OwnershipOperations.scala`, `CORE/s3/SeenAccess.scala`, `KIT/AclConformance.scala`
- Modify: `CORE/storage/StorageBackend.scala`, `CORE/storage/InMemoryBackend.scala`, `CORE/s3/{AclOperations,BucketOperations,PolicyOperations,Router,S3Handler}.scala`, `KIT/StorageBackendConformance.scala`
- Test: `CORETEST/s3/{AclOperationsSuite,BucketOperationsSuite,PolicyOperationsSuite,RouterSuite,PermissionsSuite,UnsignedSuite}.scala`; create `CORETEST/s3/OwnershipOperationsSuite.scala`

**Interfaces, produced**

```scala
final case class CreateBucketRequest(name: String, owner: AccountId,
  ownership: ObjectOwnership = ObjectOwnership.BucketOwnerEnforced)
final case class GetBucketOwnershipRequest(authorize: Authorize, bucket: String)
final case class PutBucketOwnershipRequest(authorize: Authorize, bucket: String, ownership: ObjectOwnership)
final case class DeleteBucketOwnershipRequest(authorize: Authorize, bucket: String)
final case class PutBucketAclRequest(authorize: Authorize, bucket: String, acl: CannedAcl)
// StorageBackend, with the design's defaults
def getBucketOwnership(r: GetBucketOwnershipRequest)(using ExecutionContext): Future[Option[ObjectOwnership]]
def putBucketOwnership(r: PutBucketOwnershipRequest): Future[Unit]
def deleteBucketOwnership(r: DeleteBucketOwnershipRequest): Future[Unit]
def putBucketAcl(r: PutBucketAclRequest): Future[Unit]
/** `check`, remembering the access it was last asked about. */
private[s3] final class SeenAccess(check: Authorize): val authorize: Authorize; def last: BucketAccess
```

- Operations `GetBucketOwnershipControls`, `PutBucketOwnershipControls`, `DeleteBucketOwnershipControls`, routed through `ServedBucketSubresources`; none is in `Authorization.Unsigned`

**Steps**
- [ ] **1. Write the failing tests** over the handler:
  - ownership: GET of a new bucket is `BucketOwnerEnforced`; PUT 200, DELETE 204 twice, then GET 404; another account and unsigned are 403 with the body unread
  - CreateBucket: each value of `x-amz-object-ownership`, an unknown one `InvalidArgument`; `public-read` alone is `InvalidBucketAclWithObjectOwnership`; with `ObjectWriter` it is 403; in both cases no bucket is made
  - PutBucketAcl by header and by body for each served ACL, then GetAcl: the group's grant first, exact URIs `http://acs.amazonaws.com/groups/global/AllUsers` and `.../AuthenticatedUsers`; each GetAcl answer put back is 200
  - bodies without `Owner`, with another prefix for `xsi`, and indented are taken; a second group, a named account and `WRITE` for a group are 501; header and body together stay `InvalidRequest`
  - each row of "What is refused", its body unread where the design says so
  - a public bucket lists unsigned; an authenticated one lists for any account and is 403 unsigned; neither lists uploads
  - policy status: true for a public ACL with ACLs on, blocked or not; false with ACLs off
- [ ] **2. Write `AclConformance`:** ownership and bucket ACL put, read through the access, replaced and removed; a new bucket has ACLs off; a recreated bucket starts anew; enforcing ownership is refused under a public ACL, and `putBucketAcl` under the block, each judged by the order seen when raced; listing stops at the next request after `Private`, ignoring and turning off
- [ ] **3. Run in L** `sbt test`. Expected: does not compile
- [ ] **4. Implement.** PutBucketAcl: headers, then `headBucket` with the rights and `takesAsked`, then the body, then `backend.putBucketAcl`. `InMemoryBackend` calls `takesAcl` and `takesOwnership` under its lock
- [ ] **5. Run in L** `sbt test`. Expected: all pass. Tests that asserted `AccessControlListNotSupported` keep it, as their buckets have ACLs off
- [ ] **6. Commit:** `Object Ownership and public ACLs of buckets`

### Task 3: Object ACLs (L)

**Files**
- Modify: `CORE/s3/{JudgedRead,ObjectOperations,CopyOperation,MultipartOperations,ListOperations,AclOperations,Authorization}.scala`, `CORE/storage/{StorageBackend,InMemoryBackend}.scala`, `KIT/AclConformance.scala`
- Test: `CORETEST/s3/{JudgedReadSuite,AclOperationsSuite,ObjectOperationsSuite,CopyOperationSuite,PartCopyOperationSuite,MultipartOperationsSuite,ListOperationsSuite,UnsignedSuite,PresignedSuite}.scala`

**Interfaces, produced**

```scala
// added last, default ObjectAcl(): ObjectInfo.acl, PutObjectRequest.acl, CopyObjectRequest.acl,
// CreateUploadRequest.acl, UploadInfo.acl
final case class PutObjectAclRequest(authorize: Authorize, bucket: String, key: String, acl: CannedAcl)
def putObjectAcl(r: PutObjectAclRequest): Future[Unit]   // default NotImplemented; NoSuchBucket, NoSuchKey
private[s3] final class JudgedRead(requester: Requester, key: String, expectedOwners: Seq[String]):
  val authorize: Authorize                                // passes Allowed and ByObjectAcl
  def found(info: ObjectInfo): Either[S3Error, Unit]      // AccessDenied unless the access last passed allows it
  def isJudged: Boolean                                   // false: ByObjectAcl was passed and found never called
  def hiding[T](read: => Future[T])(using ExecutionContext): Future[T]   // as today
// Authorization: the actions of a write that asks for an ACL
def writing(precondition: Option[WritePrecondition], asked: Option[AskedAcl]): Seq[S3Action]
```

**Steps**
- [ ] **1. Write the failing tests of reads,** in a bucket with ACLs on and not blocked, holding `public`, `accounts` and `private`:
  - GET, HEAD, both with `partNumber`, CopyObject and UploadPartCopy sources: allowed and refused as "What they give" says, for another account and unsigned
  - a refused caller gets 403 with `If-None-Match` of the right ETag, a wrong `If-Match` and a range beyond the end; the same for a missing key; `NoSuchKey` once the bucket's ACL lets them list
  - a backend that answers a GET without calling `select` is refused, its body cancelled
  - a copy whose source turns private between two attempts is refused at the second
- [ ] **2. Write the failing tests of writes and ACL calls:**
  - `x-amz-acl` on PutObject, CopyObject and CreateMultipartUpload reaches GetObjectAcl; without it an overwrite, a copy and a copy onto itself with `REPLACE` are private
  - a `write` grant with `public-read` or `authenticated-read` is 403 with the body unread; with `private` and `bucket-owner-full-control` it is 200
  - a presigned PUT by the owner with `x-amz-acl=public-read` in its URL makes a public object
  - PutObjectAcl on `/bucket/a%20b%2B%C3%A9%3F` changes `a b+é?` alone; ETag, metadata and Last-Modified stay
  - an upload begun public and completed after ACLs were turned off completes, and is 403 unsigned; public again once they are on
  - `private` put while ACLs are off stays once they are on
  - owner shown by GetObjectAcl, both listings, ListParts and ListMultipartUploads for each ownership; `Initiator` stays the writer
- [ ] **3. Extend `AclConformance`:** the object rows of the design's "L, conformance"
- [ ] **4. Run in L** `sbt test`. Expected: does not compile
- [ ] **5. Implement.** `found(info)` comes before every other use of the info. In `InMemoryBackend.copyObject` set `acl` explicitly, as `source.info.copy` would keep the source's. Remove `AclHeaders.check`
- [ ] **6. Run in L** `sbt test`. Expected: all pass
- [ ] **7. Commit:** `Public ACLs of objects`

### Task 4: Runner, smoke, documents; publish (L)

**Files**
- Modify: `scripts/s3-tests/{cleanup_shim,test_cleanup_shim}.py`, `scripts/s3-tests/phase2-pass-list.txt`, the comment in `phase1-pass-list.txt`, `scripts/smoke/smoke_boto3.py`, `CLAUDE.md`, `README.md`

**Steps**
- [ ] **1. The shim.** Replace `unblocking` with `opening(create_bucket, client)`, set on every S3 client `boto3.client` makes. It returns CreateBucket's own response after these steps: create, without `ACL` if that is `public-read`, `public-read-write` or `authenticated-read`; `delete_public_access_block`; `delete_bucket_ownership_controls`, unless `ObjectOwnership` was given; `put_bucket_acl` with the ACL held back. A failing create raises and nothing follows. Test each case with the fake client first
- [ ] **2. Run** `python3 -m unittest discover -s scripts/s3-tests`. Expected: OK
- [ ] **3. Run** `scripts/s3-tests/run.sh`. Expected: no listed test fails. Add the tests the design expects, and others that pass for the right reason. About 47 are expected: report the count, and look into each expected one that fails
- [ ] **4. `smoke_boto3.py`:** `public_acls(s3)` after `public_reads(s3)`: `public-read` refused in a new bucket; ACLs on and block lifted; one object public and read with a plain unsigned GET, its private neighbour 403; 403 again after `IgnorePublicAcls`
- [ ] **5. Run** `scripts/smoke/boto3.sh`. Expected: `PASS`
- [ ] **6. Documents:** in `CLAUDE.md` the module table, the ACL paragraph, `IgnorePublicAcls`, and the runner's shim; in `README.md` the ACL section and the list of what is missing
- [ ] **7. Run** `sbt test publishLocal`. Expected: all pass, published
- [ ] **8. Commit:** `Public ACLs: s3-tests, smoke test, docs`

### Task 5: Bucket ACL and ownership (A)

**Files**
- Create: `AMOEBA/bucket/AclRecords.scala`, `AMOEBATEST/bucket/AclRecordsSuite.scala`
- Modify: `src/main/protobuf/amoebas3.proto`, `AMOEBA/bucket/{Buckets,BucketRegistry,BucketPublicAccess}.scala`, `AMOEBA/backend/AspenBackend.scala`, `AMOEBA/cmdline/{Admin,Main}.scala`
- Test: `AMOEBATEST/bucket/{BucketPublicAccessSuite,BucketRegistrySuite}.scala`, `AMOEBATEST/cmdline/AdminSuite.scala`

**Interfaces, produced**

```proto
enum CannedAcl { ACL_PRIVATE = 0; ACL_PUBLIC_READ = 1; ACL_AUTHENTICATED_READ = 2; }
enum ObjectOwnership { OWNERSHIP_UNSET = 0; BUCKET_OWNER_ENFORCED = 1; BUCKET_OWNER_PREFERRED = 2; OBJECT_WRITER = 3; }
// BucketRecord: CannedAcl acl = 13; ObjectOwnership ownership = 14;
```

```scala
private[amoebas3] object AclRecords:   // encode and decode of both; Unrecognized decodes as private, or enforced
def create(name: String, owner: AccountId, ownership: ObjectOwnership): Future[BucketInfo]   // BucketRegistry
def setAcl(bucket: String, check: AccessCheck, acl: CannedAcl): Future[Unit]                 // BucketPublicAccess
def setOwnership(bucket: String, check: AccessCheck, ownership: Option[ObjectOwnership]): Future[Unit]
def ownership(bucket: String, check: AccessCheck): Future[Option[ObjectOwnership]]
```

**Steps**
- [ ] **1. Write the failing tests:**
  - `AclRecordsSuite`: round trips; unknown numbers; an unset ownership is `None`; CreateBucket's record says enforced
  - `BucketPublicAccessSuite`, each on the pattern of the block's or policy's test there: `setAcl` and `setOwnership` beside a grant, a root split, a block change and a deletion; `setAcl(PublicRead)` prepared before the block was set is refused; `setOwnership(enforced)` prepared before the ACL turned public is refused; unknown outcomes; in a bucket whose state is lost, closing works and opening does not; in a full record both work; a second gateway sees a change at once
  - `AdminSuite`: the lines `(everyone) list, by ACL` and `(every account) list, by ACL`, their `blocked` forms, and `object ACLs are in force: single objects may be public` only with ACLs on and not ignored
- [ ] **2. Run in A** `sbt 'testOnly *AclRecordsSuite *BucketPublicAccessSuite *BucketRegistrySuite *AdminSuite'`. Expected: does not compile
- [ ] **3. Implement.** Both follow `setBlock`, and judge `takesAcl` or `takesOwnership` on the record of every attempt, as `setPolicy` does, its own uncertain commit recognised first. `Private` and `BucketOwnerEnforced` use `prepareGuardUndeleted`; everything else, a removed ownership included, `prepareGuardSame`
- [ ] **4. Run them again.** Expected: all pass
- [ ] **5. Commit:** `Object Ownership and public ACLs of buckets on Aspen`

### Task 6: Object ACLs (A)

**Files**
- Create: `AMOEBA/objects/ObjectAcls.scala`, `AMOEBATEST/objects/ObjectAclsSuite.scala`
- Modify: `src/main/protobuf/amoebas3.proto`, `AMOEBA/objects/{IndexEntries,ObjectStore,ObjectCopy}.scala`, `AMOEBA/uploads/{UploadRecords,Uploads}.scala`, `AMOEBA/backend/AspenBackend.scala`
- Test: `AMOEBATEST/objects/{IndexEntriesSuite,ObjectCopySuite}.scala`, `AMOEBATEST/uploads/UploadRecordsSuite.scala`, `AMOEBATEST/backend/AspenBackendHttpSuite.scala`

**Interfaces, produced**
- `ObjectEntry`: `CannedAcl acl = 13; bool bucket_owner_full_control = 14;`. `UploadRecord.Live`: the same as 6 and 7
- `ObjectStore.putAcl(request: PutObjectAclRequest): Future[Unit]`, over `ObjectAcls`, as `copy` is over `ObjectCopy`

**Steps**
- [ ] **1. Write the failing tests:**
  - formats: each value round trips in an entry and an upload; an unknown ACL reads as private and is not a damaged entry; `copyEntry` takes the request's ACL, never the source's
  - `ObjectAclsSuite`: inline, one segment, and a tree with two copies: `putAcl` changes the ACL alone, with write id, times and reference count kept and nothing queued for cleanup; the same ACL again writes nothing; missing, deleted and bucket being deleted fail as a PUT there does
  - raced through `SeamStore`'s seams with an overwrite, a delete and a copy sharing the data: both take effect in one order or the other, and the count is right
  - unknown outcomes: committed is recognised; overtaken is `ServiceUnavailable`; a PUT of unknown outcome whose object's ACL was changed since still succeeds
  - `AspenBackendHttpSuite`: settled reads of an unsigned GET of a private object are one with ACLs off and one when ignored, two when on; an upload begun public and completed after ACLs were turned off
- [ ] **2. Run in A** `sbt 'testOnly *ObjectAclsSuite *IndexEntriesSuite *ObjectCopySuite *UploadRecordsSuite *AspenBackendHttpSuite *AspenConformanceSuite'`. Expected: does not compile
- [ ] **3. Implement.** Each attempt of `putAcl`: `readHeld`; done if the ACL is as wanted; `ServiceUnavailable` if `RevisionRetry.isOvertaken`; else one transaction with `prepareGuardSame` and the entry rewritten at the revision read, as a delete requires it, inside `answeringGone`. Count retries under `object.acl`
- [ ] **4. Run in A** `sbt test`. Expected: all pass, `UncheckedReadsSuite` unchanged (the known flaky tests of `Backlog.txt` excepted: run those alone)
- [ ] **5. Commit:** `Public ACLs of objects on Aspen`

### Task 7: Real hosts and documents (A)

**Files**
- Modify: `CLAUDE.md`, `README.md`, `Todo.txt`, `Backlog.txt`, `../aspen/docs/potential_integrations/s3.md`, and the status lines of this design and the policy design

**Steps**
- [ ] **1. Run** `scripts/smoke.sh boto3`, then `scripts/smoke.sh mc`. Expected: exit 0 each
- [ ] **2. Run** `scripts/s3-tests.sh`. Expected: exit 0, with every test Task 4 listed passed and `exceptions.txt` no longer than before
- [ ] **3. Run** `scripts/accounts.sh`. Expected: exit 0
- [ ] **4. Documents:** remove item 8b from `Todo.txt`. In `CLAUDE.md` the rows of `bucket`, `objects`, `uploads` and `backend`, and the paragraph on checks: an object's ACL is judged by the library after the entry is read. In the outline what is done of Phase 2. In the policy design, that ACLs are now served
- [ ] **5. Add to `Backlog.txt`** what was found and not fixed
- [ ] **6. Run** `sbt test`. Expected: all pass
- [ ] **7. Commit:** `Public ACLs: validated on three hosts; docs`, and the outline's change in `../aspen`
