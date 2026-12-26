# Accounts and Bucket Permissions Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Access keys belong to accounts, accounts own buckets and objects, and every S3 operation is checked against the bucket's owner and per-account read and write grants.

**Architecture:** The library (L) turns each request into a pure function `BucketAccess => Either[S3Error, Unit]`, which the backend calls on the owner and grants of the bucket record it has just read. This repository (A) keeps accounts in a new service tree and grants in the bucket record. ACL calls get canned "private" answers in L.

**Tech Stack:** Scala 3, sbt, ScalaTest, ScalaPB, Aspen; bash, Python and boto3 for host checks.

**Spec:** `docs/superpowers/specs/2026-12-26-accounts-bucket-permissions-design.md`

## Global Constraints

- Work on `main` in both repositories; never push. End commits with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- `sbt test` passes at the end of every task in the repository it touched. Known flaky tests are in `Backlog.txt`: rerun those alone. A does not compile against L's new jars until Task 6, so run `publishLocal` in L only at the start of Task 6
- Every transaction has a pin and updates each object at most once. New suites that write run under `audited` (`PinAudit`)
- No object operation gains a settled read, except one of a CopyObject between two buckets
- Formats change in place, with no migration. No type's UUID changes. `amoebas3.proto` does not import Aspen's `codec.proto`
- An account id is 32 random bytes, as text 64 lowercase hex digits. A name is 1 to 64 of letters, digits, `.`, `_`, `-`, and never has the form of an id. At most 100 grants per bucket
- Refused is 403 `AccessDenied`; an ACL that is not "private" is 400 `AccessControlListNotSupported`
- Lines up to 120 characters; Scala 3 quiet syntax; if/then/else on separate lines
- Paths: `A` = `src/main/scala/io/github/aspen_ddp/amoebas3`, `AT` = the same under `src/test`; `CORE` = `../async-s3-server/core/src/main/scala/io/github/aspen_ddp/asyncs3`, `CT` = the same under `src/test`; `KIT` = `../async-s3-server/testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit`

## Review Focus

1. A refused large PUT from a real client: it gets the 403, not a connection reset, and nothing hangs (Task 2)
2. An account name that is empty, 65 characters, non-ASCII, or 64 hex digits: refused with a message, nothing written (Task 7)
3. A key record whose account id is missing or malformed: the key does not authenticate and the damage is logged; not a 500 (Task 6)
4. A bucket deleted and created again under its name: the old bucket's grants are gone (Task 10)
5. A command naming an account, bucket or service that does not exist: one clear line, exit without a stack trace (Tasks 8, 10)

---

### Task 1: L, accounts own things

**Files:** create `CORE/auth/AccountId.scala`; modify `CORE/auth/{Credentials,SigV4Authenticator}.scala`, `CORE/s3/{S3Handler,BucketOperations,ObjectOperations,CopyOperation,MultipartOperations,ListOperations}.scala`, `CORE/storage/{StorageBackend,InMemoryBackend}.scala`, `StandaloneServer.scala` (netty), `KIT/*.scala`; test `CT/auth/AccountIdSuite.scala` (create), `CT/s3/{HandlerTesting,BucketOperationsSuite,...}.scala`, `StandaloneServerSuite.scala`

**Produces:**
- `final class AccountId` in package `asyncs3.auth`, equal by value, `toString` = its text. `AccountId.parse(text: String): Option[AccountId]` (exactly 64 of `0-9a-f`), `AccountId(bytes: Array[Byte])` (`IllegalArgumentException` unless 32 bytes), `.bytes: Array[Byte]` (a copy), `AccountId.hashOf(text: String): AccountId` (SHA-256 of the UTF-8), `AccountId.random()` (`SecureRandom`)
- `Credentials(accessKeyId: String, secretAccessKey: String, account: AccountId)`; `Authenticated` and `RequestContext` gain `account: AccountId` right after `accessKeyId`
- Every `owner: String` of the storage interface becomes `owner: AccountId` (`BucketInfo`, `ObjectInfo`, `UploadInfo`, and the CreateBucket, ListBuckets, PutObject, CopyObject and CreateUpload requests)
- `ConformanceSupport.newAccount(): Future[AccountId]`, overridable, default `AccountId.random()`; it replaces `uniqueOwner()`. `newBucket()` uses it. Object owners in the testkit's helpers become `AccountId.hashOf("OWNER")`
- `HandlerTesting.Creds` and `Other` have accounts `AccountId.hashOf(accessKeyId)`

- [ ] Write failing tests. `AccountIdSuite`: `parse` round-trips; uppercase, 63 and 65 digits and `g` give `None`; `hashOf("a")` is `ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb`. `BucketOperationsSuite`: two keys of one account see the same ListBuckets, and its `Owner` `ID` and `DisplayName` are the account id. `ListOperationsSuite`: `fetch-owner` shows the account id. `StandaloneServerSuite`: `--key a:b` gives the account `hashOf("a")`
- [ ] Run `sbt 'testOnly *AccountIdSuite *BucketOperationsSuite *ListOperationsSuite *StandaloneServerSuite'` in L; expect compile failures
- [ ] Implement; adapt the remaining tests. Update the scaladoc that calls the owner an access key id
- [ ] Run `sbt test` in L; commit "Accounts own buckets, objects and uploads"

### Task 2: L, every operation is checked

**Files:** create `CORE/storage/BucketAccess.scala`, `CORE/s3/Authorization.scala`; modify `CORE/storage/{StorageBackend,InMemoryBackend}.scala`, all of `CORE/s3/*Operation*.scala`, `KIT/*.scala`; test `CT/s3/AuthorizationSuite.scala`, `CT/s3/PermissionsSuite.scala` (create both), `CT/storage/UploadPartCopySuite.scala`, `NettyS3Suite.scala`

**Produces:**
```scala
// storage/BucketAccess.scala
enum Permission:
  case Read, Write
final case class BucketAccess(owner: AccountId, grants: Map[AccountId, Set[Permission]] = Map.empty)
type Authorize = BucketAccess => Either[S3Error, Unit]
object Authorize:
  val Always: Authorize = _ => Right(())      // for tests, and where only the bucket's existence is asked

// s3/Authorization.scala
enum S3Action(val name: String)               // one case per action in the spec's table, name = "s3:GetObject" etc.
object Authorization:
  def allows(account: AccountId, action: S3Action, access: BucketAccess): Boolean
  def authorize(account: AccountId, action: S3Action, bucket: String, key: Option[String],
                expectedOwner: Option[String] = None): Authorize
```
- `authorize: Authorize` is the **first** parameter, without a default, of every request that names a bucket except CreateBucket: `HeadBucketRequest(authorize, name)`, `GetObjectRequest(authorize, bucket, key, ...)`. `CopyObjectRequest` and `UploadPartCopyRequest` begin `(authorize, authorizeSource, ...)`. `DeleteObjectsRequest` begins `(authorize: String => Authorize, ...)`, by key
- `InMemoryBackend.setGrants(bucket: String, grants: Map[AccountId, Set[Permission]]): Future[Unit]`

- [ ] Write `AuthorizationSuite`, failing: the spec's table as data (action, allowed to reader, writer, both), asserted for the owner (always), a stranger (never), and each grant; the test fails if an `S3Action` is missing from it. A wrong `expectedOwner` refuses even the owner; the right one does not help a stranger
- [ ] Write `PermissionsSuite`, failing, through `S3Handler` with `Creds` and `Other` and an in-memory backend:
  - each operation as a stranger is 403 `AccessDenied` (HEAD: 403 without a body), with nothing changed; a missing key or upload is still 403, a missing bucket 404 `NoSuchBucket`
  - each operation under a read, a write and a read-write grant answers as the table says
  - DeleteObjects as a stranger is 200 with `AccessDenied` for each key, and the objects remain
  - a copy with only one side permitted is 403, both ways, for CopyObject and UploadPartCopy
  - a refused PutObject and UploadPart cancel the body without reading it
  - `x-amz-expected-bucket-owner` on every operation naming a bucket, and `x-amz-source-expected-bucket-owner` on both copies: right id 200, wrong or malformed 403. On DeleteObjects a wrong one is 403 for the whole request
- [ ] Add to `NettyS3Suite` (Review Focus 1): a 32 MiB PUT to another account's bucket through `java.net.http.HttpClient` answers 403, and the client's next request succeeds
- [ ] Run those suites; expect failures
- [ ] Implement. Each operation builds its `authorize` from `context.account`, its action, and the expected-owner header. DeleteObjects' opening `headBucket` checks only the expected owner, since each key is judged on its own. GetObjectTagging asks `s3:GetObjectTagging` through `headObject`
- [ ] In `InMemoryBackend`, call `authorize` under the lock right after finding the bucket, before the key, upload or condition. A PUT or part checks before reading its body, and again at its commit only if the name now holds another `BucketState`
- [ ] In the default `uploadPartCopy`, pass `authorize` to `listParts` (the first call, so the target is checked before the source is read) and to `uploadPart`, and `authorizeSource` to `getObject`. No other call is added. Test in `UploadPartCopySuite` that a refused target makes no `getObject` call, and a refused source reads no body
- [ ] State the contract in `StorageBackend`'s scaladoc, in the spec's words ("Contract" under "Design: L")
- [ ] Existing callers in tests pass `Authorize.Always`. Run `sbt test` in L; commit "Every operation is checked against the bucket's owner and grants"

### Task 3: L, conformance of permissions

**Files:** create `KIT/AccessConformance.scala`; modify `KIT/{ConformanceSupport,StorageBackendConformance}.scala`, `InMemoryBackendConformanceSuite.scala`, `PerTestBackendConformanceSuite.scala`, `AspenShapedSuite.scala`

**Produces:** `trait AccessConformance extends ConformanceSupport` with abstract `protected def setGrants(bucket: String, grants: Map[AccountId, Set[Permission]]): Future[Unit]`; part of `StorageBackendConformance`

- [ ] Write the area, building every check with `Authorization.authorize`. Tests: each backend operation refused to a stranger, nothing changed, and `RecordingStream` cancelled with 0 reads; read, write and both allow exactly their rows; each side of CopyObject and UploadPartCopy; a revoked grant refuses the next call; a bucket deleted and recreated by another account refuses the first owner; a refusal wins over `NoSuchKey`, `NoSuchUpload`, a false precondition and a false delete condition; `deleteObjects` allowing one key and refusing another through its by-key function; a `PutObject` whose bucket is deleted and recreated by another account while its body is being read stores nothing in the new bucket
- [ ] Run `sbt 'testOnly *Conformance*'` in L; break one check in `InMemoryBackend` by hand to see a test fail, then restore it
- [ ] Run `sbt test` in L; commit "Conformance: permissions"

### Task 4: L, canned ACLs

**Files:** create `CORE/s3/AclOperations.scala`; modify `CORE/s3/{Router,S3Handler,S3Error,BucketOperations,ObjectOperations,CopyOperation,MultipartOperations}.scala`; test `CT/s3/AclOperationsSuite.scala` (create), `CT/s3/{RouterSuite,S3HandlerSuite}.scala`

**Produces:** `Operation.{GetBucketAcl, PutBucketAcl, GetObjectAcl, PutObjectAcl}`; `AclHeaders.check(headers: Headers, onObject: Boolean): Either[S3Error, Unit]`; `S3Error.AccessControlListNotSupported` (400, "The bucket does not allow ACLs") and `S3Error.MalformedACLError` (400, "The XML you provided was not well-formed or did not validate against our published schema")

- [ ] Write failing tests:
  - GET on a bucket and an object: root `AccessControlPolicy`, `Owner` with `ID` and `DisplayName`, one `Grant` whose `Grantee` has `xsi:type="CanonicalUser"` and that `ID`, `Permission` `FULL_CONTROL`. An object written by another account shows that account
  - PUT: `x-amz-acl: private` 200; the GET's own body sent back 200; `bucket-owner-full-control` 200 on an object, 400 `AccessControlListNotSupported` on a bucket; `public-read`, `x-amz-grant-read`, a body with a second grant, another permission or another grantee, and one with no grant: 400 `AccessControlListNotSupported`; `x-amz-acl: nonsense` `InvalidArgument`; header and body together `InvalidRequest`; neither, or bad XML, `MalformedACLError`
  - all four are owner only: 403 for a read-write grantee, the object's writer included. A missing bucket or key as the owner: `NoSuchBucket`, `NoSuchKey`
  - CreateBucket, PutObject, CopyObject and CreateMultipartUpload under the same header rules, refused before the body is read and before the bucket exists
- [ ] Run `sbt 'testOnly *AclOperationsSuite *RouterSuite *S3HandlerSuite'` in L; expect failures
- [ ] Implement. The known canned values: `private`, `public-read`, `public-read-write`, `aws-exec-read`, `authenticated-read`, `bucket-owner-read`, `bucket-owner-full-control`, `log-delivery-write`. PUT order: headers, then `headBucket` or `headObject` with the action's check, then the body (at most 64 KiB, digests awaited), compared with the owner that read answered. `acl` leaves the unsupported subresources for GET and PUT only
- [ ] Change the tests that used `?acl` as their example of an unimplemented subresource to `?policy` (bucket) and `?retention` (object)
- [ ] Run `sbt test` in L; commit "ACL calls answer private, and refuse anything else"

### Task 5: L, s3-tests, smoke and docs

**Files:** modify `scripts/s3-tests/{run.sh,phase1-pass-list.txt,phase2-pass-list.txt}`, `CLAUDE.md`, `README.md`

- [ ] In `run.sh`, once the server listens, ask it for each key's account id with the venv's boto3 (`list_buckets()["Owner"]["ID"]`), failing with a message if it does not answer, and use it as both `user_id` and `display_name`
- [ ] Move out of the Phase 1 list, leaving one `#` comment that gives the reason (they set public ACLs, now refused): `test_object_raw_authenticated`, `test_object_raw_authenticated_bucket_acl`, `test_object_raw_authenticated_bucket_gone`, `test_object_raw_authenticated_object_acl`, `test_object_raw_authenticated_object_gone`, `test_object_raw_get_object_acl`, `test_object_raw_response_headers`, `test_post_object_authenticated_request_bad_access_key`
- [ ] Add to the Phase 2 list: `test_bucket_acl_default`, `test_object_acl_default`, `test_bucket_acl_canned_private_to_private`, `test_access_bucket_private_object_private`, `test_access_bucket_private_objectv2_private`, `test_object_copy_not_owned_bucket`
- [ ] Run `scripts/s3-tests/run.sh`; expect exit 0. For each newly passing test it reports, read the test: add it if it passes for the right reason
- [ ] Run every `scripts/smoke/*.sh`; expect 0 (77 where the client is missing). A client that sends an ACL now refused is a finding to report, not to work around
- [ ] Update `CLAUDE.md` (identity, the `authorize` contract, ACLs, what is no longer "ignored") and `README.md` (behaviour, pass rate)
- [ ] Commit "s3-tests: accounts and canned ACLs; docs"

### Task 6: A, account ids in keys and owners

**Files:** modify `src/main/protobuf/amoebas3.proto`, `A/credentials/{AccessKeys,AspenCredentialProvider}.scala`, `A/bucket/{Buckets,BucketRegistry}.scala`, `A/objects/{IndexEntries,ObjectStore,ObjectCopy}.scala`, `A/uploads/{UploadRecords,Uploads}.scala`, `A/bench/Patterns.scala`; create `A/accounts/AccountIds.scala`; test `AT/AmoebaS3Suite.scala`, `AT/credentials/AccessKeysSuite.scala`, `AT/objects/IndexEntriesSuite.scala`, `AT/uploads/UploadRecordsSuite.scala`, `AT/bucket/BucketRegistrySuite.scala`, and every suite that builds requests

**Produces:**
- Proto: `AccessKeyRecord.account_id` (`bytes`, 4); `owner` becomes `bytes` in `BucketRecord` (1), `ObjectEntry` (6) and `UploadRecord.Live` (2)
- `AccountIds.encode(id: AccountId): ByteString`; `AccountIds.decode(bytes: ByteString, what: => String): AccountId`, answering `AccountIds.Unknown` (32 zero bytes) and logging an error for anything but 32 bytes
- `AccessKeys.create(account: AccountId)`, `AccessKeys.add(account: AccountId, id: String, secret: String)`, `AccessKeys.list(): Future[List[KeySummary]]` with `KeySummary(id: String, account: AccountId, enabled: Boolean)`
- `BucketRegistry.create(name: String, owner: AccountId)`, `list(owner: AccountId)`
- `AmoebaS3Suite.Owner` and `Stranger`: `AccountId.hashOf("owner")`, `AccountId.hashOf("stranger")`

- [ ] In L, run `sbt publishLocal`
- [ ] Write failing tests: a looked-up key carries its account; one with an `account_id` of 0 or 31 bytes is not found (Review Focus 3); owners round-trip in the three records; a malformed object owner reads and lists as 64 zeros, and a copy of that object works; `list` leaves out a bucket with a malformed owner; `create` over such a bucket is `BucketAlreadyExists`
- [ ] Adapt all call sites: requests get `Authorize.Always` first, string owners become `Owner`. In main code, `AspenBackend` passes requests through and **does not check yet** (Task 9)
- [ ] Implement; run `sbt test`; commit "Owners are accounts; access keys belong to one"

### Task 7: A, accounts

**Files:** create `A/accounts/{Accounts,AccountRemoval}.scala`; modify the proto, `A/service/Service.scala`, `A/credentials/AccessKeys.scala`, `A/bucket/BucketRegistry.scala`, `AT/AmoebaS3Suite.scala`; test `AT/accounts/{AccountsSuite,AccountRemovalSuite}.scala` (create)

**Produces:**
- Proto: `AccountRecord { string name = 1; int64 created_millis = 2; bool removing = 3; }`
- `ServiceTree.Accounts extends ServiceTree(Key(13))`. Keys: byte 1 then the 32 id bytes -> `AccountRecord`; byte 2 then the name in UTF-8 -> the 32 id bytes
- `case class Account(id: AccountId, name: String, createdMillis: Long, removing: Boolean)`
- `class Accounts(service: Service)`: `create(name: String): Future[Account]`; `private[amoebas3] create(name: String, id: AccountId)`; `find(nameOrId: String): Future[Account]`; `list(): Future[List[Account]]` in name order; `rename(id: AccountId, newName: String): Future[Unit]`; `prepareGuardLive(id: AccountId)(using Transaction): Future[Unit]`
- Failures, all with printable messages: `BadAccountName(name)`, `AccountExists(name)`, `NoSuchAccount(nameOrId)`, `AccountBeingRemoved(name)`, `AccountOwnsBuckets(name, buckets: Vector[String])`
- `class AccountRemoval(service: Service)`: `run(id: AccountId): Future[Unit]`, with the test seam `private[accounts] def step(n: Int): Future[Unit]` called after the mark (1), the scan (2), the keys (3)
- `AmoebaS3Suite.newService` also creates the accounts `owner` and `stranger` with the ids of `Owner` and `Stranger`

- [ ] Write `AccountsSuite`, failing: create then find by name and by id; a taken name; each bad name (Review Focus 2); rename frees the old name and keeps the id, onto a taken name fails with nothing changed; 32 concurrent first creates on an empty tree all succeed; two concurrent creates of one name, one wins; create and rename each reported `TransactionOutcomeUnknown` (`net.reportCommitAsUnknown`) after committing, and after not committing
- [ ] Write the guard tests, failing: `AccessKeys.add` for a missing account fails `NoSuchAccount`, for one being removed `AccountBeingRemoved`; `BucketRegistry.create` for either is `S3Error.AccessDenied`; both collide with a mark that commits between their read and their commit
- [ ] Write `AccountRemovalSuite`, failing: an account with keys and no bucket goes, keys included, and its name can be used again with a new id; one owning buckets fails naming them, and can then create a bucket again; interrupted at each step and run again, it ends removed, or live if a bucket is owned; a bucket whose owner is unreadable does not block it; two removals at once; a removal that read the account before another one unmarked it, and before a bucket was then created, removes nothing
- [ ] Run the three suites; expect failures
- [ ] Implement. `create` inserts both keys in one `prepareUpdates`, pinned as `AccessKeys.add` is, with `FirstNodeRace.retried`. `prepareGuardLive` reads the record settled, then guards its key at that revision (`prepareGuardKeys`). Removal: mark under the record's revision (or adopt an existing mark), scan with `BucketRegistry.list`, then either unmark, or delete the account's keys and then both entries, in both cases under **the mark's revision as read before the scan**, so another removal's unmark aborts it
- [ ] Run `sbt test`; commit "Accounts: create, rename, remove, and guards on what is made for one"

### Task 8: A, account and key commands

**Files:** modify `A/cmdline/{AmoebaS3Args,Main,Admin}.scala`, `A/bench/Patterns.scala`, `scripts/cluster.sh`; test `AT/cmdline/{AdminSuite,MainSuite,ServeSuite}.scala`, `AT/bench/PatternsSuite.scala`

**Produces:** `Admin.{createAccount, listAccounts, renameAccount, removeAccount}(client, service, ...)`; `Admin.createKey(client, service, account: String)`, `Admin.addKey(client, service, account: String, id, secret)`; commands and argument order exactly as in the spec's "Commands" (`grant*` and `revoke` come in Task 10); `AmoebaS3Args.account: String`, `newName: String`

- [ ] Write failing tests: each command's parsing, and refusal with an argument missing; `account-create` prints `Created account <name> (<id>)`; `account-list` prints `<name> <id>`, plus ` removing`; `key-list` prints `<key-id> <account-name> enabled|disabled`, the id in place of a name that cannot be found; commands take an account by name and by id; unknown service, account and key messages (Review Focus 5)
- [ ] Implement. `bench` finds or creates the account `amoebas3-bench`, once per run, and owns its buckets with it
- [ ] `cluster.sh`: for each `--key ID:SECRET`, `account-create <service> ID`, then `key-add <service> ID ID SECRET`
- [ ] Run `sbt test`, then `scripts/cluster.sh up --key a:secret && scripts/cluster.sh down`; expect an `S3_ENDPOINT` line. Commit "account-* commands; keys are made for an account"

### Task 9: A, every operation is checked

**Files:** create `A/bucket/AccessCheck.scala`, `AT/bucket/UncheckedReadsSuite.scala`, `AT/backend/PermissionsSuite.scala`; modify the proto, `A/bucket/{Buckets,BucketRegistry}.scala`, `A/objects/{ObjectStore,ObjectCopy,Staging}.scala`, `A/uploads/Uploads.scala`, `A/cleanup/CleanupHandlers.scala`, `A/backend/AspenBackend.scala`

**Produces:**
- Proto: `BucketRecord.Grant { bytes account_id = 1; bool read = 2; bool write = 3; }`, `repeated Grant grants = 9`
- `Buckets.access(name: String, record: BucketRecord): BucketAccess`. A grant with a malformed account id is logged and left out; two grants of one account add up
- `final class AccessCheck(authorize: Authorize)`: `def apply(name: String, record: BucketRecord): Unit`, throwing the `Left`. It remembers the `creation_id` it last passed and does not judge that incarnation again, so a request that passed finishes, and another incarnation is judged. One is made per request. `def and(other: AccessCheck): AccessCheck` applies both
- `BucketRegistry.get(name: String, check: AccessCheck): Future[BucketRecord]` (`NoSuchBucket` if there is none); `getUnchecked(name): Future[Option[BucketRecord]]`, today's `get`; `prepareGuardLive(name, check)`; `prepareGuardSame(name, record)(using Transaction): Future[BucketRecord]`, which holds the bucket live and fails `NoSuchBucket` for another incarnation than `record`'s; `delete(name, gateway, authorize: Authorize)`
- `private[amoebas3] def recordRead(name: String): Unit = ()` in `BucketRegistry`, called by every settled read of a record: a test seam

- [ ] Write `UncheckedReadsSuite`, failing, in the manner of `AspenBoundarySuite`: `getUnchecked(` occurs in main code only in `BucketRegistry.scala` and `CleanupHandlers.scala`
- [ ] Write `PermissionsSuite`, failing, setting grants by writing the record directly:
  - record reads per operation, through `recordRead`: GET, HEAD, DELETE, a listing, CreateMultipartUpload 1; small PUT and small UploadPart 2; CopyObject 2 within a bucket and 3 across two. For UploadPartCopy, a large PUT and Complete, first measure today's number, and assert that it stays
  - CopyObject across buckets, target refused: `AccessDenied` when the source is missing, when its condition is false, and with no read of the source's record
  - a small PUT, a large PUT, an UploadPart, a Complete and a CopyObject in progress when the grant is revoked all finish
  - a small PUT, a CreateMultipartUpload and a CopyObject whose bucket is deleted and recreated by another account just before the commit are `AccessDenied` or `NoSuchBucket`, and the new bucket stays empty
  - a PUT that may have committed (`TransactionOutcomeUnknown`) before its bucket was recreated never answers `AccessDenied`
  - a bucket with a malformed owner: its grantee reads and writes, nobody can delete it, `removeDamaged` accepts it, and still refuses a sound one
- [ ] Run both; expect failures
- [ ] Implement. `ObjectStore.put`'s first read, `delete`'s attempts, `list`, `readHeld` (which takes a check), `Uploads.withBucket` and `AspenBackend.headBucket` go through `get(name, check)`. The small PUT, CreateMultipartUpload and the copy commit through `prepareGuardLive(name, check)`. `Staging`, `Complete.prepare` and `partCommit` use `prepareGuardSame` in place of their own comparison. `deleteMany` reads the bucket once with `AccessCheck(Authorize.Always)`, then each key's delete has a check from `request.authorize(key)`
- [ ] In `ObjectCopy.attempt`: across buckets, `get(target, check)` before `readHeld(source, sourceCheck)`; within one, `readHeld` with `check.and(sourceCheck)`
- [ ] Extend `removeDamaged`, its message and scaladoc to a bucket whose owner is not 32 bytes
- [ ] Run `sbt test`; commit "Every operation is checked on the bucket record it reads"

### Task 10: A, grants

**Files:** create `A/bucket/BucketGrants.scala`, `AT/bucket/BucketGrantsSuite.scala`; modify `A/cmdline/{AmoebaS3Args,Main,Admin}.scala`, `AT/backend/AspenConformanceSuite.scala`, `AT/cmdline/{AdminSuite,MainSuite}.scala`, `AT/credentials/AccessKeysSuite.scala`

**Consumes:** `Buckets.access`, `getUnchecked`, `Accounts.find`. **Produces:**
- `class BucketGrants(service: Service)`: `set(bucket: String, account: AccountId, rights: Set[Permission]): Future[Unit]` (an empty set revokes), `list(bucket: String): Future[BucketAccess]`. Failures: `NoBucketRecord`, `GrantToOwner(bucket)`, `TooManyGrants(bucket)`, `BucketBeingDeleted(bucket)`
- `Admin.{grant, revoke, listGrants}`; commands `grant`, `revoke`, `grant-list`

- [ ] Write `BucketGrantsSuite`, failing: set, replace (`read` over `write` leaves `read`), revoke, revoke again; the owner refused; the 100th accepted, the 101st `TooManyGrants`, while replacing one of 100 works; a missing bucket, and one being deleted, refused; a set colliding with a split of the index's root and with one of the uploads' root, both kept; set and revoke with an unknown outcome, committed and not; 16 concurrent sets for different accounts all kept; a deletion of the bucket started during a set finishes; a bucket recreated under its name has no grants (Review Focus 4)
- [ ] Write failing tests with two gateways of one service: a grant set, then revoked, through the service decides the very next request on both; a key disabled stops on the second gateway once a `ManualTicker` passes the cache's time
- [ ] Mix `AccessConformance` into `AspenConformanceSuite`: `setGrants` through `BucketGrants.set`, `newAccount()` through `Accounts.create` with a unique name
- [ ] Write failing command tests: `grant` prints `<account> may read|write|read and write <bucket>`; `grant-list` prints `<name> owner`, then `<name> read|write|read-write` in name order, the id for a removed account; `revoke` takes that id; a right other than `read`, `write`, `read-write` does not parse; unknown bucket and account (Review Focus 5)
- [ ] Run those suites; expect failures
- [ ] Implement. One transaction guards the bucket's state live and rewrites its record at the revision read (the pin). A record whose encoding would exceed half of the service trees' node size is `TooManyGrants` too
- [ ] Run `sbt test`; commit "Grants: grant, revoke and grant-list; conformance of permissions"

### Task 11: three hosts, and docs

**Files:** create `scripts/accounts.sh`; modify `Todo.txt`, `CLAUDE.md`, `README.md`, the spec's status, `docs/superpowers/specs/2026-12-16-s3-server-design.md`, `../aspen/docs/potential_integrations/s3.md` only where it describes this item

- [ ] Write `scripts/accounts.sh` after the model of `scripts/repack.sh` (`cluster.sh up` with two keys, boto3 through uv, exit 77 without it, cluster down on exit). As the second account: every call refused; `grant ... read` allows GET and list and refuses PUT; `write` allows PUT, a multipart upload and DELETE and refuses GET; `read-write` allows a copy both ways; `revoke` refuses the very next GET; `account-remove` of the first is refused while it owns the bucket, and works once the bucket is gone
- [ ] Run `scripts/accounts.sh`, `scripts/s3-tests.sh`, `scripts/repack.sh`, and `scripts/smoke.sh` for `boto3`, `aws-cli`, `rclone`, `restic`, `mc`, `s3fs`; expect exit 0 (77 for a missing client), and nothing added to `exceptions.txt`
- [ ] Docs. `Todo.txt`: remove item 5; item 8 onwards says "account" where it said "user" for an owner. `CLAUDE.md`: an `accounts` row, the `credentials`, `bucket`, `objects`, `backend` and `cmdline` rows, `AccessCheck` and the rule that only background work uses `getUnchecked`, `scripts/accounts.sh`. `README.md`: Running (accounts, keys, grants) and what a grant allows. The 2026-12-16 design: any valid key no longer has full access. The spec: implemented
- [ ] Run `sbt test` in both repositories; commit "Accounts and permissions: validated on real hosts; docs; Todo item 5 done"
