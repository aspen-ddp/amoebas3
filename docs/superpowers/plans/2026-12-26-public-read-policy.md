# Public Read by Bucket Policy Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let a bucket's owner make it, or a prefix of it, readable by anyone without a key, by an S3 bucket policy,
with AWS's Public Access Block on every new bucket.

**Architecture:** async-s3-server parses a policy into a few rules, and its `Authorization` judges every request, signed
or not, on a bucket's owner, grants, rules and block. A backend stores these and passes them to the check. amoebas3
keeps rules and block in the bucket's record, which every request reads anyway, and the policy's text in the bucket's
settings object.

**Tech Stack:** Scala 3, ScalaTest, ScalaPB, Aspen, boto3 through `uv`, `mc`.

**Spec:** `docs/superpowers/specs/2026-12-26-public-read-policy-design.md` (read it with every task: its tables hold the
exact statuses, codes and rules, which this plan does not repeat)

## Global Constraints

- "L" is `/home/rakis/devel/async-s3-server`, "A" is `/home/rakis/devel/amoebas3`. Tasks 1 to 5 are in L, 6 to 8 in A.
  Commit on `main` in each; do not push
- Commit messages end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- Scala 3 quiet syntax, `if/then/else` indented, lines up to 120 characters, comments in the style of their file
- L's `core` has no library dependencies, and gets none
- Never store a policy that is not enforced in full. Damage never reads as public
- No request on an object makes more settled reads than before
- A new bucket has all four block settings on
- A: every transaction is pinned; `src/main/protobuf/amoebas3.proto` changes in place, with no migration
- Limits: a policy of 20480 bytes, JSON nested 32 deep

Paths: `CORE` is `core/src/main/scala/io/github/aspen_ddp/asyncs3`, `CORETEST` the same under `core/src/test`, `KIT` is
`testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit`, all in L. `AMOEBA` is
`src/main/scala/io/github/aspen_ddp/amoebas3`, `AMOEBATEST` the same under `src/test`, in A.

## Review Focus

1. A policy as people write it, indented, with a final newline, escapes (`\/`, `\u002a`) and `Action` in odd case:
   taken, and answered byte for byte (Tasks 1 and 3)
2. Keys with spaces, `+`, `é` or a literal `?`, asked for percent-encoded: matched as decoded (Task 4)
3. An unsigned GET by the bucket's hostname (`bucket.s3.example.com/key`): served like the path form (Task 4)
4. An unsigned POST form or an unknown subresource: `AccessDenied` as today, not a routing error (Task 4)
5. Listing a public prefix over several pages: each page's `prefix` is judged, and the last page is reached (Task 4)

---

### Task 1: Rules, and the policy document (L)

**Files:**
- Create: `CORE/storage/PublicAccess.scala`, `CORE/json/JsonReader.scala`, `CORE/s3/PolicyDocument.scala`,
  `CORE/s3/PublicAccessBlockDocument.scala`
- Modify: `CORE/s3/S3Error.scala`
- Test: `CORETEST/json/JsonReaderSuite.scala`, `CORETEST/s3/PolicyDocumentSuite.scala`,
  `CORETEST/s3/PublicAccessBlockDocumentSuite.scala`

**Interfaces, produced:**

```scala
// storage
/** Literal text, or with `prefix` everything that starts with it. */
final case class KeyPattern(text: String, prefix: Boolean):
  def matches(s: String): Boolean
/** What a bucket's policy gives everyone. `listAll`: listing whatever the prefix; `listPrefixes`: those prefixes only. */
final case class PublicRules(read: Vector[KeyPattern] = Vector.empty, listAll: Boolean = false,
  listPrefixes: Vector[KeyPattern] = Vector.empty, location: Boolean = false):
  def isEmpty: Boolean
object PublicRules: val None: PublicRules
/** `text` is the document as it was put. */
final case class BucketPolicy(text: String, rules: PublicRules)
final case class PublicAccessBlock(blockPublicAcls: Boolean = false, ignorePublicAcls: Boolean = false,
  blockPublicPolicy: Boolean = false, restrictPublicBuckets: Boolean = false)
object PublicAccessBlock: val All: PublicAccessBlock

// json
enum Json: case Obj(fields: Vector[(String, Json)]); case Arr(items: Vector[Json]); case Str(value: String)
           case Num(text: String); case Bool(value: Boolean); case Null
object JsonReader:
  val MaxDepth = 32
  def parse(bytes: Array[Byte]): Either[String, Json]   // Left: what is wrong

// s3, both private[s3]
object PolicyDocument:
  val MaxBytes: Long = 20480
  def parse(body: Array[Byte], bucket: String): Either[S3Error, BucketPolicy]
object PublicAccessBlockDocument:
  val MaxBytes: Long = 65536
  def parse(body: Array[Byte]): Either[S3Error, PublicAccessBlock]
  def render(b: PublicAccessBlock): Array[Byte]
```

- `S3Error.MalformedPolicy(message: String)` 400; `NoSuchBucketPolicy(bucket: String)` 404, "The bucket policy does not
  exist"; `NoSuchPublicAccessBlockConfiguration(bucket: String)` 404, "The public access block configuration was not
  found"; the last two with the extra field `BucketName`

- [ ] **Step 1: Write `JsonReaderSuite`**
  - "values are read": `{"a":[1,-2.5e3,true,false,null,"x"],"b":{}}` with spaces, tabs and newlines around every token
  - "strings are decoded": `"\"\\\/\b\f\n\r\t\u002a\ud83d\ude00é"`
  - "what is not JSON is refused", a `Left` for each: empty, `{`, `{"a":1,}`, `[1 2]`, `01`, `1.`, `+1`, `NaN`, `'a'`,
    `{a:1}`, a raw newline in a string, `"\x"`, `"\u12"`, a lone `"\ud83d"`, `{} {}`, a comment, a byte order mark,
    invalid UTF-8 (`0xff`), and a name twice in one object, `{"a":1,"\u0061":2}` included
  - "32 levels are read and 33 are not", for arrays and objects; 100000 `[` give a `Left`, not a `StackOverflowError`
- [ ] **Step 2: Write `PolicyDocumentSuite`**, with bucket `b`. A helper `policy(action, resource, principal, extra)`
  builds one statement
  - "each way to write it": one statement as object and as array; `Version` absent and both versions; `Id`; `Sid` `""`;
    the three forms of `Principal`; one action or several, `S3:getobject`; each gives the same rules
  - "the rules": `s3:GetObject` on `arn:aws:s3:::b/*` gives `read = Vector(KeyPattern("", true))`; on `b/a/x*` and
    `b/one` gives `KeyPattern("a/x", true)`, `KeyPattern("one", false)`; `s3:ListBucket` on `b` gives `listAll`; with
    `{"StringLike":{"s3:prefix":["p/*","q"]}}` gives both `listPrefixes` and not `listAll`; `s3:GetBucketLocation` gives
    `location`; several statements add up, and a pattern given twice is kept once
  - "what MinIO's client sends", the three statements for `b` with prefix `p` (the condition's pattern `p*`, resource
    `b/p*`, `Sid` empty)
  - "a resource that no action applies to gives nothing": `s3:ListBucket` on `b` and `b/*` gives `listAll` alone
  - "the text is kept": `parse(bytes).text` encodes to `bytes`, for an indented document with a final newline
  - "malformed", `code == "MalformedPolicy"`: the design's first two rows, a case for each phrase; also `Statement`
    `[]`, `Action` `[]`, `Resource` `[]`, `Effect` `Maybe`, `Principal` `"me"` and `{}`, `Version` `2020-01-01`, an ARN
    of another service, resource `b/` (no key), action `ec2:Run`, body of 20481 bytes; 20480 pass
  - "not implemented", `code == "NotImplemented"`, the message containing the offending text: each item of the design's
    third row; also `Principal` `{"AWS":"arn:aws:iam::1:root"}`, `{"AWS":["*","x"]}` and `{"Service":"x"}`; resource
    `arn:aws:s3:::*`; `b/a*c`, `b/a?`, `b/${aws:username}`; a condition beside `s3:GetObject`; conditions `StringEquals`
    and `IpAddress`; `NotPrincipal` with `Deny`
  - "an empty Condition is none"
- [ ] **Step 3: Write `PublicAccessBlockDocumentSuite`**: `parse(render(b)) == Right(b)` for all 16; one left out is
  false, all left out is `PublicAccessBlock()`; values are trimmed; `MalformedXML` for empty, not XML, another root, an
  unknown element, one twice, `yes`, `TRUE`
- [ ] **Step 4: Run in L** `sbt 'core/testOnly *JsonReaderSuite *PolicyDocumentSuite *PublicAccessBlockDocumentSuite'`.
  Expected: does not compile
- [ ] **Step 5: Implement.** The document's shape is judged for every statement before what is not served, so a document
  with both faults is `MalformedPolicy`. Actions are compared with `Locale.ROOT`. `KeyPattern.matches` compares
  characters exactly
- [ ] **Step 6: Run them again.** Expected: all pass
- [ ] **Step 7: Commit** "Bucket policies that allow everyone to read: their document and rules"

---

### Task 2: Judging everyone, and missing keys (L)

**Files:**
- Modify: `CORE/storage/BucketAccess.scala`, `CORE/s3/Authorization.scala`, `CORE/s3/ObjectOperations.scala`,
  `CORE/s3/CopyOperation.scala`, `CORE/s3/ListOperations.scala`
- Create: `CORE/auth/Requester.scala`, `CORE/s3/JudgedRead.scala`
- Test: `AuthorizationSuite`, `ObjectOperationsSuite`, `CopyOperationSuite`, `PartCopyOperationSuite`

**Interfaces:**
- Consumes: Task 1's types
- Produces:
  - in `auth`: `case object Anonymous`, `type Requester = AccountId | Anonymous.type`
  - `BucketAccess(owner, grants = Map.empty, publicRules: PublicRules = PublicRules.None, block:
    Option[PublicAccessBlock] = None)`
  - `Authorization.allows(requester: Requester, action: S3Action, access: BucketAccess, key: Option[String] = None,
    prefix: Option[String] = None): Boolean`
  - `authorize(requester: Requester, action, bucket, key, expectedOwners = Nil, prefix: Option[String] = None)` and
    `authorizeAll` likewise; callers that pass an `AccountId` compile unchanged
  - `Authorization.takesPolicy(access: BucketAccess): Either[S3Error, Unit]`: `AccessDenied` if `blockPublicPolicy`, its
    message naming `BlockPublicPolicy`. Public: backends call it
  - `S3Action.GetBucketPolicy`, `PutBucketPolicy`, `DeleteBucketPolicy`, `GetBucketPolicyStatus`,
    `GetBucketPublicAccessBlock`, `PutBucketPublicAccessBlock`, each named `s3:` and its name, all `OwnerOnly`
  - `private[s3] final class JudgedRead(requester: Requester, bucket: String, key: String, check: Authorize)`: `val
    authorize: Authorize` (`check`, remembering the access it last passed), `def found(): Unit`, `def hiding[T](read:
    Future[T])(using ExecutionContext): Future[T]`

**How a missing key is hidden:** L learns which access was judged, so the storage interface does not change and every
backend is right without doing anything. `hiding` turns `NoSuchKey` into `AccessDenied` if an access was passed, `found`
was not called, and the requester may not `ListBucket` on that access with `prefix = Some(key)`. `found` is called from
the request's `select` or `selectSource`, which sees only an object that exists: a copy's `If-Match` on a missing target
also fails `NoSuchKey`, and that one is not the source's.

- [ ] **Step 1: Extend `AuthorizationSuite`**
  - `Table` gets the six actions, allowed to no grant
  - "everyone has what the rules give": rules reading `p/*` and `one`, listing `p/*`, and location. For `Anonymous`,
    `Stranger` and `Writer`: GetObject on `p/x` and `one`, not `two`, `on`, or without a key; ListBucket with prefix
    `p/`, `p/2026`, not `p`, `""`, or `None`; GetBucketLocation. No other action of `S3Action.values`, for `Anonymous`
    `CreateBucket` and `ListAllMyBuckets` included
  - "listAll allows any prefix, and none"
  - "restrictPublicBuckets suspends the rules and no grant": `Anonymous` and `Stranger` get nothing, `Reader` reads, the
    owner does everything. Each of the other three settings alone suspends nothing
  - "takesPolicy": `Left` for `All` and for `blockPublicPolicy` alone; `Right` for no block and for the other three
  - "an expected owner counts for everyone": a wrong one refuses `Anonymous` where the rules allow
- [ ] **Step 2: Write the failing missing-key tests**, over `InMemoryBackend` wrapped in a stub whose requests'
  `authorize` sees the access a test chooses (as `CopyStubBackend` wraps it)
  - `ObjectOperationsSuite` "a missing key is told only to who may list it", GET, HEAD and GET with `partNumber=1`: the
    owner and a `Read` grantee get `404 NoSuchKey`; a stranger where the rules read `*` gets `403 AccessDenied` (HEAD:
    403, no body); with `listAll`, or `listPrefixes` matching the key, `404`; an existing key is `200` for all
  - `CopyOperationSuite` and `PartCopyOperationSuite`, the same for the source, by the owner of the target; and "a
    copy's If-Match on a missing target stays NoSuchKey": source readable and not listable, same key name on both sides
- [ ] **Step 3: Run in L** `sbt 'core/testOnly *AuthorizationSuite *OperationsSuite *OperationSuite'`. Expected: does
  not compile
- [ ] **Step 4: Implement.** The rules are looked at only after owner and grants, through one function in
  `Authorization`. `ListOperations` passes the query's own `prefix`, `None` if it was not sent; `HeadBucket` passes
  none. Get and HeadObject and both copies go through `JudgedRead`
- [ ] **Step 5: Run in L** `sbt test`. Expected: all pass
- [ ] **Step 6: Commit** "Authorization judges what a bucket's policy gives everyone; a missing key is told only to who
  may list"

---

### Task 3: The calls and the storage interface (L)

**Files:**
- Modify: `CORE/storage/StorageBackend.scala`, `CORE/storage/InMemoryBackend.scala`, `CORE/s3/Router.scala`,
  `CORE/s3/S3Handler.scala`, `CORE/s3/AclOperations.scala`, `CORE/s3/CorsOperations.scala`, `Backlog.txt`
- Create: `CORE/s3/PolicyOperations.scala`, `CORE/s3/PublicAccessBlockOperations.scala`, `CORE/s3/SmallBody.scala`,
  `KIT/PublicAccessConformance.scala`
- Modify: `KIT/StorageBackendConformance.scala`, and stub backends that no longer compile
- Test: create `CORETEST/s3/PolicyOperationsSuite.scala`, `CORETEST/s3/PublicAccessBlockOperationsSuite.scala`; extend
  `RouterSuite`, `PermissionsSuite`

**Interfaces:**
- Consumes: Tasks 1 and 2
- Produces, in `storage`: `GetBucketPolicyRequest(authorize, bucket)`, `PutBucketPolicyRequest(authorize, bucket,
  policy: BucketPolicy)`, `DeleteBucketPolicyRequest(authorize, bucket)`, `GetPublicAccessBlockRequest(authorize,
  bucket)`, `PutPublicAccessBlockRequest(authorize, bucket, block: PublicAccessBlock)`,
  `DeletePublicAccessBlockRequest(authorize, bucket)`; on `StorageBackend`
  - `getBucketPolicy(r)(using ExecutionContext): Future[Option[String]]` (the text), `putBucketPolicy(r): Future[Unit]`,
    `deleteBucketPolicy(r): Future[Unit]`
  - `getPublicAccessBlock(r)(using ExecutionContext): Future[Option[PublicAccessBlock]]`, `putPublicAccessBlock(r):
    Future[Unit]`, `deletePublicAccessBlock(r): Future[Unit]`
  - defaults as for CORS: the gets check through `headBucket` and answer `None`, the others fail `NotImplemented`
- `putBucketPolicy`'s contract, in its scaladoc: call `Authorization.takesPolicy` on the access that the write replaces,
  at every attempt, also where `authorize` need not be called again
- `Operation.GetBucketPolicy`, `PutBucketPolicy`, `DeleteBucketPolicy`, `GetBucketPolicyStatus`, `GetPublicAccessBlock`,
  `PutPublicAccessBlock`, `DeletePublicAccessBlock`
- `private[s3] object SmallBody: def read(request: S3Request, context: RequestContext, max: Long, tooLarge: => S3Error)
  (using ExecutionContext): Future[Array[Byte]]`, replacing the two `readBody`
- `trait PublicAccessConformance extends ConformanceSupport`, mixed into `StorageBackendConformance` last

- [ ] **Step 1: Write the failing handler suites**, with a `World` as in `CorsOperationsSuite`
  - "a policy is put, got and deleted": GET `404 NoSuchBucketPolicy`; with the block on, PUT `403 AccessDenied` whose
    message contains `BlockPublicPolicy`, and GET still `404`; block deleted, PUT `204` empty; GET `200`, `Content-Type:
    application/json`, the very bytes put (indented, with `é`); a second PUT replaces; DELETE `204` twice; GET `404`
  - "a refused document leaves the policy": a `MalformedPolicy`, a `NotImplemented` and a bad `Content-MD5`
  - "a body of 20480 bytes is taken, one more is MalformedPolicy, declared or not"
  - "the status": `IsPublic` `false` without a policy, `true` with one, and `true` while `restrictPublicBuckets` is on;
    root `PolicyStatus`
  - "the block is put, got and deleted": a new bucket answers all four `true`; PUT `200`; GET what was put; DELETE `204`
    twice; GET `404 NoSuchPublicAccessBlockConfiguration`; PUT works again
  - both suites: a grantee with `Read` and `Write` gets `403` for each call and changes nothing, also where the policy
    is public; a wrong expected owner `403`; a missing bucket `NoSuchBucket`; a refused PUT reads no body (`UnreadBody`)
- [ ] **Step 2: Extend `RouterSuite`**: each call routes by `policy`, `policyStatus` (GET only), `publicAccessBlock`;
  other methods on them, and two subresources at once (`policy&acl`, `cors&policy`), are `NotImplemented`; none of them
  ever routes to `CreateBucket`, `DeleteBucket` or `ListObjects`. `PermissionsSuite.World.operations`: the seven
  operations
- [ ] **Step 3: Write `PublicAccessConformance`.** Checks are `Authorization.authorize`'s; rules are built directly
  - "a new bucket is blocked and has no policy", also one recreated under the name of a public one
  - "a policy's text is kept as given, replaced and deleted": 20480 bytes, non-ASCII and newlines included
  - "a block is kept as given, replaced and deleted", for all 16
  - "a blocked bucket takes no policy, and keeps the one it has": put one, set `blockPublicPolicy`, put another:
    `AccessDenied`; the first is there and in force
  - "everyone may do what the rules give, and nothing else": reads `p/*`, lists `p/*`. For `Anonymous` and a fresh
    account: getObject, headObject `p/k` and listObjects with `p/` succeed; getObject `k`, listObjects of all,
    putObject, deleteObject and headBucket are `AccessDenied`. A bucket without a policy refuses all of it
  - "deleting the policy, or restricting the bucket, refuses the next read; lifting it allows it again"; a grant holds
    while restricted
  - "a public object is copied into another account's bucket", by copyObject and by uploadPartCopy
  - "each call is checked before it does anything" and "of a missing bucket is NoSuchBucket", as in `CorsConformance`
  - "a policy put while the block is set at once": 20 rounds of both together; whatever each answers, a policy is there
    only if its put succeeded, and a put after the block completed is refused
- [ ] **Step 4: Run in L** `sbt test`. Expected: does not compile
- [ ] **Step 5: Implement.** `PolicyOperations` and `PublicAccessBlockOperations` follow `CorsOperations`. The status
  comes from the rules of the access that `authorize` is called on in a `headBucket`, not from the text, so damage to
  the text does not hide it. `InMemoryBackend.createBucket` sets `PublicAccessBlock.All`. Remove the `readBody` entry
  from `Backlog.txt`
- [ ] **Step 6: Run in L** `sbt test`. Expected: all pass, the in-memory conformance suite included
- [ ] **Step 7: Commit** "Bucket policies and the public access block"

---

### Task 4: Unsigned requests (L)

**Files:**
- Modify: `CORE/auth/SigV4Authenticator.scala`, `CORE/s3/S3Handler.scala`, `CORE/s3/Authorization.scala`,
  `CORE/s3/ObjectOperations.scala`, `CORE/s3/ObjectHeaders.scala`
- Test: create `CORETEST/s3/UnsignedSuite.scala`; extend `SigV4AuthenticatorSuite`, `S3HandlerSuite`

**Interfaces:**
- Consumes: Tasks 2 and 3
- Produces: `SigV4Authenticator.isUnsigned(request: HttpRequest): Boolean` (on the companion; exactly the case that
  `check` answers `AccessDenied()` for today)
- `RequestContext(requestId: String, accessKeyId: Option[String], requester: Requester, contentLength, digests)` with
  `def account: AccountId`, which throws `S3Error.AccessDenied()` for `Anonymous`. Checks use `requester`
- `Authorization.Unsigned: Set[Operation]` = GetObject, HeadObject, ListObjects, ListObjectsV2, HeadBucket,
  GetBucketLocation

- [ ] **Step 1: Write `UnsignedSuite`.** `bucket` is `Creds`'s, unblocked, its policy reading `*`, listing all, with
  location; `private` has none; `partly` reads and lists `p/*`. A counting stub over `InMemoryBackend` counts calls of
  every method
  - "a public bucket is read without a signature": GET, HEAD, both listings, HEAD bucket, `?location`: `200` and the
    same body as signed; `Range` gives `206`, `If-None-Match` `304`, `partNumber=1` `206` or as signed
  - "a private one is AccessDenied, a missing one NoSuchBucket", for each of the six
  - "every other operation is AccessDenied, storage and body untouched": a request for each value of `Operation.values`
    outside `Authorization.Unsigned` (the test fails if one has no request), on `bucket`: `403`, no backend call, body
    cancelled with `reads == 0`
  - "what does not route is AccessDenied": POST form on `/bucket`, `?website`, `PATCH`, a key of 1025 bytes, `/%zz`
  - "response-* overrides are InvalidRequest", on GET and HEAD of a public object, with no backend call
  - "a signature is judged even where none is needed": a tampered one, an unknown key, an expired presigned URL, one
    with a parameter missing, and `Authorization: Basic x` answer as they do on `private`
  - "keys are matched as decoded": policies for `a b/*`, `é*`, `x+y`, objects `a b/1`, `é1`, `x+y`, got by
    `/partly/a%20b/1`, `/partly/%C3%A91`, `/partly/x%2By` and `/partly/x+y`; and `q?*` is refused as a policy, but
    `/bucket/q%3F` is served
  - "the bucket's hostname works": `Host: bucket.s3.example.com` with that base domain, GET `/k`
  - "a public prefix is listed page by page": 5 keys under `p/`, `max-keys=2`, V1 by `marker` and V2 by
    `continuation-token`, to the last; the same without `prefix` is `403`
  - "a missing key": `404` in `bucket`; in a bucket that is read and not listed `403`
  - "with an Origin, a public read has its CORS headers"
- [ ] **Step 2: Extend** `SigV4AuthenticatorSuite`: "isUnsigned": true without any of them, and with only `x-amz-date`
  or `AWSAccessKeyId`; false with `Authorization` (even empty), each of `X-Amz-Algorithm`, `X-Amz-Credential`,
  `X-Amz-Signature`, and SigV2's pair. `S3HandlerSuite`'s "an unsigned request is 403 AccessDenied" and "a request
  refused before or by dispatch has its body cancelled" must pass as they are, but for a bucket that has to exist
- [ ] **Step 3: Run in L** `sbt 'core/testOnly *UnsignedSuite *SigV4AuthenticatorSuite *S3HandlerSuite'`. Expected: does
  not compile
- [ ] **Step 4: Implement.** In `S3Handler.serve` an unsigned request skips the authenticator; if it does not route, or
  to an operation outside `Unsigned`, it fails `AccessDenied` there. `authenticate` keeps answering `AccessDenied` for
  one
- [ ] **Step 5: Run in L** `sbt test`. Expected: all pass
- [ ] **Step 6: Commit** "Requests without a signature are served where a bucket's policy allows everyone to read"

---

### Task 5: Runner, smoke scripts and documents; publish (L)

**Files:**
- Modify: `scripts/s3-tests/cleanup_shim.py`, `scripts/s3-tests/test_cleanup_shim.py`,
  `scripts/s3-tests/phase2-pass-list.txt`, `scripts/smoke/smoke_boto3.py`, `scripts/smoke/mc.sh`, `CLAUDE.md`,
  `README.md`

- [ ] **Step 1: The shim.** `unblocking(get_new_bucket)` returns a function with its signature `(client=None,
  name=None)` that calls it and then `delete_public_access_block(Bucket=...)` with the same client, or
  `module.get_client()` if none. `pytest_collection_finish` puts it in place of the original in every module of
  `sys.modules` below `s3tests.functional` that holds it, as test modules import it by name. Test it with the fake
  client: the bucket's name is returned, and it is unblocked once. Its docstring says why: Ceph's buckets start
  unblocked
- [ ] **Step 2: Run** `python3 -m unittest discover -s scripts/s3-tests`. Expected: OK
- [ ] **Step 3: Run** `scripts/s3-tests/run.sh`. Add to the Phase 2 list each of the design's eleven tests, and any
  other that newly passes and whose body shows it passes for the right reason. Expected: no listed test fails. One of
  the eleven that fails is a defect to fix, or a finding to report; do not drop it silently
- [ ] **Step 4: `smoke_boto3.py`**, a function `public_reads(s3)` called after `cors(s3)`: a policy refused with
  `AccessDenied` while the bucket is blocked; block deleted and policy put; `answer(url)` of an object is 200 with its
  bytes, of a missing key 403, an unsigned PUT 403; `put_public_access_block` with all four: 403 at once; policy deleted
- [ ] **Step 5: `mc.sh`**: `mc anonymous set download` of `smoke/smoke-mc` fails while blocked. `mc` cannot lift the
  block: do it with `curl --aws-sigv4 "aws:amz:us-east-1:s3" --user KEY:SECRET -X DELETE
  "$S3_ENDPOINT/smoke-mc?publicAccessBlock"`. Then it works for `smoke/smoke-mc/sub`, where unsigned `curl` gets
  `sub/nested` with 200 and `file1` with 403; then for the bucket, where `file1` is 200; `mc anonymous get` says
  `download`; after `set private` both are 403. If `mc` sends a policy that is refused, capture it with `mc --debug` and
  report it before widening what is accepted
- [ ] **Step 6: Run** `scripts/smoke/boto3.sh` and `scripts/smoke/mc.sh`. Expected: `PASS` from each
- [ ] **Step 7: Documents.** `CLAUDE.md`: the package table, Identity ("no anonymous access" goes), Permissions, a
  section on policies and the block with the design's tables in short, the missing-key rule, unsigned requests, the
  storage contract, the conformance area, the shim. `README.md`: how an owner makes a bucket public, with the policy to
  copy, the block to lift first, and that a bucket's name can then be probed
- [ ] **Step 8: Run** `sbt test publishLocal`. Expected: all pass, published
- [ ] **Step 9: Commit** "Public reads: s3-tests, smoke tests, docs"

---

### Task 6: Rules and block in the bucket's record (A)

**Files:**
- Modify: `src/main/protobuf/amoebas3.proto`, `AMOEBA/bucket/Buckets.scala` (`access`),
  `AMOEBA/bucket/BucketRegistry.scala` (`create`), `AMOEBA/bucket/BucketSetting.scala`,
  `AMOEBA/bucket/BucketGrants.scala`, `AMOEBA/cmdline/Admin.scala`, `Backlog.txt`
- Create: `AMOEBA/bucket/PublicAccessRecords.scala`
- Test: `BucketRegistrySuite`, `BucketGrantsSuite`, `AdminSuite`; create
  `AMOEBATEST/bucket/PublicAccessRecordsSuite.scala`

**Interfaces:**
- Consumes: L's published types
- Produces, in the proto:

```proto
// in BucketRecord
  // What the bucket's policy gives everyone. Its text is a setting (BucketSetting)
  PublicRules public_rules = 11;
  // Absent: nothing is blocked
  PublicAccessBlock public_access_block = 12;

message PublicRules {
  // Literal text, or everything that starts with it
  message Pattern { string text = 1; bool prefix = 2; }
  repeated Pattern read = 1;
  bool list_all = 2;
  repeated Pattern list_prefixes = 3;
  bool location = 4;
}

message PublicAccessBlock {
  bool block_public_acls = 1;
  bool ignore_public_acls = 2;
  bool block_public_policy = 3;
  bool restrict_public_buckets = 4;
}
```

- `BucketSetting.Policy extends BucketSetting(Key(2))`: the policy's text in UTF-8, empty for none
- `object PublicAccessRecords`: `encode(r: PublicRules): Option[codec.PublicRules]` (`None` if empty), `decode` back,
  and the same pair for the block (total: every record has a block or none)
- `BucketGrants.checkRoom` moves to `Buckets` or `BucketRegistry` as `fitsRecord(record: BucketRecord): Future[Boolean]`
  (half a node of the registry), used by grants and by Task 7

- [ ] **Step 1: Write the failing tests**
  - `PublicAccessRecordsSuite`: rules with every field, and all 16 blocks, come back; empty rules are absent
  - `BucketRegistrySuite` "a new bucket is blocked, without a policy": `Buckets.access` has `block == Some(All)` and no
    rules; the existing "holding every setting, empty" covers the new key
  - `BucketGrantsSuite` "a grant keeps the policy's rules and the block", set through `change`; and "a policy can take
    the room of a grant": rules of about 8 KiB, then a grant: `TooManyGrants`, whose message mentions the bucket's
    policy
  - `AdminSuite` "listGrants shows what everyone may do": after the accounts, in this order and form, `(everyone) read
    photos/*`, `(everyone) read one`, `(everyone) list` or `(everyone) list photos/*`, `(everyone) location`; while
    `restrict_public_buckets` is on each line ends in ` (blocked)`. No account can have that name, as names have no
    brackets. Without a policy the output is as today
- [ ] **Step 2: Run in A** `sbt 'testOnly *PublicAccessRecordsSuite *BucketRegistrySuite *BucketGrantsSuite
  *AdminSuite'`. Expected: does not compile
- [ ] **Step 3: Implement.** `BucketGrants.list` keeps rules and block in what it returns. `Backlog.txt`, at "A damaged
  bucket setting can fill a gateway's log": `Buckets.access` logs a malformed owner or grant at every request, which now
  needs no key either
- [ ] **Step 4: Run them again.** Expected: all pass
- [ ] **Step 5: Commit** "What a bucket's policy gives everyone, and its public access block, in the bucket's record"

---

### Task 7: Changing them, and the backend (A)

**Files:**
- Create: `AMOEBA/bucket/BucketPublicAccess.scala`
- Modify: `AMOEBA/bucket/BucketRegistry.scala`, `AMOEBA/bucket/BucketSettings.scala`,
  `AMOEBA/backend/AspenBackend.scala`
- Test: create `AMOEBATEST/bucket/BucketPublicAccessSuite.scala`; modify `AspenConformanceSuite` (mix in
  `PublicAccessConformance`), `AspenBackendHttpSuite`

**Interfaces:**
- Consumes: Task 6; `RevisionRetry`, `AccessCheck`, `Authorization.takesPolicy`
- Produces:
  - `BucketRegistry.getRevised(name: String, check: AccessCheck): Future[(BucketRecord, ObjectRevision)]`: `get`, with
    the record's revision; `get` is built on it
  - `BucketRegistry.prepareRewrite(name: String, record: BucketRecord, revision: ObjectRevision)(using Transaction):
    Future[Unit]`, requiring that revision (the pin); `BucketGrants.rewrite` uses it too
  - `BucketSettings`: its read of the settings object, its room check and its staging of one key become
    `private[bucket]`, for a transaction that also writes the record
  - `class BucketPublicAccess(service: Service, buckets: BucketRegistry, settings: BucketSettings)`: `policy(bucket,
    check): Future[Option[String]]`, `setPolicy(bucket, check, policy: Option[BucketPolicy]): Future[Unit]`,
    `block(bucket, check): Future[Option[PublicAccessBlock]]`, `setBlock(bucket, check, block:
    Option[PublicAccessBlock]): Future[Unit]`, and the seam `private[bucket] def prepared(): Future[Unit]`

- [ ] **Step 1: Write `BucketPublicAccessSuite`** (with `SettingsFixtures`; every test but those of damage `audited`)
  - "a policy and a block are written, read, replaced and removed": rules in the record and text in the settings object
    agree after each; the CORS setting and the grants stay
  - "what is already so is not written again": the record's revision stays, for both; a policy of the same rules and
    another text is written
  - "a policy prepared before the block was set is refused": the block set from the first `prepared()`; the second
    attempt finds it: `AccessDenied`, no rules, no text. The check passed before, so this fails if only `AccessCheck`
    judges
  - "a change and a grant at once are both kept", "a change and a split of the index's root are both kept" (as
    `BucketGrantsSuite` makes the split), "two policies at once: one stays, its rules and text together" (10 rounds)
  - "content writes and changes do not collide", as in `BucketSettingsSuite`
  - a deletion begun from `prepared`: `OperationAborted`; the bucket recreated: `NoSuchBucket`, the new one blocked and
    without rules
  - unknown outcomes for `setPolicy` and `setBlock`, as `BucketSettingsSuite` has them: committed (recognised, one
    attempt); unsent (made again); committed and then changed by another (`ServiceUnavailable`, the other's stays);
    refused after an unknown attempt (`ServiceUnavailable`)
  - "a policy too large for the record is InvalidRequest": 400 patterns of 40 characters; the old one stays, and a small
    one is taken afterwards
  - damage: a text that is not UTF-8 fails `getBucketPolicy` with `InternalError` while an unsigned read still works,
    and a put and a delete write over it; a missing key of the text is written; a settings object proven deleted fails
    `setPolicy`, while `setBlock(All)` works and stops the reads
- [ ] **Step 2: Extend `AspenBackendHttpSuite`**
  - "an unsigned GET reads no more than a signed one": 1 record read, 0 of settings; a refused one 1 and 0; an unsigned
    PUT none
  - "a change counts at once on another gateway": two gateways, 20 times put and delete the policy on one, an unsigned
    GET on the other answers 200 and 403
- [ ] **Step 3: Run in A** `sbt 'testOnly *BucketPublicAccessSuite *AspenBackendHttpSuite *AspenConformanceSuite'`.
  Expected: does not compile
- [ ] **Step 4: Implement.** `setPolicy`, each attempt: `getRevised`; another incarnation than the first attempt's is
  `NoSuchBucket`; the settings object read; done if rules and text are as wanted; `ServiceUnavailable` if
  `retry.isOvertaken(record revision)`; for a put `Authorization.takesPolicy(Buckets.access(...))`; room in the record
  (`InvalidRequest`) and in the settings object; `requiring` the record's revision; one transaction of
  `prepareGuardSame`, `prepareRewrite` and the text's key at its revision. `setBlock` is the same without the settings
  object. A refusal by `takesPolicy` goes through `AccessCheck.unlessUncertain` with the rest. Sites `bucket.policy` and
  `bucket.block`
- [ ] **Step 5: Run in A** `sbt test`. Expected: all pass, `UncheckedReadsSuite` unchanged (the known flaky tests of
  `Backlog.txt` apart: rerun one that fails alone)
- [ ] **Step 6: Commit** "Bucket policies that let everyone read, and the public access block"

---

### Task 8: Real hosts and documents (A)

**Files:**
- Modify: `README.md`, `CLAUDE.md`, `Todo.txt`, `../aspen/docs/potential_integrations/s3.md`, the design's status line

- [ ] **Step 1: Run** `scripts/smoke.sh boto3`, then `scripts/smoke.sh mc`. Expected: exit 0 each
- [ ] **Step 2: Run** `scripts/s3-tests.sh`. Expected: exit 0, the design's eleven tests passed
- [ ] **Step 3: Run** `scripts/accounts.sh`. Expected: exit 0
- [ ] **Step 4: Check `grant-list` by hand**: `scripts/cluster.sh up --key ID:SECRET`, a policy put with boto3, then
  `./amoebas3 grant-list validation <bucket> --config target/cluster/aspen-client-config.yaml`; `scripts/cluster.sh
  down`. Report what it printed
- [ ] **Step 5: Documents.** `README.md`: public buckets, with a pointer to L's section, and that the administrator sees
  them in `grant-list` but cannot forbid them. `CLAUDE.md`: `BucketPublicAccess`, `PublicAccessRecords`,
  `BucketSetting.Policy` in the `bucket` row, the backend row, the paragraph on what is checked. `Todo.txt`: remove item
  8; item 14 no longer "needs 8", and names what it builds on. The outline: Phase 3's "subset of bucket policies" says
  what is done (commit in aspen by itself). The design: "Status: implemented"
- [ ] **Step 6: Run** `sbt test`. Expected: all pass
- [ ] **Step 7: Commit** "Public read access: validated on three hosts; docs"
