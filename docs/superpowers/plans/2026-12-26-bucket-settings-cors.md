# Bucket Settings and CORS Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let web pages of other origins use a bucket: its CORS rules, preflights, and CORS headers on every response,
with the rules kept in a new settings object per bucket.

**Architecture:** async-s3-server parses, matches and applies the rules in one place, `S3Handler`, around
authentication and every operation; a backend only stores and returns them. amoebas3 stores them in a KV object per
bucket, one key per setting, whose pointer is in the bucket's record.

**Tech Stack:** Scala 3.7.3, ScalaTest, ScalaPB, Aspen, boto3 through `uv`.

**Spec:** `docs/superpowers/specs/2026-12-26-bucket-settings-cors-design.md` (read it with every task: its tables hold
the exact statuses, codes and values, which this plan does not repeat)

## Global Constraints

- "L" is `/home/rakis/devel/async-s3-server`, "A" is `/home/rakis/devel/amoebas3`. Tasks 1 to 4 are in L, 5 to 7 in A.
  Commit on `main` in each; do not push
- Commit messages end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- Scala 3 quiet syntax, `if/then/else` indented, lines up to 120 characters, comments in the style of their file
- L's `core` has no library dependencies. Bodies are never buffered whole, but for the CORS document (at most 64 KiB)
- A request without an `Origin` header makes no more reads than before this work
- The lookup of rules never changes what an ordinary request does or answers
- A: every transaction is pinned; `src/main/protobuf/amoebas3.proto` changes in place, with no migration
- Limits: 100 rules, 65536 bytes, `ID` 255 characters, `MaxAgeSeconds` 0 to 2147483647

Paths: `CORE` is `core/src/main/scala/io/github/aspen_ddp/asyncs3`, `CORETEST` the same under `core/src/test`, `KIT` is
`testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit`, all in L. `AMOEBA` is
`src/main/scala/io/github/aspen_ddp/amoebas3`, `AMOEBATEST` the same under `src/test`, in A.

## Review Focus

1. A pretty-printed document, its values surrounded by spaces and newlines: they are trimmed, not refused (Task 1)
2. `Origin: null` (a sandboxed frame, or a page from disk): allowed by `*` or by a rule for `null`, else not (Task 1)
3. A large GET with an `Origin`: the body arrives whole and is still streamed, not held until the rules are known (Task 3)
4. `?cors` together with another subresource, as `?cors&acl`: `501`, never one call taken for the other (Task 2)
5. A preflight carrying an expired or broken presigned URL, or an `Authorization` header: answered as any other (Task 3)

---

### Task 1: Rules, their document and matching (L)

**Files:**
- Create: `CORE/storage/Cors.scala`, `CORE/s3/CorsDocument.scala`, `CORE/s3/CorsMatching.scala`
- Test: `CORETEST/s3/CorsDocumentSuite.scala`, `CORETEST/s3/CorsMatchingSuite.scala`

**Interfaces, produced:**
- In `storage`: `final case class CorsRule(allowedMethods: Vector[String], allowedOrigins: Vector[String],
  allowedHeaders: Vector[String] = Vector.empty, exposeHeaders: Vector[String] = Vector.empty,
  maxAgeSeconds: Option[Int] = None, id: Option[String] = None)` and
  `final case class CorsConfiguration(rules: Vector[CorsRule])`
- `private[s3] object CorsDocument`: `val MaxBytes: Long = 65536`, `val Methods: Seq[String]` (the five),
  `parse(body: Array[Byte]): Either[S3Error, CorsConfiguration]`, `render(c: CorsConfiguration): Array[Byte]`
- `private[s3] object CorsMatching`:
  `rule(c: CorsConfiguration, origin: String, method: String, requested: Vector[String] = Vector.empty): Option[CorsRule]`,
  `requestedHeaders(headers: Headers): Vector[String]` (from every `Access-Control-Request-Headers`),
  `responseHeaders(rule: CorsRule, origin: String, requested: Vector[String] = Vector.empty): Vector[(String, String)]`
  (all of the design's table but `Vary`), and `val Vary: (String, String)`

- [ ] **Step 1: Write `CorsMatchingSuite`**

```scala
private def allows(pattern: String, origin: String) =
  CorsMatching.rule(CorsConfiguration(Vector(CorsRule(Vector("GET"), Vector(pattern)))), origin, "GET").isDefined

test("an origin matches exactly, or by its one wildcard"):
  for (pattern, origin, expected) <- Seq(
    ("*suffix", "foo.suffix", true), ("*suffix", "foo.bar", false), ("*suffix", "foo.suffix.get", false),
    ("start*end", "startend", true), ("start*end", "start12end", true), ("start*end", "0start12end", false),
    ("prefix*", "prefix", true), ("prefix*", "prefix.suffix", true), ("prefix*", "bla.prefix", false),
    ("ab*ba", "aba", false), ("*", "null", true), ("null", "null", true), ("https://a.example", "null", false),
    ("https://a.example", "https://A.example", false), ("https://a.example", "https://a.example:8443", false))
  do assert(allows(pattern, origin) == expected, s"$pattern $origin")
```

  Further tests, by name and assertion:
  - "the first rule that allows origin, method and headers is taken": of rules (GET, `*`), (PUT, `https://a`, headers
    `x-one`) and (PUT, `https://a`, headers `*`), origin `https://a` with PUT and `X-One` gives the second, with PUT and
    `x-two` the third, with PUT and nothing requested the second, with DELETE `None`
  - "requested headers match in any case, by one wildcard": `x-amz-*` allows `X-Amz-Date` and not `authorization`; `*`
    allows `authorization`; a rule without allowed headers allows none requested
  - "requested headers are split and trimmed": `"X-One , ,x-two"` gives `Vector("X-One", "x-two")`; no header, none
  - "the response headers": rule (GET, PUT; `https://a`; expose `ETag`, `x-amz-meta-a`; max age 0), requested `X-One`,
    gives exactly `Access-Control-Allow-Origin: https://a`, `Access-Control-Allow-Credentials: true`,
    `Access-Control-Allow-Methods: GET, PUT`, `Access-Control-Allow-Headers: x-one`,
    `Access-Control-Expose-Headers: ETag, x-amz-meta-a`, `Access-Control-Max-Age: 0`
  - "an origin of * is answered as *, without credentials", also when the rule names the origin too; with nothing
    requested, exposed or aged, only the origin and the methods are given

- [ ] **Step 2: Write `CorsDocumentSuite`**
  - "a document is read, and written, in its order": two rules with every element, several of each, in an unusual
    order; `parse` gives them, and `parse(render(c)) == Right(c)`; `render` has the root `CORSConfiguration` in
    `XmlWriter.S3Namespace`, and leaves out what is not set
  - "values are trimmed": elements holding `"\n  GET\n  "` and `" https://a "` give `GET` and `https://a`
  - one test for each row of the design's body table, each case of the row asserted by `code`, the messages of
    `InvalidRequest` containing the offending value where the design says "naming it". Cases: empty body; `<a`; root
    `Cors`; no rule; `<AllowedHeaders>` in a rule; text where a rule belongs is ignored; no method; no origin; two `ID`s;
    `MaxAgeSeconds` of `-1`, `x`, `2147483648` and twice; 100 rules pass and 101 do not; an `ID` of 255 passes and 256
    does not; methods `get`, `OPTIONS`, `*`; origin `a*b*`; allowed header `x-*-*`; exposed header `x-*`; origin empty,
    `https://a b`, `https://é`; allowed header `x y`; exposed header holding a newline inside; an empty exposed header

- [ ] **Step 3: Run them to see them fail**

Run in L: `sbt 'core/testOnly *CorsDocumentSuite *CorsMatchingSuite'`. Expected: does not compile, no `CorsRule`.

- [ ] **Step 4: Implement the three files.** A pattern `p*s` matches a text of at least `p.length + s.length` characters
  that starts with `p` and ends with `s`. Structure is judged (all `MalformedXML` rows) before the number of rules, and
  that before values. Header names are made of `PlainRequest.isTokenChar`'s characters: make that `private[s3]` and
  reuse it. The size is the caller's to check

- [ ] **Step 5: Run them again.** Expected: all pass

- [ ] **Step 6: Commit** "CORS rules: their document, and which rule a request matches"

---

### Task 2: The three calls and the storage interface (L)

**Files:**
- Modify: `CORE/storage/StorageBackend.scala`, `CORE/storage/InMemoryBackend.scala`, `CORE/storage/BucketAccess.scala`,
  `CORE/s3/Router.scala`, `CORE/s3/Authorization.scala`, `CORE/s3/S3Error.scala`, `CORE/s3/S3Handler.scala`
- Create: `CORE/s3/CorsOperations.scala`, `KIT/CorsConformance.scala`
- Modify: `KIT/StorageBackendConformance.scala`, and any stub backend whose `export inner.*` no longer compiles
- Test: `CORETEST/s3/CorsOperationsSuite.scala`, `RouterSuite`, `AuthorizationSuite` (its `Table`), `PermissionsSuite`

**Interfaces:**
- Consumes: Task 1's types, `CorsDocument`
- Produces, in `storage`: `GetBucketCorsRequest(authorize: Authorize, bucket: String)`,
  `PutBucketCorsRequest(authorize: Authorize, bucket: String, configuration: CorsConfiguration)`,
  `DeleteBucketCorsRequest(authorize: Authorize, bucket: String)`; on `StorageBackend`
  `getBucketCors(request: GetBucketCorsRequest)(using ExecutionContext): Future[Option[CorsConfiguration]]`,
  `putBucketCors(request: PutBucketCorsRequest): Future[Unit]`,
  `deleteBucketCors(request: DeleteBucketCorsRequest): Future[Unit]`, with the design's defaults
- `Operation.GetBucketCors`, `PutBucketCors`, `DeleteBucketCors`; `S3Action.GetBucketCORS` (`s3:GetBucketCORS`) and
  `S3Action.PutBucketCORS` (`s3:PutBucketCORS`), both `OwnerOnly`
- `S3Error.NoSuchCORSConfiguration(bucket: String)`: 404, "The CORS configuration does not exist", extra field
  `BucketName`
- `trait CorsConformance extends ConformanceSupport`, mixed into `StorageBackendConformance` last

- [ ] **Step 1: Write the failing handler tests**, `CorsOperationsSuite`, with a `World` as in `AclOperationsSuite`
  (`Creds` owns `bucket`; `Other` has `Read` and `Write` there)
  - "rules are put, got and deleted": GET `404 NoSuchCORSConfiguration`; PUT `200` with an empty body; GET `200`, whose
    document parses to what was put; PUT of others replaces them; DELETE `204`; GET `404`; DELETE again `204`
  - "a grant allows none of the three": `Other` gets `403 AccessDenied` for each, and the rules stay
  - "the expected owner counts": `x-amz-expected-bucket-owner` of another account is `403` for each
  - "a missing bucket is NoSuchBucket" for each
  - "a body of 65536 bytes is taken, one more is MalformedXML, declared or not": padded with spaces after the root
  - "a refused PUT reads no body", with `AclOperationsSuite`'s `UnreadBody`: `reads == 0`, `cancelled`
  - "a bad Content-MD5 changes nothing": `400 BadDigest`, and the rules stay
- [ ] **Step 2: Extend the other suites.** `RouterSuite`: the three methods on `/b?cors` route to the three operations;
  `HEAD` and `POST` on it, and `GET /b?cors&acl`, `GET /b?acl&cors`, `PUT /b?cors&policy` are `NotImplemented`;
  `route("GET", "/b", "list-type=2&cors")` moves from the `NotImplemented` list to `GetBucketCors`; `GET /b/k?cors` stays
  `GetObject`. `AuthorizationSuite.Table`: both actions, allowed to no grant. `PermissionsSuite.World.operations`: the
  three operations
- [ ] **Step 3: Write `CorsConformance`**, calling the backend with `Authorize.Always` unless said otherwise
  - "rules are kept as given, replaced and deleted": the order of rules and values and every optional field come back;
    `None` before, and after a delete; a delete without rules succeeds
  - "100 rules of 600 characters each are kept"
  - "a missing bucket is NoSuchBucket" for each call
  - "each call is checked before it does anything": `authorize = _ => Left(S3Error.AccessDenied())` fails each with
    `AccessDenied`, and the rules stay
  - "a new bucket of the name has no rules": put rules, delete the bucket, create it again, `None`
  - "rules change while objects are written": 10 puts of rules one after another, beside 20 puts of objects to
    different keys, all succeed; the last rules are there
- [ ] **Step 4: Run in L** `sbt test`. Expected: does not compile
- [ ] **Step 5: Implement.** `CorsOperations(backend)(using ExecutionContext)` has `getBucketCors`, `putBucketCors` and
  `deleteBucketCors(request: S3Request, context: RequestContext): Future[HttpResponse]`. PUT goes as
  `AclOperations.put`: `headBucket` with the check, then the body and its digests, `CorsDocument.parse`, the backend. In
  the router, one subresource is served at a time: `cors` only if no other `BucketSubresources` name is in the query,
  and likewise `acl`. `Authorize.Always`'s comment says that the lookup of rules for a browser uses it too (Task 3).
  `StorageBackend`'s scaladoc states the contract from the design: seen by every call that begins later
- [ ] **Step 6: Run in L** `sbt test`. Expected: all pass, the in-memory backend's conformance suite included
- [ ] **Step 7: Commit** "PutBucketCors, GetBucketCors, DeleteBucketCors"

---

### Task 3: Preflight and CORS headers (L)

**Files:**
- Create: `CORE/s3/CorsResponses.scala`
- Modify: `CORE/s3/S3Handler.scala`, `CORE/s3/Router.scala` (`parseResource` becomes `private[s3]`), `CORE/s3/S3Error.scala`
- Test: `CORETEST/s3/CorsResponsesSuite.scala`, `S3HandlerSuite` (its `OPTIONS` test), `ErrorResponseSuite`

**Interfaces:**
- Consumes: `CorsMatching`, `StorageBackend.getBucketCors`
- Produces: `S3Error.AccessForbidden(message: String, method: String, resourceType: String)` (403, extra fields `Method`,
  `ResourceType`), `S3Error.BadRequest(message: String)` (400)
- `private[s3] final class CorsResponses(backend: StorageBackend, baseDomains: Seq[String])(using ExecutionContext)`:
  - `preflight(request: HttpRequest): Future[HttpResponse]`, failing with the `S3Error` of the design's list
  - `decorate(request: HttpRequest, requestId: String)(answer: => Future[HttpResponse]): Future[HttpResponse]`, which
    starts the lookup, then evaluates `answer`, and adds the headers. It never fails unless `answer` does

- [ ] **Step 1: Write `CorsResponsesSuite`.** Its backend is a stub over `InMemoryBackend` (as `CopyStubBackend`) that
  counts calls of every method and lets a test replace the future of `getBucketCors`. `bucket` has the rules
  (GET, PUT; `https://a`; headers `x-amz-*`; expose `ETag`) and (GET; `*`). Requests are sent through `S3Handler`
  - "a preflight that a rule allows is 200, empty, with its headers": for `/bucket`, `/bucket/k`, and
    `bucket.s3.example.com` with that base domain; `Vary` is
    `Origin, Access-Control-Request-Headers, Access-Control-Request-Method`; the request id and `Date` are there
  - "a preflight's signature is not looked at": an expired presigned URL, an altered one, a query of `X-Amz-Algorithm`
    alone and a broken `Authorization` header all get the same `200`
  - "a preflight's body is cancelled unread"
  - "a preflight refused before storage": no `Origin`; no `Access-Control-Request-Method`; that of `OPTIONS` and `get`:
    `400 BadRequest`; `/%zz`: `400 InvalidURI`; and no call of the backend at all
  - "a preflight for no bucket, a missing one and one without rules answer alike": `403 AccessForbidden`, the design's
    first text, for `/`, `/missing`, `/empty`; the last two documents differ only in `Resource`, `RequestId` and `HostId`
  - "a preflight that no rule allows": by origin (against the first rule alone), method and header, `403
    AccessForbidden` with the second text, `Method` as asked and `ResourceType` `BUCKET` or `OBJECT`, no
    `Access-Control-*` header, and `Vary`
  - "a preflight whose lookup fails": `ServiceUnavailable` gives `503`; a `RuntimeException` gives `500 InternalError`
  - "every answer to an allowed origin has the headers": a GET `200`, a `HEAD`, a `304`, a `404 NoSuchKey`, an unsigned
    request's `403`, a wrong signature's `403`, a presigned GET's `200`, a `501`; none has `Access-Control-Allow-Headers`
  - "an origin that no rule allows gets Vary alone" (one rule, `https://a`), and so do two `Origin` headers and an empty
    one, all with the status they had without
  - "Access-Control-Request-Method decides, if sent": a PUT with it set to `GET` is matched as `GET`
  - "no Origin, no lookup": `getBucketCors` is called 0 times, and there is neither `Vary` nor `Access-Control-*`
  - "no lookup for ListBuckets": the same with an `Origin` on `/`
  - "a lookup that fails leaves the answer as it was": same status and body, no `Access-Control-*`, a line on
    `System.err` holding the request id; for `NoSuchBucket`, no line
  - "the lookup starts before the operation, and the answer waits for it": with a promise in its place, the operation has
    run while the response is not completed; completing the promise completes it, with the headers
  - "a body is streamed as ever": a GET of an 8 MiB object of a stub, with an `Origin`: no `read()` of the body before
    the caller's first, and the bytes are equal
  - "an UploadPartCopy answered late has the headers", with `KeepAliveResponseSuite`'s hand-driven timer
- [ ] **Step 2: Run in L** `sbt 'core/testOnly *CorsResponsesSuite'`. Expected: does not compile
- [ ] **Step 3: Implement.** `S3Handler.handle` sends every `OPTIONS` to `preflight`, before the authenticator, and every
  other request through `decorate` around what it does today; both go through `renderingFailures` and
  `addCommonHeaders`. The bucket is read by `PlainRequest.of(request, presigned = false, baseDomains)` and
  `Router.parseResource`; an ordinary request for which that fails has no lookup. The lookup calls `getBucketCors` with
  `Authorize.Always`. No timer is added. `S3HandlerSuite`'s `OPTIONS` test becomes the `400` of a missing `Origin`
- [ ] **Step 4: Run in L** `sbt test`. Expected: all pass
- [ ] **Step 5: Commit** "CORS: preflights, and headers on every response to an allowed origin"

---

### Task 4: Clients and documents (L)

**Files:**
- Modify: `scripts/smoke/smoke_boto3.py`, `scripts/s3-tests/phase2-pass-list.txt`, `README.md`, `CLAUDE.md`

- [ ] **Step 1: Add `cors(s3)` to `smoke_boto3.py`**, called from `main` while `BUCKET` exists, with a helper
  `answer(url, method, body, headers)` that returns status, headers and body (`fetch` drops the headers). It checks, with
  origin `https://app.example` and rules (GET, PUT; that origin; headers `*`; expose `ETag`; max age 60):
  `get_bucket_cors` fails with `NoSuchCORSConfiguration`, then gives what was put; a preflight of a presigned PUT URL is
  `200` and allows `content-type`; the PUT and a presigned GET answer `Access-Control-Allow-Origin` and expose `ETag`; an
  altered URL is `403` with that header; `https://evil.example` gets `403` for a preflight, and no such header on a GET;
  after `delete_bucket_cors`, the preflight is `403`
- [ ] **Step 2: Run** `scripts/smoke/boto3.sh`. Expected: exit 0
- [ ] **Step 3: Add** `s3tests/functional/test_s3.py::test_set_cors` to the Phase 2 list, in its order. Run
  `scripts/s3-tests/run.sh`. Expected: exit 0, `test_set_cors` passed. Update the count of passing tests in `README.md`
- [ ] **Step 4: Documents.** `README.md`: a section "CORS" with rules for uploads from a browser as JSON for
  `aws s3api put-bucket-cors`, that only the owner may set them, that preflights are unsigned and read storage, and that
  a URL loaded both with and without an `Origin` can be cached without CORS headers. `CLAUDE.md`: the new classes in the
  table, the calls, preflight, headers and their order; the lists of actions; `?cors` no longer `501`; the SPI
- [ ] **Step 5: Run** `sbt test publishLocal`. Expected: all pass, published
- [ ] **Step 6: Commit** "CORS: smoke test, s3-tests, docs"

---

### Task 5: The settings object (A)

**Files:**
- Modify: `src/main/protobuf/amoebas3.proto`, `AMOEBA/bucket/Buckets.scala`, `AMOEBA/bucket/BucketRegistry.scala` (`create`),
  `AMOEBA/bucket/BucketDeletionTask.scala` (`prepareRemoval`), `AMOEBA/cleanup/CleanupHandlers.scala` (`freeBucket`)
- Create: `AMOEBA/bucket/BucketSetting.scala`
- Test: `BucketRegistrySuite`, `BucketDeletionSuite` (its `freeBucket` helper), `FreeBucketSuite`, all in `AMOEBATEST`

**Interfaces, produced:**
- Proto: `BucketRecord.settings_object = 10`, `CleanupEntry.FreeBucket.settings_object = 4` (both `bytes`), and

```proto
// A bucket's CORS rules, under the CORS key of its settings object. No rules: not set
message CorsSettings {
  message Rule {
    optional string id = 1;
    repeated string allowed_methods = 2;
    repeated string allowed_origins = 3;
    repeated string allowed_headers = 4;
    repeated string expose_headers = 5;
    optional int32 max_age_seconds = 6;
  }
  repeated Rule rules = 1;
}
```

- `enum BucketSetting(val key: Key): case Cors extends BucketSetting(Key(1))`, and in its companion
  `initialContent: Map[Key, Value]`, an empty value for every setting
- `Buckets.settingsObject(record: BucketRecord): KeyValueObjectPointer`

- [ ] **Step 1: Write the failing tests**
  - `BucketRegistrySuite` "a new bucket has a settings object holding every setting, empty": its keys are
    `BucketSetting.values.map(_.key)`, each value of 0 bytes; the create is audited for its pin
  - `BucketRegistrySuite` "a bucket whose settings pointer is damaged is not a damaged bucket": `isDamagedRecord` is false
    for a record whose `settingsObject` is 3 bytes
  - `FreeBucketSuite`: "a deleted bucket's trees, parts and state object are freed" also expects
    `Buckets.settingsObject(record)` proven deleted (the test at the top of those with `freeBuckets`, by whatever name it
    has); and "a FreeBucket whose settings pointer is damaged frees the rest": the state object is proven deleted, the
    queue empty
  - `BucketDeletionSuite`: the `freeBucket` helper names the settings object, so the existing tests check the entry; and
    "a deletion that finds an object leaves the settings": the object still holds its keys
- [ ] **Step 2: Run in A** `sbt 'testOnly *BucketRegistrySuite *BucketDeletionSuite *FreeBucketSuite'`. Expected: does not
  compile
- [ ] **Step 3: Implement**, the settings object beside the state object in each place: allocated in `create`'s
  transaction from the same allocator, named in the entry, freed in the last transaction, a damaged pointer leaked and
  logged through `decodedOrLeaked`
- [ ] **Step 4: Run them again.** Expected: all pass
- [ ] **Step 5: Commit** "A settings object for each bucket, freed with it"

---

### Task 6: Reading and changing settings, and CORS in the backend (A)

**Files:**
- Create: `AMOEBA/bucket/BucketSettings.scala`, `AMOEBA/bucket/CorsRecords.scala`
- Modify: `AMOEBA/backend/AspenBackend.scala`, `AMOEBA/S3Errors.scala` (only if a new failure needs it)
- Test: create `AMOEBATEST/bucket/BucketSettingsSuite.scala`; modify `AMOEBATEST/backend/AspenConformanceSuite.scala` (mix in
  `CorsConformance`), `AMOEBATEST/backend/AspenBackendHttpSuite.scala`

**Interfaces:**
- Consumes: `BucketSetting`, `Buckets.settingsObject`, `BucketRegistry.get` and `prepareGuardSame`, `AccessCheck`,
  `RevisionRetry`, and L's three requests
- Produces: `class BucketSettings(service: Service, buckets: BucketRegistry)`:
  - `read(bucket: String, check: AccessCheck, setting: BucketSetting): Future[Array[Byte]]`, empty if not set or if the
    key is missing (logged)
  - `write(bucket: String, check: AccessCheck, setting: BucketSetting, value: Array[Byte]): Future[Unit]`, empty to unset
  - seams for tests: `private[amoebas3] def settingsRead(bucket: String): Unit`, called at each settled read of a settings
    object, and `private[bucket] def prepared(): Future[Unit]`, as `BucketGrants.prepared`
- `object CorsRecords`: `encode(c: CorsConfiguration): Array[Byte]`,
  `decode(bytes: Array[Byte]): Option[CorsConfiguration]` (`None` without rules; throws if it does not parse)
- `AspenBackend`'s full constructor takes a `BucketSettings` last

- [ ] **Step 1: Write `BucketSettingsSuite`** (with `GrantFixtures`, every test but those of damage `audited`)
  - "a setting is written, read, replaced and unset"
  - "a value already there is not written again": the settings object's revision stays
  - "a refused check changes and reads nothing": `AccessDenied`, `settingsRead` not called
  - "content writes and changes of settings do not collide": 20 changes one after another beside 40 puts of small
    objects; `RetryCounters.delta` has no entry of site `bucket.setting`, and none of kind `Aborted` whose site is the
    small PUT's, beyond those of the same 40 puts alone (keys far apart, written once before)
  - "two changes at once both succeed, and one of them stays": raced through `prepared`
  - "a change while the bucket is being deleted is OperationAborted", the mark written from `prepared`; "a change that
    commits first does not keep the bucket": the deletion succeeds; "a bucket recreated meanwhile is not changed":
    `NoSuchBucket`, the new one's setting empty
  - unknown outcomes, as `BucketGrantsSuite` makes them: committed and reported unknown, success with one attempt;
    unsent, made again; committed, reported unknown and then changed by another, `ServiceUnavailable` and the other's
    value stays; refused by the check after an unknown attempt, `ServiceUnavailable`
  - the design's damage table, a test for each row: an unparsable value (through `AspenBackend`: `getBucketCors` fails
    `InternalError`, a put and a delete succeed); a missing key (reads empty, a write puts it back); an object proven
    deleted, and a pointer of 3 bytes (`InternalError` for all three calls); in each the bucket still takes a PUT, and
    can be deleted once emptied
  - "rules larger than the pool's objects are InvalidRequest": a service whose index pool takes objects of at most
    16 KiB, a value of 60000 bytes; the message says that the metadata pool's objects are too small, and the old value
    stays
- [ ] **Step 2: Write the HTTP tests** in `AspenBackendHttpSuite`, with a registry and settings that count their reads:
  "a request without an Origin reads no more than before": a GET makes 1 record read and 0 of settings; "one with an
  Origin reads two more": 2 and 1, and has `Access-Control-Allow-Origin`; "a change counts at once": a preflight straight
  after each PUT and DELETE of rules answers by them, 20 times over
- [ ] **Step 3: Run in A** `sbt 'testOnly *BucketSettingsSuite *AspenBackendHttpSuite *AspenConformanceSuite'`. Expected:
  does not compile
- [ ] **Step 4: Implement.** `write`, each attempt: `buckets.get`, a settled read of the settings object
  (`settledReaderBy(service.readDeadline.fromNow)`), done if the value is as wanted, `ServiceUnavailable` if
  `retry.isOvertaken`, else `requiring` that revision and one transaction of `prepareGuardSame` and the update (under
  `KeyRevision`; a missing key under the object's revision with `DoesNotExist`, as `Buckets.prepareSetStateAt`). Retried
  under the site `bucket.setting` with `RevisionRetry.onFailure`; the whole in `AccessCheck.unlessUncertain`.
  `ObjectSizeLimitExceeded` becomes `InvalidRequest`. Every damage is logged with `scribe.error`, naming bucket and
  setting. `AspenBackend` goes through `answer` for all three
- [ ] **Step 5: Run in A** `sbt test`. Expected: all pass, `UncheckedReadsSuite` unchanged (the known flaky tests of
  `Backlog.txt` apart: rerun one that fails alone)
- [ ] **Step 6: Commit** "CORS rules in each bucket's settings object"

---

### Task 7: Real hosts, a real browser, documents (A)

**Files:**
- Modify: `README.md`, `CLAUDE.md`, `Todo.txt`, the design's status line

- [ ] **Step 1: Run** `scripts/smoke.sh boto3`. Expected: exit 0
- [ ] **Step 2: Run** `scripts/s3-tests.sh`. Expected: exit 0, `test_set_cors` passed
- [ ] **Step 3: Check a browser by hand.** `scripts/cluster.sh up --key ID:SECRET`; rules for `http://127.0.0.1:8000`
  (GET, PUT; headers `*`; expose `ETag`); a page in the scratchpad, served by `python3 -m http.server 8000 --bind
  127.0.0.1`, that uploads 6 MiB with `fetch` to a presigned PUT URL, reads the `ETag`, reads the bytes back by a presigned
  GET, compares them and writes `OK` or the error into its document. Run it with `google-chrome --headless=new
  --user-data-dir=<a fresh directory> --virtual-time-budget=20000 --dump-dom http://127.0.0.1:8000/`. Expected: `OK`, and
  after `delete_bucket_cors` a `TypeError` of `fetch`. Then `scripts/cluster.sh down`. Report what it printed
- [ ] **Step 4: Documents.** `README.md`: CORS on a bucket, with a pointer to L's section; each bucket's settings object.
  `CLAUDE.md`: `BucketSetting`, `BucketSettings`, `CorsRecords` and the settings object in the `bucket` row; `freeBucket`;
  the backend row. Remove item 7 from `Todo.txt`, and where item 11 speaks of settings, name `BucketSettings`. The design:
  "Status: implemented"
- [ ] **Step 5: Run** `sbt test`. Expected: all pass
- [ ] **Step 6: Commit** "Bucket settings and CORS: validated on three hosts and in a browser; docs"
