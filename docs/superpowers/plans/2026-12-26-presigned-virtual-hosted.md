# Presigned URLs and Virtual-Hosted Addressing Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Serve SigV4 presigned URLs, and requests that name the bucket in the hostname, in async-s3-server and amoebas3.

**Architecture:** `SigV4Authenticator` verifies a request exactly as sent, from its header or its query. `S3Handler` then
makes the plain form of it (path-style, header-only), which the router, `RequestBody` and the operations read unchanged.
`S3Request` also carries the request as received, for the few places that show it.

**Tech Stack:** Scala 3.7.3, ScalaTest, bash, boto3 through `uv`, docker-registry 2.8.3, skopeo 1.22.

**Spec:** `docs/superpowers/specs/2026-12-26-presigned-virtual-hosted-design.md` (read it with every task)

## Global Constraints

- "L" is `/home/rakis/devel/async-s3-server`, "A" is `/home/rakis/devel/amoebas3`. Tasks 1 to 5 are in L, 6 and 7 in A.
  Commit on `main` in each; do not push
- Commit messages end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- Scala 3 quiet syntax, `if/then/else` indented, lines up to 120 characters, comments in the style of their file
- L's `core` has no library dependencies. Bodies are never buffered whole
- `Host`, header values, `rawPath` and `rawQuery` are byte strings: one char per byte
- SigV4 only: a SigV2 query stays `InvalidRequest`
- The query string, which holds the signature, is never logged or put in `Resource`
- No storage or persisted format changes, so no change to `testkit`

Paths below: `CORE` is `core/src/main/scala/io/github/aspen_ddp/asyncs3`, `CORETEST` the same under `core/src/test`,
`NETTY` is `netty/src/main/scala/io/github/aspen_ddp/asyncs3/netty`.

## Review Focus

1. A browser or curl adds an unsigned `Content-Type` to a presigned PUT: accepted, and stored (Task 2)
2. A download through a presigned URL is resumed with an unsigned `Range`: `206` with that range (Task 2)
3. `response-content-disposition` in a presigned GET names the downloaded file: the header is in the answer (Task 2)
4. Keys with spaces, `+`, `%2F` and non-ASCII letters, presigned and virtual-hosted at once: the right object (Task 3)
5. A copy sent to a bucket's hostname: `x-amz-copy-source` still names `bucket/key` of its own (Task 3)

---

### Task 1: Presigned authentication

**Files:**
- Modify: `CORE/auth/SigV4Authenticator.scala`, `CORE/auth/SigV4.scala`, `CORE/s3/S3Error.scala`
- Test: `CORETEST/auth/SigV4AuthenticatorSuite.scala`, `CORETEST/auth/TestSigner.scala`, `CORETEST/s3/ErrorResponseSuite.scala`

**Interfaces, produced:**
- `Authenticated` gains a last field `presigned: Boolean = false`
- `SigV4.canonicalQuery(rawQuery: String, without: Set[String] = Set.empty): Option[String]`, `without` being decoded names
- `S3Error.AuthorizationQueryParametersError(message: String, region: Option[String] = None)`: 400, extra field `Region`
- `S3Error.RequestExpired(expiresSeconds: String, expires: String, serverTime: String)`: code `AccessDenied`, 403,
  message `Request has expired`, extra fields `X-Amz-Expires`, `Expires`, `ServerTime` in that order (instants in ISO,
  whole seconds, as in `RequestTimeTooSkewed`)
- `SigV4Authenticator.PresignParameters: Set[String]`: the six names, for Task 2
- `TestSigner.presign(request: HttpRequest, credentials: Credentials, region: String, at: Instant, expires: String = "3600",
  hash: String = SigV4.UnsignedPayload): HttpRequest`: adds `Host: localhost` unless present, signs every header
  present, appends the six parameters to the query it is given, `X-Amz-Signature` last

- [ ] **Step 1: Write the failing tests** in `SigV4AuthenticatorSuite`, with a helper
  `presigned(r: HttpRequest = req(), at: Instant = Now, expires: String = "3600", hash: String = SigV4.UnsignedPayload)`

```scala
test("AWS's presigned example authenticates"):
  val query = "X-Amz-Algorithm=AWS4-HMAC-SHA256" +
    "&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20130524T000000Z" +
    "&X-Amz-Expires=86400&X-Amz-SignedHeaders=host" +
    "&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
  val a = ok(req(path = "/test.txt", query = query, headers = Headers("Host" -> ExampleHost)))
  assert(a.accessKeyId == Akid && a.presigned)
  assert(!ok(signed()).presigned)

test("a presigned URL works until its expiry, and not from it on"):
  assert(ok(presigned(at = Now.minusSeconds(3599))).presigned)
  val e = err(presigned(at = Now.minusSeconds(3600)))
  assert(e.code == "AccessDenied" && e.status == 403 && e.getMessage == "Request has expired")
  assert(e.extraFields == Seq("X-Amz-Expires" -> "3600", "Expires" -> "2013-05-24T00:00:00Z",
    "ServerTime" -> "2013-05-24T00:00:00Z"))

test("the limits of X-Amz-Expires"):
  assert(ok(presigned(expires = "604800")).presigned)
  for bad <- Seq("604801", "99999999999999999999", "1h", "+5", "1.5") do
    assert(err(presigned(expires = bad)).code == "AuthorizationQueryParametersError", bad)
  for past <- Seq("0", "-1", "-99999999999999999999") do
    assert(err(presigned(expires = past)).getMessage == "Request has expired", past)

test("a presigned URL from the future is refused beyond 15 minutes"):
  assert(ok(presigned(at = Now.plusSeconds(900))).presigned)
  val e = err(presigned(at = Now.plusSeconds(901)))
  assert(e.code == "AccessDenied" && e.getMessage == "Request is not valid yet")
```

  And these, each asserting the code named (all before the lookup, by `err`'s default, unless said otherwise):
  - `each presign parameter missing, empty or repeated`: for each of the six, all three → `AuthorizationQueryParametersError`
  - `the algorithm, credential and date are checked`: `X-Amz-Algorithm=AWS4-ECDSA-P256-SHA256`; a credential of four
    parts; service `ec2`; terminal `aws5_request`; `X-Amz-Date=20130524`; a credential date of `20130523` →
    `AuthorizationQueryParametersError`. Region `eu-west-1` → the same, `extraFields == Seq("Region" -> "us-east-1")`
  - `changing anything signed is SignatureDoesNotMatch` (`beforeLookup = false`): the method, the path, an added query
    parameter, the `Host`, a signed `x-amz-meta-a` header's value. `Range: bytes=0-1` added unsigned → authenticates
  - `an unsigned x-amz-* header is refused`: `x-amz-meta-a` added after presigning → `S3Error.HeadersNotSigned(Seq("x-amz-meta-a"))`
  - `the payload hash of a presigned PUT`: `X-Amz-Content-Sha256=<PutHash>` in the query before presigning with `hash = PutHash`:
    the body `Welcome to Amazon S3.` reads whole, another fails with `XAmzContentSHA256Mismatch`. The same with
    `x-amz-content-sha256` as a signed header. As an unsigned header holding `PutHash` or `junk`: any body reads whole
  - `aws-chunked is refused with a presigned URL`: `STREAMING-UNSIGNED-PAYLOAD-TRAILER` in the query, as a signed header
    and as an unsigned one → `InvalidRequest`
  - `a SigV2 query says what to change`: `AWSAccessKeyId=a&Signature=b` → `InvalidRequest`, message containing
    `Signature Version 4` and `Config(signature_version='s3v4')`

  In `ErrorResponseSuite`, add the two errors to its checks of codes and fields.

- [ ] **Step 2: Run them.** `sbt 'core/testOnly *SigV4AuthenticatorSuite *ErrorResponseSuite'`. Expected: compile errors for the
  new names, then failures

- [ ] **Step 3: Implement.** In `check`, take the query branch when there is no `Authorization` and `queryMechanism` is
  `Presigned`. It makes the same `Checked` as the header branch, so `verify` stays shared (it sets `presigned`). The order
  of checks is the spec's table. `canonicalQuery` leaves out `X-Amz-Signature`. The scope checks take the error to make, so
  their texts are shared. Payload: the query's `x-amz-content-sha256` (name in any case), else the header if signed, else
  `UNSIGNED-PAYLOAD`; any `STREAMING-` value, an unsigned header's included, is
  `InvalidRequest("aws-chunked bodies are not supported with presigned URLs")`. The parameters-missing message is
  `Query-string authentication version 4 requires the X-Amz-Algorithm, X-Amz-Credential, X-Amz-Signature, X-Amz-Date,
  X-Amz-SignedHeaders, and X-Amz-Expires parameters.` (one line). Compare `X-Amz-Expires` as `BigInt` after matching `-?[0-9]+`

- [ ] **Step 4: Run** `sbt core/test`. Expected: all pass

- [ ] **Step 5: Commit** `Presigned URLs authenticate: SigV4 in the query string`

---

### Task 2: Query parameters that stand for headers

**Files:**
- Create: `CORE/s3/PlainRequest.scala`; test `CORETEST/s3/PlainRequestSuite.scala`
- Modify: `CORE/s3/S3Handler.scala`, `CORE/s3/Router.scala` (`S3Request`)
- Test: `CORETEST/s3/HandlerTesting.scala`, create `CORETEST/s3/PresignedSuite.scala`

**Interfaces:**
- Consumes: `Authenticated.presigned`, `SigV4Authenticator.PresignParameters`, `TestSigner.presign`
- Produces:
  - `private[s3] object PlainRequest: def withQueryHeaders(request: HttpRequest): Either[S3Error, HttpRequest]`, which adds
    the headers and leaves `rawPath` and `rawQuery` alone
  - `S3Request(operation, resource, query, http: HttpRequest, received: HttpRequest)`; `Router.route(request)` sets both to
    `request`, and `S3Handler` sets `received`
  - `HandlerTesting.presigned(method: String, path: String, query: String = "", at: Instant = clock.instant(), expires: String =
    "3600", body: ByteStream = ByteStream.empty, headers: Headers = Headers.empty, creds: Credentials = Creds): HttpRequest`

- [ ] **Step 1: Write the failing tests.** `PlainRequestSuite`, with `added(query): Either[S3Error, Vector[(String, String)]]`
  giving the headers added to an empty request:

```scala
test("x-amz-* parameters become headers, in any case, decoded once as bytes"):
  assert(added("x-amz-meta-a=1+2%2B3&X-Amz-Acl=private&x-id=PutObject&prefix=p") ==
    Right(Vector("x-amz-meta-a" -> "1 2+3", "x-amz-acl" -> "private")))
  assert(added("x-amz-meta-a=%C3%A9") == Right(Vector("x-amz-meta-a" -> "\u00c3\u00a9")))
  assert(added("x-amz-copy-source=b%2Fa%2520b") == Right(Vector("x-amz-copy-source" -> "b/a%20b")))

test("the signature's own parameters, the token and checksums are not added"):
  for name <- Seq("X-Amz-Algorithm", "X-Amz-Credential", "X-Amz-Date", "X-Amz-Expires", "X-Amz-SignedHeaders",
    "X-Amz-Signature", "X-Amz-Content-Sha256", "X-Amz-Security-Token", "x-amz-checksum-crc32", "x-amz-checksum-mode",
    "x-amz-checksum-algorithm", "x-amz-checksum-type", "x-amz-sdk-checksum-algorithm") do
    assert(added(s"$name=AAAAAA==") == Right(Vector.empty), name)
```

  - `a control character is InvalidArgument`: values `a%0D%0Ab`, `%00`, `%7F`; `a%09b` is accepted
  - `values that differ are InvalidRequest, equal ones are added once`: `x-amz-meta-a=1&X-Amz-Meta-A=2`, and header
    `x-amz-meta-a: 1` with the query `x-amz-meta-a=2` → `InvalidRequest`; equal values, in both places, give one header

  `PresignedSuite` (with `HandlerTesting`, an `InMemoryBackend` holding bucket `b`), through `S3Handler`:
  - `a presigned PUT stores the metadata of its URL`: `PUT /b/k?x-amz-meta-colour=blue`, then a presigned GET answers 200,
    the body, and `x-amz-meta-colour: blue`
  - `an empty body's CRC32 in the URL is ignored`: `x-amz-checksum-crc32=AAAAAA%3D%3D&x-amz-sdk-checksum-algorithm=CRC32`
    with the body `hello` → 200
  - `the expected owner in the URL is checked`: `x-amz-expected-bucket-owner=<Other.account>` → 403 `AccessDenied` on GET
    and on PUT, the object unchanged; with `<Creds.account>` → 200
  - `a presigned copy copies`: `PUT /b/copy?x-amz-copy-source=b%2Fk` → 200, and `copy` reads as `k` does, not empty
  - `tagging in the URL is refused as the header is`: `x-amz-tagging=a%3Db` → 501
  - `x-amz-* parameters of a header-signed request are not headers`: `signed("PUT", "/b/k2", "x-amz-meta-a=1")` stores no metadata
  - `an unsigned Content-Type is stored`: `Content-Type: text/plain` added after presigning; HEAD shows it
  - `a presigned GET takes an unsigned Range`: `bytes=1-3` of `abcdefgh` → 206, `bcd`
  - `response-content-disposition is answered`: `response-content-disposition=attachment%3B%20filename%3Da.txt`
  - `a presigned GET's URL does not serve HEAD`: 403, no body
  - `an expired PUT stores nothing`: 403, and the key is still `NoSuchKey`

- [ ] **Step 2: Run** `sbt 'core/testOnly *PlainRequestSuite *PresignedSuite'`. Expected: FAIL (no `PlainRequest`)

- [ ] **Step 3: Implement** `withQueryHeaders`: split the raw query as `QueryParams.parse` does, but decode values with
  `UriCodec.decodeBytes(_, plusIsSpace = true)` to ISO-8859-1 strings, trimmed. Header names are the parameters'
  lowercased. In `S3Handler.handle`, a presigned request goes through it before `Router.route` and `RequestBody.prepare`,
  both of which get the result. Error rendering keeps the original `request`

- [ ] **Step 4: Run** `sbt core/test`. Expected: all pass

- [ ] **Step 5: Commit** `x-amz-* query parameters of a presigned URL are its headers, checksums ignored as on AWS`

---

### Task 3: Virtual-hosted addressing

**Files:**
- Create: `CORE/s3/BaseDomains.scala`; tests `CORETEST/s3/BaseDomainsSuite.scala`, `CORETEST/s3/VirtualHostSuite.scala`
- Modify: `CORE/s3/PlainRequest.scala`, `CORE/s3/S3Handler.scala`, `CORE/s3/MultipartOperations.scala:100`

**Interfaces, produced:**
- `S3Config(region: String = "us-east-1", publicEndpoint: Option[String] = None, baseDomains: Seq[String] = Nil)`
- `object BaseDomains`: `def validate(domain: String): Either[String, String]` (the domain lowercased, or what is wrong), and
  `private[s3] def bucketOf(headers: Headers, domains: Seq[String]): Option[String]` (domains in any case)
- `PlainRequest.of(request: HttpRequest, presigned: Boolean, baseDomains: Seq[String]): Either[S3Error, HttpRequest]`: both
  translations, and all that `S3Handler` calls

- [ ] **Step 1: Write the failing tests.** `BaseDomainsSuite`:

```scala
private val Domains = Seq("example.com", "s3.example.com", "localhost")
private def bucket(host: String*) = BaseDomains.bucketOf(Headers(host.map("Host" -> _)*), Domains)

test("the bucket is what precedes the longest base domain"):
  assert(bucket("photos.s3.example.com").contains("photos"))
  assert(bucket("a.b.S3.Example.COM.:9000").contains("a.b"))
  assert(bucket("Photos.localhost:9000").contains("photos"))
  assert(bucket("s3x.example.com").contains("s3x"))

test("anything else is path-style"):
  for h <- Seq("s3.example.com", "EXAMPLE.com:80", "localhost", "badexample.com", "other.org", "127.0.0.1:9000",
    "[::1]:9000", ".localhost", "") do assert(bucket(h).isEmpty, h)
  assert(bucket().isEmpty)
  assert(bucket("a.localhost", "a.localhost").isEmpty)

test("with only the parent domain configured, an endpoint below it is a bucket"):
  assert(BaseDomains.bucketOf(Headers("Host" -> "s3.example.com"), Seq("example.com")).contains("s3"))

test("domains are validated"):
  assert(BaseDomains.validate("S3.Example.com") == Right("s3.example.com"))
  assert(BaseDomains.validate("localhost") == Right("localhost"))
  for bad <- Seq("", "http://a.com", "a.com:80", "a.com/", "a..com", ".a.com", "a.com.", "-a.com", "a-.com", "a_b.com",
    "10.0.0.1", "[::1]", "*.a.com") do assert(BaseDomains.validate(bad).isLeft, bad)
```

  `VirtualHostSuite`, a handler with `S3Config(baseDomains = Seq("s3.test"))`, requests signed with
  `Host: bkt1.s3.test`:
  - `the bucket's operations by hostname`: `PUT /` creates `bkt1`; `PUT /k`, `GET /k`; `GET /` lists `k`; `GET /k` with
    `Host: s3.test` and path `/bkt1/k` reads the same; `GET /` with `Host: s3.test` is ListBuckets; `DELETE /k`, `DELETE /`
  - `keys keep their slashes and encodings, presigned`: for keys `a b`, `a+b`, `a/b` sent as `a%2Fb`, `/k` sent as `//k`,
    `é/ü`: a presigned PUT by hostname, then a path-style GET of the same key reads its body
  - `a copy by hostname names its source's bucket`: source in `bkt2`, `x-amz-copy-source: bkt2/k`, `PUT /copy` on `bkt1`
  - `the hostname is signed`: presigned for `bkt1.s3.test`, sent to `bkt2.s3.test` → 403 `SignatureDoesNotMatch`
  - `an error shows the path as sent`: `GET /none` → `NoSuchKey`, `Resource` is `/none`
  - `Location is where the client can reach the object`: a multipart upload completed by hostname →
    `http://bkt1.s3.test/k`; with `publicEndpoint = Some("https://s3.public.example")` → `https://s3.public.example/bkt1/k`
  - `a hostname no bucket could have`: `Host: b%41d.s3.test` → 400 `InvalidURI`
  - `without base domains, the hostname means nothing`: a default handler, `Host: bkt1.s3.test`, `GET /bkt1/k` → 200

- [ ] **Step 2: Run** `sbt 'core/testOnly *BaseDomainsSuite *VirtualHostSuite'`. Expected: FAIL

- [ ] **Step 3: Implement.** The plain raw path is `"/" + bucket + rawPath` (a `/` between them if `rawPath` has none).
  A bucket with a character outside `[a-z0-9._-]` is `InvalidURI`. `Location` without `publicEndpoint` is `http://`, the
  `Host` and `request.received.rawPath`; with it, that and `request.http.rawPath`. Document `baseDomains` in `S3Config`'s
  comment

- [ ] **Step 4: Run** `sbt core/test`. Expected: all pass

- [ ] **Step 5: Commit** `Virtual-hosted addressing under configured base domains`

---

### Task 4: StandaloneServer, boto3, s3-tests and L's documents

**Files:**
- Modify: `NETTY/StandaloneServer.scala`, its suite, `scripts/smoke/boto3.sh`, `scripts/smoke/smoke_boto3.py`,
  `scripts/s3-tests/phase2-pass-list.txt`, `README.md`, `CLAUDE.md`

**Interfaces:**
- Consumes: `BaseDomains.validate`, `S3Config.baseDomains`
- Produces: `StandaloneConfig(host, port, region, credentials: Seq[Credentials], baseDomains: Seq[String] = Nil)`; the flag
  `--base-domain D`, repeatable

- [ ] **Step 1: Write the failing tests** in `StandaloneServerSuite`: two `--base-domain` flags give
  `baseDomains == Seq("a.test", "localhost")` in order, lowercased; `--base-domain http://a` is refused, the message
  naming `--base-domain`; a launched server with `--base-domain s3.test` answers a signed `PUT /` with
  `Host: bkt1.s3.test:<port>` with 200 (over the suite's `TestClient`)
- [ ] **Step 2: Run** `sbt 'netty/testOnly *StandaloneServerSuite'`. Expected: FAIL. Implement the flag. Expected: PASS
- [ ] **Step 3: Extend the boto3 smoke.** `boto3.sh` passes `--base-domain localhost`. `smoke_boto3.py` gets
  `presigned(s3, endpoint)`, called for two clients, both with `Config(signature_version="s3v4")`: `addressing_style`
  `path` on `S3_ENDPOINT`, and `virtual` on `http://localhost:<port>`, whose URLs must start with
  `http://smoke-boto3.localhost:`. URLs are fetched with `urllib.request`, never boto3:
  - PUT with `Metadata={"colour": "blue"}` and `ContentType="text/plain"` (their headers sent): 200, and boto3's
    `head_object` shows both
  - GET: the same bytes. The PUT's URL used for GET: 403. The signature's last hex digit changed: 403
  - `ExpiresIn=1`, fetched after 3 s: 403, the body containing `Request has expired`
- [ ] **Step 4: Run** `scripts/smoke/boto3.sh`. Expected: `PASS boto3`
- [ ] **Step 5: s3-tests.** Add to `phase2-pass-list.txt`, in its sorted place:
  `test_object_presigned_put_object_with_acl`, `test_object_presigned_put_object_with_acl_tenant`,
  `test_object_raw_put_authenticated_expired`. Run `scripts/s3-tests/run.sh` in full. Expected: exit 0. Other tests that
  newly pass are added with `report.py --update` once each is seen to pass for a sound reason; name them in the commit
- [ ] **Step 6: Documents.** `CLAUDE.md`: the module table (`PlainRequest`, `BaseDomains`), "Path-style addressing only", the
  authentication paragraph, `S3Request.received`, the smoke scripts. `README.md`: a section on presigned URLs (SigV4 only
  and boto3's setting; `x-amz-*` parameters; every checksum parameter ignored and what that costs; expiry checked at the
  start) and one on virtual-hosted addressing (`baseDomains`, `--base-domain`, wildcard DNS and certificate, a proxy must
  keep `Host`, bucket names with dots do not match a wildcard certificate, the parent-domain trap); the s3-tests count and
  date; "presigned URLs" leaves the list of what is missing
- [ ] **Step 7: Run** `sbt test`, then **commit** `StandaloneServer --base-domain; boto3 and s3-tests for presigned URLs; docs`

---

### Task 5: The registry smoke script

**Files:**
- Create: `scripts/smoke/registry.sh`, `scripts/smoke/make_oci_image.py`
- Modify: `README.md`, `CLAUDE.md` (the lists of smoke scripts)

**Interfaces, produced:** `scripts/smoke/registry.sh`, which prints `PASS registry`, or exits 77 with `SKIP registry: ...`;
`make_oci_image.py <dir>`, which writes an OCI image layout with the tag `smoke`: two gzip layers, one of a small text
file, one of 40 MiB of random bytes (`tarfile`, `gzip`, `hashlib`, `json`; no download)

- [ ] **Step 1: Write the script**, in the style of `mc.sh`. Skip unless `skopeo` and `docker-registry` (or `registry`) are
  on the PATH. `standalone_start --key ... --base-domain localhost`; the bucket `smoke-registry` is made with boto3
  through `uv`, as `boto3.sh` runs it. The registry runs on a free loopback port, stopped by `standalone_on_exit`, with:

```yaml
version: 0.1
log: {level: warn}
storage:
  s3:
    accesskey: $SMOKE_ACCESS_KEY
    secretkey: $SMOKE_SECRET_KEY
    region: us-east-1
    regionendpoint: $S3_ENDPOINT
    forcepathstyle: true
    bucket: smoke-registry
    secure: false
  delete: {enabled: true}
http: {addr: "127.0.0.1:$registry_port"}
```

  Wait up to 30 s for `GET /v2/` to answer 200, failing with the registry's log if it exits. Then:
  - `skopeo --insecure-policy copy --preserve-digests --dest-tls-verify=false oci:$work/image:smoke docker://127.0.0.1:$registry_port/smoke/image:1`
  - `curl` (no `-L`) of `/v2/smoke/image/blobs/sha256:<large layer>`: status 307, `Location` starting with `$S3_ENDPOINT/` and
    containing `X-Amz-Signature=`. `curl` of that URL: its SHA-256 is the layer's digest
  - `skopeo` back to `oci:$work/back:smoke` with `--src-tls-verify=false`: `diff -r` of the two `blobs/sha256` directories is
    empty
  - empty the bucket and delete it with boto3
- [ ] **Step 2: Run** `scripts/smoke/registry.sh`. Expected: `PASS registry`. A failure that shows a protocol gap in L is
  fixed in L with a unit test first, not worked around in the script; one that needs a later item of `Todo.txt` is
  reported to the user
- [ ] **Step 3: Check the skip:** `PATH=/usr/bin:/bin` without the tools, or a renamed name in a copy, exits 77. Check that no
  `docker-registry` process is left after a pass and after a failure
- [ ] **Step 4: Document and commit** `Smoke test: a Docker registry over the server, blobs by presigned redirect`

---

### Task 6: `serve --base-domain`

**Files (in A):**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebas3/cmdline/{AmoebaS3Args,Main,Serve}.scala`, `scripts/cluster.sh`
- Test: `src/test/scala/io/github/aspen_ddp/amoebas3/cmdline/{MainSuite,ServeSuite}.scala`

**Interfaces:**
- Consumes: `BaseDomains.validate`, `S3Config(region, publicEndpoint, baseDomains)`
- Produces: `baseDomains: Seq[String] = Nil` in `AmoebaS3Args` and `ServeOptions`, directly after `publicEndpoint` in both

- [ ] **Step 1:** `sbt publishLocal` in L. Expected: success
- [ ] **Step 2: Write the failing tests.** `MainSuite`: `--base-domain S3.example.com --base-domain localhost` gives
  `o.baseDomains shouldBe Seq("s3.example.com", "localhost")`; the default is `Nil`; `--base-domain http://x` parses to
  `None`. `ServeSuite`, `a presigned URL by the bucket's hostname`: `options(1.second).copy(baseDomains = Seq("s3.test"))`,
  the bucket and object made with `send`; then a presigned `GET /k` with `Host: bucket-a.s3.test:<port>`, sent over a
  plain `java.net.Socket` with `Connection: close` (the JDK's client does not let a test set `Host`) → `200` and the body
  `hello`; with the signature's last digit changed → `403`
- [ ] **Step 3: Run** `sbt 'testOnly *MainSuite *ServeSuite'`. Expected: FAIL to compile. Implement; the option's text:
  `Domain under which a bucket may be the first part of the hostname (bucket.<domain>). May be given more than once.
  Default: none, path-style only`. `cluster.sh` passes `--base-domain localhost` before `serve_args`, and its header
  comment says so. Expected: PASS
- [ ] **Step 4: Run** `sbt test`. Expected: all pass, but for the flaky tests that `Backlog.txt` names (rerun those alone)
- [ ] **Step 5: Commit** `serve --base-domain: virtual-hosted addressing`

---

### Task 7: Real hosts, and A's documents

**Files (in A):** `README.md`, `CLAUDE.md`, `Todo.txt`, the spec's status line, `scripts/smoke.sh` (its usage comment)

- [ ] **Step 1: Run on three hosts**, one after the other: `scripts/smoke.sh boto3`, `scripts/smoke.sh registry`,
  `scripts/s3-tests.sh`. Expected: `PASS boto3`, `PASS registry`, and exit 0 with the three new tests passed. A failure is
  investigated, never added to `exceptions.txt` without the user's agreement
- [ ] **Step 2: Documents.** `README.md`: presigned URLs and `--base-domain` for an operator (wildcard DNS and certificate,
  `Host` kept by the proxy, the parent-domain trap, a removed key's URLs stop after `--credential-cache-ttl`), and
  what was validated. `CLAUDE.md`: `cmdline`'s row, `cluster.sh`'s base domain, `registry` among the smoke clients.
  Remove item 6 from `Todo.txt`, leaving the other numbers. Spec status: `implemented`
- [ ] **Step 3: Commit** `Presigned URLs and virtual-hosted addressing: validated on three hosts; docs`
