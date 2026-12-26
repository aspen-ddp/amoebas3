# S3 Server: async-s3-server and amoebas3

Date: 2026-12-16. Status: approved.

Companion to `../aspen/docs/potential_integrations/s3.md` (the "outline"), which covers the S3-on-Aspen data model,
the Aspen design problems, and the feature phases. This document does not repeat it: it decides how the work is split
into repositories and modules, what the boundaries between them look like, and the order of the work.

## Intent

Build an S3-compatible object store whose data lives in Aspen, so that the large ecosystem of S3 clients (SDKs,
rclone, restic, backup tools, data lake engines) can use Aspen without knowing about it.

The S3 protocol is the bigger and riskier half of the work and has nothing to do with Aspen. It goes in its own
library, `async-s3-server` (`../async-s3-server`), so that other Scala projects can put S3 in front of their own
storage. The library is also independent of the HTTP server that carries its traffic. `amoebas3` (this repository)
implements the library's storage interface on Aspen and ships the runnable server.

## Goals

- `async-s3-server`: a Scala 3 library that implements the S3 protocol (the outline's Phase 1 feature list) over a
  pluggable storage backend and a pluggable HTTP server, with an in-memory backend and a Netty adapter included
- `amoebas3`: an Aspen backend for that library, following the outline's data model, plus an `amoebas3` program
  that serves it
- The work is broken into small chunks (below), each ending in something tested, so it can be done one at a time
- Phase 1 clients work: AWS CLI, boto3, rclone, restic, `mc`, s3fs, mountpoint-s3. `ceph/s3-tests` pass rate is
  tracked per phase

## Non-goals

- A Java API. Users are Scala projects; the API uses `scala.concurrent.Future` and Scala types
- Outline Phases 2 and 3 (CopyObject, conditional PUT, presigned URLs, virtual-hosted style, versioning, Object
  Lock, ...). They are a roadmap only. The interfaces leave room for them (below) but none is built here
- A separate repository for web-server wiring. The Netty adapter is a module of `async-s3-server`'s build. A
  separate repository stays possible later for an adapter with heavy dependencies
- Support for effect systems (cats-effect, ZIO) or streaming libraries (fs2, pekko-streams)

## Anti-goals (failure even if it works)

- Buffering a request or response body whole. A 5 GiB PUT streams with backpressure end to end
- `async-s3-server`'s core depending on Aspen, Netty, or any HTTP server
- Diverging from S3 behaviour for convenience: wrong error codes, wrong ETags, wrong listing order. Clients depend on
  the details
- An Aspen backend that breaks an Aspen invariant (pin rule, one update per object per transaction, storing every
  allocated pointer) or that breaks S3's strong read-after-write consistency across gateways
- A storage interface so low-level that the Aspen backend cannot use what the outline's data model buys (inline
  small objects, prefix seeks, data-free copies later)

## Constraints

- Scala 3.7.x, sbt, quiet syntax, matching Aspen and AmoebaFS conventions
- Concurrency is `scala.concurrent.Future` with an explicitly supplied `ExecutionContext`
- `amoebas3` is an ordinary Aspen application: public `client`/`common`/`compute`/`cmdline` API only, Aspen through
  `sbt publishLocal`, an `AspenBoundarySuite` like AmoebaFS's, its own protobuf formats that never import
  `codec.proto`. Read Aspen's root `CLAUDE.md`, `client/CLAUDE.md` and `client/tkvl/CLAUDE.md` before writing
  transactions
- `amoebas3` gets `async-s3-server` the same way: `sbt publishLocal` there, rerun after every change
- Aspen objects are capped at 8 MiB and one transaction may give a store at most 32 MiB, so large objects are chunked
  (outline: "Large object")

## Approaches considered

### The HTTP boundary

- **Chosen: a small pull-based abstraction of the library's own.** A request is method, raw path, query parameters,
  headers and a body read with `read(): Future[Option[ByteBuffer]]`; a response carries status, headers and the same
  body type. Pull gives backpressure: the adapter reads nothing more from the socket until asked. No dependencies,
  idiomatic with Futures, and each adapter is small
- Rejected: `java.util.concurrent.Flow` publishers. A JDK standard, but push-based with a demand protocol that is easy
  to get subtly wrong, and Java-flavoured in a Scala-only API
- Rejected: building on pekko-http, http4s or zio-http. Free streaming, but it ties the library to that stack's
  effect and stream types, contradicting both "Futures only" and "server-agnostic"

First adapter: **Netty 4.2** directly (Aspen already depends on it), auto-read off, reading on demand.

### The storage interface

- **Chosen: S3-shaped operations.** The backend implements operations close to S3's own (`putObject`,
  `listObjects(prefix, delimiter, marker, max)`, `completeMultipartUpload`, ...) and decides how to store things.
  The library ships helpers that simple backends can reuse (delimiter grouping over a sorted key stream, ETag
  computation, range arithmetic)
- Rejected: low-level primitives (sorted KV plus blob store) with listing, multipart and copy built in the library.
  Less work per backend, but it forces the Aspen backend into a lowest-common-denominator layout

## Architecture

### Repositories and modules

```
async-s3-server/              sbt multi-project build
  core/      HTTP abstraction, routing, SigV4, aws-chunked, XML, errors, conditional and range logic,
             storage SPI, backend helpers, in-memory backend.  No HTTP-server dependency
  netty/     Netty adapter: S3Handler <-> Netty pipeline, backpressured bodies, a standalone in-memory server main
  testkit/   Backend conformance suite (a ScalaTest suite any backend runs against itself) and test helpers.
             Published, so amoebas3 runs it against the Aspen backend

amoebas3/                    single sbt project
  Aspen backend implementing the storage SPI, its persisted formats, GC and cleanup tasks,
  the amoebas3 program (Aspen client + Netty adapter + backend)
```

Data flow: client -> Netty adapter -> `HttpRequest` -> core (route, authenticate, decode body, check preconditions)
-> storage SPI call -> backend -> result or typed error -> core (render XML, headers, status, body) ->
`HttpResponse` -> adapter -> client.

### Core library shape (sketch; names are the builder's to refine)

- `ByteStream`: `read(): Future[Option[ByteBuffer]]`, plus `cancel()`. Composable decoders wrap it (aws-chunked
  decoding, signature verification per chunk, running MD5 and checksum digests, length enforcement)
- `HttpRequest` / `HttpResponse` / `S3Handler`: `handle(req: HttpRequest): Future[HttpResponse]`. One handler per
  server instance, built from a config, a `CredentialProvider` and a `StorageBackend`
- `CredentialProvider`: `lookup(accessKeyId): Future[Option[Credentials]]`. The Aspen backend keeps keys in an Aspen
  tree (outline Phase 1); the library provides a static in-memory one. A key belongs to an account, and every operation
  is checked against the bucket's owner and grants (`2026-12-26-accounts-bucket-permissions-design.md`). In Phase 1 any
  valid key had full access to every bucket
- `StorageBackend`: bucket ops, object put/get/head/delete, list V1/V2, batch delete, multipart create/upload
  part/complete/abort/list parts/list uploads. Request bodies arrive as `ByteStream` with the declared length; the
  backend returns the stored object's metadata. `getObject` takes an optional resolved byte range and returns
  metadata plus a `ByteStream`
- Errors: a sealed `S3Error` hierarchy carrying S3's code, HTTP status and message. Backends fail Futures with these;
  the core renders the XML error document
- Digests: the core computes MD5 (for the ETag) and the requested checksums while streaming and hands the finished
  values to the backend's commit step, so a backend never re-reads data to compute them

Room left for later phases (designed in, not built):

- Put options carry an optional precondition (for conditional PUT) and an optional source (for CopyObject); Phase 1
  backends refuse them with `NotImplemented`
- Object metadata results carry an optional version id
- The router answers unimplemented operations with S3's `NotImplemented` rather than a generic error

### Aspen backend

Follows the outline's data model and its "Design problems to settle first". The outline leaves several open
questions (pin for a one-shot small PUT of a new key, whether a hit can be stale, chunk size relative to
`maxObjectSize`, part/chunk alignment, GC grace period). They are settled in a short design note in this repository
(chunk A1 below) before any write path is built.

## The chunks

Each chunk is small enough for one plan and ends with passing tests. L = `async-s3-server`, A = `amoebas3`.
Order matters within each column; A1 may start any time, and A2 onwards needs L5.

**Library**

- **L0 Skeleton.** Multi-project build (core, netty, testkit), Scala and test settings matching Aspen, README and
  CLAUDE.md
- **L1 HTTP abstraction and Netty adapter.** `ByteStream`, request and response types, the Netty adapter with
  on-demand reads, a trivial echo handler. Tests: a large body streams through without being buffered (memory
  bound), slow consumers stall the sender, client disconnect cancels the stream
- **L2 Routing and errors.** Path-style addressing, operation dispatch from method/path/query, the `S3Error`
  hierarchy and XML error rendering, `NotImplemented` for everything else. Fixed-region `GetBucketLocation`
- **L3 SigV4 in headers.** Canonical request, signing key derivation, `x-amz-content-sha256` (signed, unsigned),
  clock skew, `CredentialProvider`. Tests use AWS's published SigV4 test vectors
- **L4 Streaming bodies.** `aws-chunked` decoding, `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` per-chunk signatures,
  `STREAMING-UNSIGNED-PAYLOAD-TRAILER`, trailing checksums (CRC32, CRC32C, SHA1, SHA256; CRC64NVME if the SDKs
  default to it), running MD5
- **L5 Storage SPI, in-memory backend, buckets.** The `StorageBackend` interface in full (designed once, so A2 can
  start), the in-memory backend's bucket ops, CreateBucket/DeleteBucket/ListBuckets/HeadBucket over HTTP
- **L6 Objects.** PUT/GET/HEAD/DELETE, user metadata and content headers, ETags, `Range`, `If-Match`,
  `If-None-Match`, `If-Modified-Since`, `If-Unmodified-Since` (304/412), `InvalidRange`
- **L7 Listing.** ListObjectsV2 and V1: prefix, delimiter, CommonPrefixes, continuation tokens, `start-after`,
  `max-keys`, `encoding-type=url`; the delimiter-grouping helper
- **L8 DeleteObjects.** XML request parsing (with `Content-MD5` / checksum validation), quiet mode, per-key errors
- **L9 Multipart.** Create, UploadPart, Complete (part ETag validation, `md5(part md5s)-N` ETag, minimum part size),
  Abort, ListParts, ListMultipartUploads
- **L10 Backend conformance suite.** The testkit suite gathered from L5-L9's backend-level tests, run against the
  in-memory backend. (Grow it in each of L5-L9; L10 makes it reusable and documented)
- **L11 External validation.** A script that starts the standalone in-memory server and runs `ceph/s3-tests` from
  `../ceph/src/test/rgw/s3-tests`, with a list of the tests expected to pass for Phase 1 and the pass rate.
  Smoke scripts for AWS CLI, boto3, rclone and restic

**Aspen backend**

- **A0 Skeleton.** sbt project depending on Aspen (`compile->compile;test->test`) and async-s3-server (core,
  netty, testkit), `AspenBoundarySuite`, protobuf setup, CLAUDE.md
- **A1 Design note.** Settle the outline's open questions listed above, in
  `docs/superpowers/specs/`, with the pin and retry argument for each write path. Reading only; no code
- **A2 Registries and buckets.** Access-key tree and `CredentialProvider`; bucket registry, bucket records, per-bucket
  index trees; bucket ops; settled read on a miss
- **A3 Small objects.** Index entries with inline data; PUT/GET/HEAD/DELETE for objects of one chunk; recognising
  one's own committed attempt after `TransactionOutcomeUnknown`
- **A4 Large objects.** Staging records, chunked allocation across transactions, manifests (and the DataObjectTKVL
  form for huge ones), range GET over a manifest
- **A5 Listing.** ListObjects over the bucket tree, seeking past common prefixes
- **A6 Multipart.** Upload records keyed by `(uploadId, partNumber)`, completion linking chunks into the final
  manifest without rewriting them
- **A7 GC and cleanup.** The GC queue and durable task with a grace period; cleanup of abandoned staging records
- **A8 Program and validation.** The `amoebas3` program (Aspen client config, Netty adapter, credentials
  management commands; it starts each gateway's drainer with `CleanupDrainer.start` (A7), or nothing drains); the
  testkit conformance suite and `ceph/s3-tests` against a real Aspen system
- **A9 Collision benchmarks.** Ever-increasing keys and concurrent part uploads (outline: "Collisions"); changes
  only if the numbers call for them

A sensible interleaving: L0-L5, then A0-A2 alongside L6-L9, then A3-A7, then L10-L11 and A8-A9.

## Validation

- Unit tests per chunk; the Netty adapter tested over real sockets
- The testkit conformance suite run by every backend (in-memory in async-s3-server, Aspen in amoebas3 using Aspen's
  `IntegrationTestSuite` / `TestNetwork` fixtures and `PinAudit`)
- `ceph/s3-tests` from the local checkout, tracked as a pass list per phase. `../ceph/src/rgw` is the reference for
  how a mature server behaves where the AWS documentation is unclear

## Left to the builder

- Package names, class names and file layout within each module (proposed: organization `io.github.aspen-ddp`,
  packages `io.github.aspen_ddp.asyncs3` and `io.github.aspen_ddp.amoebas3`)
- The XML approach (JDK StAX or a small hand-written writer/parser; no heavyweight dependency)
- Configuration format for the standalone and `amoebas3` servers
- Logging (scribe, as Aspen uses)
- The exact Phase 1 subset of `ceph/s3-tests`
