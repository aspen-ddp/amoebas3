# UploadPartCopy Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fill a part of a multipart upload from an existing object or a range of it, up to 5 GiB, on both backends.

**Architecture:** `StorageBackend.uploadPartCopy` has a default in the library (L), composed of `listParts`, `getObject` and `uploadPart`, which both backends inherit. The HTTP layer answers slow copies with a kept-alive `200`. This repository (A) adds tests and validation, no storage code.

**Tech Stack:** Scala 3, sbt, ScalaTest, Netty, Aspen; bash and Python for smoke tests.

**Spec:** `docs/superpowers/specs/2026-12-25-upload-part-copy-design.md`

## Global Constraints

- Work on `main` in both repositories; never push. End commits with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- Bodies stream: never buffer a source or a part whole beyond what `uploadPart` already does
- `ByteStream.read()` and `cancel()` do not block. `core` gains no dependency
- Keep-alive times: 10 s before the `200`, then a space every 10 s. A part is at most `Multipart.MaxPartSize` (5 GiB)
- Lines are at most 120 characters; Scala 3 quiet syntax
- `sbt test` passes at the end of every task, in each repository it touched. Never run sbt in A during a real-host run
- Paths: `CORE` = `../async-s3-server/core/src/main/scala/io/github/aspen_ddp/asyncs3`, `CT` = the same under `src/test`; `NT` = the netty module's test package; `KIT` = the testkit's package; `AT` = `src/test/scala/io/github/aspen_ddp/amoebas3`

## Review Focus

1. The source is the very object the upload will replace: the part has its bytes, and Complete works (Task 1)
2. Any range of an empty source is `InvalidRange`; no range gives a 0-byte part (Tasks 1, 3)
3. A range whose numbers overflow a `Long` is `InvalidArgument`, not a wrapped or ignored range (Task 3)
4. A client gone while spaces are being sent: the timer stops, the copy ends, and nothing is logged as a defect (Tasks 2, 3)
5. `?tagging` on a key with a space, `%` or non-ASCII text answers for the right object (Task 3)

---

### Task 1: L, uploadPartCopy on every backend

**Files:** modify `CORE/storage/StorageBackend.scala`; create `KIT/PartCopyConformance.scala`; modify `KIT/StorageBackendConformance.scala`, `KIT/MultipartConformance.scala`

**Produces:**
- `final case class UploadPartCopyRequest(bucket: String, key: String, uploadId: String, partNumber: Int, source: CopySource, select: ObjectInfo => Either[S3Error, Option[ByteRange]] = _ => Right(None))`
- `StorageBackend.uploadPartCopy(request: UploadPartCopyRequest)(using ExecutionContext): Future[PartInfo]`, with the default of the spec's "Design: L"
- `trait PartCopyConformance extends CopyConformance`, mixed into `StorageBackendConformance`. `CopyConformance`'s `Kind`, `kinds`, `varied`, `make` and `later` become `protected` for it

- [ ] Write `PartCopyConformance`. For each of `kinds`: the whole source copied as part 1, completed, read back equal. For the 16 MiB and three-part kinds, also ranges: the first byte, the last byte, `8 MiB - 1` to `8 MiB`, and `5 MiB - 1` to `5 MiB`
- [ ] Add single tests: another bucket; the source is the upload's own key (Review Focus 1); a 0-byte source gives a part of size 0; the part's ETag is the MD5 of its bytes; an upload with SHA256 gives the part that checksum, one without gives CRC64NVME; a part copied over an uploaded one replaces it, and a failed copy leaves it; one upload of a copied 5 MiB part and an uploaded one completes and reads back; the source deleted before Complete leaves the object whole
- [ ] Add error tests: missing source bucket `NoSuchBucket`, missing key `NoSuchKey`, unknown upload and an upload of another key `NoSuchUpload`; upload and source both missing is `NoSuchUpload`; `select`'s `Left` is the failure; `select` returning a range past the end is `InvalidRange`. After each, `listParts` shows no new part
- [ ] In `MultipartConformance`, add: `listParts` with `maxParts = 0` answers the `UploadInfo`, no parts, `truncated = false`
- [ ] Run `sbt 'testOnly *InMemoryBackendConformanceSuite'` in L with the method first defined to fail `NotImplemented`; expect the new tests to fail
- [ ] Implement the default. The digest stream is `DigestStream(data.body, None, Some(algorithm), None, defaulted)`, with `defaulted = false` for the upload's algorithm and `true` for the CRC64NVME fallback. State the contract in the scaladoc, and in `ListPartsRequest`'s that 0 is allowed
- [ ] Run `sbt test` in L; commit "uploadPartCopy: a default over getObject and uploadPart, with conformance"

### Task 2: L, a response kept alive

**Files:** create `CORE/s3/KeepAliveResponse.scala`; test `CT/s3/KeepAliveResponseSuite.scala` (create)

**Produces:**
- `final case class KeepAlive(first: FiniteDuration = 10.seconds, every: FiniteDuration = 10.seconds, timer: FiniteDuration => Future[Unit] = KeepAlive.daemonTimer)`
- `KeepAliveResponse(result: Future[HttpResponse], keepAlive: KeepAlive)(using ExecutionContext): Future[HttpResponse]`. `result` never fails: its caller has already rendered errors. An answer by `first` is `result`'s own; later, `200`, `Content-Type: application/xml`, `contentLength = None`, and the body the spec's "Keep-alive" describes, taking `result`'s body without its XML declaration

- [ ] Write failing tests with a manual timer (promises the test completes). Early success and early 404 are passed through untouched, `Content-Length` included. Late success and late error: status 200, the bytes start with `<?xml version="1.0" encoding="UTF-8"?>`, hold one space per tick, and parse with `TestXml` to the same element as the original. The declaration occurs once. A tick after the result adds no space
- [ ] Add: `read()` returns an incomplete future while waiting; `cancel()` fails a pending read with `StreamAborted`, and later ticks and the late result are ignored (Review Focus 4)
- [ ] Run `sbt 'testOnly *KeepAliveResponseSuite'`; expect failures
- [ ] Implement. `daemonTimer` uses one shared daemon `ScheduledExecutorService`
- [ ] Run `sbt test` in L; commit "KeepAliveResponse: a slow XML answer sent as a kept-alive 200"

### Task 3: L, UploadPartCopy and GetObjectTagging over HTTP

**Files:** modify `CORE/s3/{Router,S3Handler,CopyOperation,MultipartOperations,ObjectOperations,RangeRequest}.scala`; test `CT/s3/{RouterSuite,RangeRequestSuite,CopyOperationSuite}.scala`, `CT/s3/PartCopyOperationSuite.scala` (create), `NT/NettyS3Suite.scala`; modify `scripts/s3-tests/phase2-pass-list.txt`, `scripts/smoke/{aws-cli.sh,s3fs.sh,smoke_boto3.py}`, `README.md`, `CLAUDE.md`, `Backlog.txt`

**Consumes:** Task 1's request and method, Task 2's `KeepAlive`, `CopyOperation.parseSource`, `Preconditions.checkCopySource`

**Produces:**
- `Operation.UploadPartCopy` and `Operation.GetObjectTagging`
- `RangeRequest.parseCopySource(header: String): Option[ByteRange]`: `bytes=first-last` only, both given, `first <= last`
- `CopyOperation.uploadPartCopy(request, context): Future[HttpResponse]`, `ObjectOperations.getObjectTagging(request, context): Future[HttpResponse]`
- `S3Handler` gains a last parameter `keepAlive: KeepAlive = KeepAlive()`. Its rendering of failures (S3Error, or logged and `InternalError`) becomes one method, used for every operation and for what `KeepAliveResponse` wraps

- [ ] Write failing tests for each row of the spec's Behaviour table, with its status and code. Malformed ranges: `0-2`, `bytes=0`, `bytes=hello-world`, `bytes=0-bar`, `bytes=hello-`, `bytes=0-2,3-5`, `bytes=5-`, `bytes=-5`, `bytes=3-2`, `bytes=0-99999999999999999999` (Review Focus 3). Sizes: 5 GiB passes, one byte more is `InvalidRequest`, for the whole source and for a range. A range of an empty source is `InvalidRange` (Review Focus 2)
- [ ] Write the reply's test: root `CopyPartResult` with `LastModified`, quoted `ETag` and the checksum element. The request's body is not read
- [ ] Write the tagging tests: an object answers 200 `<Tagging><TagSet></TagSet></Tagging>` in S3's namespace; a missing key `NoSuchKey`, a missing bucket `NoSuchBucket`; a key `a b%✓` (Review Focus 5); `PUT` and `DELETE` with `?tagging` stay `NotImplemented`
- [ ] Update the tests that expect `NotImplemented` for UploadPartCopy and `GET ?tagging`
- [ ] Write the Netty tests with short `KeepAlive` times and a backend whose copy the test holds: the client reads the declaration and spaces before the copy ends, then the result; a held copy that fails gives an `Error` with the `x-amz-request-id` of the header; the connection serves another request afterwards; a client that disconnects leaves the server serving, and the part exists once the copy is let go
- [ ] Run `sbt 'testOnly *RouterSuite *RangeRequestSuite *PartCopyOperationSuite *CopyOperationSuite *NettyS3Suite'`; expect failures, then implement
- [ ] Add the six s3-tests of the spec to the Phase 2 list. In `aws-cli.sh`: a second bucket, `s3 cp` of the 20 MiB object between them, and `cmp` of its download. In `smoke_boto3.py`: a managed `copy` of an object over 8 MiB, compared. In `s3fs.sh`: a second mount with `singlepart_copy_limit=5,multipart_copy_size=5`, a rename of a 12 MiB file, its bytes compared, and its ETag now ending in `-3`
- [ ] Run `scripts/s3-tests/run.sh`, then `scripts/smoke/{aws-cli,boto3,s3fs}.sh`; expect exit 0
- [ ] Update `README.md` (line 38's 501), `CLAUDE.md`, and `Backlog.txt` (keep-alive for CompleteMultipartUpload)
- [ ] Run `sbt test publishLocal`; commit "UploadPartCopy and an empty GetObjectTagging over HTTP"

### Task 4: A, tests, real hosts and docs

**Files:** modify `AT/backend/AspenConformanceSuite.scala`, `Todo.txt`, `CLAUDE.md`, `README.md`, the spec's status; create `AT/uploads/PartCopySuite.scala`

**Consumes:** `AspenBackend.uploadPartCopy` (inherited), `PartCopyConformance`, `CleanupFixtures`, `CleanupDrainer`

- [ ] Mix `PartCopyConformance` into `AspenConformanceSuite`; run it. Raise its timeout only if a passing test needs it, and say so in the comment
- [ ] Write `PartCopySuite`, audited, over a source of several small test segments: the source overwritten after the first segment is read gives a part of the old bytes; a segment freed under the copy (as in `LargeObjectSuite`, "a segment freed under a GET fails the stream") fails `InternalError`, keeps the part there was, and once cleanup has drained leaves no root object, segment or in-flight entry of the copy; a damaged record of another part does not stop a copy; the upload aborted during the copy fails `NoSuchUpload` and leaves nothing
- [ ] Any of these that fails is a defect in A: fix it there, not in the test
- [ ] Run `sbt test`; expect all to pass
- [ ] Run, one after another, `scripts/smoke.sh aws-cli`, `boto3`, `s3fs` and `scripts/s3-tests.sh`; expect exit 0, 0 regressions, nothing added to `exceptions.txt`
- [ ] With `scripts/cluster.sh up`, run a 20 MiB `aws s3 cp` between buckets with AWS CLI 2, and compare the bytes. If version 2 cannot be run here without installing it system-wide, say so in the report: do not install it
- [ ] Remove item 3 from `Todo.txt`; update `CLAUDE.md`'s `backend` row; mark the spec implemented
- [ ] Commit "UploadPartCopy: validated on real hosts; docs; Todo item 3 done"
