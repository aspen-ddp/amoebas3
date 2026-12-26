# UploadPartCopy

Date: 2026-12-25. Status: implemented. It is item 3 of Phase 2 (`Todo.txt`).

"L" is `../async-s3-server`, "A" is this repository.

## Intent

Let clients fill a part of a multipart upload from an existing object, or a byte range of it, without downloading and
uploading the bytes. It is the only way to copy an object over 5 GiB. The AWS CLI, boto3 and rclone switch to it for
large copies, and s3fs renames files over 512 MiB with it.

## Goals

- UploadPartCopy of a whole object or a range, up to 5 GiB, within a bucket or between buckets
- A part made this way is an ordinary part: Complete, Abort, ListParts and cleanup do not know the difference
- A long copy does not lose its client to a read timeout
- `aws s3 cp`, `mv` and `sync` between buckets work for large objects, with the AWS CLI's versions 1 and 2
- A part never holds bytes of two versions of its source, or fewer bytes than asked for

## Non-goals

- Sharing segments between objects: the bytes are copied. A part is a piece of a new object, so sharing it would be
  partial sharing, which `Todo.txt` rules out
- Keep-alive for CompleteMultipartUpload, though it could use the same mechanism (a line in L's `Backlog.txt`)
- Permission to read the source (5), versions, encryption, and tags (8) beyond the empty answer below
- Keeping all the parts of one copy on one version of the source: that is the client's job, with
  `x-amz-copy-source-if-match`, as on S3

## Approaches

**A source deleted or overwritten during the copy.** The user chose the first.

- **Chosen: rely on `dataGracePeriod`** (15 minutes by default), as a GET does. A copy that outlasts it fails; it never
  stores wrong bytes, as object ids are not reused. Only a 5 GiB part slower than about 6 MB/s can meet this
- Hold a reference to the source's root object during the copy: always finishes, but two more writes of the source per
  part, which collide when a client copies many parts of one object at once, and references to clean up after a crash

**The client's connection.** The user chose the first.

- **Chosen: after 10 s, answer `200` and send a space every 10 s** until the result is known, as S3 does. A failure
  after that is an error document inside the `200`
- Send nothing until the end: every status is right, but clients time out (boto3 after 60 s) and start again

**Where the copy is done** (my call).

- **Chosen: in L, from operations every backend has.** `StorageBackend.uploadPartCopy` has a default that reads the
  source with `getObject` and stores it with `uploadPart`. The in-memory backend and A both get it with no storage code
  of their own, and a part copied is stored exactly as a part uploaded. A backend may override it
- In A, over `SegmentStream` and `Staging` directly: the same reads and writes, written twice (A and the in-memory
  backend), saving the read of the upload's record that the default does first

## Behaviour

`PUT /bucket/key?partNumber=N&uploadId=U` with `x-amz-copy-source`.

| Request | Answer |
|---|---|
| No `x-amz-copy-source-range` | the whole source, 0 bytes included |
| `bytes=first-last`, both given, `first <= last` | that range |
| Any other form: no `bytes=`, one end missing, several ranges, not numbers, `first > last` | 400 `InvalidArgument` |
| A range not wholly inside the source | 416 `InvalidRange`: not cut short, unlike a GET |
| More than 5 GiB to copy, whole or range | `InvalidRequest`, with CopyObject's message |
| Source bucket or key missing | `NoSuchBucket`, `NoSuchKey` |
| A false `x-amz-copy-source-if-*` condition | 412 `PreconditionFailed`, never 304 |
| No such upload, or an upload of another key | `NoSuchUpload` |
| `partNumber` missing or not 1 to 10000 | as UploadPart |
| `x-amz-copy-source-server-side-encryption-*`, `x-amz-server-side-encryption*` | `NotImplemented` |

- `x-amz-copy-source` is parsed as CopyObject's, `versionId=null` included
- Order: the headers are checked, then the upload, then the source (missing, conditions, range, size). A request with
  both a missing upload and a missing source is `NoSuchUpload`
- AWS refuses a range of a source of 5 MiB or less. We allow it, as Ceph does and s3-tests expects
- The request's own body is not used
- The part's checksum is computed while copying: of the upload's algorithm if it has one, otherwise CRC64NVME, the
  default an UploadPart without a checksum gets. The client cannot send one
- The reply is `CopyPartResult`: `LastModified` and `ETag` of the part (the MD5 of its bytes), and its checksum, if any,
  as UploadPart would report it
- An existing part of the number is replaced only when the copy commits; a failed copy leaves it

### GetObjectTagging, answered empty

Before a copy in parts, AWS CLI 2 asks for the source's tags (`SetTagsSubscriber`, unless run with `--copy-props none`
or `metadata-directive`), and the copy fails if that request does. So `GET /bucket/key?tagging` answers an empty
`TagSet` for an object that exists, `NoSuchKey` or `NoSuchBucket` otherwise. That is true: no object can have tags yet,
as every request that would set them is refused. Setting and deleting tags stay `NotImplemented`, and item 8 replaces
this answer.

### Keep-alive

- Until 10 s have passed since the request reached the handler, nothing is sent. A copy that ends by then, well or not,
  gets its real status and an ordinary response with a `Content-Length`
- After 10 s the response is `200`, `application/xml`, chunked. Its body is the XML declaration at once (it must come
  first in a document), then one space every 10 s, then the document without its declaration: `CopyPartResult`, or the
  `Error` document the failure would have had, with the same request id
- A client that disconnects does not stop the copy. It ends as it would have, and the upload has the part
- The two times are parameters of the handler, for tests. They are not options of `serve`

A client that ignored an error inside a `200` would have no ETag for the part, and Complete needs one. The AWS SDKs look
for such errors and retry.

## Design: L

- `Router`: a PUT with `x-amz-copy-source` and `uploadId` is `UploadPartCopy`
- `StorageBackend`: `UploadPartCopyRequest(bucket, key, uploadId, partNumber, source: CopySource, select: ObjectInfo =>
  Either[S3Error, Option[ByteRange]])`, and `uploadPartCopy(request): Future[PartInfo]`. `select` is as
  `GetObjectRequest`'s: it sees the info of exactly what is copied, from one snapshot
- Its default:
  1. `listParts` with `maxParts = 0`, for the upload's `UploadInfo`: `NoSuchUpload` before the source is read, and the
     checksum algorithm. With 0 no part record is read, so a damaged one does not stop the copy. `ListPartsRequest`'s
     contract gains that 0 is allowed and answers the upload alone, and conformance tests it
  2. `getObject` of the source with `select`. The length is the range's, or the object's size
  3. `uploadPart` with that length, the object's bytes through a `DigestStream`, and its digests. The stream computes
     the upload's algorithm with `defaulted = false`, or CRC64NVME with `defaulted = true` if it has none:
     `Multipart.partChecksum` refuses a defaulted checksum in an upload with an algorithm. `uploadPart` cancels the body
     when it fails, by its contract, which ends the read of the source
- `Router`: `GET` of an object with `?tagging` is `GetObjectTagging`, which a `headObject` answers
- A handler beside `CopyOperation` parses the headers, sharing `parseSource` and the refusals, and builds `select` from
  the conditions (`Preconditions.checkCopySource`), the range and the 5 GiB limit
- **`KeepAliveResponse`** (new): given the `Future` of an XML response, the times and a timer, it answers as
  "Keep-alive" says. The timer is a function `FiniteDuration => Future[Unit]`, by default over one daemon scheduler
  thread, so `core` gains no dependency. Its stream's `read()` does not block
- A failure inside a `200` is mapped, logged and given its request id as `S3Handler` does for any other. That code is
  shared, not repeated

## Design: A

- `AspenBackend` inherits the default. No format, transaction or cleanup changes
- What it relies on, each to be covered by a test here:
  - `getObject`'s stream reads a segment ahead and each lookup has its own deadline, so a slow copy is served
  - A part over one segment is staged, tracked as a live write, and freed if it fails
  - Source data freed during the copy fails the stream, so `uploadPart` fails and commits nothing. The answer is
    `InternalError`, which clients retry: the retry sees the source as it now is

Memory per copy is at most four segments (32 MiB): two read ahead from the source, two in `Staging`.

## Testing

- **L, unit**: routing; GetObjectTagging of an object, and of a missing one; each row of the table; the range parser;
  `KeepAliveResponse` with a manual timer: quick success and failure keep their status, a slow success and a slow
  failure parse as one XML document, spaces arrive on time, cancel stops them. Over Netty: a client sees the spaces
  while the copy is still running
- **L, conformance** (both backends): whole and ranged copies of inline, one-segment, large and multipart sources,
  across a segment boundary; within and between buckets; 0 bytes; each error; the checksum with and without an algorithm
  on the upload; replacing a part; an upload mixing copied and uploaded parts, completed and read back; the source
  deleted afterwards leaves the object readable
- **A**: the source overwritten during a copy still gives the old bytes; its data freed during a copy fails it, keeps
  the part there was, and leaves nothing behind once cleanup has run; pins audited as elsewhere
- **s3-tests**, on L's Phase 2 pass list: `test_multipart_copy_small`, `_invalid_range`, `_improper_range`,
  `_without_range`, `_special_names`, `_multiple_sizes`. The versioned and bucket policy ones stay out.
  `test_upload_part_copy_percent_encoded_key`, on the Phase 1 list while the operation is refused, must still pass
- **Smoke scripts**, on the three hosts: `aws s3 cp` between buckets of a 20 MiB object (the CLI copies over 8 MiB in
  parts), boto3's managed `copy`, and s3fs renaming a file with `singlepart_copy_limit` and `multipart_copy_size`
  lowered, so that a 12 MiB file is enough. As built, s3fs copies that file in one part: with more, s3fs 1.96 and 1.97
  fail on any server (s3fs-fuse issue 2989), so its rename in several parts is not tested. The script takes an installed `aws` first, else version 1 through `uvx`. As
  that may never be version 2, the large copy is also run once by hand with version 2, and the result reported

## Documentation

Both `CLAUDE.md`s and L's `README.md` (it says UploadPartCopy answers 501), and item 3 leaves `Todo.txt`.

## Left to the builder

- Names, files and the split into tasks
- Whether `select`'s range parser shares code with `RangeRequest`
- The conformance suite's object sizes, within its present running time
