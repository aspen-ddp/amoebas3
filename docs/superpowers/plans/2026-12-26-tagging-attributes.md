# Object Tagging and GetObjectAttributes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give objects tags, set with the object or by the three tagging calls, and answer GetObjectAttributes with its parts listing.

**Architecture:** async-s3-server validates tags, judges who may read or change them, and answers both features from the object's info and one new parts call. amoebas3 stores tags in the index entry and upload record, changes them by PutObjectAcl's transaction, and reads parts from the part table it already keeps.

**Tech stack:** Scala 3, ScalaTest, ScalaPB, Aspen, boto3 through `uv`.

**Spec:** `docs/superpowers/specs/2026-12-26-tagging-attributes-design.md`. Read it with every task: its tables hold the exact statuses, codes and rules, which this plan does not repeat.

## Global constraints

- "L" is `/home/rakis/devel/async-s3-server`, "A" is `/home/rakis/devel/amoebas3`. Tasks 1 to 4 are in L, 5 to 8 in A. Commit on `main` in each; do not push
- Commit messages end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
- Scala 3 quiet syntax, `if/then/else` indented, lines up to 120 characters, comments in the style of their file
- L's `core` gets no library dependency
- At most 10 tags; a key is 1 to 128 UTF-8 bytes, a value 0 to 256
- Nobody learns tags, or their number, without the right to read them. Tags accepted are never dropped
- A tag change leaves data, ETag, metadata, ACL, owner and last-modified alone
- GET, HEAD and listings make no more reads than today
- A: every transaction is pinned; `amoebas3.proto` changes in place, with no migration

Paths: in L, `CORE` is `core/src/main/scala/io/github/aspen_ddp/asyncs3`, `CORETEST` the same under `core/src/test`, `KIT` is `testkit/src/main/scala/io/github/aspen_ddp/asyncs3/testkit`. In A, `AMOEBA` is `src/main/scala/io/github/aspen_ddp/amoebas3`, `AMOEBATEST` the same under `src/test`.

## Review focus

1. Tags holding `&`, `<`, `"`, `+`, `=`, `é`, or leading and trailing spaces come back exactly, whether sent by header or body (Tasks 1 and 2)
2. A presigned PUT whose URL holds `x-amz-tagging=a%3Db%2520c` stores the tag `a` = `b c` (Task 2)
3. `x-amz-object-attributes` sent as several header lines, or with spaces after its commas, as SDKs differ (Task 3)
4. An object rewritten by a copy onto itself with `x-amz-metadata-directive: REPLACE` keeps its tags (Tasks 2 and 5)
5. An upload begun with tags and completed twice, the second a client's retry, has them once and answers 200 (Tasks 2 and 5)

---

### Task 1: Tag sets, rights and policies (L)

**Files**
- Create: `CORE/storage/ObjectTags.scala`, `CORE/s3/TagHeader.scala`, `CORE/s3/TagDocument.scala`
- Modify: `CORE/storage/PublicAccess.scala`, `CORE/s3/{Authorization,JudgedRead,PolicyDocument,S3Error}.scala`
- Test: create `CORETEST/storage/ObjectTagsSuite.scala`, `CORETEST/s3/{TagHeaderSuite,TagDocumentSuite}.scala`; `CORETEST/s3/{AuthorizationSuite,JudgedReadSuite,PolicyDocumentSuite}.scala`

**Interfaces, produced**

```scala
// storage. Entries are sorted by key, in UTF-8 byte order (Listing.Utf8Order)
final case class ObjectTags private (entries: Vector[(String, String)]):
  def isEmpty: Boolean
  def size: Int
object ObjectTags:
  val MaxTags = 10; val MaxKeyBytes = 128; val MaxValueBytes = 256
  val Empty: ObjectTags
  /** The design's "What a tag set may be"; else InvalidTag. */
  def of(entries: Seq[(String, String)]): Either[S3Error, ObjectTags]
  /** What a backend had stored, taken as it is. */
  def stored(entries: Seq[(String, String)]): ObjectTags
// PublicRules, added last, both Vector.empty by default and counted by isEmpty:
//   readTags: Vector[KeyPattern], readAttributes: Vector[KeyPattern]

// s3
final case class InvalidTag(message: String)          // S3Error, 400
object TagHeader:
  def parse(headers: Headers): Either[S3Error, ObjectTags]     // x-amz-tagging; Empty without it
object TagDocument:
  val MaxBytes: Long = 65536
  def parse(body: Array[Byte]): Either[S3Error, ObjectTags]
  def render(tags: ObjectTags): Array[Byte]
// S3Action, added: PutObjectTagging, DeleteObjectTagging, GetObjectAttributes
/** `reads`: all that the requester must be allowed. GetObject may be left to the object's ACL, the others never. */
private[s3] final class JudgedRead(requester: Requester, key: String, expectedOwners: Seq[String],
  reads: Set[S3Action] = Set(S3Action.GetObject)):
  /** Whether the access last passed lets the requester read the object's tags. */
  def maySeeTags: Boolean
```

**Steps**
- [ ] **1. Write the failing tests of values:**
  - `ObjectTagsSuite`: 10 tags pass, 11 fail; keys of 128 and 129 bytes, values of 256 and 257, each in ASCII and in `é` (64 pass, 65 fail for a key); an empty key, a key twice, `aws:x`, `AWS:x`, `\u0001`, a tab and a lone surrogate fail; every failure has the code `InvalidTag`; `of(Seq("b" -> "1", "a" -> "2")).entries == Vector("a" -> "2", "b" -> "1")`
  - `TagHeaderSuite`: `foo=bar&bar` is `bar` = `""`, `foo` = `bar`; `a=b+c%26%3D%C3%A9` is `a` = `b c&=é`; `a=b=c` is `a` = `b=c`; `a=1&&b=2&` is two tags; empty is `Empty`; `=v` is `InvalidTag`; `a=%zz`, `a=%FF` and the header sent twice are `InvalidArgument`
  - `TagDocumentSuite`: `parse(render(t)) == t` for a set with `&`, `<`, `"`, `é` and ` spaced `; with and without the namespace; an empty `TagSet` is `Empty`. `MalformedXML`: not XML, another root, no `TagSet`, two, an unknown element, a `Tag` without `Key`, without `Value`, with two keys, a `Key` holding an element. 11 tags are `InvalidTag`
- [ ] **2. Write the failing tests of rights:**
  - `AuthorizationSuite`'s table: `GetObjectAttributes` as `GetObject`; both tagging writes as `PutObject`
  - with `readTags` or `readAttributes` matching the key, everyone has that action alone; with `restrictPublicBuckets`, nobody
  - no ACL, of bucket or object, gives any of the three
  - `JudgedReadSuite`: with `Set(GetObject, GetObjectAttributes)`, a public-read object is refused to who lacks the second, and read by who has it by policy; with `Set(GetObjectTagging)` no info needs judging; a missing key is `AccessDenied` unless the requester may list it; `maySeeTags` follows the access last passed
  - `PolicyDocumentSuite`: both actions, in any case, fill their own list and no other; on the bucket's own ARN alone they are `MalformedPolicy`; with a condition, `NotImplemented`; `s3:PutObjectTagging` stays `NotImplemented`
- [ ] **3. Run in L** `sbt 'core/testOnly *ObjectTagsSuite *Tag*Suite *AuthorizationSuite *JudgedReadSuite *PolicyDocumentSuite'`. Expected: does not compile
- [ ] **4. Implement.** The XML 1.0 test is `XmlWriter.isXmlSafe`; control characters are refused besides. Header pieces split as `QueryParams.split` does, then `UriCodec.decode(_, plusIsSpace = true)`
- [ ] **5. Run in L** `sbt test`. Expected: all pass, but for `PermissionsSuite` if it demands an operation for each action: extend it in Task 2
- [ ] **6. Commit:** `Object tags: values, rights and policies`

### Task 2: Tags on objects, and the tagging calls (L)

**Files**
- Create: `CORE/s3/TaggingOperations.scala`, `KIT/TagConformance.scala`, `CORETEST/s3/TaggingOperationsSuite.scala`
- Modify: `CORE/storage/{StorageBackend,InMemoryBackend}.scala`, `CORE/s3/{ObjectHeaders,ObjectOperations,CopyOperation,MultipartOperations,Authorization,Router,S3Handler}.scala`, `KIT/StorageBackendConformance.scala`, `StagedBackend.scala` of the testkit's tests
- Test: `CORETEST/s3/{ObjectOperationsSuite,CopyOperationSuite,PartCopyOperationSuite,MultipartOperationsSuite,PresignedSuite,RouterSuite,PermissionsSuite,UnsignedSuite}.scala`

**Interfaces**
- Consumes: Task 1
- Produces:

```scala
// added last, default ObjectTags.Empty: ObjectInfo.tags, PutObjectRequest.tags, CreateUploadRequest.tags, UploadInfo.tags
// CopyObjectRequest.tags: Option[ObjectTags] = None      None: the source's
final case class PutObjectTagsRequest(authorize: Authorize, bucket: String, key: String, tags: ObjectTags)
def putObjectTags(r: PutObjectTagsRequest): Future[Unit]   // default NotImplemented; NoSuchBucket, NoSuchKey
// Authorization
def writing(precondition: Option[WritePrecondition], asked: Option[AskedAcl], tags: ObjectTags): Seq[S3Action]
// Operation, added: PutObjectTagging, DeleteObjectTagging. Unsigned gains GetObjectTagging
```

**Steps**
- [ ] **1. Write the failing tests of the calls** (`TaggingOperationsSuite`):
  - PUT 200 with an empty body, GET answers the set sorted; a second PUT replaces it; an empty `TagSet`, and DELETE (204, twice), leave an empty `TagSet`; each on a missing key is `NoSuchKey`
  - after each change ETag, Last-Modified, metadata, ACL and content are as before
  - `PUT` and `DELETE ?tagging` on a missing key create and delete nothing; `HEAD` and `POST ?tagging` are 501
  - a body over 64 KiB is `MalformedXML`; a wrong `Content-MD5` is `BadDigest`, and changes nothing; `versionId=x` is `InvalidArgument`
  - a caller without the right is 403 with the body unread; a `write` grant alone may PUT and DELETE, not GET, and gets `NoSuchKey` for a missing key; a `read` grant the reverse
  - unsigned: GET by a policy of `s3:GetObjectTagging` is 200, a missing key 403; without it, on a public-read object too, 403; PUT and DELETE always 403
- [ ] **2. Write the failing tests of the header and the count:**
  - `x-amz-tagging` on PutObject and CreateMultipartUpload reaches GetObjectTagging; an overwrite without it has none; a bad one is refused with the body unread; UploadPart ignores it
  - an upload completed twice answers 200 both times, its object having the tags
  - presigned PUT with `x-amz-tagging=a%3Db%2520c` in the URL stores `a` = `b c`
  - `x-amz-tagging-count` on GET, HEAD, a range and a `partNumber` read; absent without tags; absent, with the read still 200, for a reader by policy or ACL who may not read tags
- [ ] **3. Write the failing tests of copies:** the default and `COPY` take the source's tags and ignore even `x-amz-tagging: a=%zz`; `REPLACE` with and without the header; metadata `REPLACE` alone keeps the tags, onto itself too; onto itself with only tagging `REPLACE` is `InvalidRequest`; a public tagged source is 403 to an account that may not read its tags, before a failing `x-amz-copy-source-if-match` is told, and 200 with `REPLACE`, or once a policy gives the tags. UploadPartCopy from that source is 200
- [ ] **4. Write `TagConformance`:** the tag rows of the design's "L, conformance"; `authorize` called and honoured by `putObjectTags`
- [ ] **5. Run in L** `sbt test`. Expected: does not compile
- [ ] **6. Implement.** `putObjectTagging` follows `AclOperations.putObjectAcl`: `headObject` with the right, then the body, then the backend. Move `getObjectTagging` out of `ObjectOperations`, read through `JudgedRead(reads = Set(GetObjectTagging))`. In `InMemoryBackend.copyObject` set `tags` explicitly. Drop `x-amz-tagging` from `ObjectHeaders.RefusedNames`; tests that asserted its 501 now assert that it is taken
- [ ] **7. Run in L** `sbt test`. Expected: all pass
- [ ] **8. Commit:** `Object tagging`

### Task 3: GetObjectAttributes (L)

**Files**
- Create: `CORE/s3/AttributesOperation.scala`, `KIT/AttributesConformance.scala`, `CORETEST/s3/AttributesOperationSuite.scala`
- Modify: `CORE/storage/{StorageBackend,InMemoryBackend}.scala`, `CORE/s3/{Authorization,Router,S3Handler,MultipartOperations}.scala`, `KIT/StorageBackendConformance.scala`, `StagedBackend.scala`
- Test: `CORETEST/s3/{RouterSuite,PermissionsSuite,UnsignedSuite}.scala`

**Interfaces**
- Consumes: `JudgedRead(reads)`, `S3Action.GetObjectAttributes`
- Produces:

```scala
/** Lists the parts of an object after number `afterPart`, at most `maxParts`. `select` is judged as GetObjectRequest's. */
final case class ListObjectPartsRequest(authorize: Authorize, bucket: String, key: String,
  select: ObjectInfo => Either[S3Error, Unit] = _ => Right(()), afterPart: Int = 0, maxParts: Int = 1000)
final case class ObjectPart(partNumber: Int, size: Long, checksum: Option[Checksum])
/** `parts` is empty, and `truncated` false, for an object not uploaded in parts. */
final case class ListObjectPartsResult(info: ObjectInfo, parts: Vector[ObjectPart], truncated: Boolean)
def listObjectParts(r: ListObjectPartsRequest): Future[ListObjectPartsResult]   // default NotImplemented
// Operation, added: GetObjectAttributes, for GET ?attributes; also in Unsigned
```

**Steps**
- [ ] **1. Write the failing tests** (`AttributesOperationSuite`):
  - each attribute alone gives its element alone; all five give the design's order; `ETag` has no quotes; the root is `GetObjectAttributesResponse`; `Last-Modified` is a header
  - the header as `ETag, ObjectSize`, and as two lines, both work; missing, empty, `etag` and `ETag,Nope` are `InvalidArgument`
  - a plain object has no `ObjectParts`; an upload of parts 1, 3 and 7 lists 1, 2, 3 with their sizes and checksums; a composite checksum ends in `-3`
  - of 6 parts, `x-amz-max-parts: 1` and marker 3: `PartsCount` 6, `PartNumberMarker` 3, `NextPartNumberMarker` 4, `MaxParts` 1, `IsTruncated` true; marker 4 with 10: parts 5 and 6, false; marker 6: no `Part`, no `NextPartNumberMarker`, false; `x` for either is `InvalidArgument`
  - `If-Match` of another ETag 412, `If-None-Match` of its own 304; `versionId=x` `InvalidArgument`; `x-amz-server-side-encryption-customer-algorithm` 501; `PUT ?attributes` 501, the object untouched
  - without `ObjectParts` the backend gets `headObject` and no `listObjectParts`
  - rights: `read` grant 200, `write` 403; public-read by ACL alone 403; by policy, with `s3:GetObjectAttributes` alone 403, with `s3:GetObject` too 200; a missing key 403 unless it may be listed; a refused caller gets 403 whatever the conditions; a backend that never calls `select` is refused
- [ ] **2. Write `AttributesConformance`:** parts of a multipart object, its copy, one part, a plain object, an object overwritten since, and by page; `select`'s `Left` fails the call; its info is of the object listed
- [ ] **3. Run in L** `sbt test`. Expected: does not compile
- [ ] **4. Implement.** Conditions through `Preconditions.check`, after `JudgedRead.found`; counts through `ListOperations.parseCount` and `MultipartOperations.parseMarker`; the checksum through `MultipartOperations.checksumResult`
- [ ] **5. Run in L** `sbt test`. Expected: all pass
- [ ] **6. Commit:** `GetObjectAttributes`

### Task 4: s3-tests, smoke, documents; publish (L)

**Files**
- Modify: `scripts/s3-tests/phase2-pass-list.txt`, `scripts/smoke/{smoke_boto3.py,aws-cli.sh}`, `CLAUDE.md`, `README.md`

**Steps**
- [ ] **1. Run** `scripts/s3-tests/run.sh` twice. Expected: no listed test fails, and the 24 of the design's "Testing" pass both times. Add them, and any other that passes for the right reason; look into each expected one that fails
- [ ] **2. `smoke_boto3.py`:** `tagging(s3)`: put with `Tagging="a=1&b=2"`, `TagCount == 2` on GET, replace, read, delete; `get_object_attributes` of the multipart object `large` gives its size and `TotalPartsCount`
- [ ] **3. `aws-cli.sh`:** give `whole` `--tagging 'team=smoke'`; after its copy in 3 parts, `get-object-tagging` of `dir/copy` gives `smoke`
- [ ] **4. Run** `scripts/smoke/boto3.sh` and `scripts/smoke/aws-cli.sh`. Expected: `PASS` each
- [ ] **5. Documents:** in `CLAUDE.md` the module table, routing, the rights lists, the unsigned operations, policies, PutObject's and CopyObject's `NotImplemented` lists, and paragraphs on tagging and attributes; in `README.md` both features, the rights, policies, and the sentence on the empty `TagSet`
- [ ] **6. Run** `sbt test publishLocal`. Expected: all pass, published
- [ ] **7. Commit:** `Tagging and GetObjectAttributes: s3-tests, smoke tests, docs`

### Task 5: Tags on Aspen (A)

**Files**
- Create: `AMOEBATEST/objects/ObjectTaggingSuite.scala`
- Rename: `AMOEBA/objects/ObjectAcls.scala` to `EntryChanges.scala`
- Modify: `src/main/protobuf/amoebas3.proto`, `AMOEBA/objects/{IndexEntries,ObjectStore,ObjectCopy}.scala`, `AMOEBA/uploads/{UploadRecords,Uploads}.scala`, `AMOEBA/bucket/PublicAccessRecords.scala`, `AMOEBA/cmdline/Admin.scala`, `AMOEBA/backend/AspenBackend.scala`, `AMOEBATEST/objects/SeamStore.scala`
- Test: `AMOEBATEST/objects/{IndexEntriesSuite,ObjectCopySuite}.scala`, `AMOEBATEST/uploads/{UploadRecordsSuite,CompleteSuite}.scala`, `AMOEBATEST/bucket/PublicAccessRecordsSuite.scala`, `AMOEBATEST/cmdline/AdminSuite.scala`, `AMOEBATEST/backend/{AspenBackendHttpSuite,PermissionsSuite}.scala`

**Interfaces**
- Consumes: Tasks 1 to 3, published
- Produces:

```proto
message Tag { string key = 1; string value = 2; }
// IndexValue.ObjectEntry: repeated Tag tags = 15;   UploadRecord.Live: repeated Tag tags = 8;
// PublicRules: repeated Pattern read_tags = 5; repeated Pattern read_attributes = 6;
```

```scala
/** Changes of an index entry's own properties, all else of it staying. */
private[objects] final class EntryChanges(store: ObjectStore, gateway: Gateway, buckets: BucketRegistry):
  def putAcl(request: PutObjectAclRequest): Future[Unit]      // retries counted as object.acl, as today
  def putTags(request: PutObjectTagsRequest): Future[Unit]    // object.tags
// ObjectStore: def putTags(request: PutObjectTagsRequest): Future[Unit]; the seam aclPrepared becomes changePrepared
```

**Steps**
- [ ] **1. Write the failing tests of formats:** tags round trip in an entry, an upload and the policy's rules; `copyEntry` takes the request's tags, or the source's with `None`; stored tags that break today's rules are read as they are, not as damage; `AdminSuite`: the lines `(everyone) read tags of <pattern>` and `(everyone) read attributes of <pattern>`, and their `blocked` forms
- [ ] **2. Write `ObjectTaggingSuite`,** on the pattern of `ObjectAclsSuite` and its three kinds of object:
  - `putTags` changes the tags alone: write id, times, ACL and reference count kept, nothing queued for cleanup; the same tags again write nothing (the entry's revision stays)
  - a missing or deleted key, a missing bucket and one being deleted fail as `putAcl` does there; `authorize`'s refusal comes before the key is read
  - raced through `SeamStore` with an overwrite, a delete and a copy sharing the data: one order or the other, the count right; with `putAcl`: both changes hold
  - unknown outcomes: committed is recognised; overtaken is `ServiceUnavailable`; a bucket recreated meanwhile is `NoSuchBucket`, its object unchanged
- [ ] **3. Write the failing tests of the other writes:** a small and a large PUT, a copy of each kind onto another key and onto itself with new metadata, and a Complete, retried too, have the tags the design says; `AspenBackendHttpSuite`: HEAD and GET of a tagged object make as many settled reads as of an untagged one
- [ ] **4. Run in A** `sbt 'testOnly *ObjectTaggingSuite *ObjectAclsSuite *IndexEntriesSuite *ObjectCopySuite *UploadRecordsSuite *CompleteSuite *PublicAccessRecordsSuite *AdminSuite *AspenBackendHttpSuite'`. Expected: does not compile
- [ ] **5. Implement.** `ObjectAcls.run` takes the retry's site, the request's fields and `change: ObjectEntry => ObjectEntry`; nothing else of it changes. Correct the proto's comment on the numbers left
- [ ] **6. Run them again.** Expected: all pass. `AspenConformanceSuite` still fails the parts listing's tests, until Task 6
- [ ] **7. Commit:** `Object tagging on Aspen`

### Task 6: The parts listing (A)

**Files**
- Modify: `AMOEBA/objects/ObjectStore.scala`, `AMOEBA/backend/AspenBackend.scala`
- Test: `AMOEBATEST/objects/ObjectStoreSuite.scala`, `AMOEBATEST/uploads/CompleteSuite.scala`, `AMOEBATEST/repack/RepackSuite.scala`, `AMOEBATEST/backend/AspenBackendHttpSuite.scala`

**Interfaces**
- Produces: `ObjectStore.listParts(request: ListObjectPartsRequest): Future[ListObjectPartsResult]`

**Steps**
- [ ] **1. Write the failing tests:** three parts with their sizes and checksums, and pages of them; one part without a root object, from its entry; a plain object of each kind gives none; a copy, and an object once rewritten by repack, list the original's parts; a part table that is missing is `IllegalStateException`; `select` refusing reads neither root object nor part table; GetObjectAttributes over HTTP without `ObjectParts` makes the settled reads of a HEAD, with it one more, the root object's
- [ ] **2. Run in A** `sbt 'testOnly *ObjectStoreSuite *CompleteSuite *Repack*Suite *AspenBackendHttpSuite'`. Expected: does not compile
- [ ] **3. Implement.** Take the read of the part table out of `partOf`, for both to use. Settled reads and failures are `get`'s
- [ ] **4. Run them again, and** `sbt 'testOnly *AspenConformanceSuite'`. Expected: all pass
- [ ] **5. Commit:** `GetObjectAttributes on Aspen`

### Task 7: Entries too large for a node (A)

**Files**
- Create: `AMOEBA/tree/EntryRoom.scala`, `AMOEBATEST/objects/EntryRoomSuite.scala`
- Modify: `AMOEBA/objects/{ObjectStore,EntryChanges}.scala`, `AMOEBA/uploads/Uploads.scala`

**Interfaces**
- Produces:

```scala
/** Whether an entry can stay in a tree whatever its neighbours. */
private[amoebas3] object EntryRoom:
  /** The longest S3 key, and what surrounds it in an upload record's key */
  val MaxKeyBytes: Int = 1024 + 19
  /** What a node's two bounds and its pointer to the next node, which repeats a bound, can take, and its own fields */
  val BoundsBytes: Int = 3 * MaxKeyBytes + 512
  /** The most bytes of key and value in a tree of `nodeSize`-byte nodes */
  def most(nodeSize: Int): Int = math.max(nodeSize - BoundsBytes, nodeSize / 2)
  /** InvalidRequest if `key` and `value` take more than `most`, and more than `replaced`, the value there now, did */
  def check(nodeSize: Int, key: Key, value: Array[Byte], replaced: Option[Array[Byte]]): Either[S3Error, Unit]
```

- `nodeSize / 2` is this plan's addition: under 7 KiB nodes the bounds alone would refuse nearly every entry. There an entry may still block a split, as today
- The message: `The object's headers, metadata and tags are too large together: <n> bytes, of at most <m>`

**Steps**
- [ ] **1. Write the failing tests** (`EntryRoomSuite`), with 16 KiB index nodes:
  - the largest object the limits allow (a key of 1024 bytes, 4096 inline, 2048 of metadata in 8 headers, 10 tags of 128 + 256) is put, then 20 neighbours like it with keys that share its first 1000 bytes: all succeed and all are read back
  - that object with a `Content-Disposition` of 6000 bytes is `InvalidRequest`, with nothing stored and, for a large PUT, its staged data queued to be freed; a copy to it and CreateMultipartUpload with it likewise
  - tags that make an entry too large are `InvalidRequest`, and the old tags stay; removing the tags of an entry already over the limit (written straight into the tree) succeeds
  - an upload whose record fits but whose object's entry does not: Complete is `InvalidRequest`, the upload stays, and aborts
- [ ] **2. Run in A** `sbt 'testOnly *EntryRoomSuite'`. Expected: does not compile
- [ ] **3. Implement.** Check in `stageEntry` once what it replaces is known, aborting the transaction; in `EntryChanges` before its transaction; in `Uploads.create` before its own. Take the node size from the root in the bucket's record at hand (`record.indexRoot`, `uploadsRoot`, decoded as `RootField` does), so that no write makes another read. An `S3Error` ends `retriedPut` and `WriteRetries` as it is; a staged PUT and a Complete must reach their failure transactions, as for `ConditionFailed`
- [ ] **4. Run in A** `sbt test`. Expected: all pass, `UncheckedReadsSuite` unchanged (the known flaky tests of `Backlog.txt` excepted: run those alone)
- [ ] **5. Commit:** `Entries too large for an index node are refused`

### Task 8: Real hosts and documents (A)

**Files**
- Modify: `CLAUDE.md`, `README.md`, `Todo.txt`, `Backlog.txt`, `../aspen/docs/potential_integrations/s3.md`, the design's status line

**Steps**
- [ ] **1. Run** `scripts/smoke.sh boto3`, then `scripts/smoke.sh aws-cli`. Expected: exit 0 each
- [ ] **2. Run** `scripts/s3-tests.sh`. Expected: exit 0, with every test Task 4 listed passed and `exceptions.txt` no longer than before
- [ ] **3. Run** `scripts/accounts.sh`. Expected: exit 0
- [ ] **4. Documents:** remove item 9 from `Todo.txt`, and add to its notes on policies that a copy taking over its source's tags does not ask for `s3:PutObjectTagging`. In `CLAUDE.md` the rows of `tree`, `bucket`, `objects`, `uploads` and `backend`. In the outline, that only lifecycle rules are left of Phase 2
- [ ] **5. `Backlog.txt`:** the entry on a PUT of unknown outcome over an object whose ACL was changed also names tags; add what was found and not fixed
- [ ] **6. Run** `sbt test`. Expected: all pass
- [ ] **7. Commit:** `Tagging and GetObjectAttributes: validated on three hosts; docs`, and the outline's change in `../aspen`
