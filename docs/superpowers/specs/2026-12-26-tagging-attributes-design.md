# Object tagging and GetObjectAttributes

Date: 2026-12-26. Status: implemented. It is item 9 of Phase 2 (`Todo.txt`).

"L" is `../async-s3-server`, "A" is this repository. "Decided" marks what the user decided; "shown" what was proposed to
the user, who did not object; "my call" a choice made while writing this, open to correction.

## Intent

The last two operations of the Phase 2 outline but for lifecycle rules. Tags are what lifecycle rules (item 11) filter
on, and GetObjectAttributes lets a client check an object's checksum, size and parts without its data.

## Goals

- Tags set by PutObject, CreateMultipartUpload and CopyObject, and read, replaced and removed by the three tagging calls
- GET and HEAD show how many tags an object has
- GetObjectAttributes, with its parts listing
- A bucket policy can let everyone read tags and attributes (decided)
- A listing gives the backend's caller each object's tags, so that lifecycle needs no read per object
- No request that does not ask for the parts listing makes more reads than today

## Non-goals

- Tags set or removed by the public, as public writes are ruled out (shown)
- Policy conditions on tags (`s3:ExistingObjectTag`, `s3:RequestObjectTag`), tags in browser uploads by POST form, and
  tags on buckets (`?tagging` of a bucket stays `NotImplemented`)
- Versions and encrypted objects in GetObjectAttributes

## Anti-goals

- A caller who may not read an object's tags learning them, or how many there are, by a header or a copy
- Tags accepted and then dropped
- A change of tags that moves data, or changes the ETag or last-modified

## Approaches

**How tags fit in the index entry.** The user chose the first. All three keep the tags in the entry, or their
common case, so a listing has them.

- **Chosen: limits counted in UTF-8 bytes, as Ceph does.** Ten tags take at most about 3.8 KB, which fits the 16 KiB
  node beside 4 KiB of inline data, 2 KB of metadata and the longest key. The cost: long tags that are not ASCII, which
  AWS takes, are refused
- Limits in characters, as on AWS, with 32 KiB index nodes: every bucket pays, by larger reads and more writes colliding
  in one node, for a rare case
- Limits in characters, large sets in an object of their own: something more to allocate, copy and free on every write,
  and a read per such object for lifecycle

**Who may read tags and attributes by policy.** Decided: `s3:GetObjectTagging` and `s3:GetObjectAttributes` are taken in
policies. Refusing them would be smaller, but another account could then not copy a public object that has tags.

**The write path of a tag change.** Shown: PutObjectAcl's, generalised. A second one beside it would repeat its handling
of races and unknown outcomes.

**The parts listing.** Shown: a new call of the storage interface. Adding parts to the object's info would cost HEAD and
GET two more reads.

## Tags (L)

### What a tag set may be

| Rule | Else |
|---|---|
| At most 10 tags | `400` `InvalidTag` |
| A key of 1 to 128 UTF-8 bytes, a value of 0 to 256 | `400` `InvalidTag` |
| No key twice | `400` `InvalidTag` |
| No control characters, and none that XML 1.0 cannot hold (my call: AWS's narrower character set is not enforced, nor is it by Ceph) | `400` `InvalidTag` |
| No key starting with `aws:`, in any case, which AWS reserves (my call) | `400` `InvalidTag` |

The limits are counted after decoding. A set has no order for clients; it is stored and shown sorted by key, in UTF-8
byte order (my call: Ceph does so, and its tests rely on it).

### Setting tags with an object

- `x-amz-tagging` on PutObject and CreateMultipartUpload is `name=value` pairs joined by `&`, percent-encoded, `+` being
  a space; a name without `=` has the value `""`, and empty pieces are skipped, as in a query. An empty header is no
  tags. One that does not decode, or is sent more than once, is `400` `InvalidArgument`
- An overwrite has the tags it was sent, or none: never those of the object it replaces
- An upload's tags are judged and stored at CreateMultipartUpload, and the completed object gets them. No listing of
  uploads or parts shows them. On UploadPart and UploadPartCopy the header is ignored
- A presigned URL may carry the header, as any `x-amz-*` one
- A bad header is refused before the body is read, with the other checks of the request alone

### CopyObject

- `x-amz-tagging-directive`: `COPY`, the default, gives the copy the source's tags and ignores `x-amz-tagging`, even one
  that is malformed (my call). `REPLACE` gives it the request's, or none. Anything else stays `InvalidArgument`
- It is independent of `x-amz-metadata-directive`. A copy onto itself still needs `REPLACE` for the metadata:
  replacing the tags alone stays `400` `InvalidRequest`, as Ceph's tests want; PutObjectTagging is for that
- With `COPY`, a source that has tags needs the right to read them, else `403` `AccessDenied`. It is judged with
  the source's info, right after the right to read the object, and before the copy's conditions. A source
  without tags, or `REPLACE`, needs no such right

### The tagging calls

| Call | Answer |
|---|---|
| `GET ?tagging` | `200`, `Tagging` with a `TagSet` of `Tag`s; an empty `TagSet` without tags |
| `PUT ?tagging` | `200`, empty. It replaces all tags; an empty `TagSet` removes them |
| `DELETE ?tagging` | `204`, also without tags |

- Every other method on `?tagging` of an object stays `NotImplemented`. No tagging request may ever write or delete the
  object: they are routed before the plain PUT and DELETE
- `versionId` as for GET. A missing key is `NoSuchKey`, but see "Who may do what"
- PUT first checks the bucket and the object with the caller's rights, then reads the body, as PutObjectAcl does. The
  body is at most 64 KiB, of `Tagging` (any namespace) with exactly one `TagSet` of `Tag`s, each with exactly one `Key`
  and one `Value`, their text not trimmed. Anything else is `400` `MalformedXML`; then the rules above. `Content-MD5`
  and checksums are verified if sent, not required
- Condition headers are ignored, as on PutObjectAcl
- A change leaves data, ETag, metadata, ACL, owner and last-modified alone

### The tag count

GET and HEAD, of a range or a part too, answer `x-amz-tagging-count` if the object has tags and the caller may read
them. Without that right the header is left out, and the request succeeds. Lacking the right is judged on the access
that the read itself passed.

## GetObjectAttributes (L)

`GET /<bucket>/<key>?attributes`; every other method on `?attributes` stays `NotImplemented`.

- `x-amz-object-attributes` names what is wanted, separated by commas, possibly in several headers: `ETag`, `Checksum`,
  `ObjectParts`, `StorageClass`, `ObjectSize`, exactly so. None, or any other, is `400` `InvalidArgument` (my call)
- `x-amz-max-parts` is read as ListParts' `max-parts`: 1000 by default and at most. `x-amz-part-number-marker`
  as its `part-number-marker`
- `versionId` as for GET. An `x-amz-server-side-encryption*` header is `NotImplemented`
- `If-Match`, `If-None-Match` and the two date conditions are judged as on HEAD (my call)
- Answer: `200` with `Last-Modified`, and `GetObjectAttributesResponse` with, of those asked for and in this order:

| Element | Holds |
|---|---|
| `ETag` | without quotes, unlike everywhere else, as AWS and Ceph do |
| `Checksum` | `Checksum<ALG>` and `ChecksumType`, as in CompleteMultipartUpload's answer, `-N` included; left out without a checksum |
| `ObjectParts` | below; left out for an object not uploaded in parts |
| `StorageClass` | `STANDARD` |
| `ObjectSize` | the size |

- `ObjectParts`: `PartsCount` (all parts, whatever the page), `PartNumberMarker` (`0` when not sent),
  `NextPartNumberMarker` (the last part returned, when any), `MaxParts`, `IsTruncated`, and a `Part` for each part:
  `PartNumber`, `Size`, and its `Checksum<ALG>` if it has one
- Parts are always listed. AWS lists them only for uploads made with a checksum; Ceph's tests want them always, and here
  nearly every part has at least the default CRC64NVME (my call)
- Part numbers are the parts' places in the object, 1 to N, as for `partNumber` on GET. An upload of parts 1, 3 and 7
  shows 1, 2 and 3 (my call: the numbers given at upload are not kept)

## Who may do what (L)

| Action | Given by |
|---|---|
| `s3:GetObjectTagging` | ownership, a `Read` grant, a policy |
| `s3:PutObjectTagging`, `s3:DeleteObjectTagging` | ownership, a `Write` grant |
| `s3:GetObjectAttributes` | ownership, a `Read` grant, a policy |

- A PUT, CreateMultipartUpload or CopyObject that sends tags asks for `s3:PutObjectTagging` too, as on AWS. A copy that
  takes over the source's tags does not ask for it: they are not known when the target is checked. Today no caller could
  tell, as whoever may write may tag; `Todo.txt`'s notes on policies get a line on it (my call)
- GetObjectAttributes needs `s3:GetObject` and `s3:GetObjectAttributes`. The first may come from the object's ACL, as
  for GET; the second never does, and nor does `s3:GetObjectTagging`: as on AWS, an ACL gives reading the object alone.
  So an object public by its ACL only shows neither its tags nor its attributes to the public
- **A missing key** follows GetObject's rule for GetObjectTagging and GetObjectAttributes, now that the public may ask:
  `NoSuchKey` only for a caller who may list that key, else `AccessDenied`. A caller of PutObjectTagging or
  DeleteObjectTagging with a `Write` grant alone gets `NoSuchKey`: `If-None-Match: *` tells a writer as much (my call)
- Unsigned requests may ask for GetObjectTagging and GetObjectAttributes, judged as any other. They cannot ask for the
  other two

### Policies

- `s3:GetObjectTagging` and `s3:GetObjectAttributes` are taken as `s3:GetObject` is: in any case, for resources with
  keys, without a condition. `PublicRules` gains the keys whose tags, and those whose attributes, everyone may read
- `s3:GetObjectAttributes` without `s3:GetObject` for the key is taken, though it gives something only where an ACL
  gives the reading
- The public access block and its settings apply to them as to every rule. The tagging writes stay `NotImplemented`

## Storage interface (L)

- A type for a valid tag set, sorted, which only its validating constructor and an explicit one for what a backend had
  stored can make
- PutObject and CreateMultipartUpload carry the tags; CopyObject carries new tags, or none given, meaning the source's.
  The object's info and the upload's info give them back, listings included
- **New: put an object's tags**, an empty set removing them, with `authorize`. DeleteObjectTagging is that call with its
  own action. Default: `NotImplemented`. Reading tags needs no new call: they are in what `headObject` answers
- **New: list an object's parts**: `authorize`, a `select` that judges the info under GetObject's contract, the part
  after which to start, and how many. It answers the info and that page of parts, of one snapshot, and whether more
  follow; no parts for an object not uploaded in parts. Default: `NotImplemented`. The core calls it only when
  `ObjectParts` is asked for, `headObject` otherwise
- `InMemoryBackend` implements all of it

## A

- **Format**: the index's `ObjectEntry` and the upload's `Live` record gain the tags, in order. Copies each have their
  own, as an entry is per key
- **PutObjectTagging** goes PutObjectAcl's way (`ObjectAcls`), which becomes the change of an entry's own properties:
  one transaction that guards the bucket live in the incarnation checked and rewrites the entry at the revision of its
  settled read; the write id stays; tags that are there already are not written; retried by `RevisionRetry`. It touches
  no root object, count or cleanup entry
- So it collides with overwrites, deletes, ACL changes, and copies that share the object's data, and each retries. Of a
  tag change and an ACL change at once, both hold in the end
- **The parts listing** makes the settled read of the entry and of the root object that a GET makes, then reads the part
  table. An object of one part without a root object answers from its entry. A copy and a repacked object list
  the parts of the original
- **An entry too large for a node**, possible with very long content headers or a metadata pool of small objects, is
  `400` `InvalidRequest`, saying that the object's headers, metadata and tags are too large together, in place of
  today's `500` (shown). It is a check of the size before the write, not a translation of `NodeSizeExceeded` (my call,
  after review): Aspen may accept an entry that just fits, and then fail to split its node when a neighbouring key is
  written, which would blame that key's client and block the key range. So an entry must fit a node of the tree's size
  beside the longest bounds two S3 keys can give it. In a 16 KiB node that leaves about 13 KB, and the limits on tags,
  metadata and inline data together need about 11 KB
- The check holds for every write of an index entry or upload record, tag changes and copies included. One that makes
  no larger an entry than the one it replaces at the key, as a removal of tags, always passes. A PUT refused so has
  staged data freed as for any other failure. An upload that only its Complete finds too large stays, to be aborted
- A record's new policy rules count towards the room a policy may take (`BucketPublicAccess`), and `grant-list` shows
  them
- `Backlog.txt` has a rare `InternalError` for a PUT of unknown outcome over an object whose ACL was changed meanwhile.
  Tag changes make it a little less rare. It stays there, its text extended (my call)

## Testing

- **L, unit**: each rule of a tag set at and past its limit, in the header and the body, with multi-byte text; the
  directives; the rights table for owner, `read` grant, `write` grant, another account and unsigned, with policies on
  and off; the count header with and without the right; no tagging request reaching PutObject or DeleteObject; each
  attribute alone and all together; pages of parts; a missing key by each kind of caller
- **L, conformance**: tags set by each kind of write, gone after an overwrite, copied and replaced; a copy and its
  source changed apart; a change that leaves ETag, metadata, ACL and last-modified; tags in listings; parts of a
  multipart object, of its copy, of one part, of a plain object, and by page
- **A**: a tag change against an overwrite, a delete, an ACL change and a copy sharing the data; its unknown outcomes; a
  bucket recreated meanwhile; the parts of a repacked object; the number of reads of HEAD and of GetObjectAttributes
  with and without parts; the largest entry the limits allow in a 16 KiB node, with neighbours that split it, and one
  too large answered `400`
- **s3-tests**, for the Phase 2 list: the seven `test_object_copy_*tagging*` tests, `test_set_multipart_tagging`,
  `test_get_obj_tagging`, `test_get_obj_head_tagging`, `test_put_max_tags`, `test_put_excess_tags`,
  `test_put_max_kvsize_tags`, `test_put_excess_key_tags`, `test_put_excess_val_tags`, `test_put_modify_tags`,
  `test_put_delete_tags`, `test_put_obj_with_tags`, `test_get_tags_acl_public`, and the six attributes tests without
  versions or encryption
- **Smoke**: boto3 sets, reads and removes tags and reads attributes; the AWS CLI copies a tagged object in parts, which
  carries its tags over by GetObjectTagging and CreateMultipartUpload

## Order of work

1. L: tag sets, their header and document, the storage interface, tagging calls, copies, uploads, the count
2. L: GetObjectAttributes; policies and rights; conformance; `publishLocal`
3. A: formats, the entry change, the parts listing, oversized entries, `grant-list`; conformance
4. s3-tests and smoke scripts on three hosts
5. Remove item 9 from `Todo.txt`, extending its notes on policies; update both `CLAUDE.md` files and READMEs, the
   outline's Phase 2 section, and `Backlog.txt`

## Left to the builder

- Names, field numbers and error texts
- How `JudgedRead` takes the further rights a tagging or attributes read needs
- How the size check gets the node size and works out the room its bounds take
