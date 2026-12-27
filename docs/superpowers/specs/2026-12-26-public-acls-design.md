# Public reads by ACL, and Object Ownership

Date: 2026-12-26. Status: implemented. It was item 8b of Phase 2 (`Todo.txt`), and builds on
`2026-12-26-public-read-policy-design.md` ("the policy design").

"L" is `../async-s3-server`, "A" is this repository. "Decided" marks what the user decided; "shown" what was proposed to
the user, who did not object; "my call" a choice made while writing this, open to correction.

## Intent

Full parity with AWS and Ceph on public reads. The policy design built the route AWS recommends. ACLs are the older
one, which many clients, scripts and most of Ceph's tests of public access use: `x-amz-acl: public-read` on a bucket or
on a single object.

## Goals

- A bucket's owner makes its listing, or single objects, readable by everyone (`public-read`) or by every account
  (`authenticated-read`), by header, by PutBucketAcl and by PutObjectAcl; GetAcl answers what is set
- Object Ownership turns a bucket's ACLs on or off
- `BlockPublicAcls` and `IgnorePublicAcls`, kept without effect today, get theirs
- A change of a bucket's ACL, ownership or block, or of an object's ACL, holds for the next request on every gateway
- Buckets with ACLs off or ignored cost no more reads than today

## Non-goals

- `public-read-write` and grants to named accounts (decided). `aws-exec-read`, `bucket-owner-read`,
  `log-delivery-write` and every `x-amz-grant-*` header are refused too (my call)
- An object writer's own rights to its object: the bucket's owner keeps full rights to everything in it, and other
  accounts have what their grants give, whoever is shown as an object's owner (shown)

## Anti-goals

- An object readable because a check was forgotten, or because a value is damaged
- A refused caller learning whether a key exists
- An ACL accepted and stored that is not enforced

## Approaches

**How far beyond `public-read`.** The user chose the first.

- **Chosen: public reads only**, `authenticated-read` included. About 47 more s3-tests
- Public writes too: about 15 more, but anyone could store data without a key, which the policy design ruled out
- Grants to named accounts too: about 18 more, a second way to share beside the administrator's grants

**Where an object's ACL is judged.** The user chose the first.

- **Chosen: in L, on what a read already hands it.** GET and copies show L the object's info before any data is sent
  (`select`, `selectSource`), and HEAD returns it. The ACL becomes part of that info. Backends only store it. The cost:
  a read's access is judged in two places of L
- A second check that the backend calls once it has found the entry. Explicit in the storage interface, but both
  backends must call it wherever they read an object, retries included, and one missed call exposes a private object
- Dropped: an index of public keys, which every write and delete would have to keep in step

**Whether a new bucket's ACLs are on.** Shown: off, as on AWS. New buckets are already blocked (decided in the policy
design), so ACLs that were on would be refused anyway. The s3-tests runner turns them on.

## Object Ownership

| Setting | ACLs | Owner shown for an object |
|---|---|---|
| `BucketOwnerEnforced` | off | the bucket's owner |
| `BucketOwnerPreferred` | on | the bucket's owner if the object was written with `bucket-owner-full-control`, else its writer |
| `ObjectWriter` | on | its writer |
| none (after a DELETE) | on | as `ObjectWriter`, as on AWS and Ceph |

- CreateBucket takes `x-amz-object-ownership`; without it the bucket is `BucketOwnerEnforced`. Another value is
  `InvalidArgument`
- `GET`, `PUT` and `DELETE` of a bucket's `?ownershipControls`, for its owner alone, by `s3:GetBucketOwnershipControls`
  and, for PUT and DELETE, `s3:PutBucketOwnershipControls`. PUT: `200`; the body is `OwnershipControls` with exactly
  one `Rule` holding exactly one `ObjectOwnership`, else `MalformedXML`. DELETE: `204`, also when there is none. GET
  when there is none: `404` `OwnershipControlsNotFoundError`
- `BucketOwnerEnforced` is refused while the bucket's ACL is not private: `400` `InvalidBucketAclWithObjectOwnership`
- Turning ACLs off keeps the ACLs of objects, without effect. They hold again once ACLs are turned on, as on AWS. A
  `private` put on an object meanwhile is stored, not just answered: an object closed while ACLs were off must not be
  public when they are turned on (my call)
- The owner shown (GetObjectAcl, listings with owners, ListMultipartUploads and ListParts) is worked out by L from the
  setting as it is now, the writer, and whether the write carried `bucket-owner-full-control`, a fact stored beside the
  ACL that PutObjectAcl never changes (my call: on AWS `BucketOwnerPreferred` decides once, at the write). No right
  depends on it. An upload's `Initiator` stays the account that began it. For objects written by another
  account this changes what a default bucket shows today, the writer

## ACLs

### What may be set

| ACL | On a bucket | On an object |
|---|---|---|
| `private` | yes, the default | yes, the default |
| `public-read`, `authenticated-read` | yes | yes |
| `bucket-owner-full-control` | no | yes: the same as `private`, as the bucket's owner has full control anyway |
| any other | no | no |

- `x-amz-acl` on PutObject, CopyObject and CreateMultipartUpload sets the object's ACL. Without it the object is
  private: an overwrite or a copy, onto itself too, never keeps or takes over an ACL (as on AWS)
- An upload's ACL is judged and stored at CreateMultipartUpload, and the completed object gets it
- PutBucketAcl and PutObjectAcl take `x-amz-acl` or a body, not both
- **A body** must be `FULL_CONTROL` for the owner shown, plus at most one `READ` for the group `AllUsers`
  (`public-read`) or `AuthenticatedUsers` (`authenticated-read`), in any order. What GetAcl answers can always be put
  back. Malformed bodies stay `MalformedACLError`
- **GetAcl** answers the group's `READ` first, then the owner's `FULL_CONTROL` (Ceph's order, which its tests rely on).
  There is always exactly one `FULL_CONTROL`, of the owner shown; that the bucket's owner has it too is not listed when
  another account is shown (my call). While ACLs are off it answers the bucket's owner with `FULL_CONTROL` alone.
  `IgnorePublicAcls` does not change the answer
- PutObjectAcl changes the ACL alone: data, ETag, metadata and last-modified stay

### Who may set them

- GetAcl and PutAcl: the bucket's owner alone, as today
- A write that asks for `public-read` or `authenticated-read` also needs `s3:PutObjectAcl`, which only the owner has. A
  `write` grant alone gets `AccessDenied` (shown). `private` and `bucket-owner-full-control` need nothing more

### What is refused

In this order, and before the body of a write is read. The first two need no bucket; the rest are judged on its access:

| Found | Answer |
|---|---|
| A value of `x-amz-acl` that is no canned ACL | `400` `InvalidArgument`, as today |
| Different values of a repeated `x-amz-acl` | `400` `InvalidArgument` |
| The caller lacks the rights | `403` `AccessDenied` |
| ACLs are off, and anything but `private`, or `bucket-owner-full-control` on an object, is asked for | `400` `AccessControlListNotSupported`, as today |
| `BlockPublicAcls` is on, and `public-read`, `public-read-write` or `authenticated-read` is asked for | `403` `AccessDenied`, naming the setting |
| Valid on AWS but not served: any other canned ACL, `x-amz-grant-*`, other grants or grantees in a body | `501` `NotImplemented`, naming it |

- A body is parsed once the caller's rights have been checked, then judged by the last three rows
- `private` stays accepted while ACLs are off, as today, though AWS refuses it: clients send it by habit
- CreateBucket: any ACL but `private` is `InvalidBucketAclWithObjectOwnership` if the bucket would be
  `BucketOwnerEnforced`; otherwise `public-read` and its like are `AccessDenied`, naming `BlockPublicAcls`, since every
  new bucket is blocked. So no bucket is public from its first moment, and the storage interface's CreateBucket takes
  the ownership but no ACL

### What they give

Besides what the owner, grants and the policy give, while ACLs are on and `IgnorePublicAcls` is off:

| ACL | To | Requests |
|---|---|---|
| bucket `public-read` | everyone | ListObjects and V2, HeadBucket (`s3:ListBucket`) |
| bucket `authenticated-read` | every account | the same |
| object `public-read` | everyone | GetObject, HeadObject, reading it as a copy's source |
| object `authenticated-read` | every account | the same |

- A bucket's ACL gives no right to read its objects, nor to list its uploads in progress (my call; AWS's `READ`
  includes the latter)
- `RestrictPublicBuckets` suspends policies only, as AWS documents
- `BlockPublicAcls` refuses new public ACLs. Those already there stay in force
- A write's `If-Match`, and a delete's ETag condition, still need `s3:GetObject` from a grant, the policy or
  ownership: an object's ACL does not count for them (my call)
- GetBucketPolicyStatus is also true if the bucket's ACL is public (either kind) and ACLs are on, as Ceph's tests
  expect. The block does not change it
- The operations served to unsigned requests stay the same list

## Judging a read of an object (L)

- `BucketAccess` gains the bucket's ACL and its ownership setting; `ObjectInfo` gains the object's ACL
  and whether its write carried `bucket-owner-full-control`. `Authorization` alone decides from them
- For `s3:GetObject`, `Authorization` has three answers: allowed, refused, or *the object's ACL decides*. The third only
  if neither owner, grant nor policy allows it, ACLs are on and `IgnorePublicAcls` is off
- Only `JudgedRead` may turn the third into a pass to the backend, and it then must see the object's info. For every
  other operation the third counts as refused, so an operation that knows nothing of ACLs stays closed
- `JudgedRead` judges as the first thing done with the info, before conditions, ranges and part numbers: a refused
  caller gets `AccessDenied`, never a `304`, `412` or `416`. It judges each time the backend shows it an info, on the
  access last passed, since a copy's retry may read another object
- **A missing key** follows the rule already there: `NoSuchKey` only for a caller who may list it, by ACL too, else
  `AccessDenied`. So a private object and a missing one answer alike
- What still differs: an object whose stored entry is damaged fails with `InternalError` where a missing one is
  refused. Accepted (my call), as reads of damaged entries must fail and say nothing of access

A request refused only by an object's ACL costs the entry's settled read as well as the record's. Only buckets with
ACLs on and not ignored pay it.

## Storage interface (L)

- CreateBucket takes the ownership. New calls: get, put and delete of the ownership setting, put of a bucket's ACL and
  put of an object's ACL, each with `authorize`. Reading ACLs needs no new call: they are in the access and the info
- Defaults: the get answers none after checking through `headBucket`; the others are `NotImplemented`
- PutObject, CopyObject and CreateMultipartUpload carry the object's ACL and that fact
- A change of a bucket's ACL, or of its ownership, is judged against the other settings on the very access it
  replaces, on every attempt, as `takesPolicy` is
- A change of the block or ownership does not stop writes under way: a write allowed to set a public ACL finishes with
  it, as other access changes let requests finish. `IgnorePublicAcls` and turning ACLs off end public reads at once,
  whatever was written
- `InMemoryBackend` implements all of it

## A

- `BucketRecord` gains the bucket's ACL and the ownership setting. They are not in the settings object, as `Todo.txt`
  had it: every request reads the record anyway, and is judged on it
- The index's `ObjectEntry` and the upload's `Live` record gain the ACL, and whether the write carried
  `bucket-owner-full-control`
- **Damage never reads as public**: an ACL value not known is private, and an ownership value not known is
  `BucketOwnerEnforced`. So is an absent one (decided after the final review; first it meant none is set): an
  ownership that was removed is a value of its own
- **A change of a bucket's ACL or ownership** rewrites the record at the revision of its settled read, by the rules of a
  block change (`BucketPublicAccess`): it keeps other changes of the record, retries by `RevisionRetry`, and checks no
  room, as it adds a few bytes at most. One that closes (`private`, `BucketOwnerEnforced`) guards the state as found,
  damaged or lost included; one that opens guards the bucket live
- **PutObjectAcl** is one transaction: the bucket guarded live in the incarnation checked, and the entry rewritten at
  the revision of its settled read. An entry that has the ACL already is not written. It keeps the write id, so that a
  PUT whose outcome was unknown still recognises its entry. It touches no root object, count or cleanup entry. Retried
  on collision by `RevisionRetry`; a caller whose change may have been overtaken gets `ServiceUnavailable`
- It collides with what else requires the entry's revision: overwrites, deletes, and copies that share the object's
  data. Each retries, as today
- `grant-list` also shows `(everyone) list, by ACL` or `(every account) list, by ACL`, starting `(everyone, blocked)` or
  `(every account, blocked)` while `IgnorePublicAcls` suspends it, and a line saying that object ACLs are in force if
  ACLs are on and not ignored: single objects may then be public, which it cannot list (my call)

## Testing

- **L, unit**: every row of the tables above, for owner, `read` grant, `write` grant, another account and unsigned, with
  ACLs on, off and none set, and with each setting of the block; the order of refusals; bodies put back as GetAcl
  answered them; the three answers of `Authorization`, and that every operation but reads treats the third as refused,
  as data, so that a new one cannot be missed; no `304`, `412`, `416` or `NoSuchKey` to a caller refused by an ACL
- **L, conformance**: ownership and both ACLs put, read, replaced and removed; a new bucket has ACLs off; an ACL set by
  each kind of write, reset by overwrite and copy, and each copy with its own; PutObjectAcl leaves ETag, metadata and
  last-modified; public reads that stop at the next request after `private`, `IgnorePublicAcls` or ACLs off; a public
  source copied, whole and in part, by another account
- **A**: a change of the bucket's ACL or ownership against a grant, a root split, a block change and a deletion;
  PutObjectAcl against an overwrite, a delete and a copy sharing the data; unknown outcomes of both; a PUT of unknown
  outcome whose object's ACL was changed since; unknown stored values; a change seen at once by another gateway; the
  number of settled reads with ACLs on, off and ignored
- **s3-tests**: Ceph's buckets start unblocked and with ACLs on, and it creates public ones in one call. The runner's
  plugin therefore makes every bucket that a test client creates without naming an ownership in steps: create, lift the
  block, remove the ownership setting, then set the ACL asked for (my call; conformance covers CreateBucket's own
  answers). Expected on the Phase 2 list: those that set `public-read` or `authenticated-read`, CORS's among them,
  `test_ignore_public_acls`, `test_block_public_object_canned_acls`, the two policy status tests on ACLs,
  `test_create_bucket_no_ownership_controls`, `test_bucket_create_delete_bucket_ownership`, and any other that passes
  for the right reason. The other six ownership tests need a policy that lets everyone write
- **Smoke, on three hosts**, with boto3 and plain `curl`: ACLs turned on and the block lifted, an object made public,
  read unsigned, its private neighbour refused, and closed again by `IgnorePublicAcls`

## Order of work

1. L: ownership and bucket ACLs, with `BucketAccess` and CreateBucket
2. L: object ACLs and the judging of reads; conformance; s3-tests runner; `publishLocal`
3. A: formats, bucket changes, PutObjectAcl, uploads and copies, `grant-list`; conformance
4. Validation on three hosts
5. Remove item 8b from `Todo.txt`; update both `CLAUDE.md` files and READMEs, the outline's Phase 2 section, and the
   policy design where it says that ACLs are to come

## Left to the builder

- Names, field numbers and error texts
- How `Authorization` expresses its three answers, within "Judging a read of an object"
- How the runner's plugin hooks a client's CreateBucket
