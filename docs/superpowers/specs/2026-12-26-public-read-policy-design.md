# Public read access by bucket policy

Date: 2026-12-26. Status: implemented. It was item 8 of Phase 2 (`Todo.txt`). ACLs, which it leaves out, are
now served: `2026-12-26-public-acls-design.md` ("the ACL design").

"L" is `../async-s3-server`, "A" is this repository. "Decided" marks what the user decided; "shown" what was proposed to
the user, who did not object; "my call" a choice made while writing this, open to correction.

## Intent

Match what AWS and Ceph offer for public reads: anyone, without a key, can read what a bucket's owner has deliberately
made public. The route is the one AWS recommends, a bucket policy. ACLs, the older route, came
after it (decided): the ACL design.

## Goals

- An owner makes a bucket, or the keys under a prefix, public over S3, with the clients and policies they use on AWS
- Unsigned requests are served where a policy allows them, and refused everywhere else
- A new bucket is private and *blocked*: it cannot be made public until its owner lifts the block (decided)
- A change holds for the next request on every gateway
- No read is added to any request on an object

## Non-goals

- ACLs (the ACL design); anonymous writes; policies for named accounts, `Deny`, or conditions other than those below
  (Phase 3)
- An administrator's switch against public buckets: offered, and the user chose AWS's block, which the owner controls
- An account-wide block (AWS's `s3control`)
- Limiting the rate of unsigned requests: a proxy's work

## Anti-goals

- Storing a policy, or part of one, that is not enforced
- Public access that nobody asked for: listing taken for reading, or a damaged value taken for "public"

## Approaches

**How public access is asked for.** The user chose the first.

- **Chosen: bucket policy, a small subset.** AWS's current advice, a first slice of Phase 3's policies, judged from the
  bucket's record. The s3-tests that set public ACLs, CORS's among them, keep failing
- ACLs only: passes most of those tests, but every object needs a stored ACL and reads must be judged after the object's
  entry is found. It builds what AWS advises against
- Both, with Object Ownership: full parity, about two projects' work

**Who can stop it.** The user chose the second.

- An administrator's flag on each gateway: no work for owners, but not what AWS clients know
- **Chosen: AWS's Public Access Block on each bucket, on from creation.** AWS scripts work unchanged. A client that does
  not know of the block (`mc anonymous set download`) is refused until the owner lifts it

**Where the policy is kept.** My call.

- **Chosen: its rules in the bucket's record, its text in the bucket's settings object.** Every request reads the record
  anyway, so judging costs nothing. The text, up to 20 KB, must be answered byte for byte and does not fit there
- All in the settings object: a second settled read for every request of someone who is not the owner

## Policies

### The calls (L)

`GET`, `PUT` and `DELETE` of a bucket's `?policy`, and `GET` of `?policyStatus`. The bucket's owner alone; no grant or
policy allows them, and `x-amz-expected-bucket-owner` counts. The actions are `s3:GetBucketPolicy`,
`s3:PutBucketPolicy`, `s3:DeleteBucketPolicy` and `s3:GetBucketPolicyStatus`.

- PUT: `204`. It replaces the policy. As PutBucketCors does, it checks access before it reads the body
- GET: `200`, `application/json`, the text exactly as it was put; without a policy `404` `NoSuchBucketPolicy`
- DELETE: `204`, also without a policy
- policyStatus: `<PolicyStatus><IsPublic>`, true if there is a policy, as every policy accepted here is public. Without
  one it is false, as in Ceph, whose test expects it (my call). The block does not change the answer

### What is accepted (shown)

JSON of at most 20 KB (AWS's limit): an object with `Statement` (an object or an array of at least one), and optionally
`Version` (`2012-10-17` or `2008-10-17`) and `Id`. Each statement has:

| Element | Accepted |
|---|---|
| `Sid` | optional, any string, the empty one included (MinIO's client sends that) |
| `Effect` | `Allow` |
| `Principal` | `"*"`, `{"AWS": "*"}` or `{"AWS": ["*"]}` |
| `Action` | one or an array of `s3:GetObject`, `s3:ListBucket`, `s3:GetBucketLocation`, in any case |
| `Resource` | one or an array of `arn:aws:s3:::bucket` and `arn:aws:s3:::bucket/keys`, of this bucket |
| `Condition` | optional, only if the sole action is `s3:ListBucket`: `{"StringLike": {"s3:prefix": pattern or patterns}}` or `{"StringEquals": {"s3:prefix": text or texts}}`, not both |

`keys` and the patterns are literal text, with at most one `*`, at the end. `s3:GetObject` applies to the resources with
keys, the other two to the bucket itself. A resource that no action of its statement applies to gives nothing, as on AWS
(clients list both forms for one action). An action that no resource of its statement applies to is an error.

`StringEquals` is what `mc anonymous set download` sends for a prefix (decided: accepted). Its texts are literal: only a
listing whose `prefix` is exactly that is allowed. One with `*` or `?` is refused, as people, and readers of
`grant-list`, would take it for a wildcard.

Everything else is refused, and the policy stays as it was:

| Found | Answer |
|---|---|
| Not JSON, a name twice in one object, over 20 KB, an unknown element, a wrong type, a missing element | `400` `MalformedPolicy` |
| Another bucket's resource; an action without a resource it applies to; `NotPrincipal` with `Allow` | `400` `MalformedPolicy` |
| Valid on AWS but not served: `Deny`, other principals, actions (`s3:*`, `s3:Get*`) or conditions, `NotAction`, `NotResource`, `?` or another `*` in a pattern, any `*` or `?` in a text of `StringEquals`, both operators in one `Condition`, `${` | `501` `NotImplemented`, naming it |
| Accepted, but the bucket blocks public policies | `403` `AccessDenied`, naming the setting |
| More rules than the bucket's record has room for | `400` `InvalidRequest` |

A name given twice is refused because two readers could take it two ways. L has no JSON library and takes no new
dependency: a small strict reader is part of this work (my call), with a limit on nesting.

### Who gains what

Everyone: unsigned callers, and every account besides what its grants give. The owner's rights never change.

| Action | Requests it allows |
|---|---|
| `s3:GetObject` | GetObject, HeadObject, and reading the source of CopyObject and UploadPartCopy, for keys that match |
| `s3:ListBucket` | ListObjects and V2, HeadBucket. With a condition: listings whose `prefix` is sent and matches, and not HeadBucket |
| `s3:GetBucketLocation` | GetBucketLocation |

A listing's prefix `photos/2026` matches the pattern `photos/*`; `photo` does not.

### A missing key

As on AWS and Ceph, a reader who gets `NoSuchKey` learns something only a listing should tell. So for GetObject,
HeadObject and a copy's source, a missing key is `NoSuchKey` only if the caller may list the bucket with that key as the
prefix, else `AccessDenied`. This is for signed callers too. A `read` grant includes listing and an owner may do
everything, so nothing changes for them.

The rule is L's, judged on the same access (`BucketAccess`) as the request itself. The backend must therefore answer
with what L says for a missing key, or L must learn which access was judged; either keeps the check in L.

## Public Access Block

`GET`, `PUT` and `DELETE` of a bucket's `?publicAccessBlock`: `PublicAccessBlockConfiguration` with the four booleans
`BlockPublicAcls`, `IgnorePublicAcls`, `BlockPublicPolicy`, `RestrictPublicBuckets`. The owner alone, by
`s3:GetBucketPublicAccessBlock` and, for PUT and DELETE, `s3:PutBucketPublicAccessBlock`.

- PUT: `200`. It replaces all four; one left out is false. Not XML, an unknown element, one given twice, or a value that
  is not `true` or `false`: `MalformedXML`
- DELETE: `204`. Nothing is blocked then
- GET: `200`, or `404` `NoSuchPublicAccessBlockConfiguration` after a DELETE

CreateBucket sets all four (decided). What they do:

- **BlockPublicPolicy**: PutBucketPolicy is refused. A policy already there stays, and stays in force
- **RestrictPublicBuckets**: the policy gives nothing while this is on. Grants still hold: they are the administrator's,
  for named accounts (my call)
- **BlockPublicAcls**, **IgnorePublicAcls**: kept and answered. Without effect here, as there were no public ACLs
  yet; the ACL design gives them theirs

PutBucketPolicy and a change of the block may run at once. The policy must be judged against the block in the very
record its transaction requires, on every attempt. `AccessCheck` does not do that by itself: it does not judge again an
incarnation it has passed.

## Unsigned requests (L)

- **Who is asking** is an account with its key, or nobody. `RequestContext` says which, as a type, so that no operation
  can take an anonymous caller for an account
- A request is unsigned if it has no `Authorization` header and none of the query parameters by which today's code
  recognises a presigned URL. A bad or incomplete signature stays the error it is today, public bucket or not
- **Served, if the policy allows**: GetObject, HeadObject, ListObjects (both), HeadBucket, GetBucketLocation. Ranges,
  conditions and `partNumber` work as for others
- **Every other operation is `AccessDenied`** before any storage is read and with the body unread (my call; AWS and Ceph
  look for the bucket first, and answer `NoSuchBucket`). It is a list of what is allowed, so that an operation added
  later is refused until someone decides
- `response-*` overrides on an unsigned request: `400` `InvalidRequest`, as AWS documents and Ceph does
- A private bucket: `AccessDenied`. A missing one: `NoSuchBucket`, as on AWS and as s3-tests expect. Bucket names can so
  be probed without a key; a CORS preflight still tells nothing
- An unsigned listing shows the owner's id as any other does; it is random and says nothing
- CORS is unchanged. A browser on an allowed origin can now read a public object without a presigned URL

Until now an unsigned request cost no read, unless it had an `Origin`. Now one that may be served costs the settled read
of the bucket's record, which is what finding out takes.

## Storage interface (L)

- `BucketAccess` gains the public rules (key patterns to read; listing, with or without prefix patterns; location) and
  the block. `Authorization` alone decides from them
- Get, put and delete for the policy (its text and its rules, as parsed by L) and for the block, each with `authorize`.
  Defaults: the gets check through `headBucket` and answer none; the others are `NotImplemented`
- A put or delete that completed is seen by every call that begins later
- `InMemoryBackend` implements them, and creates buckets blocked
- `AclOperations.readBody` and `CorsOperations.readBody` are near-copies, and this needs a third: extract it (L's
  Backlog.txt asks for that; remove the entry)

## A

- `BucketRecord` gains the public rules, and the block as a message of its own: absent means none is configured. A
  record that does not parse serves nobody, as today
- A new `BucketSetting` for the policy's text, whose key CreateBucket writes with the others
- **A policy change** is one transaction: the record rewritten at the revision of its settled read, and the text's key
  at its own. So text and rules never differ. **A block change** rewrites the record alone
- Both follow the rules of a grant change (`BucketGrants`): each collides with other changes of the record (grants, root
  splits) and tries again, keeping the other's fields; a bucket recreated meanwhile is not changed. After an unknown
  outcome `RevisionRetry` decides; a caller over S3 gets `ServiceUnavailable` where the command line gets
  `GrantOutcomeUnknown`. Content writes do not touch the record, so they never collide
- **The bucket's state**: a put of a policy guards the bucket live, so it needs a sound state. A block change (any, also
  one that opens) and a removal of the policy guard the state as they find it, damaged or lost included, and are refused
  only while the bucket is being deleted: damage must not keep an owner from closing a bucket
- **Room**: the record may take half a node of the registry (8 KiB of 16), shared by rules and grants. A policy that
  does not fit is refused, and so is a grant; the grant's message must name the policy as a possible cause. A
  change of the block checks no room, so that closing a bucket never fails for it
- **Damage**: a text that is lost or does not decode fails GetBucketPolicy alone; the rules stay in force, and a put or
  delete writes over the text. If the settings object itself is lost, these fail too, but the block can still be set:
  `RestrictPublicBuckets` closes the bucket
- `grant-list` also shows what the policy gives (my call): the administrator has no switch, but can see. A line for each
  rule: `(everyone) read photos/*`, `(everyone) list` (with a pattern, if it has one), `(everyone) location`. While
  `RestrictPublicBuckets` suspends the policy they start `(everyone, blocked)`: at the start, where no pattern can
  imitate it. In a pattern, which the owner chose, control and format characters, line and paragraph separators and
  unpaired surrogates are shown as `\uXXXX` and a backslash is doubled, so that it can neither forge nor hide a line
- `Buckets.access` logs a malformed owner or grant at every request, which now needs no key. Add it to Backlog.txt
  beside the entry on damaged settings

## Testing

- **L, unit**: every row of both policy tables, and patterns at their edges; the JSON reader; `Authorization`'s table
  with everyone's rights, with and without the block; every `Operation` unsigned, checked as data so that a new one
  cannot be missed; missing keys for owner, `read` grant, `write` grant with a public object, and unsigned
- **L, conformance**: both kinds of settings put, read, replaced and deleted, text byte for byte; a new bucket is
  blocked; each allowed request on a public bucket, and refused on another; a policy gone with its bucket; public reads
  that stop at the next request after a delete or `RestrictPublicBuckets`; a public source copied by another account
- **A**: a policy change against a grant, a root split, a change of the block and a deletion, each kept or refused as
  above; an unknown outcome; damage; the largest policy that fits; a change seen at once by another gateway; an unsigned
  GET makes no more settled reads than a signed one
- **s3-tests**: Ceph's buckets start unblocked, and its policy tests rely on that. The runner's plugin lifts the block
  on the buckets that `get_new_bucket` makes (my call); conformance covers the blocked default. Expected on the Phase 2
  list: `test_bucket_policy`, `test_bucketv2_policy`, `test_set_get_del_bucket_policy`, `test_get_bucket_policy_status`,
  `test_get_publicpolicy_acl_bucket_policy_status`, `test_bucket_policy_allow_notprincipal`,
  `test_get_undefined_public_block`, `test_put_public_block`, `test_put_get_delete_public_block`,
  `test_block_public_policy`, `test_block_public_restrict_public_buckets`, and any other that passes for the right
  reason
- **Smoke, on three hosts**: with boto3, a bucket opened, read with plain `curl`, and closed again; with `mc`,
  `anonymous set download` on a bucket, refused while blocked; after that on a prefix, where only its keys are read, and
  on the bucket, each followed by `set private`. The prefix is closed by itself, as `set private` on the bucket leaves
  what was opened by prefix

## Order of work

1. L: the anonymous caller, refused everywhere, with today's answers unchanged
2. L: policies, the block, the missing-key rule, in-memory backend, conformance, s3-tests runner; `publishLocal`
3. A: formats, changes, `Buckets.access`, `grant-list`; conformance
4. Validation on three hosts
5. Remove item 8 from `Todo.txt`; update both `CLAUDE.md` files and READMEs, and what item 14 and Phase 3's bucket
   policies in the outline can now build on

## Left to the builder

- Names, field numbers and error texts; how the record encodes rules and patterns
- How a missing key's answer reaches the backend, within "A missing key"
- How PutBucketPolicy judges the block on every attempt
