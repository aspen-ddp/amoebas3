# Bucket settings and CORS

Date: 2026-12-26. Status: draft, for approval. It is item 7 of Phase 2 (`Todo.txt`).

"L" is `../async-s3-server`, "A" is this repository. "My call" marks what the user did not decide.

## Intent

Let a web page of another origin use a bucket directly, above all to upload and download through presigned URLs. A
browser allows that only if the server answers its preflight and puts CORS headers on its responses. The rules are a
bucket's setting, the first one there is, so this also makes the place where a bucket's settings live, which lifecycle
(item 11) will use.

## Goals

- PutBucketCors, GetBucketCors and DeleteBucketCors, up to S3's limits: 100 rules, 64 KiB
- Preflight `OPTIONS` requests answered without authentication
- CORS headers on every response to a cross-origin request a rule allows, errors and refused signatures included
- A change of the rules decides every request that begins after it (user's decision)
- A request without an `Origin` header costs no more than before, and a change of settings never collides with a PUT

## Non-goals

- Anonymous reads and `public-read` (item 8). Such requests are refused as today, but the refusals carry CORS headers,
  so item 8 has no CORS work left
- Rules for the whole service, and CORS on ListBuckets, which has no bucket
- POST form uploads, website endpoints
- A cache of the rules, or a limit on the rate of preflights

What would make this a failure: a preflight that reveals more than the rules' answer, a rule that lets a page do what
its signature does not, or a slow or failed lookup of rules changing what a request does.

## Approaches

**Where settings live.** The user chose the first.

- **Chosen: a settings object per bucket**, a KV object with one key per setting, its pointer in the bucket's record.
  Its changes meet neither PUTs nor each other, it holds full-size settings, and only requests that need a setting read
  it. It costs one small object per bucket
- Keys in the bucket's state object: no new object, but every content write reads that object whole, so it would read
  the settings too
- One tree of settings for the service: nothing for a bucket without settings, but the trees' nodes are 16 KiB, too
  small for 64 KiB of rules

In the bucket's record itself was ruled out: a record is held to half a node (8 KiB), and every request reads it.

**When a change counts.** The user chose at once, over a cache in each gateway with a lag of seconds. It costs a request
with an `Origin` two settled reads (the record, then the settings object), which run beside the request's own work.
Anyone can cause them without a key: accepted.

**Where CORS is applied (L).** One sensible way: in `S3Handler`, around everything else. The backend only keeps the
rules. In each operation, errors and refused signatures would be missed; in the Netty adapter, it would have to know
buckets.

## The settings object (A)

- `BucketRecord` gets `settings_object = 10`, an encoded KV object pointer. CreateBucket allocates the object in its
  transaction, from the same allocator as the state object
- The key `CorsKey` holds a `CorsSettings` message: `repeated Rule`, each with `id` (optional), `allowed_methods`,
  `allowed_origins`, `allowed_headers`, `expose_headers` and `max_age_seconds` (optional), in the order given
- **Every setting's key exists from CreateBucket on**, and an empty message means not set. A change can then require
  just that key's revision, which pins the transaction and leaves other settings alone; the insert of a missing key
  would need the object's revision. DeleteBucketCors writes the empty message. Item 11 adds its key to CreateBucket
- A class of its own in `bucket` reads and changes one setting by its key, whatever the setting: item 11 reuses it

**A change** is one transaction: the bucket's state guarded live (the shared guard that content writes use), and the key
rewritten at the revision of a settled read. So:

- it never collides with content writes: guards are shared, and they are on another object
- of two changes at once, one tries again, and the last wins
- while the bucket is being deleted it fails `OperationAborted`, and with no bucket `NoSuchBucket`
- the record is read through `BucketRegistry.get` with the request's `AccessCheck`, each attempt anew. A refusal after
  an attempt that may have committed is `ServiceUnavailable` (`AccessCheck.unlessUncertain`)
- after an unknown outcome it goes by `RevisionRetry`: the setting as wanted is success; changed since by another is
  `ServiceUnavailable`, as writing again could undo a later change
- a setting that is already as wanted is success without a write

A pool whose objects are too small for the rules refuses them with `InvalidRequest`, saying so (my call).

**A read** is a settled read of the record, then of the settings object.

**Deletion.** `CleanupEntry.FreeBucket` gets `settings_object = 4`, freed in the entry's last transaction with the state
object, so after the same delay, which outlasts any read under way. A deletion that finds the bucket not empty leaves
the settings as they were. A new bucket of the name has a new object, with nothing set.

**Damage.** A setting that does not parse, a key that is missing, or an object that is lost never blocks the bucket's
other requests or its deletion:

| Found | GetBucketCors, preflight | CORS headers | Put, DeleteBucketCors |
|---|---|---|---|
| Value that does not parse | `InternalError`, logged | none, logged | writes over it |
| Key missing | as not set, logged | none | writes it, at the object's revision |
| Object gone, or its pointer damaged | `InternalError`, logged | none, logged | `InternalError` |

A damaged pointer does not make the record damaged (`isDamagedRecord`): the owner can still delete the bucket. The
object is then leaked, as `FreeBucket` does with a damaged state pointer.

## Storage interface (L)

- `CorsConfiguration(rules: Vector[CorsRule])` and `CorsRule`, in `storage`
- `getBucketCors(GetBucketCorsRequest(authorize, bucket)): Future[Option[CorsConfiguration]]`, `putBucketCors` and
  `deleteBucketCors`, each request with `authorize`. A put or delete that completed is seen by every call that begins
  later
- Defaults, so that backends need not implement them: get checks through `headBucket` and answers `None`; the others
  are `NotImplemented`
- The handler looks up rules with `getBucketCors` and `Authorize.Always`: the browser that asks has no account. What it
  finds is used only to match, and never shown
- `InMemoryBackend` implements them

## The three calls (L)

`GET`, `PUT` and `DELETE` of a bucket's `?cors`. Any other method with it stays `NotImplemented`. All three are the
owner's alone, no grant allows them, and `x-amz-expected-bucket-owner` counts. The actions are `s3:GetBucketCORS` and,
for PUT and DELETE alike, `s3:PutBucketCORS`, as on AWS.

- PUT: `200`, empty. It replaces all rules
- GET: `200` with the `CORSConfiguration`, rules and values in the order given; without rules, `404`
  `NoSuchCORSConfiguration`
- DELETE: `204`, also without rules

PUT checks access before it reads the body, with a `headBucket` for `s3:PutBucketCORS` as PutBucketAcl does; the
backend's call then checks again. The body is judged so:

| Found | Answer |
|---|---|
| Over 64 KiB (declared or read), not XML, another root, no rule, an element that has no place there | `MalformedXML` |
| A rule without a method or an origin; an `ID` or `MaxAgeSeconds` given twice; `MaxAgeSeconds` not an integer from 0 to 2^31-1 | `MalformedXML` |
| Over 100 rules; an `ID` over 255 characters | `InvalidRequest` |
| A method other than exactly `GET`, `PUT`, `POST`, `DELETE`, `HEAD` | `InvalidRequest`, naming it |
| More than one `*` in an origin or an allowed header; any `*` in an exposed header | `InvalidRequest`, naming it |
| An origin that is empty or has a character other than visible ASCII; a header that is no header name (but for its `*`) | `InvalidRequest` |

The last row keeps values that are sent back as headers from breaking them. `Content-MD5` and checksums are verified if
sent. AWS is believed to require one; this does not, as for the other calls (my call).

## Matching (L)

A pure function: rules, origin, method and requested headers give the first rule, in order, that allows all three.

- **Origin**: equal, case and all, or matching a pattern whose one `*` stands for any characters, none included.
  `start*end` matches `startend`, but `ab*ba` does not match `aba`
- **Method**: one of the rule's
- **Requested headers** (preflight only): each name in `Access-Control-Request-Headers`, split at commas, trimmed,
  empty ones skipped, matches an allowed header in any case, by the same patterns

Several `Origin` headers, or an empty one, match nothing.

## Preflight (L)

Every `OPTIONS` request is one, before authentication. A signature, in a header or in the query of a presigned URL, is
not looked at, nor is the rest of the query. The body is cancelled unread. The bucket comes from the path or the
hostname, as for any request.

In order:

1. A URI that does not parse: `InvalidURI`, as today
2. No `Origin`: `400` `BadRequest`, "Insufficient information. Origin request header needed."
3. `Access-Control-Request-Method` missing or not one of the five: `400` `BadRequest`, "Invalid
   Access-Control-Request-Method: ..."
4. No bucket in the URI, no such bucket, or no rules: `403` `AccessForbidden`, "CORSResponse: CORS is not enabled for
   this bucket."
5. No rule matches: `403` `AccessForbidden`, "CORSResponse: This CORS request is not allowed."
6. Otherwise `200`, empty, with the headers below

The first three read nothing from storage. The two 403s have `Method` (the one asked for) and `ResourceType` as extra
fields. A bucket that is missing and one without rules answer alike, so that names cannot be probed without a key (my
call). Whether the key exists is never looked at. A lookup that fails is answered with its error.

## Responses to other requests (L)

For a request with an `Origin` whose URI names a bucket, the handler starts the lookup of the rules when the request
arrives, before authentication, and adds the headers once both the response and the rules are there.

- The method matched is `Access-Control-Request-Method` if sent, else the request's own. No browser sends it here; it is
  what AWS documents and s3-tests check
- **The lookup never changes what the request does or answers.** If it fails, the response goes without CORS headers,
  and the failure is logged, unless it is `NoSuchBucket`
- A response waits for the lookup, at most as long as the deadlines of its two settled reads allow. L adds no timer of
  its own: a backend bounds its reads
- It covers whatever the handler answers: errors, `304`, `HEAD`, refused signatures, and the early `200` of a slow
  UploadPartCopy. Only what the Netty adapter itself refuses, such as headers that are too large, has none

## The headers (L)

| Header | Value | On |
|---|---|---|
| `Access-Control-Allow-Origin` | `*` if the rule has the origin `*`, else the request's `Origin` | both |
| `Access-Control-Allow-Credentials` | `true`, left out when the origin is `*` | both |
| `Access-Control-Allow-Methods` | all of the rule's methods, separated by `, ` | both |
| `Access-Control-Allow-Headers` | the requested headers, in lowercase; left out if none | preflight |
| `Access-Control-Expose-Headers` | the rule's; left out if none | both |
| `Access-Control-Max-Age` | the rule's; left out if none | both |
| `Vary` | `Origin, Access-Control-Request-Headers, Access-Control-Request-Method` | see below |

`Vary` goes on every response to a request with an `Origin` if the bucket has rules, matched or not. AWS sends it only
when one matched; but then a shared cache could keep an answer without CORS headers and serve it to an allowed origin
(my call). A response to a request without an `Origin` has none, as on AWS: to know that it needs one takes the reads
such requests are to be spared. The README says what follows: the same URL loaded both ways can be cached without CORS
headers.

## Tests

- L, unit: the matching table, with every origin of s3-tests' `test_cors_origin_response`; each row of the body table
  and its limits; each step of the preflight, showing that the first three read nothing; the headers on a success, an
  error, `HEAD`, `304`, a refused signature, an unsigned request and a keep-alive answer; a failed and a slow lookup; no
  lookup without an `Origin`; path-style, virtual-hosted and presigned
- L, conformance (a new area trait): put, get, replace and delete, order kept; a configuration of the largest size; a
  missing bucket; each call's check, made before anything changes; rules gone with the bucket, and absent from a new one
  of the name; a put while objects are written
- L, `scripts/smoke/smoke_boto3.py`: the three calls; a preflight; a presigned PUT and GET with an `Origin`; an origin
  that is not allowed; a refused signature that carries the headers
- A: a change and PUTs at once, with no retry on either side; a change against a deletion, both orders; an unknown
  outcome; every row of the damage table; the settings object freed with its bucket; a request without an `Origin` makes
  no more settled reads than before, one with it two more
- s3-tests: `test_set_cors` joins the Phase 2 list. All the others first make a `public-read` bucket and wait for
  item 8; the unit tests cover what they check
- By hand, once: a page in a real browser, from another origin, uploads and reads back through presigned URLs. Not
  scripted: it would make the smoke tests depend on a browser (my call)

Done also means both `README.md` and `CLAUDE.md` files are current, with an example of rules for uploads from a browser,
and item 7 is removed from `Todo.txt`.

## Left to the builder

Names of new types and files, the messages not quoted here, and how the lookup is threaded through `S3Handler`.

What is not confirmed against AWS: the codes and texts of preflight failures (AWS's documentation confirms the two 403s
and their texts, not `BadRequest`), which of `MalformedXML` and `InvalidRequest` each bad body gets, and which headers
other than `Allow-Origin` go on ordinary responses. s3-tests confirm the statuses, and `Allow-Methods` on both.
