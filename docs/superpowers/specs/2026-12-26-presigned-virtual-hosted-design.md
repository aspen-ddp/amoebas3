# Presigned URLs and virtual-hosted addressing

Date: 2026-12-26. Status: implemented. It is item 6 of Phase 2 (`Todo.txt`).

"L" is `../async-s3-server`, "A" is this repository. "My call" marks what the user did not decide.

## Intent

Let someone without keys GET or PUT an object through a URL that a key holder signed, and let clients put the bucket in
the hostname (`bucket.s3.example.com/key`). Container registries redirect layer downloads to presigned URLs, web
applications hand them to browsers, and many SDKs address buckets by hostname unless told otherwise.

## Goals

- SigV4 presigned URLs for every operation the server has, with expiry and signed headers
- What an SDK moved from the headers into the URL counts, or is ignored where AWS ignores it: never lost silently
- Virtual-hosted requests under configured base domains, presigned or not, with path-style working as before
- A Docker registry keeps its layers in amoebas3, and serves them by redirect

## Non-goals

- **SigV2 presigned URLs** (user's decision, for now). boto3 makes them unless configured with
  `signature_version='s3v4'`, so the refusal says what to change
- POST form uploads, CORS and `OPTIONS` (item 7), temporary credentials, SigV4a, anonymous access
- Virtual hosting by CNAME (the whole hostname being the bucket's name), and website endpoints
- TLS: a proxy's job, which must pass `Host` on unchanged

## Approaches

**Where the new forms are understood.** The user chose the first.

- **Chosen: translated at the front door.** `S3Handler` authenticates the request exactly as sent, then makes the plain
  path-style, header-only form of it, which the router, `RequestBody` and the operations read. None of them can
  forget the new forms, and later operations get them for nothing. The request as sent must be kept for what shows it
- Taught to each part: the router knows hostnames, each operation looks in header and query. About ten files read
  `x-amz-*` headers, and one that forgets the query loses a value silently
- Rewritten before the handler, by the Netty adapter or a proxy: impossible, the signature covers the original

**Signed version.** The user chose SigV4 only, over adding SigV2 in URLs: SigV2 leaves most of the query unsigned and
has no limit on the expiry. It can be added later without breaking anything.

## Presigned authentication (L)

A request is presigned if its query has `X-Amz-Algorithm`, `X-Amz-Credential` or `X-Amz-Signature`, as today. These, and
`X-Amz-Date`, `X-Amz-Expires` and `X-Amz-SignedHeaders`, are matched exactly as spelled. With an `Authorization` header
too, it stays `InvalidArgument`.

Checks, in order. All but the last need no credentials:

| Check | Failure |
|---|---|
| All six present, once each, not empty | `AuthorizationQueryParametersError` (400) |
| The algorithm is `AWS4-HMAC-SHA256` | the same |
| Credential of five parts; region, service and terminal right | the same, with `Region` for a wrong region |
| `X-Amz-Date` valid, and its day the credential's | the same |
| `X-Amz-Expires` an integer, at most 604800 | the same |
| Not signed more than 15 minutes in the future | `AccessDenied`, "Request is not valid yet" |
| `now < date + expires` | `AccessDenied`, "Request has expired", with `X-Amz-Expires`, `Expires` and `ServerTime` |
| Payload hash as below | see below |
| `host` and every `x-amz-*` header sent are signed, but `x-amz-content-sha256` | `HeadersNotSigned`, as today |
| Key lookup, then the signature | as today |

- An expiry of zero or less counts as expired (403). AWS is believed to answer 400 to a negative one, but s3-tests'
  `test_object_raw_put_authenticated_expired` wants 403, and such a URL has expired by any reading (my call)
- The canonical query is the whole query but `X-Amz-Signature`, so every other parameter is signed
- Expiry is checked once, when the request arrives: a transfer under way finishes. A URL stops working when its key is
  removed, after the credential cache's time, as any request with that key
- No skew is allowed on the expiry itself

**Payload hash.** The value of `x-amz-content-sha256`, from the query (name in any case) or else from the header if
that is signed; without either, `UNSIGNED-PAYLOAD`. A hash is checked against the body as today. An unsigned header is
not used, except that a `STREAMING-*` value, from any of the three, is `InvalidRequest`: ignoring it would store the
chunk framing as data. Any other value is `InvalidArgument`, as today; an unsigned header's is ignored.

**SigV2 query** (`AWSAccessKeyId` and `Signature`): still `InvalidRequest`, its message adding that the URL must be
signed with Signature Version 4, in boto3 `Config(signature_version='s3v4')`.

## Query parameters that stand for headers (L)

SDKs move `x-amz-*` headers into a presigned URL's query: the JavaScript SDK nearly all, others some. After the
signature is verified, each `x-amz-*` query parameter (name in any case) of a presigned request is added to the
headers.

- Not added: the six above, `x-amz-content-sha256` and `x-amz-security-token` (no temporary credentials: ignored, as the
  header is today)
- **Not added: `x-amz-checksum-*` and `x-amz-sdk-checksum-algorithm`, which are ignored.** The JavaScript SDK signs the
  CRC32 of an empty body into every presigned PUT URL by default. A test against AWS, reported in
  [versitygw #2580](https://github.com/versity/versitygw/issues/2580), found that AWS neither verifies nor stores it and
  keeps the default CRC64NVME. Honouring it would fail every such upload. As signed headers they work as ever.
  The wildcard is meant whole, for every operation (my call): `-mode`, `-algorithm`, `-type` and Complete's object
  checksum too. The same report says AWS ignores the mode and the algorithm in the query, though without showing the
  output; the type and Complete's checksum follow by analogy. The cost: a GET that asks for the checksum gets none, an
  upload gets the default CRC64NVME, a copy keeps its source's checksum, and Complete does not check the object's. The
  README says so
- Values are decoded once, `+` as a space, to byte strings, as header values are (not to Unicode, or non-ASCII metadata
  would be decoded twice). `x-amz-copy-source` then still has its own encoding, as in a header
- A value with a control character other than a tab is `InvalidArgument`: metadata is sent back as response headers, and
  the HTTP parser no longer stands in the way
- A name given both as a header and in the query, or twice in the query, is `InvalidRequest` unless all values are equal
  (then it is added once). Expected-owner checks thus cannot be weakened by a second value (my call)
- Requests signed in the `Authorization` header keep today's behaviour: such parameters are not headers

This makes `x-amz-expected-bucket-owner`, the metadata, ACL, copy source and conditions work with no change in the
operations. What is refused as a header, `x-amz-tagging` for one, is refused as a parameter.

## Virtual-hosted addressing (L)

`S3Config` gets `baseDomains: Seq[String] = Nil`. The `Host` header, its port and one final dot removed, in lowercase:

- equal to a base domain: path-style
- `<bucket>.<base domain>`: the bucket is everything before it, dots included. The longest matching base domain wins
- anything else, an IP address, no `Host` or several: path-style

An exact match with one base domain wins over being below another. So with `example.com` and `s3.example.com` both
configured, `s3.example.com` is an endpoint; with only `example.com`, it is the bucket `s3`. The README says so.

The plain request's raw path is `/<bucket>` followed by the raw path as sent, so the router's rules (one split, one
decoding, keys starting with `/`) hold unchanged: `GET /` lists the bucket, `PUT /` creates it, `//k` is key `/k`. A
bucket label with a character that no hostname has (anything but letters, digits, `.`, `-` and `_`) is `InvalidURI`.

Domains are validated by a function in L that both servers' options use: lowercased labels of letters, digits and inner
hyphens, no scheme, port or path, not an IP address. A single label such as `localhost` is allowed.

## What shows the request as sent (L)

`S3Request` gains the request as received, beside the plain one in `http`.

- `Resource` in error documents and the log line of a failure: the raw path as sent, as today, never the query, which
  holds the signature
- `Location` of CompleteMultipartUpload: with `publicEndpoint`, that and the plain path-style path; without, `http://`,
  the `Host` and the path as sent. Both address the object

## Servers

- L: `StandaloneServer --base-domain D`, repeatable
- A: `serve --base-domain <domain>`, repeatable, default none, through `AmoebaS3Args` and `ServeOptions` to `S3Config`.
  An invalid domain is a usage error
- A: `scripts/cluster.sh` always passes `--base-domain localhost` (my call): its endpoint is `127.0.0.1`, which stays
  path-style, and `bucket.localhost` is reached with no DNS setup

Storage and persisted formats do not change, and backends see the same calls. So the conformance suite has nothing to
add, unlike the other items of Phase 2.

## Tests

- L unit tests: AWS's documented presigned example, with its key and clock; every row of the table above; the limits
  of the expiry; signed and unsigned payloads; each rule for parameters, with metadata in UTF-8, a copy source, an
  ignored empty-body CRC32 and checksum mode and an expected owner that is wrong; host matching; a request both
  presigned and virtual-hosted; `Resource` and `Location`
- `scripts/smoke/smoke_boto3.py`: presigned GET and PUT, with metadata and a content type, fetched without boto3;
  refused when expired, altered or used with another method; the same through a client with virtual addressing
- `scripts/smoke/registry.sh` (new): a private `docker-registry` (or `registry`) on a free loopback port, its S3
  driver on the server under test. skopeo pushes an image that the script makes itself, with no download, and pulls it
  back equal. One layer is over 32 MiB, where the driver copies in parts. A blob GET must answer `307` with a SigV4
  presigned URL at our endpoint. Exit 77 if either program is missing. Run on three hosts by `scripts/smoke.sh
  registry`
- s3-tests, added to L's Phase 2 list: `test_object_presigned_put_object_with_acl`, its `_tenant` twin and
  `test_object_raw_put_authenticated_expired`. The `test_object_raw_get_x_amz_expires_*` tests set public ACLs, which
  are refused, and the `test_cors_presigned_*` ones belong to item 7
- A: `ServeSuite` for a virtual-hosted request through `serve`, `MainSuite` for the option

Done also means both `README.md` and `CLAUDE.md` files are current (SigV2's refusal, proxies and `Host`, wildcard DNS
and certificates, buckets with dots under TLS) and item 6 is removed from `Todo.txt`.

## Left to the builder

The internal structure (how the header and query forms share the authenticator's checks), messages not quoted here, and
the names of new types.

The error code `AuthorizationQueryParametersError` and the texts of expiry errors are from memory of AWS's answers, not
checked against AWS.
