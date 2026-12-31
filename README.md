# amoebas3

amoebas3 is an S3-compatible object store whose data lives in Aspen, a distributed database. It implements the
`StorageBackend` interface of the async-s3-server library, which provides the HTTP server, routing and SigV4
authentication, on Aspen. It is written in Scala 3.

## Status

Work in progress. Implemented so far:

- Named services in Aspen, each with its accounts, their access keys (the credentials SigV4 authenticates against), its
  gateways and its buckets
- Accounts and permissions: accounts own buckets, and every operation is checked. Only its owner has access to a bucket,
  until an administrator grants another account read, write or both (see Accounts and permissions below). Validated on
  three real host processes with `scripts/accounts.sh` and the s3-tests of the library's Phase 2 list
- Buckets, objects of any size (PUT, GET with ranges, HEAD, DELETE, DeleteObjects, ListObjects V1 and V2) and
  multipart uploads, validated with ceph's s3-tests and client smoke tests on real Aspen hosts (below)
- CopyObject of objects up to 5 GiB, within a bucket or between buckets. An object over 8 MiB, or of several parts, is
  copied without moving its data: the copies share it, and it is freed with the last of them. A multipart object's copy
  keeps its ETag. Validated on three real host processes with the s3-tests of the library's Phase 2 list and the s3fs
  and boto3 smoke tests
- UploadPartCopy, of an object or a range of one, up to 5 GiB a part: what objects over 5 GiB are copied with, and what
  managed copies use over their multipart threshold (8 MB by default in boto3's `copy()` and in `aws s3 cp`, `mv` and
  `sync` between buckets). Its bytes are copied, not shared; a copy over 10 s is kept alive as S3 does. A source
  overwritten or deleted during a copy that then goes on for more than 15 minutes fails it, and the client retries
- Repack: a multipart object whose parts leave partly filled segments is rewritten into full ones in the background
  (see Repack below). Validated on three real host processes with `scripts/repack.sh`
- Conditional writes and deletes: `If-None-Match: *` and `If-Match` on PUT and CompleteMultipartUpload; `If-Match`,
  `x-amz-if-match-last-modified-time` and `x-amz-if-match-size` on DELETE, and their like per object in DeleteObjects.
  On three real host processes with 1g host heaps, the s3-tests of the library's Phase 2 list and the boto3 smoke test
  pass, with fsync on (the smoke test's access key added by hand, about two minutes after the cluster started) and with
  it disabled. With fsync on, on the slow hard disk used, three Phase 1 s3-tests that each create about 1,000 objects
  exceed the runner's 120 s limit in some runs; their bodies pass with a longer one
- SigV4 presigned URLs and virtual-hosted addressing (see below). Validated on three real host processes with the
  boto3 smoke test (presigned PUT and GET, path-style and virtual-hosted), a Docker registry (`docker-registry` 2.8)
  keeping its layers in amoebas3 and redirecting downloads to presigned URLs (`scripts/smoke.sh registry`), and the
  s3-tests of the library's Phase 1 and Phase 2 lists, all of which passed in that run, with fsync on
- CORS rules on a bucket (see below), so that a web page of another origin can upload and download through presigned
  URLs. Validated on three real host processes with the boto3 smoke test, the s3-tests of the library's Phase 1 and
  Phase 2 lists (`test_set_cors` among them) and, by hand, a page in headless Chrome
- Public buckets (see below): a bucket policy that lets everyone read, and AWS's public access block. Validated on three
  real host processes with the boto3 and mc smoke tests, the s3-tests of the library's Phase 1 and Phase 2 lists (11
  tests of policies and of the block among them) and, by hand, `grant-list`. `scripts/accounts.sh`, which makes no
  bucket public, was rerun to show that grants behave as before
- Public ACLs and Object Ownership (see Public buckets below): `public-read` and `authenticated-read` on a bucket's
  listing and on single objects. A new bucket has ACLs off and all four settings of the public access block on.
  Validated on three real host processes with the boto3 smoke test (an object made public, read without a key, and
  closed again), the mc smoke test, `scripts/accounts.sh` and the s3-tests of the library's Phase 1 and Phase 2 lists,
  which name 47 more tests than before
- Object tagging and GetObjectAttributes (see Tags and attributes below). Validated on three real host processes with
  the boto3 and AWS CLI smoke tests, `scripts/accounts.sh` and the s3-tests of the library's Phase 1 and Phase 2 lists
- Take-over of dead gateways: the other gateways of a service finish the background work of one that is down, and
  `gateway-remove` retires one for good (see When a gateway is down below). Validated on three real host processes with
  `scripts/takeover.sh`
- Lifecycle rules: objects expire by age or date, and unfinished multipart uploads are given up (see Lifecycle rules
  below). Validated on three real host processes with `scripts/lifecycle.sh`, which kills the gateway that runs the
  rules, and the s3-tests of the library's Phase 1 and Phase 2 lists, 23 of them lifecycle tests
- Object versioning: a bucket can keep every version of its objects (see Versioning below). Validated on three real host
  processes on 2026-12-30 with `scripts/versioning.sh`, which kills a gateway amid writes and deletes of a few keys, the
  rclone and mc smoke tests, and the s3-tests of the library's three lists: 460 of all 998 passed
- Object Lock: a bucket can refuse to destroy a version until its retention ends or its legal hold is lifted (see Object
  Lock below). Validated on three real host processes on 2026-12-30 with `scripts/object-lock.sh`, which kills a gateway
  amid writes, locks and deletes of a few keys, the mc smoke test, and the s3-tests of the library's three lists:
  521 of all 998 passed
- Native transactions: a Scala application on Aspen changes S3 objects in the same Aspen transaction as its own data
  (see Native transactions below). Validated on three real host processes on 2026-12-31 with `scripts/native.sh`, which
  kills an application 8 times amid transactions over an aspen-sqlite database and objects: each row still had its
  object, and each object its row, and no transaction was lost, stored twice, or stored though reported failed
- Applications: DuckDB 2.0.1, PyArrow 27.0.0, Delta Lake (delta-rs 1.7.0, eight writers at once), Iceberg (PyIceberg
  0.12.0), Spark 4.3.0 over `s3a`, Loki 3.7.11 and Thanos 0.42.5 with Prometheus 3.17.0 each went through their life
  cycle with small data on three real host processes on 2026-12-29, as did the library's other eight clients. All
  passed; what was noticed on the way (waits of 5 s among it) is in `ValidationFindings.txt`

The `amoebas3` program creates services, manages accounts, access keys and grants, and serves a gateway: see Running
below.

## Building

Aspen and async-s3-server are not yet published to a public repository. Run `sbt publishLocal` in a checkout of each
(normally `../aspen` and `../async-s3-server`), then `sbt test` here.

## Running

`./amoebas3` is the program (it exports its classpath from sbt the first time). Every command finds the Aspen system
through a client config, as Aspen's own commands do (`--config`, `--system`, `--bootstrap-host`). `./amoebas3 --help`
lists the commands, `./amoebas3 <command> --help` their options.

```
./amoebas3 service-create my-service <pool>          # metadata (and data) in a storage pool or allocation group
./amoebas3 account-create my-service alice           # an account: it owns buckets, and access keys belong to it
./amoebas3 key-create my-service alice               # prints a generated access key id and secret
./amoebas3 serve my-service gw-1 --port 9000         # prints "listening on 0.0.0.0:9000"
./amoebas3 gateway-list my-service                   # in another terminal: name, id, age of the stamp,
                                                     # caretaker, cleanup entries queued, objects waiting to be
                                                     # rewritten (repack)
```

`account-list`, `account-rename` and `account-remove` manage a service's accounts. A command takes an account by name or
by id. `account-remove` removes the account's keys with it, and refuses an account that owns buckets. How long
it takes grows with the service's buckets and keys. If it is interrupted, run it again. `key-add` (a key
of a given id and secret), `key-disable`, `key-enable`, `key-remove` and `key-list` manage the rest of a service's keys;
`service-list` lists services. `bucket-delete-damaged <service> <bucket>` permanently removes a bucket, with everything
in it, whose registry record is so damaged that its objects, or the old versions of them, cannot be reached, or that it
has no owner; it refuses any other bucket. All of its objects are lost, those that can still be read too, so copy them
out first, and the space of all it held is never reclaimed.

A service created before there were accounts cannot be used any more: every command on it says so, and a new
one must be created, under another name.

A gateway is named on its first `serve`, which registers the name; later starts load it.

A gateway's background work runs in one process at a time. Each process writes a liveness stamp (`--stamp-interval`, 5 s
by default), and a starting `serve` first watches the stamp for twice the longer of its own and the recorded interval:
if it changes, the gateway runs elsewhere and `serve` exits. A stamp that another gateway wrote, looking after this one
(see When a gateway is down below), it takes at once instead. It then takes the stamp and waits a settle period (three
times the longer of the intervals) before starting the gateway's background work (task resumption, cleanup, the
in-flight sweep, repack, lifecycle runs), so a restarted gateway never treats the writes of the process it replaces as
abandoned. It answers requests from the start, during both. A process that cannot keep its stamp (none of its stamps
committed for two intervals) exits. After a crash a plain `serve` is all that is needed: it serves at once, and the
crashed process's stamp stays still through the watch, or is a caretaker's by then.

`--force` takes a running gateway over: the new process stamps at once, without the watch, and the old one, finding
its stamp replaced, exits within one of its intervals. The new process's background work still waits for the settle
period, and the in-flight sweep retires entries only under its own stamp, so the overlap does no harm: at worst a
large write running while both processes are up fails with a 503, losing no data, and its client tries again.

### When a gateway is down

A gateway that is down leaves background work behind: data to free, bucket deletions and lifecycle runs under way,
objects to rewrite. The other gateways of the service watch its liveness stamp, and once it has stood still for
`--take-over-after` (1 minute by default, or three of the stamp intervals it records if that is longer), one of them
does that work in its own process, after the settle period. It becomes the gateway's caretaker: `gateway-list` names it
after the age of the stamp, and shows `-` for a gateway that looks after itself or that nobody looks after yet. This
needs no operator, but one other gateway that runs. If the caretaker dies too, a third takes over both. If none is left,
the work waits for the next gateway to start.

- The caretaker does not serve the absent gateway's requests: a load balancer or DNS must send clients elsewhere
- Requests that the gateway was serving fail, and what an unfinished upload stored is freed. A multipart upload keeps
  its finished parts, and goes on through any other gateway. A bucket the gateway was deleting refuses writes, and other
  gateways answer its DeleteBucket `409 OperationAborted`, until the caretaker has finished the deletion
- The gateway keeps its identity. Start it again with a plain `serve`, however long it was away: it serves at once,
  takes its stamp back without a watch, and after the settle period does its own work again. The caretaker then stops
- The caretaker works with its own settings. `--data-grace-period` must be the same on every gateway of a service
- A gateway that was only slow does no harm when it goes on: it finds its stamp replaced, and exits. Large uploads it
  was receiving then may fail with a 503
- A very long `--take-over-after` turns caretaking off in that gateway. It also turns off the gateway's regular look for
  bucket deletions and lifecycle runs of its own that no process runs, as one enrolled late by a process it took over
  from
- A gateway of a version before this one, started again while a newer one looks after it, takes the caretaker for a
  second process of its own and exits: it needs `--force`

A caretaker stays one until the gateway returns, also with nothing left to do. To retire a gateway that will not return:

```
./amoebas3 gateway-remove my-service gw-2            # by name, or by the id gateway-list shows
```

It takes about half a minute. It refuses a gateway that runs, and one with work left, whose counts it prints: let
another gateway finish that, starting one if none runs, and try again. That can take up to three
`--data-grace-period`s after a multipart upload (45 minutes by default), as an object may wait two for its rewrite and
its old data one more. If it is interrupted, look at `gateway-list`, and if the gateway is still there, run it again.
The removed gateway's name may be used again: a `serve` under it registers a new gateway.

While `gateway-remove` runs, `gateway-list` shows an id that is no gateway's as the caretaker, and so it does after an
interrupted one, until a gateway takes over. Use it only once every gateway of the service runs this version: an older
process of the removed gateway, still running or started before the removal, lacks the guards that keep it from stamping
the gateway, or marking a bucket as being deleted, afterwards.

### Accounts and permissions

An access key acts for its account. Every account may create buckets, and owns those it creates. Only its owner has
access to a bucket, until an administrator grants another account some:

```
export AWS_ACCESS_KEY_ID=<alice's key id> AWS_SECRET_ACCESS_KEY=<alice's secret>
aws --endpoint-url http://localhost:9000 --region us-east-1 s3 mb s3://photos    # alice creates, and owns, the bucket

./amoebas3 account-create my-service bob             # the account to share it with
./amoebas3 key-create my-service bob
./amoebas3 grant my-service photos bob read          # or write, or read-write
./amoebas3 grant-list my-service photos              # the owner, then each grant
./amoebas3 revoke my-service photos bob
```

The bucket is created over S3, with any client, while the gateway of the steps above runs.

`grant` sets what the account may do in the bucket, in place of what it could do before. A grant holds for the whole
bucket:

- `read`: GET and HEAD of objects, their tags, attributes and locks, listing them, and HeadBucket, old versions included
- `write`: PUT, multipart uploads, DELETE, setting and removing tags, and [locking](#object-lock) versions, but not
  lifting a hold or bypassing governance. It does not include read. As on AWS, a write with `If-Match` needs read too,
  and so does a delete with an ETag, a size or a date to match; `If-None-Match: *`, and a delete with `If-Match: *`, do
  not. It does not include deleting a version by its id (see Versioning below)
- a copy needs read where its source is and write where its target is
- either is enough to list the uploads in progress, and to ask for the bucket's location, versioning state and Object
  Lock settings
- deleting the bucket, setting its versioning or Object Lock, the ACL calls, and a write that asks for a public ACL stay
  the owner's alone

Anything else is answered `403 AccessDenied`. The bucket's owner has every right on every object in it, whoever wrote
it; having written an object gives no right to it. There are no users within accounts, and no ACL or policy shares a
bucket with a single account: both only open it to everyone, or to every account (see Public buckets below).

A change of a grant holds for every request that starts after it, on every gateway; one that is under way finishes. A
key disabled or removed works for up to `--credential-cache-ttl` (10 s by default) more. `grant` and `revoke` refuse the
bucket's owner. A bucket takes up to 100 grants. The grants of a removed account stay, and give nothing: `grant-list`
shows them by its id, which `revoke` takes.

If a command that changes something says that its outcome is not known, or that the change may have been made, look at
the list it names before trying again. A key that `key-create` may have made is of no use, as its secret was not shown:
if `key-list` shows it, remove it.

### Public buckets

A bucket's owner can let anyone read it without a key, over S3, with a bucket policy: all of it or the keys under a
prefix, and listing it too if the policy says so. A new bucket has all four settings of AWS's public access block on,
so its owner must lift that block first (`delete-public-access-block`). A bucket created before the block existed has
none, and takes a policy until its owner sets one. One created before ACLs were served has them off.
[async-s3-server's README](../async-s3-server/README.md#public-reads) has the details: an example, which policies are
taken, what can be asked for without a key, and how to close the bucket.

ACLs are the older way, for single objects or the bucket's listing: `public-read` opens them to everyone,
`authenticated-read` to every account. A new bucket also has ACLs off, as on AWS. Its owner turns them on with
`put-bucket-ownership-controls` (`ObjectWriter` or `BucketOwnerPreferred`), and lifts the block. Then
`put-object-acl --acl public-read`, or the header `x-amz-acl` on an upload or a copy, opens that object, and
`put-bucket-acl` the listing. An object written without the header is private, an overwrite of a public one too.
`IgnorePublicAcls=true`, or turning ACLs off again (which needs a private ACL on the bucket), closes everything that
ACLs opened, objects included.
[Its section on ACLs](../async-s3-server/README.md#acls) has the details, and what is refused. Here:

- An administrator sees what a bucket gives everyone, but cannot forbid it: policy, ACLs and block are the owner's
  alone. `grant-list` shows it after the grants, a line for each rule of the policy, which starts `(everyone, blocked)`
  while `RestrictPublicBuckets` suspends it, then what the bucket's ACL gives, blocked likewise by `IgnorePublicAcls`:

  ```
  alice owner
  bob read
  (everyone) read public/*
  (everyone) list public/*
  (everyone) location
  (everyone) list, by ACL
  object ACLs are in force: single objects may be public
  ```

  A policy that lets everyone read tags or attributes adds `read-tags` and `read-attributes` lines. The last line is
  there whenever ACLs are on and not ignored: which objects are public it does not tell. Characters in a pattern that
  could forge or hide a line are shown as `\uXXXX`, and a backslash is doubled
- What a policy or a `public-read` ACL allows, it allows every account too, granted or not, and `revoke` does not take
  it away. Nor does it take away what an `authenticated-read` ACL allows, which is for every account
- A change of policy, ACL, ownership or block holds for every request that starts after it, on every gateway. Requests
  make no more reads for it, but one: while ACLs are on and not ignored, a read of an object that is refused costs the
  read of the object's entry too
- A policy's rules share the room of the bucket's record with its grants: a policy whose rules do not fit
  is refused with `InvalidRequest`, and one with many rules leaves room for fewer grants
- If the policy's text is damaged or lost, `get-bucket-policy` fails but its rules stay in force. Putting or deleting
  the policy mends that, unless the bucket's whole settings object is lost: then `RestrictPublicBuckets=true` still
  ends what the policy gives
- An owner can close a bucket whose state is damaged or lost, but not give it a new policy, a public ACL or an ownership
  that has ACLs on. Its public access block can still be changed either way: lifting it lets a policy or public ACLs
  that the bucket already has take effect again
- An ACL or an ownership with a value this version does not know counts as private, and as ACLs off. So does a
  missing one. Only `delete-bucket-ownership-controls`, `ObjectWriter` or `BucketOwnerPreferred` turns ACLs on

### Versioning

A bucket can keep every version of its objects, so that an overwrite or a delete loses nothing. Its owner turns that on
over S3, and can later suspend it, but not turn it off:

```
aws s3api put-bucket-versioning --endpoint-url http://localhost:9000 --bucket photos \
  --versioning-configuration Status=Enabled                         # or Suspended
aws s3api list-object-versions --endpoint-url http://localhost:9000 --bucket photos
aws s3api get-object --endpoint-url http://localhost:9000 --bucket photos --key a.jpg --version-id <id> a.jpg
```

- A PUT, copy or CompleteMultipartUpload while `Enabled` adds a version with an id of its own. While `Suspended` it
  makes the version `null`, and destroys the `null` version the key had, if any, current or old; versions with an id
  stay. What was written before versioning was set is the `null` version too
- **A DELETE without a `versionId` destroys nothing while `Enabled`**: it puts a delete marker on top, and the object
  reads as gone. While `Suspended` the marker is the `null` version, and destroys the one the key had, as a PUT does.
  **A DELETE with a `versionId` removes that version for good**, or that marker. If it was the current one, the one
  before it becomes current again: so deleting the marker brings a deleted object back
- Copying an old version onto its own key also brings it back, as the current version
- **Only the bucket's owner can delete a version by its id**, `null` included, also in a bucket without versioning,
  where `write` is enough for the same DELETE without the id. So an account with `write` can overwrite and delete, but
  destroy no version that has an id. Old versions can be read by whoever the owner granted `read`, but not through a
  policy or bucket ACL that makes the bucket public
- **An old version keeps its own ACL.** While ACLs are on and not ignored, an object uploaded `public-read` stays
  readable without a key, by its version id, after a private overwrite or a DELETE that keeps it (while `Suspended`
  these destroy the `null` version). To close it, give that version a private ACL
  (`put-object-acl --version-id <id> --acl private`) or delete it by its id
- A DELETE without a `versionId` but with a condition, `If-Match: *` too, over a delete marker is `412`: there is no
  object
- Versions take space until they are deleted, by hand or by a lifecycle rule (below). DeleteBucket needs every version
  and marker gone
- **A bucket created before this version of amoebas3 cannot keep versions**: turning it on is `400 InvalidRequest`.
  Create a new bucket and copy the objects
- A request that is under way when versioning is first set may still replace or delete an object as before. Let such
  requests finish before you rely on it. Likewise one under way when `Suspended` becomes `Enabled` may still replace the
  `null` version
- **Turn versioning on only when every gateway of the service, and every Aspen host, runs a version that knows it.** An
  older gateway would overwrite and delete as if there were none, and an older host cannot finish the splits of the tree
  that old versions are kept in
- A request to a bucket whose versioning was never set makes no more reads or writes than before. While `Enabled`, 32
  writers overwriting small objects managed about three quarters of what they did in such a bucket
- A version whose entry is damaged is listed as an empty object, and can be deleted by the id shown, but not in a bucket
  with [Object Lock](#object-lock). If that is the current one and shown as `null`, an older `null` version of the same
  key is neither listed nor found until it is deleted
- If a bucket's record no longer leads to its old versions, all that needs them is answered `500` and logged: reading or
  deleting versions by id, listing them, and every overwrite or DELETE that would keep the version before it. Nothing is
  said to be gone that is not. Current objects can still be read, listed and copied to another bucket, and new keys
  written. The bucket cannot be emptied then: once its objects are copied, an administrator removes it with
  `bucket-delete-damaged`

[async-s3-server's README](../async-s3-server/README.md#versioning) has the details: the headers, the rights and what
is refused.

### Object Lock

A bucket with Object Lock refuses to destroy a version until its retention has ended and its legal hold is lifted:
**no S3 request, whoever signs it, destroys a version that is locked against it.** Backup tools that want immutable
backups use it. It is turned on as the bucket is created, or later while its versioning is `Enabled`, and never off:

```
aws s3api create-bucket --endpoint-url http://localhost:9000 --bucket backups --object-lock-enabled-for-bucket
aws s3api put-object-lock-configuration --endpoint-url http://localhost:9000 --bucket backups \
  --object-lock-configuration \
  '{"ObjectLockEnabled": "Enabled", "Rule": {"DefaultRetention": {"Mode": "GOVERNANCE", "Days": 30}}}'
aws s3api put-object-retention --endpoint-url http://localhost:9000 --bucket backups --key db.dump \
  --retention '{"Mode": "COMPLIANCE", "RetainUntilDate": "2027-12-31T00:00:00Z"}' --bypass-governance-retention
aws s3api put-object-legal-hold --endpoint-url http://localhost:9000 --bucket backups --key db.dump \
  --legal-hold Status=ON
```

- **Governance** holds against all but those who may bypass it and ask to (`--bypass-governance-retention`).
  **Compliance** holds against everyone, the owner too, and can only be made longer. **A legal hold** holds until it is
  lifted, whatever the retention
- **Who may lock, lift and bypass.** The owner and an account with `write` may put a retention or a hold on any version
  of the bucket, and lengthen a retention. Only the owner may lift a hold, bypass governance, and set the bucket's
  Object Lock. So an account with `write` can make the owner keep data, and pay for it, for as long as it likes
- A new version gets the retention its write names, else the bucket's default, if there is one. The default never
  changes versions that exist. A copy gets no lock from its source
- Only the version is locked, not its key: an overwrite, or a DELETE without a `versionId`, puts a new version or a
  delete marker on top, as in any bucket that keeps versions. DELETE and DeleteObjects of a locked version are `403
  AccessDenied`
- To delete versions by their id stays the owner's alone. A backup tool that prunes its own old versions needs the
  owner's key, or leaves that to a lifecycle rule. Lifecycle runs pass over locked versions, governance included, and
  remove them in the first run after their lock ends
- **Every gateway of the service must run a version that knows Object Lock before a bucket gets it.** An older one knows
  no locks, and would destroy locked versions
- **Keep the gateways' clocks right.** Each judges a retention by its own, so one that is ahead ends it early
- It covers S3 only: administrators' commands (`bucket-delete-damaged`), a gateway whose clock is wrong, and whoever has
  access to Aspen are not held by it
- What cannot be read counts as locked. A damaged version is kept, bypass or not, and so is one whose retention, or part
  of whose entry, is not understood; a hold that is not understood can be lifted. So a bucket with such a version can
  neither be emptied nor deleted over S3, and there is no administrator's command for it yet. If the bucket's default
  retention is damaged, writes that name none are answered `500` until the owner sets the configuration again
- An object that was written before Object Lock was on, and whose headers, metadata and tags nearly fill its entry, may
  have no room for a lock: `400 InvalidRequest`. Write it anew, smaller, to lock it
- A request makes no more reads or writes for any of this

[async-s3-server's README](../async-s3-server/README.md#object-lock) has the details: the headers, how a retention may
be changed, the rights and what is refused.

### Tags and attributes

PUT, multipart uploads and CopyObject set an object's tags; GetObjectTagging, PutObjectTagging and DeleteObjectTagging
read, replace and remove them; GET and HEAD say how many there are to a caller who may read them. GetObjectAttributes
answers the size, ETag, checksum and parts of an object without its data.
[async-s3-server's README](../async-s3-server/README.md#tags-and-attributes) has the details: the limits, who may do
what, and what a policy may open to everyone. Here:

- The tags are in the object's index entry, so each copy has its own. A change of them leaves data, ETag, metadata,
  ACL and last-modified alone, and copies no data
- A GetObjectAttributes that asks for the parts makes the metadata reads of a GET of a part, and reads no data. GET,
  HEAD and listings make no more reads for any of this
- An object's headers, metadata and tags must fit its index entry, 12,800 bytes with the key and any inline data in a
  metadata pool of 16 KiB nodes, and a multipart upload's record 9,671 bytes. More is refused with `InvalidRequest`.
  S3's own limits on metadata and tags fit, but for several hundred tiny metadata headers together with ten full tags
  and about 4 KiB of inline data, fewer with a long key. About 1,000 such headers exceed the 16 KiB of headers the
  server takes: `431`

### Presigned URLs and virtual-hosted addressing

A key holder can sign a URL that lets someone without keys make one request until it expires, at most 7 days later.
Nothing needs configuring on the gateway. Only Signature Version 4 is accepted: boto3 signs URLs with SigV2 unless
given `Config(signature_version="s3v4")`. A URL grants what its key's account may do at the time it is used. Those of
a disabled or removed key stop working within `--credential-cache-ttl` (10 s by default).

Buckets can always be addressed by path (`s3.example.com/bucket/key`). To take them from the hostname too
(`bucket.s3.example.com/key`), give `serve` each such domain with `--base-domain`, which may be repeated:

```
./amoebas3 serve my-service gw-1 --port 9000 --base-domain s3.example.com
```

- DNS needs records for both `s3.example.com` and the wildcard `*.s3.example.com`, and the certificate for TLS, which is
  a proxy's job, must name both: the wildcard does not cover `s3.example.com` itself, which path-style requests and SDK
  endpoints use. In a certificate it covers one label, so use path-style over TLS for buckets with dots in their names
- A proxy in front must pass `Host` on unchanged, for presigned URLs too: it is signed, and may name the bucket
- Give the endpoint's own name. With only `--base-domain example.com`, the host `s3.example.com` is not the endpoint
  but the bucket `s3`. If both domains are wanted, give both

async-s3-server's README has the details: what a presigned URL covers, how headers moved into its query count (checksum
parameters are ignored), and how hostnames are matched.

### CORS

A browser lets a page of another origin use a bucket only if the bucket's CORS rules allow it. The bucket's owner sets
them, with any S3 client. For a page at `https://app.example.com` to upload and download through presigned URLs:

```
aws s3api put-bucket-cors --endpoint-url http://localhost:9000 --bucket photos --cors-configuration '{"CORSRules": [{
  "AllowedOrigins": ["https://app.example.com"], "AllowedMethods": ["GET", "PUT", "POST", "DELETE"],
  "AllowedHeaders": ["*"], "ExposeHeaders": ["ETag"]}]}'
```

`get-bucket-cors` and `delete-bucket-cors` read and remove them.
[async-s3-server's README](../async-s3-server/README.md#cors) has the details: the limits, what a rule gives and does
not give, preflights, the headers, and what browsers cache. Here:

- The rules are a setting of the bucket. Each bucket has a small settings object of its own in the metadata pool,
  allocated when the bucket is created and freed after it is deleted
- A change applies to every request that begins after it, on every gateway: nothing is cached
- A request with an `Origin` header to a bucket, a preflight too, costs up to two more settled reads: the bucket's
  record, then its settings object. A request without one costs none, and a preflight refused before storage is read
  (for a method that is missing or not one of the five, say) reads nothing. A preflight needs no key, so anyone can
  cause these reads
- A bucket that is missing and one without rules are answered alike, but one settled read answers for a missing bucket
  and two for one that exists, so timing can tell them apart without a key
- A metadata pool whose objects are too small for the rules refuses them with `InvalidRequest`
- If the settings object is damaged or lost, the bucket's writes and its deletion go on, and ordinary requests get no
  CORS headers. Rules that do not parse likewise cost ordinary responses their CORS headers, and fail GetBucketCors and
  preflights until PutBucketCors or DeleteBucketCors writes over them; a lost object fails every CORS call of the bucket

### Repack

A multipart object is made of its parts' own segments, so parts that are not a multiple of the segment size (8 MiB as a
rule) leave partly filled ones, and each takes a whole slot on an FSIF pool: 5 MiB parts (rclone's default) and 10 MiB
parts (s3fs's) waste 37.5% of an object's slots. The gateway that completes such an upload, or its caretaker, rewrites
the object into full segments in the background, once for all its copies, twice `--data-grace-period` (so 30 minutes by
default) after the upload. Clients see no change: ETag, checksums, part numbers and last-modified stay, and downloads in
progress go on. An object deleted or overwritten within one `--data-grace-period` of its upload, and not copied, is
freed before its rewrite is due. Two options of `serve`:

- `--repack-min-savings <percent>` (default 10): the least share of an object's slots that a rewrite must save. It is
  judged when the upload completes, so a change affects later uploads only. Set it to 100, which turns repack off, if
  the data pool has no fixed slots: there a partly filled segment takes only its own size, and a rewrite gains almost
  nothing
- `--repack-parallelism <n>` (default 2): how many objects the gateway rewrites at once. Each takes about 24 MiB of its
  memory

While an object is rewritten, and for a further `--data-grace-period`, its old and new data exist together: leave room
in the data pool for a second copy of what was uploaded recently. The last column of `gateway-list` is how many objects
wait to be rewritten, those being rewritten included. A gateway rewrites what is in its own list, and in that of a
gateway it looks after while that one is down. Without another gateway to do so, they wait, readable as uploaded, until
it returns.

### Lifecycle rules

A bucket's owner says over S3 which objects expire and which unfinished multipart uploads are given up, and the gateways
delete them. To expire what is under `logs/` after 30 days, and abort uploads left unfinished for 7:

```
aws s3api put-bucket-lifecycle-configuration --endpoint-url http://localhost:9000 --bucket photos \
  --lifecycle-configuration '{"Rules": [
    {"ID": "logs", "Status": "Enabled", "Filter": {"Prefix": "logs/"}, "Expiration": {"Days": 30}},
    {"ID": "uploads", "Status": "Enabled", "Filter": {},
     "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}}]}'
```

A put replaces all of the bucket's rules. `get-bucket-lifecycle-configuration` and `delete-bucket-lifecycle` read and
remove them. [async-s3-server's README](../async-s3-server/README.md#lifecycle-rules) has the details: the limits,
filters by tags and size, dates, the `x-amz-expiration` header, and what is refused. Here:

- Expired objects are deleted by a run, one a day for each bucket with rules, soon after midnight UTC, when objects fall
  due. New rules get a run of their own within about a quarter of an hour. Either comes later if the gateways are busy
  with other buckets' runs. Until its run reaches it, an expired object can still be read
- In a bucket whose versioning was never set a deletion is for good. In others an object that expires gets a delete
  marker, as from a DELETE without a `versionId`. While `Enabled` that destroys nothing. **While `Suspended` the marker
  is the `null` version, so an `Expiration` also destroys the key's `null` version for good**, whether that is the
  object that expires or an old version under one with an id. Of the rules, only `NoncurrentVersionExpiration` removes
  old versions that have an id, but none that is [locked](#object-lock); it takes an old `null` version too: a version
  goes `NoncurrentDays` after another took its place, if at least `NewerNoncurrentVersions` old ones, if given, are
  newer. A delete marker with no version left under it goes by `ExpiredObjectDeleteMarker`, or once it is as old as an
  `Expiration` says. While versioning is `Enabled`, a rule with only an `Expiration` thus frees no space: give it a
  `NoncurrentVersionExpiration` too
- An object overwritten, or whose tags changed, before its deletion commits is judged anew. Once a put or delete of the
  rules has been answered, nothing more is deleted by the old ones
- **Keep the gateways' clocks in step.** An object's age runs from the clock of the gateway that wrote it to that of the
  gateway that runs the rules: if the second is ahead of the first, the object is deleted early by as much
- Any gateway of the service may run a bucket's rules, one at a time. If the one that does dies, the run goes on where
  it stopped, in that gateway once it starts again or in its caretaker
- A run pauses while its gateway's cleanup is over a minute behind. The space of deleted objects is freed after
  `--data-grace-period`, as for any delete
- An object that cannot be deleted in five attempts is logged and left to the next run. So is the rest of a bucket whose
  run could not go on for 10 minutes
- A request to a bucket without rules makes no more reads than before. With rules, GET, HEAD, PUT, copy and
  CompleteMultipartUpload cost one more settled read if the gateway does not have the rules in memory
- If a bucket's record no longer leads to its old versions, a run leaves these, all delete markers, and the objects that
  it would make old versions, and logs that
- If the rules are damaged or lost, `get-bucket-lifecycle-configuration` fails, nothing expires, and answers go without
  `x-amz-expiration`, unless the gateway still has the rules in memory. Putting or deleting the rules mends that, unless
  the bucket's whole settings object is lost

**Give no bucket lifecycle rules before every gateway of the service runs a version that knows them.** An older one,
looking after a gateway that is down, could not run its lifecycle tasks, and of the tombstones that a run leaves, which
are purged many at a time, it would purge one and leave the others in the index.

Two options of `serve`:

- `--lifecycle-parallelism <n>` (default 2): the gateway begins no further run while this many are under way. With 0 it
  begins none, but still finishes those it had begun, and those of a gateway it looks after. If every gateway has 0,
  nothing expires
- `--lifecycle-day <duration>` (default 1 day, at least 1 s): how long a day of a rule lasts. **For tests only**: with
  less, objects are deleted far too soon, and `serve` logs a warning. It must be the same on every gateway of a service.
  Dates, and the `x-amz-expiration` header, do not go by it

## Native transactions

A Scala application on Aspen can put, copy, move and delete S3 objects in the same Aspen transaction as its own changes,
such as those of an aspen-sqlite database: all of it is stored, or none. The application runs a gateway of the service
in its own process, with or without the HTTP listener, and acts as the account of an access key, under the rules that
hold for HTTP requests:

```scala
s3.transact: tx =>
  given Transaction = tx
  for
    state   <- client.read(counter)
    results <- s3.prepare(
      Put("contracts", "42/signed.pdf", pdf),
      Move("drafts" -> "42.pdf", "archive" -> "42.pdf"))
  yield
    tx.overwrite(counter, state.revision, incremented(state.data))
    results.head
```

A put is of up to one segment (8 MiB at most), a transaction of up to 100 changes and 32 MiB for each Aspen store.
[The guide](docs/native-transactions.md) has the details: the changes, the failures and which of them to try again, and
what an application must take care of.

## Deploying: amoebas3's jar on the Aspen hosts

Part of amoebas3 runs inside the Aspen hosts: the trees that hold each bucket's index keep their roots in entries of
another tree, and the actions that finish their splits and joins execute on the hosts. A host that cannot load
amoebas3's types cannot run those actions, so every host of the system amoebas3 uses must load amoebas3's jar:

1. Put amoebas3's jar, with the jars of its dependencies that Aspen does not bring (async-s3-server's), or one fat
   jar, in a version directory under the host's directory: `<host-directory>/jars/<version>/`
2. Start the host with `aspen host --load-jars=<version> <host-directory>`

`<version>` may be a symlink such as `latest`, so a startup script can stay fixed while the link is repointed to the
version loaded on the next start. The host finds amoebas3's types through `ServiceLoader` (`AmoebaS3TypeProvider`).

## Validation on real hosts

`sbt test` runs everything on Aspen's in-memory system. These scripts run amoebas3 on three real Aspen hosts on this
machine; they need an Aspen checkout at `../aspen` (`ASPEN_DIR`) and async-s3-server at `../async-s3-server`
(`ASYNC_S3_DIR`), whose s3-tests runner, pass lists and client smoke scripts they use.

```
scripts/cluster.sh up --key my-id:my-secret   # three hosts, metadata and FSIF data pools, service and gateway, an
                                              # account named after each key id, which must be a valid account name;
                                              # prints S3_ENDPOINT=...; --segment-count N sets the FSIF pool's
                                              # slots per store (default 65536: one segment each)
scripts/cluster.sh status
scripts/cluster.sh gateway-start second       # one more gateway of the service; prints its S3_ENDPOINT
scripts/cluster.sh gateway-kill second        # kills it with -9; gateway-start starts it again
scripts/cluster.sh down                       # kills the gateways and the hosts; the next "up" wipes target/cluster
scripts/s3-tests.sh                           # ceph's s3-tests on a fresh cluster (pytest arguments, e.g. -k, pass on)
scripts/smoke.sh rclone                       # one client's smoke test on a fresh cluster
scripts/smoke.sh delta                        # or an application's: duckdb, pyarrow, delta, iceberg, spark, loki,
                                              # thanos
scripts/accounts.sh                           # two accounts, and grants between them (needs uv)
scripts/repack.sh                             # an object rewritten into full segments while it is read (needs uv)
scripts/takeover.sh                           # a gateway killed amid its work, which another finishes; its return,
                                              # and its removal (needs uv)
scripts/lifecycle.sh                          # 10,020 objects expire though the gateway deleting them is killed,
                                              # and others stay (needs uv)
scripts/versioning.sh                         # every version kept that nobody deleted, though a gateway is killed amid
                                              # writes and deletes of a few keys (needs uv)
scripts/object-lock.sh                        # no locked version lost, and no other kept, though a gateway is killed
                                              # amid writes, locks and deletes of a few keys (needs uv)
scripts/native.sh                             # an application's SQL rows and S3 objects change together, though it is
                                              # killed 8 times (needs uv, and aspen-sqlite published locally)
scripts/bench.sh rising-keys --duration 5s    # the collision benchmarks (amoebas3 bench) on a fresh cluster
```

`scripts/s3-tests.sh` passes when every test of the library's pass lists (Phases 1, 2 and 3) passes, except those
listed in `scripts/s3-tests/exceptions.txt`: known gaps of amoebas3 on real hosts, each with its reason. A day of a
lifecycle rule lasts 10 s in that run.

## Pool configuration

Object data is stored in segments of up to 8 MiB (Aspen's per-object cap, or less if the data pool's IDA allows
less). On an erasure-coded pool with fixed-size slots (FSIF), each segment takes one slot on each store: configure such
pools with slots sized for the share of an 8 MiB object, since slots larger than that leave part of each one empty for
every segment.
