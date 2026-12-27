#!/usr/bin/env bash
#
# Checks accounts and grants on three real Aspen hosts through a real client (boto3): brings up scripts/cluster.sh with
# two keys, each of an account of its own, and makes calls as both while an administrator's commands change what the
# second may do in the first's bucket. Takes the cluster down on exit however it ends.
#
# Exits 0 only if
# - without a grant every call of the second account on the bucket is refused, and changes nothing
# - "grant ... read" allows GET, HEAD and listing, and refuses every write
# - "grant ... write" allows PUT, a multipart upload, its abort, a copy into the bucket and DELETE, and refuses GET,
#   listing and copies from the bucket
# - "grant ... read-write" allows copies from the bucket and into it, by CopyObject and UploadPartCopy
# - "revoke" refuses the very next GET
# - "account-remove" of the first account is refused while it owns the bucket, and leaves it working; once the bucket is
#   gone it works, and the account's key stops working within the gateway's credential cache time
# Exits 77 when boto3 is not available (through uv, as async-s3-server's boto3 smoke test runs it).
#
#   scripts/accounts.sh
#
# Environment: ASYNC_S3_DIR (default ../async-s3-server), and those of scripts/cluster.sh.
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
async_s3_dir=$(cd "${ASYNC_S3_DIR:-$repo_root/../async-s3-server}" && pwd)
source "$async_s3_dir/scripts/lib/keys.sh"

python=(uv run --no-project --quiet --with boto3 python -I)
if ! command -v uv > /dev/null || ! "${python[@]}" -c 'import boto3'; then
  echo "SKIP accounts: needs uv and boto3" >&2
  exit 77
fi

cluster_dir=${AMOEBAS3_CLUSTER_DIR:-$repo_root/target/cluster}
[[ $cluster_dir == /* ]] || cluster_dir="$PWD/$cluster_dir"

trap '"$repo_root/scripts/cluster.sh" down' EXIT
up=$("$repo_root/scripts/cluster.sh" up --key "$S3TESTS_MAIN_KEY:$S3TESTS_MAIN_SECRET" \
  --key "$S3TESTS_ALT_KEY:$S3TESTS_ALT_SECRET")
endpoint=$(sed -n 's/^S3_ENDPOINT=//p' <<< "$up")

# A profile named in the environment would be looked for in the empty files, and fail the client
unset AWS_PROFILE AWS_DEFAULT_PROFILE
status=0
# cluster.sh names each account after its key id
FIRST_KEY="$S3TESTS_MAIN_KEY" FIRST_SECRET="$S3TESTS_MAIN_SECRET" \
  SECOND_KEY="$S3TESTS_ALT_KEY" SECOND_SECRET="$S3TESTS_ALT_SECRET" \
  AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null \
  "${python[@]}" - "$endpoint" "$cluster_dir" "$repo_root/amoebas3" <<'PYTHON' || status=$?
import os
import subprocess
import sys
import time
from datetime import datetime

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

endpoint, cluster_dir, amoebas3 = sys.argv[1:4]
FIRST, SECOND = os.environ["FIRST_KEY"], os.environ["SECOND_KEY"]
BUCKET, OTHERS = "accounts-first", "accounts-second"
MIB = 1024 * 1024
# How long a removed key may go on working: the gateway's --credential-cache-ttl (10 s by default), and some slack
KEY_PATIENCE = 30


def client(key, secret):
    return boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id=key,
                        aws_secret_access_key=secret, config=Config(s3={"addressing_style": "path"}))


first = client(FIRST, os.environ["FIRST_SECRET"])
second = client(SECOND, os.environ["SECOND_SECRET"])


def say(message):
    print(f"[accounts {datetime.now():%H:%M:%S}] {message}", flush=True)


def check(condition, message):
    if not condition:
        sys.exit(f"FAIL accounts: {message}")


def admin(command, *args, fails=False):
    """Runs a command of ./amoebas3 on the service, and answers what it printed. `fails`: it must exit non-zero."""
    config = os.path.join(cluster_dir, "aspen-client-config.yaml")
    ran = subprocess.run([amoebas3, command, "--config", config, "validation", *args],
                         stdin=subprocess.DEVNULL, capture_output=True, text=True)
    output = ran.stdout + ran.stderr
    check((ran.returncode != 0) == fails, f"{command} {' '.join(args)} exited {ran.returncode}: {output}")
    say(f"{command} {' '.join(args)}: exit {ran.returncode}")
    return output


def error_of(call):
    """The status and the code of the error `call` fails with; None if it succeeds."""
    try:
        call()
        return None
    except ClientError as e:
        return e.response["ResponseMetadata"]["HTTPStatusCode"], e.response["Error"]["Code"]


def refused(when, calls):
    for name, call in calls.items():
        error = error_of(call)
        # The answer to a HEAD has no body, so no code
        check(error in [(403, "AccessDenied")] + [(403, "403")] * name.startswith("Head"),
              f"{when}, {name} answered {error or 'success'}, not AccessDenied")
    say(f"{when}: refused {', '.join(calls)}")


def content(s3, bucket, key):
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def keys(s3, bucket):
    return [o["Key"] for o in s3.list_objects_v2(Bucket=bucket).get("Contents", [])]


def upload(s3, bucket, key, data):
    """A multipart upload of two parts, the first of 5 MiB."""
    at = {"Bucket": bucket, "Key": key}
    at["UploadId"] = s3.create_multipart_upload(**at)["UploadId"]
    parts = [{"PartNumber": n, "ETag": s3.upload_part(**at, PartNumber=n, Body=body)["ETag"]}
             for n, body in [(1, data[:5 * MIB]), (2, data[5 * MIB:])]]
    check(len(s3.list_parts(**at)["Parts"]) == 2, "ListParts does not show the two parts")
    s3.complete_multipart_upload(**at, MultipartUpload={"Parts": parts})


def delete_objects(s3, bucket, key):
    """DeleteObjects of one key, whose own error, if any, fails the call as that of a single request would."""
    result = s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": key}]})
    for error in result.get("Errors", []):
        raise ClientError({"Error": error, "ResponseMetadata": {"HTTPStatusCode": 403}}, "DeleteObjects")


small, large = os.urandom(1000), os.urandom(6 * MIB)
first.create_bucket(Bucket=BUCKET)
second.create_bucket(Bucket=OTHERS)
first.put_object(Bucket=BUCKET, Key="small", Body=small, Tagging="kept=1")
upload(first, BUCKET, "large", large)
open_upload = {"Bucket": BUCKET, "Key": "open"}
open_upload["UploadId"] = first.create_multipart_upload(**open_upload)["UploadId"]
part = {"PartNumber": 1, "ETag": first.upload_part(**open_upload, PartNumber=1, Body=small)["ETag"]}
second.put_object(Bucket=OTHERS, Key="mine", Body=small)
own_upload = {"Bucket": OTHERS, "Key": "own-upload"}
own_upload["UploadId"] = second.create_multipart_upload(**own_upload)["UploadId"]
at = {"Bucket": BUCKET, "Key": "small"}
source, mine = {"Bucket": BUCKET, "Key": "small"}, {"Bucket": OTHERS, "Key": "mine"}

reads = {
    "GetObject": lambda: second.get_object(**at),
    "HeadObject": lambda: second.head_object(**at),
    "GetObjectTagging": lambda: second.get_object_tagging(**at),
    "GetObjectAttributes": lambda: second.get_object_attributes(**at, ObjectAttributes=["ETag", "ObjectSize"]),
    "HeadBucket": lambda: second.head_bucket(Bucket=BUCKET),
    "ListObjects": lambda: second.list_objects(Bucket=BUCKET),
    "ListObjectsV2": lambda: second.list_objects_v2(Bucket=BUCKET),
    "CopyObject from it": lambda: second.copy_object(Bucket=OTHERS, Key="taken", CopySource=source),
    "UploadPartCopy from it": lambda: second.upload_part_copy(**own_upload, PartNumber=1, CopySource=source),
}
either = {
    "ListMultipartUploads": lambda: second.list_multipart_uploads(Bucket=BUCKET),
    "GetBucketLocation": lambda: second.get_bucket_location(Bucket=BUCKET),
    "GetBucketVersioning": lambda: second.get_bucket_versioning(Bucket=BUCKET),
}
writes = {
    "PutObject": lambda: second.put_object(**at, Body=b"theirs"),
    "CopyObject into it": lambda: second.copy_object(**at, CopySource=mine),
    "CreateMultipartUpload": lambda: second.create_multipart_upload(**at),
    "UploadPart": lambda: second.upload_part(**open_upload, PartNumber=1, Body=b"theirs"),
    "UploadPartCopy into it": lambda: second.upload_part_copy(**open_upload, PartNumber=1, CopySource=mine),
    "ListParts": lambda: second.list_parts(**open_upload),
    "CompleteMultipartUpload": lambda: second.complete_multipart_upload(
        **open_upload, MultipartUpload={"Parts": [part]}),
    "AbortMultipartUpload": lambda: second.abort_multipart_upload(**open_upload),
    "PutObjectTagging": lambda: second.put_object_tagging(
        **at, Tagging={"TagSet": [{"Key": "theirs", "Value": "1"}]}),
    "DeleteObjectTagging": lambda: second.delete_object_tagging(**at),
    "DeleteObject": lambda: second.delete_object(**at),
    "DeleteObjects": lambda: delete_objects(second, BUCKET, "small"),
}
owners = {
    "GetBucketAcl": lambda: second.get_bucket_acl(Bucket=BUCKET),
    "PutBucketAcl": lambda: second.put_bucket_acl(Bucket=BUCKET, ACL="private"),
    "GetObjectAcl": lambda: second.get_object_acl(**at),
    "PutObjectAcl": lambda: second.put_object_acl(**at, ACL="private"),
    "DeleteBucket": lambda: second.delete_bucket(Bucket=BUCKET),
}


def check_unchanged(when):
    check(keys(first, BUCKET) == ["large", "small"] and content(first, BUCKET, "small") == small,
          f"{when}, a refused call changed the bucket's objects")
    check(first.get_object_tagging(**at)["TagSet"] == [{"Key": "kept", "Value": "1"}],
          f"{when}, a refused call changed the object's tags")
    check([(p["PartNumber"], p["ETag"]) for p in first.list_parts(**open_upload)["Parts"]] == [(1, part["ETag"])],
          f"{when}, a refused call changed the upload in progress")
    check(keys(second, OTHERS) == ["mine"] and not second.list_parts(**own_upload).get("Parts"),
          f"{when}, a refused copy wrote its target")


refused("without a grant", reads | either | writes | owners)
refused("without a grant", {"GetObject of a key that is not there": lambda: second.get_object(Bucket=BUCKET, Key="no")})
check_unchanged("without a grant")
check([b["Name"] for b in second.list_buckets()["Buckets"]] == [OTHERS], "ListBuckets shows another account's bucket")

admin("grant", BUCKET, SECOND, "read")
check(content(second, BUCKET, "small") == small and content(second, BUCKET, "large") == large, "GET has other content")
check(keys(second, BUCKET) == ["large", "small"], "the listing is not the bucket's")
for name, call in (reads | either).items():
    if not name.endswith("from it"):
        check(error_of(call) is None, f"granted read, {name} answered {error_of(call)}")
refused("granted read", writes | owners)
check_unchanged("granted read")

admin("grant", BUCKET, SECOND, "write")
second.put_object(Bucket=BUCKET, Key="put", Body=small)
upload(second, BUCKET, "uploaded", large)
for name, call in either.items():
    check(error_of(call) is None, f"granted write, {name} answered {error_of(call)}")
check(content(first, BUCKET, "put") == small and content(first, BUCKET, "uploaded") == large,
      "the bucket's owner does not read what the second account wrote")
refused("granted write", reads | owners | {
    "GetObject of its own object": lambda: second.get_object(Bucket=BUCKET, Key="put"),
    "PutObject with If-Match": lambda: second.put_object(Bucket=BUCKET, Key="put", Body=small, IfMatch="no"),
    "DeleteObject with If-Match": lambda: second.delete_object(Bucket=BUCKET, Key="put", IfMatch="no")})
check(error_of(lambda: second.put_object(Bucket=BUCKET, Key="put", Body=small, IfNoneMatch="*"))
      == (412, "PreconditionFailed"), "granted write, a PUT with If-None-Match over an object did not fail with 412")
aborted = {"Bucket": BUCKET, "Key": "aborted"}
aborted["UploadId"] = second.create_multipart_upload(**aborted)["UploadId"]
second.upload_part(**aborted, PartNumber=1, Body=small)
second.abort_multipart_upload(**aborted)
check([u["Key"] for u in second.list_multipart_uploads(Bucket=BUCKET)["Uploads"]] == ["open"],
      "the upload the second account aborted is still there")
second.copy_object(Bucket=BUCKET, Key="copied", CopySource=mine)
check(content(first, BUCKET, "copied") == small, "the second account's copy into the bucket has other content")
say("granted write: put, uploaded, aborted an upload and copied into the bucket")
second.delete_object(Bucket=BUCKET, Key="put")
second.delete_object(Bucket=BUCKET, Key="copied")
delete_objects(second, BUCKET, "uploaded")
check_unchanged("granted write")

admin("grant", BUCKET, SECOND, "read-write")
check(error_of(lambda: second.put_object(Bucket=BUCKET, Key="small", Body=b"other", IfMatch="no"))
      == (412, "PreconditionFailed"), "granted read-write, a PUT with another ETag in If-Match did not fail with 412")
for key, data in [("small", small), ("large", large)]:
    second.copy_object(Bucket=OTHERS, Key=key, CopySource={"Bucket": BUCKET, "Key": key})
    second.copy_object(Bucket=BUCKET, Key=f"{key}-back", CopySource={"Bucket": OTHERS, "Key": key})
    check(content(second, OTHERS, key) == data and content(first, BUCKET, f"{key}-back") == data,
          f"a copy of {key} has other content")
for target, origin in [(OTHERS, BUCKET), (BUCKET, OTHERS)]:
    to = {"Bucket": target, "Key": "part-copy"}
    to["UploadId"] = second.create_multipart_upload(**to)["UploadId"]
    copied = second.upload_part_copy(**to, PartNumber=1, CopySource={"Bucket": origin, "Key": "large"})
    second.complete_multipart_upload(**to, MultipartUpload={"Parts": [
        {"PartNumber": 1, "ETag": copied["CopyPartResult"]["ETag"]}]})
    check(content(second, target, "part-copy") == large, f"a part copied into {target} has other content")
refused("granted read-write", owners)
say("granted read-write: copied both ways, by CopyObject and UploadPartCopy")

listed = admin("grant-list", BUCKET).splitlines()
check(f"{FIRST} owner" in listed and f"{SECOND} read-write" in listed, f"grant-list shows {listed}")
check(content(second, BUCKET, "small") == small, "the last GET before the revocation has other content")
admin("revoke", BUCKET, SECOND)
refused("revoked, the very next call", {"GetObject": reads["GetObject"]})
refused("revoked", reads | either | writes | owners)

output = admin("account-remove", FIRST, fails=True)
check(BUCKET in output, f"account-remove does not name the bucket: {output}")
# The account is live again, with its key and its bucket
first.put_object(Bucket=BUCKET, Key="after", Body=small)
check(f"{FIRST} {FIRST} enabled" in admin("key-list").splitlines(), "key-list lacks the first account's key")

for key in keys(first, BUCKET):
    first.delete_object(Bucket=BUCKET, Key=key)
first.delete_bucket(Bucket=BUCKET)
admin("account-remove", FIRST)
removed = time.time()
check(all(line.split()[0] != FIRST for line in admin("account-list").splitlines() if line), "account-list still has it")
check(all(line.split()[0] != FIRST for line in admin("key-list").splitlines() if line), "key-list still has its key")
while (error := error_of(first.list_buckets)) is None:
    check(time.time() < removed + KEY_PATIENCE, "the removed account's key still works")
    time.sleep(0.5)
check(error == (403, "InvalidAccessKeyId"), f"the removed account's key is answered {error}")
say(f"the removed account's key answered InvalidAccessKeyId within {time.time() - removed:.0f} s")
check(content(second, OTHERS, "large") == large, "the second account's copy went with the first account's bucket")
print("PASS accounts")
PYTHON
exit $status
