#!/usr/bin/env bash
#
# Checks on three real Aspen hosts that a multipart object which wastes slots is rewritten into full segments (repack)
# without its clients noticing: brings up scripts/cluster.sh with a grace period of 20 s, uploads 200 MiB in 5 MiB parts
# (40 segments, where 25 are enough), copies the object, and reads both without a pause, comparing their SHA-256, until
# the rewrite is over and the tree it replaced is freed. One more GET of the whole object begins before the rewrite and
# reads slowly until the old tree is freed, then reads the rest. Then deletes both. Takes the cluster down on exit
# however it ends.
#
# Exits 0 only if the gateway's output says that 40 segments became 25 and then that the replaced tree was freed,
# gateway-list counted the waiting rewrite and none at the end, every read matched, both objects were read in each phase
# (before the rewrite, during it, after its switch, once the old tree was freed), the slow GET matched too, made without
# a retry and with more bytes unread when the old tree was freed than buffers can hold, and both are gone (404) once
# deleted.
# Prints how long after its due time the rewrite was over. Exits 77 when boto3 is not available (through uv, as
# async-s3-server's boto3 smoke test runs it).
#
#   scripts/repack.sh
#
# Environment: ASYNC_S3_DIR (default ../async-s3-server), and those of scripts/cluster.sh but AMOEBAS3_SERVE_ARGS, which
# this script sets.
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
async_s3_dir=$(cd "${ASYNC_S3_DIR:-$repo_root/../async-s3-server}" && pwd)
source "$async_s3_dir/scripts/lib/keys.sh"

python=(uv run --no-project --quiet --with boto3 python -I)
if ! command -v uv > /dev/null || ! "${python[@]}" -c 'import boto3'; then
  echo "SKIP repack: needs uv and boto3" >&2
  exit 77
fi

cluster_dir=${AMOEBAS3_CLUSTER_DIR:-$repo_root/target/cluster}
[[ $cluster_dir == /* ]] || cluster_dir="$PWD/$cluster_dir"
grace=20

trap '"$repo_root/scripts/cluster.sh" down' EXIT
up=$(AMOEBAS3_SERVE_ARGS="--data-grace-period ${grace}s" \
  "$repo_root/scripts/cluster.sh" up --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY")
endpoint=$(sed -n 's/^S3_ENDPOINT=//p' <<< "$up")

# A profile named in the environment would be looked for in the empty files, and fail the client
unset AWS_PROFILE AWS_DEFAULT_PROFILE
status=0
AWS_ACCESS_KEY_ID="$SMOKE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$SMOKE_SECRET_KEY" \
  AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null \
  "${python[@]}" - "$endpoint" "$cluster_dir" "$repo_root/amoebas3" "$grace" <<'PYTHON' || status=$?
import hashlib
import http.client
import os
import re
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime
from urllib.parse import urlsplit

import boto3
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.exceptions import ClientError

endpoint, cluster_dir, amoebas3, grace = sys.argv[1:4] + [int(sys.argv[4])]
MIB = 1024 * 1024
PART = 5 * MIB
PARTS = 40
BUCKET = "repack"
KEYS = ["object", "copy"]
# How long the rewrite may take from its due time, and the freeing of the old tree from its own
PATIENCE = 300
# The slow GET: a chunk a second, through a small receive buffer, so the server sees progress well within its write
# timeout (60 s) and sends little ahead of what was read
SLOW_CHUNK = 256 * 1024
SLOW_BUFFER = 256 * 1024
# What may be on its way to the client at most, generously: socket buffers of a few MiB, and segments read ahead
IN_FLIGHT = 64 * MIB

s3 = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1")
# Of the reads: without retries, which would hide a failed one
reading = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1",
                       config=Config(retries={"total_max_attempts": 1}))


def say(message):
    print(f"[repack {datetime.now():%H:%M:%S}] {message}", flush=True)


def check(condition, message):
    if not condition:
        sys.exit(f"FAIL repack: {message}")


def logged(pattern):
    """The time and the match of the first line of the gateway's output with `pattern`; None if there is none."""
    with open(os.path.join(cluster_dir, "gateway.out"), errors="replace") as out:
        for line in out:
            found = re.search(pattern, line)
            if found:
                stamp = re.search(r"\d{4}\.\d\d\.\d\d \d\d:\d\d:\d\d:\d{3}", line)
                check(stamp, f"no time in the log line {line!r}")
                return datetime.strptime(stamp.group() + "000", "%Y.%m.%d %H:%M:%S:%f").timestamp(), found
    return None


def waiting_rewrites():
    """The last column of gateway-list, which has one line: this cluster has one gateway."""
    config = os.path.join(cluster_dir, "aspen-client-config.yaml")
    listed = subprocess.run([amoebas3, "gateway-list", "--config", config, "validation"],
                            stdin=subprocess.DEVNULL, capture_output=True, text=True)
    check(listed.returncode == 0, f"gateway-list exited {listed.returncode}: {listed.stdout}{listed.stderr}")
    line = next((line for line in listed.stdout.splitlines() if line.startswith("validation ")), None)
    check(line, f"gateway-list does not show the gateway: {listed.stdout}{listed.stderr}")
    say(f"gateway-list: {line}")
    return int(line.split()[-1])


content = os.urandom(PARTS * PART)
expected = hashlib.sha256(content).hexdigest()
s3.create_bucket(Bucket=BUCKET)
upload = s3.create_multipart_upload(Bucket=BUCKET, Key="object")["UploadId"]
parts = [
    {"PartNumber": n + 1, "ETag": s3.upload_part(Bucket=BUCKET, Key="object", UploadId=upload, PartNumber=n + 1,
                                                 Body=content[n * PART:(n + 1) * PART])["ETag"]}
    for n in range(PARTS)
]
# The entry falls due two grace periods after a moment within this call
wait = 2 * grace
sent = time.time()
s3.complete_multipart_upload(Bucket=BUCKET, Key="object", UploadId=upload, MultipartUpload={"Parts": parts})
answered = time.time()
s3.copy_object(Bucket=BUCKET, Key="copy", CopySource={"Bucket": BUCKET, "Key": "object"})
say(f"uploaded {len(content) // MIB} MiB in {PARTS} parts, and copied the object")

reads = []  # (key, start, end) of every read that matched
failures = []
enough = threading.Event()


def read_on(key):
    """Reads the object whole, again and again. The last read starts after `enough` is set."""
    last = False
    while not last and not failures:
        last = enough.is_set()
        start = time.time()
        try:
            digest = hashlib.sha256()
            for chunk in reading.get_object(Bucket=BUCKET, Key=key)["Body"].iter_chunks(MIB):
                digest.update(chunk)
            if digest.hexdigest() != expected:
                failures.append(f"{key}, read from {datetime.fromtimestamp(start)} on, has other content")
            else:
                reads.append((key, start, time.time()))
        except Exception as e:
            failures.append(f"the read of {key} begun at {datetime.fromtimestamp(start)} failed: {e!r}")


class SmallBuffer(http.client.HTTPConnection):
    """A connection with a small receive buffer, which must be set before it connects."""

    def connect(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, SLOW_BUFFER)
        self.sock.settimeout(self.timeout)
        self.sock.connect((self.host, self.port))


old_tree_freed = threading.Event()
slow = {}  # "first": when its first bytes were read; "unread": how many bytes were unread once the old tree was freed


def read_slowly():
    """One GET of "object", never retried: slow until `old_tree_freed` is set, then as fast as it goes."""
    try:
        request = AWSRequest("GET", f"{endpoint}/{BUCKET}/object")
        S3SigV4Auth(boto3.Session().get_credentials(), "s3", "us-east-1").add_auth(request)
        url = urlsplit(request.url)
        connection = SmallBuffer(url.hostname, url.port, timeout=60)
        connection.request("GET", url.path, headers=dict(request.headers))
        response = connection.getresponse()
        if response.status != 200:
            failures.append(f"the slow GET answered {response.status}: {response.read(1000)!r}")
            return
        digest = hashlib.sha256()
        got = 0
        while True:
            if "unread" not in slow and old_tree_freed.is_set():
                slow["unread"] = len(content) - got
            chunk = response.read(MIB if "unread" in slow else SLOW_CHUNK)
            if not chunk:
                break
            slow.setdefault("first", time.time())
            digest.update(chunk)
            got += len(chunk)
            if "unread" not in slow:
                old_tree_freed.wait(1)
        if "unread" not in slow:
            failures.append(f"the slow GET ended after {got} bytes, before the old tree was freed")
        elif got != len(content) or digest.hexdigest() != expected:
            failures.append(f"the slow GET read {got} of {len(content)} bytes, or other content")
    except Exception as e:
        failures.append(f"the slow GET failed: {e!r}")


def wait_logged(pattern, deadline):
    while True:
        found = logged(pattern)
        if found:
            say(f"gateway: {found[1].group()}")
            return found
        check(not failures, "; ".join(failures))
        check(time.time() < deadline, f"the gateway did not log {pattern!r} in time")
        time.sleep(0.2)


readers = [threading.Thread(target=read_on, args=(key,), daemon=True) for key in KEYS]
slow_reader = threading.Thread(target=read_slowly, daemon=True)
for reader in readers + [slow_reader]:
    reader.start()
check(waiting_rewrites() == 1, "gateway-list does not count the waiting rewrite")

rewritten, line = wait_logged(r"Rewrote root object (\S+): (\d+) segments into (\d+)", answered + wait + PATIENCE)
check(line.group(2, 3) == ("40", "25"), f"not 40 segments into 25: {line.group()}")
freed, _ = wait_logged(rf"Freed the tree replaced in root object {re.escape(line.group(1))}",
                       rewritten + grace + PATIENCE)
check(rewritten < freed, "the replaced tree was freed before the rewrite was over")
old_tree_freed.set()
enough.set()
for reader in readers + [slow_reader]:
    reader.join()
check(not failures, "; ".join(failures))
check(slow["first"] < rewritten, "the slow GET began only after the switch")
check(slow["unread"] > IN_FLIGHT, f"the slow GET had only {slow['unread']} bytes unread when the old tree was freed")
say(f"the slow GET, begun {rewritten - slow['first']:.0f} s before the switch, had {slow['unread'] / MIB:.1f} of "
    f"{len(content) // MIB} MiB unread when the old tree was freed, and matched")
check(waiting_rewrites() == 0, "gateway-list still counts a waiting rewrite")

phases = {
    "before the rewrite": lambda start, end: end < sent + wait,
    "during the rewrite": lambda start, end: start < rewritten and end > answered + wait,
    "after the switch": lambda start, end: start > rewritten and end < freed,
    "once the old tree was freed": lambda start, end: start > freed,
}
for phase, within in phases.items():
    counts = {key: sum(1 for k, start, end in reads if k == key and within(start, end)) for key in KEYS}
    say(f"matching reads {phase}: " + ", ".join(f"{n} of {key}" for key, n in counts.items()))
    check(all(counts.values()), f"an object was not read {phase}")

for key in KEYS:
    s3.delete_object(Bucket=BUCKET, Key=key)
for key in KEYS:
    try:
        s3.get_object(Bucket=BUCKET, Key=key)
    except ClientError as e:
        status = e.response["ResponseMetadata"]["HTTPStatusCode"]
        check(status == 404, f"a read of the deleted {key} answered {status}")
    else:
        check(False, f"the deleted {key} can still be read")
say("both objects deleted: reads answer 404")

# The due time is known to within the Complete's own duration
say(f"the rewrite was over {rewritten - answered - wait:.1f} to {rewritten - sent - wait:.1f} s after its due time")
print("PASS repack")
PYTHON
exit $status
