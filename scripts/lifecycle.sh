#!/usr/bin/env bash
#
# Checks on three real Aspen hosts that a bucket's lifecycle rules delete what they name and nothing else, also when the
# gateway that runs them is killed: brings up scripts/cluster.sh with a day of 60 s, starts a gateway "second" beside
# its gateway "validation", and writes 10,000 objects of 1 KiB and 20 of 5 MiB under "expire/", 100 under "keep/", and
# an unfinished upload under each. Once all of it is over a day old it sets a rule of one day for "expire/", objects and
# uploads, and as soon as the first object is gone it kills, with -9, the gateway whose output says that it claimed the
# run. Takes the cluster down on exit however it ends.
#
# Exits 0 only if
# - the kill came in time: objects were left under "expire/"
# - within 10 minutes of the rule "expire/" lists empty and its upload is gone, the other gateway's output says that it
#   ended the run it took over, and both gateways' queues are at 0
# - then the 100 objects under "keep/" read back the same, and the upload there still has its part
# Prints the objects deleted a second by the run that was taken over, and in how many seconds the queues drained. Exits
# 77 when boto3 is not available (through uv, as async-s3-server's boto3 smoke test runs it).
#
#   scripts/lifecycle.sh
#
# Environment: ASYNC_S3_DIR (default ../async-s3-server), and those of scripts/cluster.sh but AMOEBAS3_SERVE_ARGS, which
# this script sets.
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
async_s3_dir=$(cd "${ASYNC_S3_DIR:-$repo_root/../async-s3-server}" && pwd)
source "$async_s3_dir/scripts/lib/keys.sh"

python=(uv run --no-project --quiet --with boto3 python -I)
if ! command -v uv > /dev/null || ! "${python[@]}" -c 'import boto3'; then
  echo "SKIP lifecycle: needs uv and boto3" >&2
  exit 77
fi

cluster_dir=${AMOEBAS3_CLUSTER_DIR:-$repo_root/target/cluster}
[[ $cluster_dir == /* ]] || cluster_dir="$PWD/$cluster_dir"
day=60
# Of both gateways: gateway-start reads it too
export AMOEBAS3_SERVE_ARGS="--lifecycle-day ${day}s --take-over-after 15s --data-grace-period 20s"

# As in scripts/takeover.sh: each step runs in the background and is waited for, so that a signal is acted on at once,
# and the step is stopped before the cluster is taken down
child_pid=
cleanup() {
  if [[ -n $child_pid ]] && kill -0 "$child_pid" 2> /dev/null; then
    kill "$child_pid" 2> /dev/null || true
    wait "$child_pid" 2> /dev/null || true
  fi
  "$repo_root/scripts/cluster.sh" down
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"$repo_root/scripts/cluster.sh" up --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY" > /dev/null &
child_pid=$!
wait "$child_pid"
child_pid=

# A profile named in the environment would be looked for in the empty files, and fail the client
unset AWS_PROFILE AWS_DEFAULT_PROFILE
status=0
AWS_ACCESS_KEY_ID="$SMOKE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$SMOKE_SECRET_KEY" \
  AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null \
  "${python[@]}" - "$(cat "$cluster_dir/endpoint")" "$cluster_dir" "$repo_root" "$day" <<'PYTHON' &
import math
import os
import random
import re
import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

endpoint, cluster_dir, repo_root, day = sys.argv[1:4] + [int(sys.argv[4])]
KIB = 1024
MIB = 1024 * KIB
BUCKET = "lifecycle"
SMALL = 10_000
LARGE = 20
KEPT = 100
# How long everything may take from the answer to the put of the rule
PATIENCE = 600

# A signal ends the script by an exception, so that a command it runs is stopped first
signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))


def client(url):
    return boto3.client("s3", endpoint_url=url, region_name="us-east-1", config=Config(max_pool_connections=32))


def say(message):
    print(f"[lifecycle {datetime.now():%H:%M:%S}] {message}", flush=True)


def check(condition, message):
    if not condition:
        sys.exit(f"FAIL lifecycle: {message}")


def cluster(*args):
    """Runs scripts/cluster.sh, which must succeed; its standard output."""
    ran = subprocess.run([os.path.join(repo_root, "scripts", "cluster.sh"), *args], stdin=subprocess.DEVNULL,
                         stdout=subprocess.PIPE, text=True)
    check(ran.returncode == 0, f"cluster.sh {' '.join(args)} exited {ran.returncode}")
    return ran.stdout


class Row:
    """A gateway's line of gateway-list."""

    def __init__(self, line):
        self.line = line
        self.name, self.id, self.age, self.caretaker, queue, waiting = line.split()
        self.queue, self.waiting = int(queue), int(waiting)


said = {}  # what was last said of each gateway


def gateways():
    """What gateway-list shows, by name. A line is said when it changed in more than the stamp's age."""
    config = os.path.join(cluster_dir, "aspen-client-config.yaml")
    ran = subprocess.run([os.path.join(repo_root, "amoebas3"), "gateway-list", "--config", config, "validation"],
                         stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    check(ran.returncode == 0, f"gateway-list exited {ran.returncode}: {ran.stdout}")
    lines = [line for line in ran.stdout.splitlines() if re.match(r"(validation|second) ", line)]
    rows = {row.name: row for row in map(Row, lines)}
    check(set(rows) == {"validation", "second"}, f"gateway-list does not show both gateways: {ran.stdout}")
    for row in rows.values():
        seen = (row.caretaker, row.queue, row.waiting)
        if said.get(row.name) != seen:
            said[row.name] = seen
            say(f"gateway-list: {row.line}")
    return rows


def logged(name, pattern):
    """Every match of `pattern` in the output of the gateway `name`."""
    process = "gateway" if name == "validation" else f"gateway-{name}"
    with open(os.path.join(cluster_dir, f"{process}.out"), errors="replace") as out:
        return re.findall(pattern, out.read())


def wait_for(what, until, condition, pause):
    """Calls `condition` until it answers true; fails once the time is `until`, whatever it answered by then."""
    while True:
        answer = condition()
        check(time.time() < until, f"not within {PATIENCE} s of the rule: {what}")
        if answer:
            return
        time.sleep(pause)


def is_gone(s3, key):
    try:
        s3.head_object(Bucket=BUCKET, Key=key)
        return False
    except ClientError as e:
        check(e.response["ResponseMetadata"]["HTTPStatusCode"] == 404, f"HEAD of {key}: {e}")
        return True


def keys_under(s3, prefix):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
    return [o["Key"] for page in pages for o in page.get("Contents", [])]


def uploads_of(s3):
    """The ids of the bucket's uploads, by key."""
    return {u["Key"]: u["UploadId"] for u in s3.list_multipart_uploads(Bucket=BUCKET).get("Uploads", [])}


# ---- What expires, and what does not

second_endpoint = re.search(r"^S3_ENDPOINT=(\S+)$", cluster("gateway-start", "second"), re.MULTILINE).group(1)
clients = {"validation": client(endpoint), "second": client(second_endpoint)}
ids = {name: row.id for name, row in gateways().items()}
s3 = clients["validation"]
s3.create_bucket(Bucket=BUCKET)

uploads = {}
for prefix in ["expire/", "keep/"]:
    key = f"{prefix}unfinished"
    uploads[key] = s3.create_multipart_upload(Bucket=BUCKET, Key=key)["UploadId"]
    s3.upload_part(Bucket=BUCKET, Key=key, UploadId=uploads[key], PartNumber=1, Body=os.urandom(5 * MIB))

# The bytes of each object that must stay
kept = {f"keep/{n:03}": os.urandom(KIB) for n in range(KEPT)}
expiring = [f"expire/large-{n:02}" for n in range(LARGE)] + [f"expire/small-{n:05}" for n in range(SMALL)]


def put(key):
    body = kept.get(key) or os.urandom(5 * MIB if "large" in key else KIB)
    random.choice(list(clients.values())).put_object(Bucket=BUCKET, Key=key, Body=body)


started = time.time()
# Shuffled: writes of neighbouring keys collide
every = random.sample(expiring + list(kept), len(expiring) + len(kept))
with ThreadPoolExecutor(16) as pool:
    list(pool.map(put, every))
written = time.time()
say(f"wrote {len(every)} objects in {written - started:.0f} s")
check(keys_under(s3, "expire/") == expiring, "expire/ does not list what was written")

# An object expires a day after it was written, at the next midnight. Once all have, one run deletes all
due = math.ceil((written + day) / day) * day + 1
say(f"waiting {max(0, due - time.time()):.0f} s, until all under expire/ is due")
time.sleep(max(0, due - time.time()))

# ---- The rule, and the kill

s3.put_bucket_lifecycle_configuration(Bucket=BUCKET, LifecycleConfiguration={"Rules": [{
    "ID": "expire", "Status": "Enabled", "Filter": {"Prefix": "expire/"}, "Expiration": {"Days": 1},
    "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1}}]})
ruled = time.time()
until = ruled + PATIENCE

# A run deletes in key order
wait_for("the first object is gone", until, lambda: is_gone(s3, expiring[0]), 0.02)
first_gone = time.time()
claimed = [name for name in clients
           if logged(name, rf"Lifecycle run of bucket {BUCKET} claimed by gateway {re.escape(ids[name])}")]
check(len(claimed) == 1, f"not one gateway claimed the run: {claimed}")
killed_name = claimed[0]
cluster("gateway-kill", killed_name)
killed = time.time()
survivor = next(name for name in clients if name != killed_name)
s3 = clients[survivor]
left = keys_under(s3, "expire/")
say(f"{killed_name} claimed the run, and was killed {killed - first_gone:.1f} s after the first object was gone, "
    f"{killed - ruled:.1f} s after the rule: {len(left)} of {len(expiring)} objects were left")
check(left, "the kill came after the last object was gone")
check("expire/unfinished" in uploads_of(s3), "the upload under expire/ was gone before the kill")

# ---- The survivor ends the run

wait_for(f"{survivor} goes on with the run", until, lambda: is_gone(s3, left[0]), 0.1)
resumed = time.time()
say(f"{survivor} went on with the run {resumed - killed:.0f} s after the kill")
wait_for("the last object is gone", until, lambda: is_gone(s3, left[-1]), 0.1)
wait_for("expire/ lists empty", until, lambda: not keys_under(s3, "expire/"), 1)
emptied = time.time()
say(f"expire/ lists empty {emptied - ruled:.0f} s after the rule. {survivor} deleted {len(left)} objects in "
    f"{emptied - resumed:.1f} s: {len(left) / (emptied - resumed):.0f} a second")
wait_for("the upload under expire/ is gone", until, lambda: "expire/unfinished" not in uploads_of(s3), 1)
over = rf"The lifecycle run of bucket {BUCKET} in gateway {re.escape(ids[killed_name])} (is over\.[^\x1b\n]*)"
wait_for(f"{survivor} says that the run it took over is over", until, lambda: logged(survivor, over), 1)
say(f"{survivor}: the run of {killed_name} {logged(survivor, over)[0]}")


def drained():
    return all(row.queue == 0 for row in gateways().values())


wait_for("both queues are at 0", until, drained, 2)
say(f"both queues were at 0 {time.time() - emptied:.0f} s after expire/ was empty, and {time.time() - ruled:.0f} s "
    "after the rule. A tombstone is purged a minute after its delete at the earliest")

# ---- What no rule names is there, some days later

check(keys_under(s3, "") == sorted(kept), "the bucket does not list the objects under keep/, and those alone")
for key, content in kept.items():
    check(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read() == content, f"{key} has other content")
check(uploads_of(s3) == {"keep/unfinished": uploads["keep/unfinished"]}, f"the uploads are {uploads_of(s3)}")
parts = s3.list_parts(Bucket=BUCKET, Key="keep/unfinished", UploadId=uploads["keep/unfinished"])["Parts"]
check([p["Size"] for p in parts] == [5 * MIB], f"the parts of the upload under keep/ are {parts}")
say(f"the {KEPT} objects under keep/ and the upload there are untouched")
print("PASS lifecycle")
PYTHON
child_pid=$!
wait "$child_pid" || status=$?
child_pid=
exit $status
