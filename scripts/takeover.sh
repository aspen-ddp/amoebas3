#!/usr/bin/env bash
#
# Checks on three real Aspen hosts that a gateway which is killed has its work finished by another, gets it back when it
# returns, and can be retired: brings up scripts/cluster.sh, whose gateway "validation" is the one that survives, starts
# a gateway "second" beside it, and kills that with -9 in the middle of large PUTs, a part of a multipart upload and the
# deletion of a bucket, a multipart object waiting for its rewrite and deleted objects waiting to be freed. Takes the
# cluster down on exit however it ends.
#
# Exits 0 only if
# - the kill came in time: the uploads were unfinished, the bucket was marked deleted but still there, its DeleteBucket
#   unanswered, and the rewrite and the frees were still to be done
# - within 5 minutes "validation" looks after "second" and has done its work: gateway-list shows a queue of 0 and no
#   rewrite waiting, the bucket answers 404, and the output of "validation" says that it retired the uploads. It also
#   says that it rewrote the object and freed the tree replaced. The objects completed through "second" read back the
#   same, those deleted and those never completed answer 404
# - "second", started again without --force, answers GETs of those objects right after it listens, still runs
#   after 30 s, has no caretaker then, and does its own work: a bucket deletion and the frees of what it is asked to
#   delete
# - gateway-remove refuses "second" while it runs, which goes on; killed again, and its work done by "validation", it is
#   removed, gateway-list no longer shows it, and the objects still read back the same
# Exits 77 when boto3 is not available (through uv, as async-s3-server's boto3 smoke test runs it).
#
#   scripts/takeover.sh
#
# Environment: ASYNC_S3_DIR (default ../async-s3-server), and those of scripts/cluster.sh but AMOEBAS3_SERVE_ARGS, which
# this script sets.
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
async_s3_dir=$(cd "${ASYNC_S3_DIR:-$repo_root/../async-s3-server}" && pwd)
source "$async_s3_dir/scripts/lib/keys.sh"

python=(uv run --no-project --quiet --with boto3 python -I)
if ! command -v uv > /dev/null || ! "${python[@]}" -c 'import boto3'; then
  echo "SKIP takeover: needs uv and boto3" >&2
  exit 77
fi

cluster_dir=${AMOEBAS3_CLUSTER_DIR:-$repo_root/target/cluster}
[[ $cluster_dir == /* ]] || cluster_dir="$PWD/$cluster_dir"
grace=20
# Of both gateways: gateway-start reads it too
export AMOEBAS3_SERVE_ARGS="--data-grace-period ${grace}s --take-over-after 15s"

# As in scripts/bench.sh: each step runs in the background and is waited for, so that a signal is acted on at once, and
# the step is stopped before the cluster is taken down: it could start a gateway after that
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
  "${python[@]}" - "$(cat "$cluster_dir/endpoint")" "$cluster_dir" "$repo_root" "$grace" <<'PYTHON' &
import hashlib
import http.client
import os
import random
import re
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

endpoint, cluster_dir, repo_root, grace = sys.argv[1:4] + [int(sys.argv[4])]
MIB = 1024 * 1024
PART = 5 * MIB
PARTS = 40
LARGE = 40 * MIB
BUCKET = "takeover"
DOOMED = "doomed"
# What the doomed bucket held: tombstones, which its deletion looks through, and completed uploads, whose records it
# settles one by one. So many that the deletion takes far longer than the kill
TOMBSTONES = 1500
UPLOADS = 150
# The slow uploads: a chunk at a time, so that each would take minutes, with several segments staged at the kill
SLOW_SIZE = 1024 * MIB
SLOW_CHUNK = MIB
SLOW_PAUSE = 0.1
STAGED = 24 * MIB
# How long the caretaker has from the kill
PATIENCE = 300

# A signal ends the script by an exception, so that a command it runs is stopped first
signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))


def client(url, **config):
    return boto3.client("s3", endpoint_url=url, region_name="us-east-1",
                        config=Config(max_pool_connections=32, **config))


def say(message):
    print(f"[takeover {datetime.now():%H:%M:%S}] {message}", flush=True)


def check(condition, message):
    if not condition:
        sys.exit(f"FAIL takeover: {message}")


def last_line(text):
    """What a command answered, which comes after its log."""
    return text.strip().rpartition("\n")[2]


def cluster(*args):
    """Runs scripts/cluster.sh, which must succeed; its standard output."""
    ran = subprocess.run([os.path.join(repo_root, "scripts", "cluster.sh"), *args], stdin=subprocess.DEVNULL,
                         stdout=subprocess.PIPE, text=True)
    check(ran.returncode == 0, f"cluster.sh {' '.join(args)} exited {ran.returncode}")
    return ran.stdout


def start_second():
    """Starts "second", without --force; its endpoint."""
    return re.search(r"^S3_ENDPOINT=(\S+)$", cluster("gateway-start", "second"), re.MULTILINE).group(1)


def admin(*args):
    """Runs an administrative command; its exit code and output."""
    config = os.path.join(cluster_dir, "aspen-client-config.yaml")
    ran = subprocess.run([os.path.join(repo_root, "amoebas3"), args[0], "--config", config, *args[1:]],
                         stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    return ran.returncode, ran.stdout


class Row:
    """A gateway's line of gateway-list."""

    def __init__(self, line):
        self.line = line
        self.name, self.id, self.age, self.caretaker, queue, waiting = line.split()
        self.queue, self.waiting = int(queue), int(waiting)


said = {}  # what was last said of each gateway


def gateways():
    """What gateway-list shows, by name. A line is said when it changed in more than the stamp's age."""
    code, out = admin("gateway-list", "validation")
    check(code == 0, f"gateway-list exited {code}: {out}")
    lines = [line for line in out.splitlines() if re.match(r"(validation|second) ", line)]
    rows = {row.name: row for row in map(Row, lines)}
    check("validation" in rows, f"gateway-list does not show the gateway validation: {out}")
    for row in rows.values():
        seen = (row.id, row.caretaker, row.queue, row.waiting)
        if said.get(row.name) != seen:
            said[row.name] = seen
            say(f"gateway-list: {row.line}")
    return rows


def second_row():
    rows = gateways()
    check("second" in rows, "gateway-list does not show the gateway second")
    return rows["second"]


def survivor_logged(pattern):
    """Every match of `pattern` in the output of the gateway validation."""
    with open(os.path.join(cluster_dir, "gateway.out"), errors="replace") as out:
        return re.findall(pattern, out.read())


def second_runs():
    """Whether the process of "second" still runs."""
    return re.search(r"^gateway-second: running", subprocess.run(
        [os.path.join(repo_root, "scripts", "cluster.sh"), "status"], stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE, text=True).stdout, re.MULTILINE) is not None


def wait_for(what, seconds, condition):
    """Calls `condition` until it answers true; fails after `seconds`."""
    deadline = time.time() + seconds
    while not condition():
        check(time.time() < deadline, f"not within {seconds} s: {what}")
        time.sleep(2)


def status_of(call, **args):
    """The HTTP status and error code a call is answered."""
    try:
        return call(**args)["ResponseMetadata"]["HTTPStatusCode"], None
    except ClientError as e:
        return e.response["ResponseMetadata"]["HTTPStatusCode"], e.response["Error"]["Code"]


def digest_of(s3, key):
    digest = hashlib.sha256()
    for chunk in s3.get_object(Bucket=BUCKET, Key=key)["Body"].iter_chunks(MIB):
        digest.update(chunk)
    return digest.hexdigest()


expected = {}  # the SHA-256 of each object that must be there


def check_objects(s3, through):
    for key, digest in expected.items():
        check(digest_of(s3, key) == digest, f"{key}, read through {through}, has other content")
    say(f"read through {through}, the same as written: {', '.join(expected)}")


def put_large(s3, key):
    content = os.urandom(LARGE)
    s3.put_object(Bucket=BUCKET, Key=key, Body=content)
    return hashlib.sha256(content).hexdigest()


class SlowUpload(threading.Thread):
    """A request, by a URL signed for it, that sends `SLOW_SIZE` bytes slowly and is never tried again."""

    def __init__(self, name, url):
        super().__init__(daemon=True)
        self.name, self.url = name, urlsplit(url)
        self.sent = 0
        self.ended = None  # how it ended

    def run(self):
        chunk = os.urandom(SLOW_CHUNK)
        try:
            connection = http.client.HTTPConnection(self.url.hostname, self.url.port, timeout=60)
            connection.putrequest("PUT", f"{self.url.path}?{self.url.query}")
            connection.putheader("Content-Length", str(SLOW_SIZE))
            connection.endheaders()
            while self.sent < SLOW_SIZE:
                connection.send(chunk)
                self.sent += len(chunk)
                time.sleep(SLOW_PAUSE)
            self.ended = f"answered {connection.getresponse().status}"
        except OSError as e:
            self.ended = f"broken: {e!r}"


# ---- What "second" is given to do

survivor = client(endpoint)
second_endpoint = start_second()
second = client(second_endpoint)
second_id = second_row().id

second.create_bucket(Bucket=BUCKET)
second.create_bucket(Bucket=DOOMED)
for n in range(3):
    expected[f"kept-{n}"] = put_large(second, f"kept-{n}")
for n in range(5):
    put_large(second, f"deleted-{n}")


def small_upload(key):
    upload = second.create_multipart_upload(Bucket=DOOMED, Key=key)["UploadId"]
    etag = second.upload_part(Bucket=DOOMED, Key=key, UploadId=upload, PartNumber=1, Body=b"x" * 1000)["ETag"]
    second.complete_multipart_upload(Bucket=DOOMED, Key=key, UploadId=upload,
                                     MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": etag}]})


def in_any_order(call, arguments):
    """Calls `call` with each of `arguments`, 16 at a time, shuffled: writes of neighbouring keys collide."""
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(call, random.sample(arguments, len(arguments))))


started = time.time()
objects = [f"object-{n:05}" for n in range(TOMBSTONES)]
in_any_order(lambda key: second.put_object(Bucket=DOOMED, Key=key, Body=b"x"), objects)
say(f"put {TOMBSTONES} objects into the doomed bucket in {time.time() - started:.0f} s")

content = os.urandom(PARTS * PART)
expected["multipart"] = hashlib.sha256(content).hexdigest()
upload = second.create_multipart_upload(Bucket=BUCKET, Key="multipart")["UploadId"]


def upload_part(n):
    etag = second.upload_part(Bucket=BUCKET, Key="multipart", UploadId=upload, PartNumber=n + 1,
                              Body=content[n * PART:(n + 1) * PART])["ETag"]
    return {"PartNumber": n + 1, "ETag": etag}


with ThreadPoolExecutor(8) as pool:
    parts = list(pool.map(upload_part, range(PARTS)))

unfinished = second.create_multipart_upload(Bucket=BUCKET, Key="unfinished")["UploadId"]
# boto3 signs URLs with SigV2 unless told otherwise
signer = client(second_endpoint, signature_version="s3v4")
slow = [SlowUpload(f"slow-{n}", signer.generate_presigned_url("put_object", {"Bucket": BUCKET, "Key": f"slow-{n}"}))
        for n in range(3)]
slow.append(SlowUpload("the part", signer.generate_presigned_url(
    "upload_part", {"Bucket": BUCKET, "Key": "unfinished", "UploadId": unfinished, "PartNumber": 1})))

# A tombstone is purged a minute after its delete, and an upload's record likewise after its Complete
started = time.time()
uploads = [f"upload-{n:05}" for n in range(UPLOADS)]
in_any_order(small_upload, uploads)
in_any_order(lambda key: second.delete_object(Bucket=DOOMED, Key=key), objects + uploads)
say(f"completed {UPLOADS} uploads there, and deleted all its objects, in {time.time() - started:.0f} s")

for sender in slow:
    sender.start()
started = time.time()
while min(sender.sent for sender in slow) < STAGED:
    check(time.time() < started + 60 and all(sender.ended is None for sender in slow),
          "the slow uploads do not get on: " + ", ".join(
              f"{sender.name}: {sender.sent // MIB} MiB, {sender.ended or 'running'}" for sender in slow))
    time.sleep(0.05)
say(f"each slow upload had sent {STAGED // MIB} MiB or more after {time.time() - started:.1f} s")
# The rewrite falls due two grace periods after this, and each deleted object's data is freed one after its delete
first_due = time.time() + grace
second.complete_multipart_upload(Bucket=BUCKET, Key="multipart", UploadId=upload, MultipartUpload={"Parts": parts})
for n in range(5):
    second.delete_object(Bucket=BUCKET, Key=f"deleted-{n}")
say(f"completed the multipart object, and deleted 5 objects, {first_due - time.time():.1f} s before the first is due")

deletion = {}  # "ended": how the DeleteBucket ended


def delete_doomed():
    try:
        answered = status_of(client(second_endpoint, retries={"total_max_attempts": 1}).delete_bucket, Bucket=DOOMED)
        deletion["ended"] = f"answered {answered}"
    except BotoCoreError as e:
        deletion["ended"] = f"broken: {e!r}"


def doomed_is_marked():
    """Whether the doomed bucket is marked deleted, which refuses every write. Else this starts an upload there, which
    keeps no bucket from being deleted
    """
    answered = status_of(survivor.create_multipart_upload, Bucket=DOOMED, Key="probe")
    check(answered in [(200, None), (409, "OperationAborted")],
          f"an upload to the doomed bucket is answered {answered}: its deletion was over before the kill")
    return answered[0] == 409


deleter = threading.Thread(target=delete_doomed, daemon=True)
asked = time.time()
deleter.start()
while not doomed_is_marked():
    check("ended" not in deletion, f"the DeleteBucket was over before the kill: {deletion.get('ended')}")

# ---- The kill, and that it came in the middle of all that

unended = [sender.name for sender in slow if sender.ended is None]
cluster("gateway-kill", "second")
killed = time.time()
say(f"killed second, {killed - asked:.1f} s after it was sent the DeleteBucket, and {first_due - killed:.1f} s before "
    "the first of its deleted objects falls due")
for sender in slow + [deleter]:
    sender.join()
for sender in slow:
    say(f"{sender.name}: {sender.sent // MIB} of {SLOW_SIZE // MIB} MiB sent; {sender.ended}")
check(len(unended) == len(slow) and all(sender.ended.startswith("broken") for sender in slow),
      "an upload was over before the kill")
say(f"the DeleteBucket: {deletion['ended']}")
check(deletion["ended"].startswith("broken"), "the DeleteBucket was over before the kill")
check(status_of(survivor.head_bucket, Bucket=DOOMED)[0] == 200, "the doomed bucket was gone before the kill")
check(doomed_is_marked(), "the doomed bucket is not marked deleted")
say("the doomed bucket is marked deleted, and still there")
check(killed < first_due, "the kill came after the first of the deleted objects fell due")
row = second_row()
check(row.caretaker == "-" and row.waiting == 1 and row.queue > 0,
      "second did not leave a rewrite and a cleanup queue behind")

# ---- "validation" does the work


def work_done():
    row = second_row()
    return row.caretaker == "validation" and row.queue == 0 and row.waiting == 0


def retired():
    """How many uploads of "second" the output of "validation" says that it retired."""
    return len(survivor_logged(rf"Retired the abandoned in-flight entry of write \S+ of gateway {second_id}"))


def all_done():
    """Uploads not retired yet are not in gateway-list, and a first sweep may leave some to the next, a minute later."""
    # Looked at before the queue, which holds what these leave to be freed
    ended = retired() >= len(slow) and status_of(survivor.head_bucket, Bucket=DOOMED)[0] == 404
    return work_done() and ended


wait_for(f"validation looks after second, retired its {len(slow)} uploads and has done its work",
         killed + PATIENCE - time.time(), all_done)
say(f"validation had done the work of second {time.time() - killed:.0f} s after the kill")
say(f"validation: retired {retired()} uploads of second")
rewritten = survivor_logged(r"Rewrote root object (\S+): (\d+) segments into (\d+)")
check(len(rewritten) == 1 and rewritten[0][1:] == ("40", "25"), f"not one rewrite of 40 into 25: {rewritten}")
check(survivor_logged(rf"Freed the tree replaced in root object {re.escape(rewritten[0][0])}"),
      "validation did not free the tree that its rewrite replaced")
say("validation: rewrote the multipart object's 40 segments into 25, and freed the tree replaced")
check_objects(survivor, "validation")
for key in [f"deleted-{n}" for n in range(5)] + [f"slow-{n}" for n in range(3)] + ["unfinished"]:
    check(status_of(survivor.head_object, Bucket=BUCKET, Key=key)[0] == 404, f"{key} is there")
say("the deleted objects, and those never completed, answer 404")

# ---- "second" returns

second_endpoint = start_second()
returned = time.time()
second = client(second_endpoint)
check_objects(second, "second, started again")
while time.time() < returned + 30:
    check(second_runs(), "second exited after its return")
    time.sleep(1)
row = second_row()
check(row.caretaker == "-", f"second still has a caretaker, 30 s after its return: {row.line}")
check(survivor_logged(rf"no longer looks after gateway {second_id}"), "validation did not say that it stopped")
say("second runs, 30 s after its return, without a caretaker")

put_large(second, "returned")
second.delete_object(Bucket=BUCKET, Key="returned")
second.create_bucket(Bucket=DOOMED)
second.delete_bucket(Bucket=DOOMED)
check(status_of(second.head_bucket, Bucket=DOOMED)[0] == 404, "the bucket deleted through second is there")
check(second_row().queue > 0, "second has nothing queued after its deletes")


def own_work_done():
    row = second_row()
    check(row.caretaker == "-", f"second runs, but has a caretaker: {row.line}")
    return row.queue == 0


wait_for("second has done its own work", PATIENCE, own_work_done)
say("second did its own work again")

# ---- "second" is retired

code, out = admin("gateway-remove", "validation", "second")
say(f"gateway-remove, while second runs, exited {code}: {last_line(out)}")
check(code != 0 and "is running in another process" in out, "gateway-remove did not refuse a running gateway")
check(second_runs(), "second exited after the refused removal")
check(second_row().caretaker == "-", "the refused removal left second a caretaker")
expected["last"] = put_large(second, "last")
second.delete_object(Bucket=BUCKET, Key="kept-2")
del expected["kept-2"]
cluster("gateway-kill", "second")
wait_for("validation has done the work of second again", PATIENCE, work_done)


def removed():
    """Tries the removal. There may be work left that gateway-list does not show: tasks, and uploads not retired yet. A
    tombstone of an upload is shown, by its purge in the queue
    """
    code, out = admin("gateway-remove", "validation", "second")
    say(f"gateway-remove, once second is down, exited {code}: {last_line(out)}")
    check(code == 0 or "has work left" in out, f"gateway-remove failed: {out}")
    return code == 0


wait_for("second is removed", 180, removed)
check("second" not in gateways(), "gateway-list still shows second")
# Without its name, a gateway would be listed by its id alone
code, out = admin("gateway-list", "validation")
check(code == 0 and "validation " in out, f"gateway-list exited {code}: {out}")
check(second_id not in out, f"gateway-list still shows the id of second: {out}")
check_objects(survivor, "validation")
check(status_of(survivor.head_object, Bucket=BUCKET, Key="kept-2")[0] == 404, "kept-2 is there")
print("PASS takeover")
PYTHON
child_pid=$!
wait "$child_pid" || status=$?
child_pid=
exit $status
