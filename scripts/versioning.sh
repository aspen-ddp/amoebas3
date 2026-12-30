#!/usr/bin/env bash
#
# Checks on three real Aspen hosts that a bucket that keeps versions loses none, makes none twice and mixes none up,
# also when a gateway is killed under load: brings up scripts/cluster.sh, starts a gateway "second" beside its gateway
# "validation", and for 60 s has 8 writers and 4 deleters, through both, at work on 5 keys. The writers PUT objects of
# 1 KiB, 64 KiB and 9 MiB (inline, one segment, two), one request in ten being a DELETE without a version id, which
# makes a delete marker. The deleters delete, by id, versions and markers whose id was answered, half the time the
# newest, so that the version before becomes current again; of the first key all, of the others while there are more
# than 40. After 30 s it kills "second" with -9. No client tries a request again. Takes the cluster down on exit
# however it ends.
#
# Exits 0 only if
# - the kill interrupted a write: at least one to "second" began before the kill was given, and its connection broke
#   after. Nothing else failed: no 4xx, no 5xx, and no lost answer from "validation", or from "second" before the kill
# - the load was one: as many PUTs of each size, markers, DELETEs by id and PUTs after the kill were answered as the
#   script's LEAST says, or more
# - twice, right after the load and again once both gateways' queues are empty (a wrong free comes only then), the
#   versions listed are these: every version and marker whose id was answered and whose deletion was never sent, once;
#   none whose deletion was answered; of a write whose answer was lost, one version at most, and none of one whose
#   connection was refused, as it was never sent. Pages of 1000 and of 101 list the same
# - every version listed reads back, by its id, with the MD5 of what the request sent that its id was answered to
# - each key that has versions has one that IsLatest, its first, which a request without an id finds; the dates never
#   rise along a key's versions
# - the bucket is emptied by ListObjectVersions and DeleteObjects, then deleted, and both queues are empty again. Each
#   wait for the queues lasts at most 10 minutes
# Exits 77 when boto3 is not available (through uv, as async-s3-server's boto3 smoke test runs it).
#
#   scripts/versioning.sh
#
# Environment: ASYNC_S3_DIR (default ../async-s3-server), and those of scripts/cluster.sh but AMOEBAS3_SERVE_ARGS, which
# this script sets. What every request was answered is in <cluster directory>/versioning.log.
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
async_s3_dir=$(cd "${ASYNC_S3_DIR:-$repo_root/../async-s3-server}" && pwd)
source "$async_s3_dir/scripts/lib/keys.sh"

python=(uv run --no-project --quiet --with boto3 python -I)
if ! command -v uv > /dev/null || ! "${python[@]}" -c 'import boto3'; then
  echo "SKIP versioning: needs uv and boto3" >&2
  exit 77
fi

cluster_dir=${AMOEBAS3_CLUSTER_DIR:-$repo_root/target/cluster}
[[ $cluster_dir == /* ]] || cluster_dir="$PWD/$cluster_dir"
# Of both gateways: gateway-start reads it too
export AMOEBAS3_SERVE_ARGS="--data-grace-period 20s --take-over-after 15s"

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
  "${python[@]}" - "$(cat "$cluster_dir/endpoint")" "$cluster_dir" "$repo_root" <<'PYTHON' &
import hashlib
import os
import random
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.request
import xml.etree.ElementTree as ElementTree
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError, ConnectionClosedError, EndpointConnectionError

endpoint, cluster_dir, repo_root = sys.argv[1:4]
KIB = 1024
BUCKET = "versioning"
KEYS = [f"key-{n}" for n in range(5)]
WRITERS = 8
DELETERS = 4
LOAD = 60
KILL_AFTER = 30
# How many answered versions of a key the deleters leave, so that there are many to be lost. Of the first key none, so
# that it may be emptied
LEFT = {key: 0 if key == KEYS[0] else 40 for key in KEYS}
# How often each size is written
SIZES = {KIB: 60, 64 * KIB: 37, 9 * KIB * KIB: 3}
# What a load must have had answered, by kind, to have tested anything: under a fifth of what the slowest of three runs
# did (721, 426, 43, 113, 1116 and 835)
LEAST = {f"PUTs of {KIB} bytes": 140, f"PUTs of {64 * KIB} bytes": 80, f"PUTs of {9 * KIB * KIB} bytes": 8,
         "delete markers": 20, "DELETEs by id": 200, "PUTs after the kill": 160}
# In seconds. The longest request seen on such busy keys took 58 s. One that a client gave up could still be at work,
# and commit during the checks; so one that takes even this long fails the run, as a lost answer of a gateway that lives
READ_TIMEOUT = 300
# How long the queues may take to empty
PATIENCE = 600

# A signal ends the script by an exception, so that a command it runs is stopped first
signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))


def client(url):
    """One that sends each request once: an answer lost to a client that tries again would be two versions."""
    return boto3.client("s3", endpoint_url=url, region_name="us-east-1", config=Config(
        max_pool_connections=32, read_timeout=READ_TIMEOUT, retries={"total_max_attempts": 1},
        signature_version="s3v4"))


def say(message):
    print(f"[versioning {datetime.now():%H:%M:%S}] {message}", flush=True)


def check(condition, message):
    if not condition:
        sys.exit(f"FAIL versioning: {message}")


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


def wait_until_drained(what):
    started = time.time()
    while any(row.queue for row in gateways().values()):
        check(time.time() < started + PATIENCE, f"the queues are not at 0 {PATIENCE} s after {what}")
        time.sleep(2)
    say(f"both queues were at 0 {time.time() - started:.0f} s after {what}")


# ---- The load

class Request:
    """A PUT, or a DELETE without an id. `version` is the id it was answered, None if none was. `refused`: it was never
    sent, so it made no version
    """

    def __init__(self, key, md5, size=None):
        self.key, self.md5, self.size = key, md5, size
        self.version, self.refused, self.after_kill = None, False, False


class Failure:
    """A request that was not answered, or by a 5xx: when it began and ended, and with what."""

    def __init__(self, gateway, started, name):
        self.gateway, self.started, self.name, self.ended = gateway, started, name, time.time()


class Refused(Exception):
    """The gateway took no connection, so the request was not sent."""


lock = threading.Lock()
writes = []        # every Request sent
# By key, those of them with a version, in the order of their answers, until a deleter takes one
answered = {key: [] for key in KEYS}
sent_away = {}     # the ids whose deletion was sent: whether it was answered
failures = []
kill_given = None  # when the kill was given
log = open(os.path.join(cluster_dir, "versioning.log"), "w", buffering=1)


def note(started, gateway, what, outcome):
    log.write(f"{datetime.fromtimestamp(started):%H:%M:%S.%f} {(time.time() - started) * 1000:.0f} ms {gateway} "
              f"{what}: {outcome}\n")


def send(what, call):
    """Sends `call(client)` through one of the gateways that run; its answer, None if that is lost or a 5xx. Raises
    Refused if it was not sent
    """
    gateway = random.choice(list(running))
    started = time.time()
    try:
        answer = call(running_clients[gateway])
        note(started, gateway, what, answer.get("VersionId"))
        return answer
    except (ClientError, BotoCoreError) as e:
        note(started, gateway, what, repr(e))
        if isinstance(e, ClientError):
            code = e.response["ResponseMetadata"]["HTTPStatusCode"]
            if code < 500:
                raise
            failure = f"{code} {e.response['Error']['Code']}"
        else:
            failure = type(e).__name__
        with lock:
            failures.append(Failure(gateway, started, failure))
        time.sleep(0.05)
        if isinstance(e, EndpointConnectionError):
            raise Refused() from e
        return None


def write_once():
    key = random.choice(KEYS)
    if random.random() < 0.1:
        request = Request(key, None)
        what, call = f"DELETE {key}", lambda s3: s3.delete_object(Bucket=BUCKET, Key=key)
    else:
        # Random, so that no two requests send the same
        body = os.urandom(random.choices(list(SIZES), list(SIZES.values()))[0])
        request = Request(key, hashlib.md5(body).hexdigest(), len(body))
        what = f"PUT {key} {len(body)} {request.md5}"
        call = lambda s3: s3.put_object(Bucket=BUCKET, Key=key, Body=body)
    with lock:
        request.after_kill = kill_given is not None
        writes.append(request)
    try:
        answer = send(what, call)
    except Refused:
        request.refused = True
        return
    if answer is not None:
        with lock:
            request.version = answer.get("VersionId")
            if request.version is not None:
                answered[key].append(request)
        check(request.version is not None, f"{what} was answered no version id: {answer}")
        check(request.md5 is not None or answer.get("DeleteMarker"), f"{what} was answered no delete marker: {answer}")


def delete_once():
    key = random.choice(KEYS)
    of_key = answered[key]
    request = None
    with lock:
        if len(of_key) > LEFT[key]:
            place = len(of_key) - 1 if random.random() < 0.5 else random.randrange(len(of_key))
            request = of_key.pop(place)
            sent_away[request.version] = False
    if request is None:
        time.sleep(0.05)
        return
    try:
        answer = send(f"DELETE {request.key} {request.version}", lambda s3: s3.delete_object(
            Bucket=BUCKET, Key=request.key, VersionId=request.version))
    except Refused:
        # So the version must still be there, unless a later DELETE takes it
        with lock:
            del sent_away[request.version]
            of_key.insert(place, request)
        return
    if answer is not None:
        with lock:
            sent_away[request.version] = True


second_endpoint = re.search(r"^S3_ENDPOINT=(\S+)$", cluster("gateway-start", "second"), re.MULTILINE).group(1)
running_clients = {"validation": client(endpoint), "second": client(second_endpoint)}
running = ("validation", "second")
gateways()
s3 = running_clients["validation"]
s3.create_bucket(Bucket=BUCKET)
s3.put_bucket_versioning(Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"})

until = time.time() + LOAD


def repeat(once):
    while time.time() < until:
        once()


with ThreadPoolExecutor(WRITERS + DELETERS) as pool:
    clients = [pool.submit(repeat, write_once) for _ in range(WRITERS)] + \
              [pool.submit(repeat, delete_once) for _ in range(DELETERS)]
    time.sleep(KILL_AFTER)
    kill_given = time.time()
    try:
        cluster("gateway-kill", "second")
    finally:
        running = ("validation",)
    say(f"killed second after {KILL_AFTER} s of load")
for ended in clients:
    ended.result()

say(f"sent {sum(w.md5 is not None for w in writes)} PUTs, {sum(w.md5 is None for w in writes)} DELETEs without an id, "
    f"{sum(w.version is None and not w.refused for w in writes)} of these unanswered and "
    f"{sum(w.refused for w in writes)} refused, and {len(sent_away)} DELETEs of versions, "
    f"{sum(not done for done in sent_away.values())} unanswered")
for (gateway, failure), count in sorted(Counter((f.gateway, f.name) for f in failures).items()):
    say(f"not answered by {gateway}: {count} x {failure}")


def by_the_kill(failure):
    """Whether the kill explains it: a connection to "second" that broke, or was refused, after the kill was given."""
    return failure.gateway == "second" and failure.ended >= kill_given and \
        failure.name in (ConnectionClosedError.__name__, EndpointConnectionError.__name__)


# None in any run so far, so none is allowed: no gateway but the one killed has a reason to fail a request
others = [f"{f.name} of {f.gateway} after {f.ended - f.started:.1f} s" for f in failures if not by_the_kill(f)]
check(not others, f"{len(others)} requests failed, and not by the kill: {others[:5]}")
# A connection that broke but began after the kill was given may be an old one that a new request found closed
interrupted = sum(f.name == ConnectionClosedError.__name__ and f.started < kill_given for f in failures)
check(interrupted, "the kill interrupted no write that began before it")
say(f"the kill interrupted {interrupted} writes that began before it")
done = [w for w in writes if w.version is not None]
load = {f"PUTs of {size} bytes": sum(w.size == size for w in done) for size in SIZES}
load |= {"delete markers": sum(w.md5 is None for w in done), "DELETEs by id": sum(sent_away.values()),
         "PUTs after the kill": sum(w.md5 is not None and w.after_kill for w in done)}
say("answered: " + ", ".join(f"{count} {kind}" for kind, count in load.items()))
check(all(load[kind] >= least for kind, least in LEAST.items()), f"too small a load, at least {LEAST} is needed")

# ---- What must be there

ids = Counter(w.version for w in writes if w.version is not None)
check(max(ids.values()) == 1, f"ids answered to more than one request: {[i for i, n in ids.items() if n > 1]}")
by_version = {w.version: w for w in writes if w.version is not None}
by_md5 = {w.md5: w for w in writes if w.md5 is not None}


class Version:
    """An element of a listing of versions."""

    def __init__(self, element):
        def text(name):
            return element.find(f"{{*}}{name}").text

        self.is_marker = element.tag.endswith("}DeleteMarker")
        self.key, self.id, self.is_latest = text("Key"), text("VersionId"), text("IsLatest") == "true"
        self.date = datetime.fromisoformat(text("LastModified")).astimezone(timezone.utc)
        self.etag = None if self.is_marker else text("ETag").strip('"')

    def seen(self):
        return self.key, self.id, self.is_latest, self.date, self.etag


def listed(page):
    """All versions and markers of the bucket, in the order listed, which boto3's own answer does not keep."""
    versions, markers = [], {}
    while True:
        url = s3.generate_presigned_url("list_object_versions", {"Bucket": BUCKET, "MaxKeys": page, **markers})
        with urllib.request.urlopen(url, timeout=60) as answer:
            root = ElementTree.fromstring(answer.read())
        versions += [Version(e) for e in root if e.tag.endswith(("}Version", "}DeleteMarker"))]
        if root.find("{*}IsTruncated").text != "true":
            return versions
        markers = {"KeyMarker": root.find("{*}NextKeyMarker").text,
                   "VersionIdMarker": root.find("{*}NextVersionIdMarker").text}


def check_versions(when):
    versions = listed(1000)
    faults = []
    if [v.seen() for v in versions] != [v.seen() for v in listed(101)]:
        faults.append("pages of 101 list something else than pages of 1000")
    for (key, version), count in Counter((v.key, v.id) for v in versions).items():
        if count > 1:
            faults.append(f"{key} {version} is listed {count} times")

    there = {v.id: v for v in versions}
    for request in by_version.values():
        found = there.get(request.version)
        if found is None:
            if request.version not in sent_away:
                faults.append(f"lost: {request.key} {request.version}, {request.md5 or 'a marker'}")
        elif sent_away.get(request.version):
            faults.append(f"still listed after its deletion was answered: {request.key} {request.version}")
        elif found.key != request.key or found.is_marker != (request.md5 is None):
            faults.append(f"listed as something else: {request.key} {request.version}")

    def read(version):
        answer = s3.get_object(Bucket=BUCKET, Key=version.key, VersionId=version.id)
        return hashlib.md5(answer["Body"].read()).hexdigest()

    objects = [v for v in versions if not v.is_marker]
    with ThreadPoolExecutor(8) as pool:
        contents = [pool.submit(read, v) for v in objects]
    unanswered = Counter()  # the versions listed of each request that was not answered
    for version, content in zip(objects, contents):
        name = f"{version.key} {version.id}"
        try:
            md5 = content.result()
        except (ClientError, BotoCoreError) as e:
            faults.append(f"not readable: {name}: {e}")
            continue
        request = by_md5.get(md5)
        if version.id in by_version and md5 != by_version[version.id].md5:
            faults.append(f"wrong content: {name} has the MD5 {md5}, not {by_version[version.id].md5}")
        elif request is None or request.key != version.key or request.refused:
            faults.append(f"content that nobody sent to this key: {name}, MD5 {md5}")
        elif request.version is None:
            unanswered[request] += 1
        elif request.version != version.id:
            faults.append(f"doubled: {name} has the content of the PUT that was answered {request.version}")
        if version.etag != md5:
            faults.append(f"wrong ETag: {name} is listed with {version.etag}, its MD5 is {md5}")
    faults += [f"doubled: {count} versions of the unanswered PUT of {request.md5} to {request.key}"
               for request, count in unanswered.items() if count > 1]

    markers = 0
    for key in KEYS:
        of_key = [v for v in versions if v.key == key]
        unknown = sum(v.is_marker and v.id not in by_version for v in of_key)
        markers += unknown
        allowed = sum(w.key == key and w.md5 is None and w.version is None and not w.refused for w in writes)
        if unknown > allowed:
            faults.append(f"{key} has {unknown} markers whose id nobody was answered, and {allowed} such DELETEs")
        if [v.is_latest for v in of_key] != [n == 0 for n in range(len(of_key))]:
            faults.append(f"the latest of {key} is not its first alone: "
                          f"{[n for n, v in enumerate(of_key) if v.is_latest]} of {len(of_key)}")
            continue
        for newer, older in zip(of_key, of_key[1:]):
            if older.date > newer.date:
                faults.append(f"the date rises in {key}: {newer.id} {newer.date}, then {older.id} {older.date}")
        try:
            current = (s3.head_object(Bucket=BUCKET, Key=key)["VersionId"], False)
        except ClientError as e:
            headers = e.response["ResponseMetadata"]["HTTPHeaders"]
            current = (headers.get("x-amz-version-id"), headers.get("x-amz-delete-marker") == "true")
        latest = (of_key[0].id, of_key[0].is_marker) if of_key else (None, False)
        if current != latest:
            faults.append(f"{key} without an id is {current}, its latest is {latest}")
    if [v.key for v in versions] != sorted(v.key for v in versions):
        faults.append("the keys are not listed in order")

    for fault in faults:
        say(f"fault: {fault}")
    check(not faults, f"{when}: {len(faults)} faults")
    counts = ", ".join(str(sum(v.key == key for v in versions)) for key in KEYS)
    say(f"{when}: {len(objects)} versions read back the same, and {len(versions) - len(objects)} markers are listed "
        f"({counts} by key); {unanswered.total()} versions and {markers} markers are of requests not answered")


check_versions("after the load")
wait_until_drained("the versions were read")
rows = gateways()
check(rows["second"].caretaker == "validation", f"validation does not look after second: {rows['second'].line}")
check_versions("with both queues empty")

# ---- The bucket is emptied

started = time.time()
removed = 0
while True:
    page = s3.list_object_versions(Bucket=BUCKET)
    batch = [{"Key": v["Key"], "VersionId": v["VersionId"]}
             for v in page.get("Versions", []) + page.get("DeleteMarkers", [])]
    if not batch:
        break
    answer = s3.delete_objects(Bucket=BUCKET, Delete={"Objects": batch, "Quiet": True})
    check(not answer.get("Errors"), f"DeleteObjects: {answer.get('Errors')}")
    removed += len(batch)
s3.delete_bucket(Bucket=BUCKET)
check(BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]], "the bucket is listed after its deletion")
say(f"removed {removed} versions and markers and then the bucket in {time.time() - started:.1f} s")
wait_until_drained("the bucket's deletion")
print("PASS versioning")
PYTHON
child_pid=$!
wait "$child_pid" || status=$?
child_pid=
exit $status
