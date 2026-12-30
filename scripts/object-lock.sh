#!/usr/bin/env bash
#
# Checks on three real Aspen hosts that Object Lock keeps every version it was told to keep, and no other, also when a
# gateway is killed under load: brings up scripts/cluster.sh, starts a gateway "second" beside its gateway
# "validation", makes a bucket with Object Lock, and for 60 s has 8 writers, 4 lockers and 4 deleters, through both, at
# work on 5 keys. The writers PUT objects of 1 KiB, 64 KiB and 9 MiB (inline, one segment, two), a quarter of them with
# a lock, one request in ten being a DELETE without a version id. The lockers put governance, compliance and holds on
# versions whose id was answered, half the time on one that is being deleted, lift holds, and turn governance into
# compliance by a bypass. A retention lasts 90 s. The deleters delete versions and markers by id, one time in four with
# a bypass of governance. After 30 s it kills "second" with -9. No client tries a request again. Takes the cluster down
# on exit however it ends.
#
# A request without an answer may have happened, or not. A lock that was acknowledged must be there, or a stronger one:
# compliance until its date whatever was sent, governance unless a request that bypasses it may have been done since,
# a hold unless a lift may have been.
#
# Exits 0 only if
# - the kill interrupted a request: at least one to "second" began before the kill was given, and its connection broke
#   after. Nothing else failed: no 5xx, no lost answer from "validation", or from "second" before the kill, and no 4xx
#   but the refusals of a locked version that a lock explains, and NoSuchVersion of one whose deletion was sent
# - the load was one: as many requests of each kind were answered, and as many refused, as the script's LEAST says
# - at each look, the versions listed are these: every one whose id was answered and that no DELETE may have removed;
#   none whose deletion was answered; each with the locks acknowledged, and none that nobody asked for; each reads back
#   the same. Looks are taken after the load, after the DELETEs below, and once both gateways' queues are empty
# - no DELETE was answered to be done before the end of a lock
# - after the load every version is deleted by its id, one half by DELETE, the other by DeleteObjects, and just those
#   go that no lock holds; then a bypass deletes governance, but neither compliance nor what is on hold
# - each version under a retention alone cannot be deleted within the last second before its date, and can right after
# - those on hold cannot be deleted after their dates, but once the hold is lifted. The bucket, which is not deleted
#   before that, is then deleted, and both queues are empty again. Each wait for them lasts at most 10 minutes
# Exits 77 when boto3 is not available (through uv, as async-s3-server's boto3 smoke test runs it).
#
# The gateways and this script go by the clock of one machine.
#
#   scripts/object-lock.sh
#
# Environment: ASYNC_S3_DIR (default ../async-s3-server), and those of scripts/cluster.sh but AMOEBAS3_SERVE_ARGS, which
# this script sets. What every request was answered is in <cluster directory>/object-lock.log.
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
async_s3_dir=$(cd "${ASYNC_S3_DIR:-$repo_root/../async-s3-server}" && pwd)
source "$async_s3_dir/scripts/lib/keys.sh"

python=(uv run --no-project --quiet --with boto3 python -I)
if ! command -v uv > /dev/null || ! "${python[@]}" -c 'import boto3'; then
  echo "SKIP object-lock: needs uv and boto3" >&2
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
import itertools
import os
import random
import re
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError, ConnectionClosedError, EndpointConnectionError

endpoint, cluster_dir, repo_root = sys.argv[1:4]
KIB = 1024
BUCKET = "object-lock"
KEYS = [f"key-{n}" for n in range(5)]
WRITERS = 8
LOCKERS = 4
DELETERS = 4
LOAD = 60
KILL_AFTER = 30
# How long a retention lasts: longer than the load, so that none ends before the first look
RETENTION = 90
# How often each size is written
SIZES = {KIB: 60, 64 * KIB: 37, 9 * KIB * KIB: 3}
# What a load must have had answered, by kind, to have tested anything: under a fifth of what the first run did (839, 520,
# 40, 387, 955, 514, 327, 228, 857, 1390 and 196)
LEAST = {f"PUTs of {KIB} bytes": 160, f"PUTs of {64 * KIB} bytes": 100, f"PUTs of {9 * KIB * KIB} bytes": 7,
         "PUTs with a lock": 70, "PUTs after the kill": 180, "retentions": 100, "holds": 60, "lifts": 40,
         "DELETEs by id": 160, "DELETEs refused": 270, "changes of a retention refused": 35}
# In seconds. A request that a client gave up could still be at work, and commit during the checks; so one that takes
# even this long fails the run, as a lost answer of a gateway that lives
READ_TIMEOUT = 300
# How long the queues may take to empty
PATIENCE = 600
# In seconds, for the comparison of this script's clock with a retention's date alone
MARGIN = 0.1

GOVERNANCE, COMPLIANCE = "GOVERNANCE", "COMPLIANCE"

# A signal ends the script by an exception, so that a command it runs is stopped first
signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))


def client(url):
    """One that sends each request once: an answer lost to a client that tries again would be two versions."""
    return boto3.client("s3", endpoint_url=url, region_name="us-east-1", config=Config(
        max_pool_connections=32, read_timeout=READ_TIMEOUT, retries={"total_max_attempts": 1},
        signature_version="s3v4"))


def say(message):
    print(f"[object-lock {datetime.now():%H:%M:%S}] {message}", flush=True)


def check(condition, message):
    if not condition:
        sys.exit(f"FAIL object-lock: {message}")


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


# ---- What was asked, and answered

class Attempt:
    """A request that sets a lock of a version, may weaken one, or deletes the version. `sets`: the retention, a pair of
    mode and date, or the hold, "ON" or "OFF", that it gives, by "retention" and "hold". `weakens`: "bypass" of
    governance, "lift" of the hold, or None. `ended`: when it was answered to be done, by the count of `order`; 0 if it
    was refused or never sent, infinite while it may have happened or not. `at`: the time of its answer
    """

    def __init__(self, sets, weakens, deletes):
        self.sets, self.weakens, self.deletes = sets, weakens, deletes
        self.sent, self.ended, self.at = next(order), float("inf"), None

    def done(self):
        self.ended, self.at = next(order), time.time()

    def may_have_happened(self):
        return self.ended != 0

    def is_done(self):
        return 0 < self.ended < float("inf")


class Made:
    """A PUT, or a DELETE without an id (`md5` is None), and what became of the version it made. `version` is the id it
    was answered, None if none was. `refused`: it was never sent, so it made no version
    """

    def __init__(self, key, md5, size, sets):
        self.key, self.md5, self.size = key, md5, size
        self.version, self.refused, self.after_kill = None, False, False
        self.attempts = [Attempt(sets, None, False)]

    def __str__(self):
        return f"{self.key} {self.version}"

    def attempt(self, sets, weakens=None, deletes=False):
        made = Attempt(sets, weakens, deletes)
        with lock:
            self.attempts.append(made)
        return made

    def others(self, attempt):
        with lock:
            return [a for a in self.attempts if a is not attempt and a.may_have_happened()]

    def may_be_refused(self, attempt):
        """Whether a lock may explain that `attempt` was refused: a change of the retention only another retention, a
        DELETE a hold too, and a change of the hold none. Governance explains no refusal of a bypass
        """
        modes = (COMPLIANCE,) if attempt.weakens == "bypass" else (GOVERNANCE, COMPLIANCE)
        return "hold" not in attempt.sets and any(
            ("retention" in a.sets and a.sets["retention"][0] in modes) or
            (attempt.deletes and a.sets.get("hold") == "ON") for a in self.others(attempt))

    def may_be_weakened(self, attempt, how):
        return any(a.weakens == how and a.ended >= attempt.sent for a in self.others(attempt))

    def retentions(self):
        """Those acknowledged that nothing but time may have ended."""
        return [a.sets["retention"] for a in self.attempts if a.is_done() and "retention" in a.sets and
                (a.sets["retention"][0] == COMPLIANCE or not self.may_be_weakened(a, "bypass"))]

    def on_hold(self):
        """Whether a hold was acknowledged that nobody may have lifted."""
        return any(a.is_done() and a.sets.get("hold") == "ON" and not self.may_be_weakened(a, "lift")
                   for a in self.attempts)

    def removed_at(self):
        """When its deletion was first answered, None if none was."""
        return min((a.at for a in self.attempts if a.deletes and a.is_done()), default=None)

    def may_be_removed(self):
        return any(a.deletes and a.may_have_happened() for a in self.attempts)

    def may_have(self, stored):
        """Whether each part of the lock `stored` was asked for, and the hold not lifted since."""
        asked = self.others(None)
        retention = stored.retention is None or any(a.sets.get("retention") == stored.retention for a in asked)
        lifted = [a.sent for a in asked if a.is_done() and a.sets.get("hold") == "OFF"]
        hold = stored.hold is None or any(
            a.sets.get("hold") == stored.hold and
            (stored.hold == "OFF" or not any(sent > a.ended for sent in lifted)) for a in asked)
        return retention and hold


class Lock:
    """The lock that a GET showed."""

    def __init__(self, answer):
        mode, until = answer.get("ObjectLockMode"), answer.get("ObjectLockRetainUntilDate")
        self.retention = None if mode is None and until is None else (mode, until and until.timestamp())
        self.hold = answer.get("ObjectLockLegalHoldStatus")

    def __str__(self):
        return f"{self.retention}, hold {self.hold}"

    def protects(self, at, bypass=False):
        return self.hold == "ON" or (self.retention is not None and self.retention[1] > at and
                                     (self.retention[0] == COMPLIANCE or not bypass))


class Failure:
    """A request that was not answered, or by a 5xx: when it began and ended, and with what."""

    def __init__(self, gateway, started, name):
        self.gateway, self.started, self.name, self.ended = gateway, started, name, time.time()


class Refused(Exception):
    """The gateway took no connection, so the request was not sent."""


lock = threading.Lock()
order = itertools.count(1)
writes = []        # every Made that was sent
# By key, those of them with a version, in the order of their answers, but for those that a deleter has taken
answered = {key: [] for key in KEYS}
deleting = []      # the versions being deleted
wrong = []         # answers that no other request explains
counts = Counter()  # what was answered in the load
failures = []
kill_given = None  # when the kill was given
log = open(os.path.join(cluster_dir, "object-lock.log"), "w", buffering=1)


def note(started, gateway, what, outcome):
    log.write(f"{datetime.fromtimestamp(started):%H:%M:%S.%f} {(time.time() - started) * 1000:.0f} ms {gateway} "
              f"{what}: {outcome}\n")


def send(what, call):
    """Sends `call(client)` through one of the gateways that run; its answer, None if that is lost or a 5xx. Raises
    Refused if it was not sent, and ClientError for a 4xx
    """
    gateway = random.choice(list(running))
    started = time.time()
    try:
        answer = call(running_clients[gateway])
        note(started, gateway, what, answer.get("VersionId", "done"))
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


def change(made, attempt, what, call):
    """Sends a request about a version, and notes in `attempt` what it was answered: True if it was done, False if it
    was refused or not sent, None if nobody knows
    """
    try:
        answer = send(f"{what} {made}", call)
    except Refused:
        attempt.ended = 0
        return False
    except ClientError as e:
        attempt.ended = 0
        code = e.response["Error"]["Code"]
        if code == "AccessDenied" and made.may_be_refused(attempt):
            with lock:
                counts["DELETEs refused" if attempt.deletes else "changes of a retention refused"] += 1
        elif not (code == "NoSuchVersion" and not attempt.deletes and made.may_be_removed()):
            with lock:
                wrong.append(f"{what} {made} was answered {e}, which nothing explains")
        return False
    if answer is None:
        return None
    attempt.done()
    return True


def delete(made, bypass):
    attempt = made.attempt({}, "bypass" if bypass else None, deletes=True)
    options = {"BypassGovernanceRetention": True} if bypass else {}
    return change(made, attempt, "DELETE, bypassing," if bypass else "DELETE", lambda s3: s3.delete_object(
        Bucket=BUCKET, Key=made.key, VersionId=made.version, **options))


def retention_from_now(mode):
    # In whole seconds, as the headers have it
    return mode, float(int(time.time()) + RETENTION)


def as_date(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc)


# ---- The load

def write_once():
    key = random.choice(KEYS)
    if random.random() < 0.1:
        made = Made(key, None, None, {})
        what, call = f"DELETE {key}", lambda s3: s3.delete_object(Bucket=BUCKET, Key=key)
    else:
        # Random, so that no two requests send the same
        body = os.urandom(random.choices(list(SIZES), list(SIZES.values()))[0])
        sets, options = {}, {}
        if random.random() < 0.25:
            kind = random.choice([GOVERNANCE, COMPLIANCE, "hold", "both"])
            if kind != "hold":
                sets["retention"] = retention_from_now(COMPLIANCE if kind == COMPLIANCE else GOVERNANCE)
                options |= {"ObjectLockMode": sets["retention"][0],
                            "ObjectLockRetainUntilDate": as_date(sets["retention"][1])}
            if kind in ("hold", "both"):
                sets["hold"] = "ON"
                options["ObjectLockLegalHoldStatus"] = "ON"
        made = Made(key, hashlib.md5(body).hexdigest(), len(body), sets)
        what = f"PUT {key} {len(body)} {made.md5} {sets}"
        call = lambda s3: s3.put_object(Bucket=BUCKET, Key=key, Body=body, **options)
    with lock:
        made.after_kill = kill_given is not None
        writes.append(made)
    try:
        answer = send(what, call)
    except Refused:
        made.refused = True
        made.attempts[0].ended = 0
        return
    if answer is not None:
        check(answer.get("VersionId") is not None, f"{what} was answered no version id: {answer}")
        check(made.md5 is not None or answer.get("DeleteMarker"), f"{what} was answered no delete marker: {answer}")
        with lock:
            # Before others can know of it
            made.attempts[0].done()
            made.version = answer["VersionId"]
            answered[key].append(made)


def lock_once():
    with lock:
        objects = [m for m in deleting if m.md5 is not None] if random.random() < 0.5 else []
        if not objects:
            objects = [m for m in answered[random.choice(KEYS)] if m.md5 is not None]
        made = None if not objects else objects[-1] if random.random() < 0.5 else random.choice(objects)
    if made is None:
        time.sleep(0.05)
        return
    kind = random.choices(["governance", "compliance", "to compliance", "hold", "lift"], [30, 20, 5, 25, 20])[0]
    if kind in ("hold", "lift"):
        status = "ON" if kind == "hold" else "OFF"
        attempt = made.attempt({"hold": status}, "lift" if kind == "lift" else None)
        done = change(made, attempt, f"hold {status}", lambda s3: s3.put_object_legal_hold(
            Bucket=BUCKET, Key=made.key, VersionId=made.version, LegalHold={"Status": status}))
        name = "holds" if kind == "hold" else "lifts"
    else:
        mode, until = retention_from_now(GOVERNANCE if kind == "governance" else COMPLIANCE)
        bypass = kind == "to compliance"
        attempt = made.attempt({"retention": (mode, until)}, "bypass" if bypass else None)
        options = {"BypassGovernanceRetention": True} if bypass else {}
        done = change(made, attempt, f"{kind} until {until:.0f}", lambda s3: s3.put_object_retention(
            Bucket=BUCKET, Key=made.key, VersionId=made.version,
            Retention={"Mode": mode, "RetainUntilDate": as_date(until)}, **options))
        name = "retentions"
    if done:
        with lock:
            counts[name] += 1


def delete_once():
    of_key = answered[random.choice(KEYS)]
    with lock:
        if of_key:
            place = len(of_key) - 1 if random.random() < 0.5 else random.randrange(len(of_key))
            made = of_key.pop(place)
            deleting.append(made)
        else:
            made = None
    if made is None:
        time.sleep(0.05)
        return
    done = delete(made, random.random() < 0.25)
    with lock:
        deleting.remove(made)
        if done:
            counts["DELETEs by id"] += 1
        elif done is False:
            # So the version must still be there, unless a later DELETE takes it
            of_key.insert(place, made)


second_endpoint = re.search(r"^S3_ENDPOINT=(\S+)$", cluster("gateway-start", "second"), re.MULTILINE).group(1)
running_clients = {"validation": client(endpoint), "second": client(second_endpoint)}
running = ("validation", "second")
gateways()
s3 = running_clients["validation"]
s3.create_bucket(Bucket=BUCKET, ObjectLockEnabledForBucket=True)
check(s3.get_object_lock_configuration(Bucket=BUCKET)["ObjectLockConfiguration"] == {"ObjectLockEnabled": "Enabled"},
      "the bucket was made without Object Lock")

until = time.time() + LOAD


def repeat(once):
    while time.time() < until:
        once()


with ThreadPoolExecutor(WRITERS + LOCKERS + DELETERS) as pool:
    clients = [pool.submit(repeat, once) for once, count in
               ((write_once, WRITERS), (lock_once, LOCKERS), (delete_once, DELETERS)) for _ in range(count)]
    time.sleep(KILL_AFTER)
    kill_given = time.time()
    try:
        cluster("gateway-kill", "second")
    finally:
        running = ("validation",)
    say(f"killed second after {KILL_AFTER} s of load")
for ended in clients:
    ended.result()

unsure = [a for w in writes for a in w.attempts if a.ended == float("inf")]
say(f"sent {sum(w.md5 is not None for w in writes)} PUTs, {sum(w.md5 is None for w in writes)} DELETEs without an id, "
    f"{sum(len(w.attempts) - 1 for w in writes)} requests about a version; {len(unsure)} of all were not answered")
for (gateway, failure), count in sorted(Counter((f.gateway, f.name) for f in failures).items()):
    say(f"not answered by {gateway}: {count} x {failure}")


def by_the_kill(failure):
    """Whether the kill explains it: a connection to "second" that broke, or was refused, after the kill was given."""
    return failure.gateway == "second" and failure.ended >= kill_given and \
        failure.name in (ConnectionClosedError.__name__, EndpointConnectionError.__name__)


others = [f"{f.name} of {f.gateway} after {f.ended - f.started:.1f} s" for f in failures if not by_the_kill(f)]
check(not others, f"{len(others)} requests failed, and not by the kill: {others[:5]}")
# A connection that broke but began after the kill was given may be an old one that a new request found closed
interrupted = sum(f.name == ConnectionClosedError.__name__ and f.started < kill_given for f in failures)
check(interrupted, "the kill interrupted no request that began before it")
say(f"the kill interrupted {interrupted} requests that began before it")
done = [w for w in writes if w.version is not None]
load = {f"PUTs of {size} bytes": sum(w.size == size for w in done) for size in SIZES}
load |= {"PUTs with a lock": sum(bool(w.attempts[0].sets) for w in done),
         "PUTs after the kill": sum(w.md5 is not None and w.after_kill for w in done)}
load |= {kind: counts[kind] for kind in ("retentions", "holds", "lifts", "DELETEs by id", "DELETEs refused",
                                        "changes of a retention refused")}
say("answered: " + ", ".join(f"{count} {kind}" for kind, count in load.items()))
check(all(load[kind] >= least for kind, least in LEAST.items()), f"too small a load, at least {LEAST} is needed")

# ---- What must be there

ids = Counter(w.version for w in done)
check(max(ids.values()) == 1, f"ids answered to more than one request: {[i for i, n in ids.items() if n > 1]}")
by_version = {w.version: w for w in done}
by_md5 = {w.md5: w for w in writes if w.md5 is not None}


def listed():
    """All versions and markers of the bucket: whether each is a marker, by key and id."""
    found = {}
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=BUCKET):
        for kind in ("Versions", "DeleteMarkers"):
            for v in page.get(kind, []):
                check((v["Key"], v["VersionId"]) not in found, f"listed twice: {v['Key']} {v['VersionId']}")
                found[v["Key"], v["VersionId"]] = kind == "DeleteMarkers"
    return found


def look(when):
    """Checks what is stored against what was answered. The versions there: each Made, with its Lock."""
    faults, there = [], {}
    versions = listed()

    def read(version):
        answer = s3.get_object(Bucket=BUCKET, Key=version[0], VersionId=version[1])
        return hashlib.md5(answer["Body"].read()).hexdigest(), Lock(answer)

    with ThreadPoolExecutor(8) as pool:
        contents = {version: pool.submit(read, version) for version, is_marker in versions.items() if not is_marker}
    now = time.time()  # what was in force after the last read was so at each
    for (key, version), is_marker in versions.items():
        name, made = f"{key} {version}", by_version.get(version)
        if is_marker:
            if made is None:
                # Of a DELETE that was not answered. It is taken for one of these, no matter which
                made = next((w for w in writes if w.key == key and w.md5 is None and w.version is None
                             and not w.refused), None)
            if made is None or made.md5 is not None or made.key != key:
                faults.append(f"a marker that nobody made: {name}")
                continue
            stored = Lock({})
        else:
            try:
                md5, stored = contents[key, version].result()
            except (ClientError, BotoCoreError) as e:
                faults.append(f"not readable: {name}: {e}")
                continue
            of_content = by_md5.get(md5)
            if made is None:
                made = of_content
            if made is None or made is not of_content or made.key != key or made.refused:
                faults.append(f"content that nobody sent to it: {name}, MD5 {md5}")
                continue
            if not made.may_have(stored):
                faults.append(f"{name} has a lock that nobody asked for, or lifted: {stored}")
        if made.version is None:
            # Nobody could name it but this script from now on, so it has the very lock that its PUT asked for
            asked = made.attempts[0].sets
            if (stored.retention, stored.hold) != (asked.get("retention"), asked.get("hold")):
                faults.append(f"{name}, of a PUT that was not answered, has {stored}, not {asked}")
            made.version = version
            by_version[version] = made
        elif made.version != version:
            faults.append(f"doubled: {name} is of the request that was answered {made.version}")
            continue
        there[made] = stored

    in_force = 0
    for made in by_version.values():
        stored, removed = there.get(made), made.removed_at()
        if stored is None and not made.may_be_removed():
            faults.append(f"lost: {made}, {made.md5 or 'a marker'}")
        if stored is not None and removed is not None:
            faults.append(f"still there after its deletion was answered: {made}")
        for mode, end in made.retentions():
            if removed is not None and removed < end - MARGIN:
                faults.append(f"deleted {end - removed:.1f} s before the end of {mode}: {made}")
            if end > now:
                in_force += 1
                kept = stored is not None and stored.retention is not None and stored.retention[0] == mode and \
                    stored.retention[1] >= end
                if not kept:
                    faults.append(f"{made} is {'gone' if stored is None else stored}, not under {mode} until {end}")
        if made.on_hold():
            in_force += 1
            if stored is None or stored.hold != "ON":
                faults.append(f"{made} is {'gone' if stored is None else stored}, not on hold")

    faults += wrong
    for fault in faults:
        say(f"fault: {fault}")
    check(not faults, f"{when}: {len(faults)} faults")
    kinds = Counter("on hold" if stored.hold == "ON" else stored.retention[0].lower() if stored.protects(now) else
                    "free" for stored in there.values())
    say(f"{when}: {len(there)} versions and markers are there as answered ({dict(kinds)}), {in_force} locks "
        "acknowledged are in force")
    return there


def judge(made, stored, bypass, started, removed):
    """Checks that a DELETE that began at `started` and is answered by now did what the lock `stored` says."""
    what = f"{made}, {stored}, {'with' if bypass else 'without'} bypass"
    if removed:
        check(not stored.protects(time.time() + MARGIN, bypass), f"deleted though locked: {what}")
    else:
        check(stored.protects(started - MARGIN, bypass), f"free, but not deleted: {what}")


def try_delete(made, stored, bypass=False):
    started = time.time()
    removed = delete(made, bypass)
    check(removed is not None, f"no answer to the DELETE of {made}")
    judge(made, stored, bypass, started, removed)
    return removed


def try_delete_all(batch, bypass=False):
    """The same with one DeleteObjects; how many it deleted."""
    attempts = {m: m.attempt({}, "bypass" if bypass else None, deletes=True) for m in batch}
    started = time.time()
    answer = s3.delete_objects(Bucket=BUCKET, BypassGovernanceRetention=bypass, Delete={
        "Objects": [{"Key": m.key, "VersionId": m.version} for m in batch]})
    note(started, "validation", f"DeleteObjects of {len(batch)}", f"{len(answer.get('Errors', []))} errors")
    errors = {e["VersionId"]: e["Code"] for e in answer.get("Errors", [])}
    check(set(errors.values()) <= {"AccessDenied"}, f"DeleteObjects: {answer.get('Errors')}")
    deleted = {d["VersionId"] for d in answer.get("Deleted", [])}
    check(deleted | set(errors) == {m.version for m in batch} and not deleted & set(errors),
          "DeleteObjects did not answer for each version once")
    for made, stored in batch.items():
        if made.version in deleted:
            attempts[made].done()
        else:
            attempts[made].ended = 0
        judge(made, stored, bypass, started, made.version in deleted)
    return len(deleted)


there = look("after the load")

# ---- Just what is free can be deleted

singly = {m: stored for m, stored in there.items() if KEYS.index(m.key) % 2 == 0}
batched = [(m, stored) for m, stored in there.items() if m not in singly]
with ThreadPoolExecutor(8) as pool:
    removed = sum(pool.map(lambda item: try_delete(*item), singly.items()))
for n in range(0, len(batched), 1000):
    removed += try_delete_all(dict(batched[n:n + 1000]))
say(f"DELETE and DeleteObjects of all {len(there)} removed the {removed} that were free")
there = look("without the free ones")
check(there, "no locked version is left")
with ThreadPoolExecutor(8) as pool:
    removed = sum(pool.map(lambda item: try_delete(*item, bypass=True),
                           [(m, stored) for m, stored in there.items() if m in singly]))
say(f"a bypass removed {removed} under governance")
check(removed, "no version under governance was left to bypass")

# ---- The dates pass

there = look("after the bypass")
try:
    s3.delete_bucket(Bucket=BUCKET)
    check(False, "the bucket was deleted with locked versions in it")
except ClientError as e:
    check(e.response["Error"]["Code"] == "BucketNotEmpty", f"DeleteBucket: {e}")


def at_its_date(item):
    """Tries to delete the version in the last second before its date, and right after. Whether the first was refused"""
    made, stored = item
    time.sleep(max(0.0, stored.retention[1] - 1 - time.time()))
    if try_delete(made, stored):
        return False
    refused_in_time = time.time() < stored.retention[1]
    time.sleep(max(0.0, stored.retention[1] + MARGIN - time.time()))
    check(try_delete(made, stored), f"not deleted after its date: {made}, {stored}")
    return refused_in_time


dated = sorted(((m, stored) for m, stored in there.items() if stored.hold != "ON" and stored.retention is not None),
               key=lambda item: item[1].retention[1])
with ThreadPoolExecutor(32) as pool:
    in_time = sum(pool.map(at_its_date, dated))
check(in_time, "no version was tried in the last second before its date")
say(f"{len(dated)} versions were deleted after their dates, {in_time} of them refused in the second before")

wait_until_drained("the dates passed")
rows = gateways()
check(rows["second"].caretaker == "validation", f"validation does not look after second: {rows['second'].line}")
there = look("with both queues empty")
check(there and all(stored.hold == "ON" for stored in there.values()), "not just what is on hold is left")
ends = max((stored.retention[1] for stored in there.values() if stored.retention is not None), default=0)
time.sleep(max(0.0, ends + MARGIN - time.time()))

# ---- The holds are lifted, and the bucket is emptied

for bypass in (False, True):
    check(try_delete_all(there, bypass) == 0, "a version on hold was deleted")
for made in there:
    attempt = made.attempt({"hold": "OFF"}, "lift")
    check(change(made, attempt, "hold OFF", lambda s3: s3.put_object_legal_hold(
        Bucket=BUCKET, Key=made.key, VersionId=made.version, LegalHold={"Status": "OFF"})), f"not lifted: {made}")
there = look("with the holds lifted")
removed = try_delete_all(there)
check(not listed(), "the bucket is not empty")
s3.delete_bucket(Bucket=BUCKET)
check(BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]], "the bucket is listed after its deletion")
say(f"lifted the holds of {removed} versions, and removed these and then the bucket")
wait_until_drained("the bucket's deletion")
print("PASS object-lock")
PYTHON
child_pid=$!
wait "$child_pid" || status=$?
child_pid=
exit $status
