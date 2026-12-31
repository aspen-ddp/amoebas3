#!/usr/bin/env bash
#
# Checks on three real Aspen hosts that an application's SQL rows and S3 objects change together or not at all, also
# when it is killed: brings up scripts/cluster.sh and runs, as its gateway "app", the application in native-test/. That
# has 8 workers on 200 contracts, each a row of an aspen-sqlite database and an object of 1 KiB, 64 KiB or 5 MiB, put,
# moved between two buckets or deleted together with its row, by one transaction each. It is killed with -9 at a random
# moment 5 to 15 s after its background work began, and started again, 8 times, then stopped by one more kill. Half the
# time it is started again at once, else once the gateway "validation" looks after "app", which it takes back then.
# Takes the cluster down on exit however it ends.
#
# Exits 0 only if
# - at least 200 transactions committed, and a kill came while one was under way
# - the application's own check finds an object for every row and a row for every object, the object with the ETag and
#   the size that its row has, and with bytes of that MD5: once right after the last kill, and again when the queues of
#   both gateways are empty, which they must be within 5 minutes (a wrong free comes only then)
# - each row is as the last transaction of its contract that was answered left it, or one that was not answered after
# - over HTTP, through "validation", the buckets list just the objects that the rows have, and each reads back with the
#   MD5 and size of its row
# - nothing else failed: no change was refused that its row did not explain, and the application never ended by itself
# Exits 77 when boto3 (through uv, as async-s3-server's boto3 smoke test runs it) or aspen-sqlite's jar is not
# available: run "sbt publishLocal" in ../aspen-sqlite for that.
#
#   scripts/native.sh
#
# Environment: ASYNC_S3_DIR (default ../async-s3-server), and those of scripts/cluster.sh but AMOEBAS3_SERVE_ARGS, which
# this script sets. The application's output is in <cluster directory>/app-<n>.out, one file for each start, and that
# of its checks in check-<n>.out.
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
async_s3_dir=$(cd "${ASYNC_S3_DIR:-$repo_root/../async-s3-server}" && pwd)
source "$async_s3_dir/scripts/lib/keys.sh"

python=(uv run --no-project --quiet --with boto3 python -I)
if ! command -v uv > /dev/null || ! "${python[@]}" -c 'import boto3'; then
  echo "SKIP native: needs uv and boto3" >&2
  exit 77
fi
if ! compgen -G "$HOME/.ivy2/local/io.github.aspen-ddp/aspen-sqlite_3/*/jars/aspen-sqlite_3.jar" > /dev/null; then
  echo "SKIP native: needs aspen-sqlite's jar: run \"sbt publishLocal\" in a checkout of it" >&2
  exit 77
fi

cluster_dir=${AMOEBAS3_CLUSTER_DIR:-$repo_root/target/cluster}
[[ $cluster_dir == /* ]] || cluster_dir="$PWD/$cluster_dir"
grace=20s
take_over=15s
export AMOEBAS3_SERVE_ARGS="--data-grace-period $grace --take-over-after $take_over"

echo "[native $(date +%T)] building the application" >&2
built=$(cd "$repo_root" && sbt -batch --error 'export nativeTest/Runtime/fullClasspath' 2>&1) \
  || { echo "$built" >&2; echo "FAIL native: the application could not be built" >&2; exit 1; }
app_classpath=$(grep '^/' <<< "$built" | tail -n 1) \
  || { echo "$built" >&2; echo "FAIL native: sbt exported no classpath" >&2; exit 1; }

# As in scripts/takeover.sh: each step runs in the background and is waited for, so that a signal is acted on at once,
# and the step is stopped before the cluster is taken down. That also kills an application left over, by its pid file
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
APP_CLASSPATH="$app_classpath" AWS_ACCESS_KEY_ID="$SMOKE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$SMOKE_SECRET_KEY" \
  AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null \
  "${python[@]}" - "$(cat "$cluster_dir/endpoint")" "$cluster_dir" "$repo_root" "$grace" "$take_over" <<'PYTHON' &
import hashlib
import os
import random
import re
import shutil
import signal
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime

import boto3
from botocore.config import Config

endpoint, cluster_dir, repo_root, grace, take_over = sys.argv[1:6]
BUCKETS = ["drafts", "archive"]
KILLS = 8
LEAST_COMMITTED = 200
# Of the 200 contracts, so that the checks have something to look at
LEAST_ROWS = 50
# How long the queues may take to empty
PATIENCE = 300
# How long the application may take from its start until its background work runs
START = 120
# How long "validation" may take until it looks after the killed application
CARETAKER = 60
CONFIG = os.path.join(cluster_dir, "aspen-client-config.yaml")
# cluster.sh knows a gateway's process by this file, so that its "down" would kill the application too
PID_FILE = os.path.join(cluster_dir, "gateway-app.pid")

# A signal ends the script by an exception, so that what it runs is stopped first
signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))


def say(message):
    print(f"[native {datetime.now():%H:%M:%S}] {message}", flush=True)


def check(condition, message):
    if not condition:
        sys.exit(f"FAIL native: {message}")


class Row:
    """A gateway's line of gateway-list."""

    def __init__(self, line):
        self.line = line
        self.name, self.id, self.age, self.caretaker, queue, waiting = line.split()
        self.queue, self.waiting = int(queue), int(waiting)


said = {}  # what was last said of each gateway


def gateways():
    """What gateway-list shows, by name. A line is said when it changed in more than the stamp's age."""
    ran = subprocess.run([os.path.join(repo_root, "amoebas3"), "gateway-list", "--config", CONFIG, "validation"],
                         stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    check(ran.returncode == 0, f"gateway-list exited {ran.returncode}: {ran.stdout}")
    lines = [line for line in ran.stdout.splitlines() if re.match(r"(validation|app) ", line)]
    rows = {row.name: row for row in map(Row, lines)}
    check(set(rows) == {"validation", "app"}, f"gateway-list does not show both gateways: {ran.stdout}")
    for row in rows.values():
        seen = (row.caretaker, row.queue, row.waiting)
        if said.get(row.name) != seen:
            said[row.name] = seen
            say(f"gateway-list: {row.line}")
    return rows


# ---- The application

def application(mode, out):
    """Starts the application, its output going to the file `out`."""
    java = os.path.join(os.environ.get("JAVA_HOME", ""), "bin", "java")
    with open(out, "w") as output:
        process = subprocess.Popen(
            [java if os.access(java, os.X_OK) else shutil.which("java"), "--enable-native-access=ALL-UNNAMED", "-Xmx2g",
             "-cp", os.environ["APP_CLASSPATH"], "io.github.aspen_ddp.amoebas3.nativetest.NativeApp", mode,
             "--config", CONFIG, "--service", "validation", "--gateway", "app", "--key",
             os.environ["AWS_ACCESS_KEY_ID"], "--data-grace-period", grace, "--take-over-after", take_over],
            stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT)
    with open(PID_FILE, "w") as f:
        f.write(str(process.pid))
    return process


def lines_of(out):
    """The whole lines of `out`: a kill may have cut off the last."""
    with open(out, errors="replace") as f:
        return f.read().split("\n")[:-1]


class Life:
    """What the application printed from a start to its kill."""

    def __init__(self, out):
        self.begun, self.trying, self.ended = set(), {}, {}
        self.states = []  # (key, the state it was to be left in, whether that was answered), in order
        for line in lines_of(out):
            if match := re.fullmatch(r"begun (\d+)", line):
                self.begun.add(match[1])
                # The block runs again, so what it tried before was not stored
                self.trying.pop(match[1], None)
            elif match := re.fullmatch(r"trying (\d+) (contract-\d+) (.+)", line):
                self.trying[match[1]] = (match[2], match[3])
            elif match := re.match(r"(committed|failed|unknown|broken) (\d+) ", line):
                self.ended[match[2]] = (match[1], line)
                tried = self.trying.pop(match[2], None)
                if tried and match[1] in ("committed", "unknown"):
                    self.states.append((*tried, match[1] == "committed"))
        # What is left was cut off by the kill, once its commit had begun
        self.states += [(*tried, False) for tried in self.trying.values()]

    def count(self, how):
        return sum(ended == how for ended, _ in self.ended.values())

    def unended(self):
        return self.begun - set(self.ended)


def live(n, last):
    """Runs the application until it is killed; what it printed."""
    out = os.path.join(cluster_dir, f"app-{n}.out")
    started = time.time()
    process = application("run", out)
    try:
        def wait_while(condition, seconds, what):
            until = time.time() + seconds
            while condition():
                check(process.poll() is None, f"the application ended by itself, exit code {process.returncode}: {out}")
                check(what is None or time.time() < until, f"{what}: {out}")
                time.sleep(0.02)

        wait_while(lambda: "ready" not in lines_of(out), START, f"the application is not ready after {START} s")
        ready = time.time()
        moment = ready + random.uniform(5, 15)
        wait_while(lambda: time.time() < moment, 0, None)
        check(process.poll() is None, f"the application ended by itself, exit code {process.returncode}: {out}")
    finally:
        process.kill()
        process.wait()
        os.remove(PID_FILE)
    life = Life(out)
    say(f"{'stopped' if last else 'killed'} the application {moment - ready:.1f} s after it was ready, which took "
        f"{ready - started:.1f} s: {life.count('committed')} transactions committed, {life.count('failed')} failed, "
        f"{life.count('unknown')} of unknown outcome, {len(life.unended())} under way, {len(life.trying)} of them "
        "committing")
    return life


def app_check(n):
    """Runs the application's check, which must pass; the rows that it found, by key."""
    out = os.path.join(cluster_dir, f"check-{n}.out")
    process = application("check", out)
    try:
        code = process.wait(timeout=600)
    finally:
        process.kill()
        process.wait()
        os.remove(PID_FILE)
    lines = lines_of(out)
    for line in lines:
        if re.match("wrong: |checked ", line):
            say(f"check: {line}")
    check(code == 0 and any(re.fullmatch(r"checked \d+ rows and \d+ objects: 0 wrong", line) for line in lines),
          f"the application's check exited {code}: {out}")
    rows = [line.split(" ", 2)[1:] for line in lines if line.startswith("row ")]
    check(len(rows) >= LEAST_ROWS, f"only {len(rows)} rows, too few to tell anything")
    return dict(rows)


def wait_for_caretaker():
    """Returns once "validation" looks after "app", which is down."""
    until = time.time() + CARETAKER
    while gateways()["app"].caretaker != "validation":
        check(time.time() < until, f"validation does not look after app {CARETAKER} s after it was killed")
        time.sleep(1)


s3 = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", config=Config(signature_version="s3v4"))
for bucket in BUCKETS:
    s3.create_bucket(Bucket=bucket)

lives = []
for n in range(1, KILLS + 2):
    lives.append(live(n, last=n > KILLS))
    if n <= KILLS and n % 2 == 0:
        wait_for_caretaker()
killed = time.time()

committed = sum(life.count("committed") for life in lives)
under_way = sum(bool(life.unended()) for life in lives[:KILLS])
committing = sum(bool(life.trying) for life in lives[:KILLS])
say(f"{committed} transactions committed; {under_way} of {KILLS} kills came while one was under way, {committing} of "
    "them during its commit")
for kind, count in sorted(Counter(line.split()[2] for life in lives for how, line in life.ended.values()
                                  if how == "committed").items()):
    say(f"committed: {count} of kind {kind}")

# ---- Rows and objects

rows = app_check(1)

broken = [line for life in lives for how, line in life.ended.values() if how == "broken"]
for line in broken:
    say(line)
check(not broken, f"{len(broken)} transactions failed as none may")
check(committed >= LEAST_COMMITTED, f"fewer than {LEAST_COMMITTED} transactions committed")
check(under_way > 0, "no kill came while a transaction was under way")

# What each contract may be, by what the application was answered. A transaction without an answer may have committed or
# not, until a later one of its contract is answered, which came after it
possible = {}
for life in lives:
    for key, state, answered in life.states:
        possible[key] = {state} if answered else possible.get(key, {"none"}) | {state}
check(set(rows) <= set(possible), f"rows that no transaction made: {sorted(set(rows) - set(possible))}")
lost = [f"{key} is {rows.get(key, 'none')}, not {' or '.join(sorted(states))}"
        for key, states in sorted(possible.items()) if rows.get(key, "none") not in states]
for line in lost[:10]:
    say(f"wrong: {line}")
check(not lost, f"{len(lost)} contracts are not as their last transaction left them")
say(f"all {len(possible)} contracts used are as their last transaction left them; "
    f"{sum(len(states) > 1 for states in possible.values())} of them had one without an answer last")

# ---- The queues

while any(row.queue or row.waiting for row in gateways().values()):
    check(time.time() < killed + PATIENCE, f"the queues are not empty {PATIENCE} s after the last kill")
    time.sleep(2)
say(f"both queues were empty {time.time() - killed:.0f} s after the last kill")

check(app_check(2) == rows, "the rows are not those of the first check")

# ---- Over HTTP

read = 0
listed = {}
for bucket in BUCKETS:
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
        for item in page.get("Contents", []):
            key = item["Key"]
            check(key not in listed, f"{key} is in both buckets")
            listed[key] = f"{bucket} {item['ETag'].strip(chr(34))} {item['Size']}"
            digest, size = hashlib.md5(), 0
            for chunk in s3.get_object(Bucket=bucket, Key=key)["Body"].iter_chunks(1024 * 1024):
                digest.update(chunk)
                size += len(chunk)
            check(f"{bucket} {digest.hexdigest()} {size}" == rows.get(key),
                  f"{bucket}/{key} reads as {digest.hexdigest()}, {size} bytes, over HTTP; its row: {rows.get(key)}")
            read += size
check(listed == rows, f"over HTTP the buckets list other objects than the rows have: {set(listed) ^ set(rows)}")
say(f"read {len(listed)} objects over HTTP, {read // (1024 * 1024)} MiB, each as its row says")
print("PASS native", flush=True)
PYTHON
child_pid=$!
wait "$child_pid" || status=$?
child_pid=
exit $status
