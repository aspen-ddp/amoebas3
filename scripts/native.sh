#!/usr/bin/env bash
#
# Checks on three real Aspen hosts that an application's SQL rows and S3 objects change together or not at all, also
# when it is killed: brings up scripts/cluster.sh and runs, as its gateway "app", the application in native-test/. That
# has 8 workers on 200 contracts, each a row of an amoebasqlite database and an object of 1 KiB, 64 KiB or 5 MiB, put,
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
# - no transaction was lost, stored twice, or stored though it was reported failed: each row that a transaction read, in
#   whatever life of the application, and each at the end, is as the last answered transaction of its contract left it,
#   or one after that which was not answered. Which of the two it was may not change later
# - over HTTP, through "validation", the buckets list just the objects that the rows have, and each reads back with the
#   MD5 and size of its row
# - nothing else failed: no change was refused that its row did not explain, and the application never ended by itself
# Exits 77 when boto3 (through uv, as async-s3-server's boto3 smoke test runs it) or amoebasqlite's jar is not
# available: run "sbt publishLocal" in ../amoebasqlite for that.
#
#   scripts/native.sh
#   scripts/native.sh --replay <directory>        judge only the transactions in the app-<n>.out and the check-1.out
#                                                 of an earlier run, without a cluster
#
# Environment: ASYNC_S3_DIR (default ../async-s3-server), and those of scripts/cluster.sh but AMOEBAS3_SERVE_ARGS, which
# this script sets. The application's output is in <cluster directory>/app-<n>.out, one file for each start, and that
# of its checks in check-<n>.out.
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
async_s3_dir=$(cd "${ASYNC_S3_DIR:-$repo_root/../async-s3-server}" && pwd)
source "$async_s3_dir/scripts/lib/keys.sh"
source "$repo_root/scripts/lib/classpath.sh"

python=(uv run --no-project --quiet --with boto3 python -I)
if ! command -v uv > /dev/null || ! "${python[@]}" -c 'import boto3'; then
  echo "SKIP native: needs uv and boto3" >&2
  exit 77
fi

replay=
if (( $# > 0 )); then
  [[ $# == 2 && $1 == --replay && -d $2 ]] || { echo "usage: scripts/native.sh [--replay <directory>]" >&2; exit 2; }
  replay=$2
fi

# The version that build.sbt asks for
sqlite_version=$(sed -n 's/^val amoebaSqliteVersion = "\(.*\)"$/\1/p' "$repo_root/build.sbt")
sqlite_jar="$HOME/.ivy2/local/io.github.aspen-ddp/amoebasqlite_3/$sqlite_version/jars/amoebasqlite_3.jar"
if [[ -z $replay && ! ( -n $sqlite_version && -f $sqlite_jar ) ]]; then
  echo "SKIP native: needs $sqlite_jar: run \"sbt publishLocal\" in a checkout of amoebasqlite" >&2
  exit 77
fi

cluster_dir=${AMOEBAS3_CLUSTER_DIR:-$repo_root/target/cluster}
[[ $cluster_dir == /* ]] || cluster_dir="$PWD/$cluster_dir"
grace=20s
take_over=15s
export AMOEBAS3_SERVE_ARGS="--data-grace-period $grace --take-over-after $take_over"

# As in scripts/takeover.sh: each step runs in the background and is waited for, so that a signal is acted on at once,
# and the step is stopped before the cluster is taken down. That also kills an application left over, by its pid file.
# A step is looked up among the jobs, as a signal may come before its pid could be noted
cluster=
build_dir=
cleanup() {
  local pid
  for pid in $(jobs -pr); do
    kill "$pid" 2> /dev/null || true
    wait "$pid" 2> /dev/null || true
  done
  [[ -z $build_dir ]] || rm -rf "$build_dir"
  # Until this script brings one up, a cluster is somebody else's
  [[ -z $cluster ]] || "$repo_root/scripts/cluster.sh" down
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

app_classpath=
endpoint=
if [[ -z $replay ]]; then
  echo "[native $(date +%T)] building the application" >&2
  build_dir=$(mktemp -d)
  built="$build_dir/sbt.out"
  (cd "$repo_root" && exec sbt -batch --error 'export nativeTest/Runtime/fullClasspath') > "$built" 2>&1 &
  wait $! || { cat "$built" >&2; echo "FAIL native: the application could not be built" >&2; exit 1; }
  app_classpath=$(grep '^/' "$built" | tail -n 1) \
    || { cat "$built" >&2; echo "FAIL native: sbt exported no classpath" >&2; exit 1; }
  app_classpath=$(private_classpath "$app_classpath" "$build_dir/jars")

  cluster=1
  "$repo_root/scripts/cluster.sh" up --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY" > /dev/null &
  wait $!
  endpoint=$(cat "$cluster_dir/endpoint")
fi

# A profile named in the environment would be looked for in the empty files, and fail the client
unset AWS_PROFILE AWS_DEFAULT_PROFILE
status=0
APP_CLASSPATH="$app_classpath" AWS_ACCESS_KEY_ID="$SMOKE_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$SMOKE_SECRET_KEY" \
  AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null \
  "${python[@]}" - "$endpoint" "${replay:-$cluster_dir}" "$repo_root" "$grace" "$take_over" "$replay" <<'PYTHON' &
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
from contextlib import contextmanager
from datetime import datetime

import boto3
from botocore.config import Config

endpoint, cluster_dir, repo_root, grace, take_over, replay_only = sys.argv[1:7]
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



class Stop:
    """A SIGTERM ends the script by an exception, so that what it runs is stopped first. While `held` it waits: a
    process is being started, or stopped, and would be left over."""

    held = False
    asked = False

    @classmethod
    def signalled(cls, *_):
        cls.asked = True
        if not cls.held:
            sys.exit(143)

    @classmethod
    def release(cls):
        cls.held = False
        if cls.asked:
            sys.exit(143)


signal.signal(signal.SIGTERM, Stop.signalled)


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

@contextmanager
def application(mode, out):
    """The application, running, its output going to the file `out`. It is killed at the end, if it has not ended."""
    java = os.path.join(os.environ.get("JAVA_HOME", ""), "bin", "java")
    process = None
    Stop.held = True
    try:
        with open(out, "w") as output:
            process = subprocess.Popen(
                [java if os.access(java, os.X_OK) else shutil.which("java"), "--enable-native-access=ALL-UNNAMED",
                 "-Xmx2g", "-cp", os.environ["APP_CLASSPATH"], "io.github.aspen_ddp.amoebas3.nativetest.NativeApp",
                 mode, "--config", CONFIG, "--service", "validation", "--gateway", "app", "--key",
                 os.environ["AWS_ACCESS_KEY_ID"], "--data-grace-period", grace, "--take-over-after", take_over],
                stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT)
        with open(PID_FILE, "w") as f:
            f.write(str(process.pid))
        Stop.release()
        yield process
    finally:
        Stop.held = True
        if process:
            process.kill()
            process.wait()
            if os.path.exists(PID_FILE):
                os.remove(PID_FILE)
        Stop.release()


def lines_of(out):
    """The whole lines of `out`: a kill may have cut off the last."""
    with open(out, errors="replace") as f:
        return f.read().split("\n")[:-1]


class Attempt:
    """One run of a transaction's block that read its row, and what became of its commit."""

    def __init__(self, n, key, read):
        self.n, self.key, self.read = n, key, read
        self.tried = None  # the state that its commit was to leave; None if the block did not come so far
        # "committed"; "failed" or "rerun" (the block ran again), after which it can never be stored; "unknown",
        # "broken", or None (cut off by the kill), after which it may have been, or may yet be
        self.outcome = None


class Life:
    """What the application printed from a start to its kill."""

    def __init__(self, out):
        self.out = os.path.basename(out)
        self.attempts = []  # in the order in which they ran, one at a time
        self.ended = {}
        latest = {}
        for line in lines_of(out):
            if match := re.fullmatch(r"begun (\d+) (contract-\d+) (.+)", line):
                if match[1] in latest:
                    latest[match[1]].outcome = "rerun"
                latest[match[1]] = Attempt(*match.groups())
                self.attempts.append(latest[match[1]])
            elif match := re.fullmatch(r"trying (\d+) (contract-\d+) (.+)", line):
                latest[match[1]].tried = match[3]
            elif match := re.match(r"(committed|failed|unknown|broken) (\d+) ", line):
                self.ended[match[2]] = (match[1], line)
                if match[2] in latest:
                    latest[match[2]].outcome = match[1]
        self.under_way = [attempt for attempt in latest.values() if attempt.outcome is None]
        self.committing = [attempt for attempt in self.under_way if attempt.tried]

    def count(self, how):
        return sum(ended == how for ended, _ in self.ended.values())


def replay(lives, rows):
    """Follows each contract through all attempts of all lives, in their order, to the `rows` found at the end. What
    does not fit is a transaction that was lost, stored twice, or stored though it was reported failed.

    Every commit writes the head of the database and requires it as its block read it, and a block reads the newest
    committed state. So an attempt without an answer can still be stored after another has read the state before it,
    but not once any later one has committed. The application commits one at its start, and one at its check, before
    it reads a contract."""
    wrong = []
    possible = {}  # by contract, the states that it may have
    late = {}  # by contract, those of them that attempts without an answer may yet store
    left_in = {}  # by contract, the life whose commit was the last one answered
    read_later = Counter()  # by life, how many contracts it left were read again in a later one, before another commit

    for number, life in enumerate(lives, 1):
        late.clear()
        for attempt in life.attempts:
            key, read = attempt.key, attempt.read
            states = possible.get(key, {"none"})
            if read not in states:
                wrong.append(f"{life.out}: transaction {attempt.n} read {key} as {read}, "
                             f"not {' or '.join(sorted(states))}")
            if left_in.get(key, number) != number:
                read_later[left_in.pop(key)] += 1
            if read in late.get(key, ()):
                del late[key]  # It was stored, and so no other that had read the state before it can be
            possible[key] = {read} | late.get(key, set())
            if attempt.outcome == "committed":
                if attempt.tried is None:
                    wrong.append(f"{life.out}: transaction {attempt.n} committed without having tried to")
                    continue
                possible[key] = {attempt.tried}
                late.clear()
                left_in[key] = number
            elif attempt.tried and attempt.outcome not in ("failed", "rerun"):
                possible[key].add(attempt.tried)
                late.setdefault(key, set()).add(attempt.tried)

    for key in sorted(set(possible) | set(rows)):
        states = possible.get(key, {"none"})
        if rows.get(key, "none") not in states:
            wrong.append(f"at the end {key} is {rows.get(key, 'none')}, not {' or '.join(sorted(states))}")
    for line in wrong[:10]:
        say(f"wrong: {line}")
    check(not wrong, f"{len(wrong)} times a contract was not as its transactions left it")
    say(f"{sum(len(life.attempts) for life in lives)} times a transaction read its contract, and {len(possible)} "
        "contracts at the end: each was as the transactions before had left it")
    say("contracts that a life left, and a later one read before it changed them: "
        + ", ".join(f"{read_later[number]} of life {number}" for number in range(1, len(lives))))


def live(n, last):
    """Runs the application until it is killed; what it printed."""
    out = os.path.join(cluster_dir, f"app-{n}.out")
    started = time.time()
    with application("run", out) as process:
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
    life = Life(out)
    say(f"{'stopped' if last else 'killed'} the application {moment - ready:.1f} s after it was ready, which took "
        f"{ready - started:.1f} s: {life.count('committed')} transactions committed, {life.count('failed')} failed, "
        f"{life.count('unknown')} of unknown outcome, {len(life.under_way)} under way, {len(life.committing)} of them "
        "committing")
    return life


def app_check(n):
    """Runs the application's check, which must pass; the rows that it found, by key."""
    out = os.path.join(cluster_dir, f"check-{n}.out")
    with application("check", out) as process:
        code = process.wait(timeout=600)
    lines = lines_of(out)
    for line in lines:
        if re.match("wrong: |checked ", line):
            say(f"check: {line}")
    check(code == 0 and any(re.fullmatch(r"checked \d+ rows and \d+ objects: 0 wrong", line) for line in lines),
          f"the application's check exited {code}: {out}")
    rows = rows_of(out)
    check(len(rows) >= LEAST_ROWS, f"only {len(rows)} rows, too few to tell anything")
    return rows


def rows_of(out):
    return dict(line.split(" ", 2)[1:] for line in lines_of(out) if line.startswith("row "))


def wait_for_caretaker():
    """Returns once "validation" looks after "app", which is down."""
    until = time.time() + CARETAKER
    while gateways()["app"].caretaker != "validation":
        check(time.time() < until, f"validation does not look after app {CARETAKER} s after it was killed")
        time.sleep(1)


if replay_only:
    outs = [name for name in os.listdir(cluster_dir) if re.fullmatch(r"app-\d+\.out", name)]
    check(outs, f"no app-<n>.out in {cluster_dir}")
    replay([Life(os.path.join(cluster_dir, f"app-{n}.out")) for n in range(1, len(outs) + 1)],
           rows_of(os.path.join(cluster_dir, "check-1.out")))
    print("PASS native --replay", flush=True)
    sys.exit(0)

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
under_way = sum(bool(life.under_way) for life in lives[:KILLS])
committing = sum(bool(life.committing) for life in lives[:KILLS])
say(f"{committed} transactions committed; {under_way} of {KILLS} kills came while one was under way, {committing} of "
    "them during its commit")
for kind, count in sorted(Counter(line.split()[2] for life in lives for how, line in life.ended.values()
                                  if how == "committed").items()):
    say(f"committed: {count} of kind {kind}")

# ---- Rows and objects

broken = [line for life in lives for how, line in life.ended.values() if how == "broken"]
for line in broken:
    say(line)

rows = app_check(1)

check(not broken, f"{len(broken)} transactions failed as none may")
check(committed >= LEAST_COMMITTED, f"fewer than {LEAST_COMMITTED} transactions committed")
check(under_way > 0, "no kill came while a transaction was under way")
replay(lives, rows)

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
wait $! || status=$?
exit $status
