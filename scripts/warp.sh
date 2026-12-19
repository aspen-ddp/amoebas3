#!/usr/bin/env bash
#
# Runs MinIO's warp (put, get, multipart) against amoebas3 on three real Aspen hosts, as an end-to-end check with a
# client that is not ours: brings up scripts/cluster.sh (object data on its FSIF pool) with the smoke keys, runs the
# three benchmarks against its endpoint and takes the cluster down on exit however it ends. warp creates its bucket
# (`warp`) itself. Each benchmark's summary goes to target/warp/<benchmark>.txt, its own data file beside it.
# Exits 77 when warp is not installed, else 1 if a benchmark failed.
#
#   scripts/warp.sh
#   DURATION=10s scripts/warp.sh        # a shorter run
#
# Environment: WARP (the binary; default `warp` on PATH), DURATION (default 60s), CONCURRENT (default 16), ASYNC_S3_DIR
# (default ../async-s3-server), and those of scripts/cluster.sh.
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
async_s3_dir=$(cd "${ASYNC_S3_DIR:-$repo_root/../async-s3-server}" && pwd)
source "$async_s3_dir/scripts/lib/keys.sh"

warp=${WARP:-warp}
if ! command -v "$warp" > /dev/null
then
  echo "warp is not installed (https://github.com/minio/warp/releases); set WARP to its path" >&2
  exit 77
fi

out=$repo_root/target/warp
mkdir -p "$out"

# Each step (the cluster's start, a benchmark) runs in the background and is waited for, so that a signal is acted on
# at once (bash defers traps while a foreground child runs) and the trap stops it before taking the cluster down: no
# warp process is left behind
child_pid=
cleanup() {
  if [[ -n $child_pid ]] && kill -0 "$child_pid" 2>/dev/null; then
    kill "$child_pid" 2>/dev/null || true
    wait "$child_pid" 2>/dev/null || true
  fi
  "$repo_root/scripts/cluster.sh" down
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Runs its arguments as the current child; answers their status
step() {
  local status=0
  "$@" &
  child_pid=$!
  wait "$child_pid" || status=$?
  child_pid=
  return $status
}

up_file=$out/cluster-up.txt
step "$repo_root/scripts/cluster.sh" up --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY" > "$up_file"
endpoint=$(sed -n 's/^S3_ENDPOINT=//p' "$up_file")
host=${endpoint#http://}

common=(--host "$host" --access-key "$SMOKE_ACCESS_KEY" --secret-key "$SMOKE_SECRET_KEY" --region us-east-1
  --bucket warp --no-color)
sized=(--concurrent "${CONCURRENT:-16}" --duration "${DURATION:-60s}")

status=0
run() {
  local name=$1
  shift
  echo "== warp $name"
  # The child is warp itself; its output goes through the tee
  step "$warp" "$name" "${common[@]}" "$@" --benchdata "$out/$name" > >(tee "$out/$name.txt") 2>&1 || status=1
}

run put "${sized[@]}" --obj.size 1KiB
run get "${sized[@]}" --obj.size 1KiB
run multipart "${sized[@]}"
exit $status
