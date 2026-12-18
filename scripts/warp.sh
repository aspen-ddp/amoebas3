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

trap '"$repo_root/scripts/cluster.sh" down' EXIT
up=$("$repo_root/scripts/cluster.sh" up --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY")
endpoint=$(sed -n 's/^S3_ENDPOINT=//p' <<< "$up")
host=${endpoint#http://}

common=(--host "$host" --access-key "$SMOKE_ACCESS_KEY" --secret-key "$SMOKE_SECRET_KEY" --region us-east-1
  --bucket warp --no-color)
sized=(--concurrent "${CONCURRENT:-16}" --duration "${DURATION:-60s}")

status=0
run() {
  local name=$1
  shift
  echo "== warp $name"
  "$warp" "$name" "${common[@]}" "$@" --benchdata "$out/$name" 2>&1 | tee "$out/$name.txt" || status=1
  [[ ${PIPESTATUS[0]} -eq 0 ]] || status=1
}

run put "${sized[@]}" --obj.size 1KiB
run get "${sized[@]}" --obj.size 1KiB
run multipart "${sized[@]}"
exit $status
