#!/usr/bin/env bash
#
# Runs one of async-s3-server's client smoke scripts against amoebas3 on three real Aspen hosts: brings up
# scripts/cluster.sh with the smoke key, runs $ASYNC_S3_DIR/scripts/smoke/<client>.sh against its endpoint, and takes
# the cluster down on exit however it ends. Exits with the smoke script's status (77: skipped, its client is missing).
#
#   scripts/smoke.sh rclone        # aws-cli, boto3, mc, mountpoint-s3, rclone, registry, restic, s3fs; and the
#                                    applications duckdb, pyarrow, delta, iceberg, spark, loki, thanos: what the
#                                    library has
#
# Environment: ASYNC_S3_DIR (default ../async-s3-server), and those of scripts/cluster.sh.
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
async_s3_dir=$(cd "${ASYNC_S3_DIR:-$repo_root/../async-s3-server}" && pwd)

client=${1:-}
script="$async_s3_dir/scripts/smoke/$client.sh"
if [[ -z $client || ! -f $script ]]; then
  clients=$(cd "$async_s3_dir/scripts/smoke" && ls -- *.sh | sed 's/\.sh$//' | tr '\n' ' ')
  echo "usage: $0 <client>, one of: $clients" >&2
  exit 2
fi
source "$async_s3_dir/scripts/lib/keys.sh"

trap '"$repo_root/scripts/cluster.sh" down' EXIT
up=$("$repo_root/scripts/cluster.sh" up --key "$SMOKE_ACCESS_KEY:$SMOKE_SECRET_KEY")
endpoint=$(sed -n 's/^S3_ENDPOINT=//p' <<< "$up")

status=0
S3_ENDPOINT=$endpoint "$script" || status=$?
exit $status
