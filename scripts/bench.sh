#!/usr/bin/env bash
#
# Runs `amoebas3 bench` against a fresh scripts/cluster.sh cluster (object data on its FSIF pool) and takes the cluster
# down on exit however it ends. Arguments are those of `amoebas3 bench` (see ./amoebas3 bench --help), without --service
# and --config. Output also goes to target/bench/bench.log; the command's own files go where its --out says.
#
#   scripts/bench.sh rising-keys --concurrency 1,4 --duration 5s --warmup 2s --repeat 1
#   scripts/bench.sh all --gateways 2
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
dir=${AMOEBAS3_CLUSTER_DIR:-$repo_root/target/cluster}
[[ $dir == /* ]] || dir="$PWD/$dir"

mkdir -p "$repo_root/target/bench"
trap '"$repo_root/scripts/cluster.sh" down' EXIT
"$repo_root/scripts/cluster.sh" up > /dev/null

status=0
"$repo_root/amoebas3" bench "$@" --service validation --config "$dir/aspen-client-config.yaml" 2>&1 \
  | tee "$repo_root/target/bench/bench.log" || status=${PIPESTATUS[0]}
exit $status
