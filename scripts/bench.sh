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

# The bench runs in the background, so that the trap, however the script ends (an error, Ctrl-C, a kill), kills it
# before taking the cluster down: no bench JVM is left behind writing to hosts that are gone
bench_pid=
cleanup() {
  if [[ -n $bench_pid ]] && kill -0 "$bench_pid" 2>/dev/null; then
    kill "$bench_pid" 2>/dev/null || true
    wait "$bench_pid" 2>/dev/null || true
  fi
  "$repo_root/scripts/cluster.sh" down
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"$repo_root/scripts/cluster.sh" up > /dev/null

# The launcher execs java: $bench_pid is the bench's JVM. Its output goes through the tee
"$repo_root/amoebas3" bench "$@" --service validation --config "$dir/aspen-client-config.yaml" \
  > >(tee "$repo_root/target/bench/bench.log") 2>&1 &
bench_pid=$!
status=0
wait "$bench_pid" || status=$?
bench_pid=
exit $status
