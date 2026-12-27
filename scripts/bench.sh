#!/usr/bin/env bash
#
# Runs `amoebas3 bench` against a fresh scripts/cluster.sh cluster (object data on its FSIF pool) and takes the cluster
# down on exit however it ends. Arguments are those of `amoebas3 bench` (see ./amoebas3 bench --help), without --service
# and --config. Output also goes to target/bench/bench.log; the command's own files go where its --out says.
#
# The cluster's own gateway is started with --take-over-after 30d: the bench leaves a finished gateway behind after each
# point, and doing their background work would disturb the points after it.
#
#   scripts/bench.sh rising-keys --concurrency 1,4 --duration 5s --warmup 2s --repeat 1
#   scripts/bench.sh all --gateways 2
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
dir=${AMOEBAS3_CLUSTER_DIR:-$repo_root/target/cluster}
[[ $dir == /* ]] || dir="$PWD/$dir"

mkdir -p "$repo_root/target/bench"

# Each step (the cluster's start, the bench) runs in the background and is waited for, so that a signal is acted on at
# once (bash defers traps while a foreground child runs) and the trap, however the script ends (an error, Ctrl-C, a
# kill), stops it before taking the cluster down: no bench JVM is left behind writing to hosts that are gone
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

export AMOEBAS3_SERVE_ARGS="--take-over-after 30d ${AMOEBAS3_SERVE_ARGS:-}"
step "$repo_root/scripts/cluster.sh" up > /dev/null

# The launcher execs java: the child is the bench's JVM. Its output goes through the tee
status=0
step "$repo_root/amoebas3" bench "$@" --service validation --config "$dir/aspen-client-config.yaml" \
  > >(tee "$repo_root/target/bench/bench.log") 2>&1 || status=$?
exit $status
