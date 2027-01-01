#!/usr/bin/env bash
#
# An amoebas3 system on this machine: three real Aspen hosts on loopback, one storage device each, loading amoebas3's
# jars, and one amoebas3 gateway serving S3 over them.
#
#   scripts/cluster.sh up [--segment-count N] [--key ID:SECRET ...]
#                                                 wipe the cluster directory, build, start the hosts, create the pools
#                                                 (metadata, and FSIF object data), the service "validation"
#                                                 and, for each --key, an account named after the key id with
#                                                 that key, start gateway "validation", which also takes a
#                                                 bucket from the hostname under "localhost" (bucket.localhost);
#                                                 prints S3_ENDPOINT=http://127.0.0.1:<port> on stdout.
#                                                 An ID must be a valid account name: 1 to 64 letters, digits, ".",
#                                                 "_" and "-", and not of the form of an account id (64 hex digits)
#   scripts/cluster.sh gateway-start <name>       start one more gateway of the service, or one that was killed, and
#                                                 print its S3_ENDPOINT. The name: 1 to 64 letters, digits, ".", "_"
#                                                 and "-"
#   scripts/cluster.sh gateway-kill <name>        kill -9 that gateway, which must run
#   scripts/cluster.sh status                     which processes run, and the endpoints
#   scripts/cluster.sh down                       kill every gateway and the hosts (crash-only), keeping their
#                                                 directories
#
# A failure anywhere in "up" kills what it started and exits non-zero, and one in "gateway-start" kills that gateway.
# Progress goes to stderr.
#
# Environment: AMOEBAS3_CLUSTER_DIR (default target/cluster), ASPEN_DIR (default ../aspen), AMOEBAS3_HOST_HEAP (each
# host's -Xmx, default 2g), AMOEBAS3_HOST_CACHE_MB (each host's object cache, default a quarter of its heap),
# AMOEBAS3_SERVE_ARGS (more options for the "serve" of the gateway that "up" or "gateway-start" starts, split at
# spaces, default none: for example "--data-grace-period 20s"). Under the cluster directory: host-X/ (each host's
# directory, logs in host-X/logs/host.log), host-X.out and gateway.out (process output), host-X.hprof or gateway.hprof
# (a heap dump, on OutOfMemoryError), build.log and commands.log (the setup's output), *.pid, endpoint, and
# aspen-client-config.yaml (the client config for ./amoebas3 and Aspen's commands: --config
# target/cluster/aspen-client-config.yaml). Those of a gateway other than "validation" are gateway-<name>.out, .hprof,
# .pid and .endpoint. A gateway started again keeps the output of its last run in gateway[-<name>].before.out. "up"
# first copies the last run's logs and heap dumps, not its storage, to <cluster directory>.prev.
#
# The hosts run Aspen from the classpath its ./aspen launcher caches (from $ASPEN_DIR's compiled classes); amoebas3's
# jars reach them through --load-jars. The gateways run from copies that "up" makes of the jars and classes that a build
# may overwrite (gateway-classpath, and its jars under gateway-jars/), so "sbt publishLocal" and "sbt compile" do not
# disturb them, and "gateway-start" starts the build that "up" found. Ports: the hosts use 7750-7752, 7760-7762 and
# 7770-7772.
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
source "$repo_root/scripts/lib/classpath.sh"
dir=${AMOEBAS3_CLUSTER_DIR:-$repo_root/target/cluster}
[[ $dir == /* ]] || dir="$PWD/$dir"
aspen_dir=${ASPEN_DIR:-$repo_root/../aspen}
host_heap=${AMOEBAS3_HOST_HEAP:-2g}
[[ $host_heap =~ ^([1-9][0-9]*)([gGmM])$ ]] || { echo "AMOEBAS3_HOST_HEAP must be like 2g or 4096m" >&2; exit 1; }
# Each host's object cache, written into its config: a quarter of its heap, Aspen's own default since d4aa5347 (before
# it, a quarter of the machine's memory, which filled a small heap with 4 MiB FSIF slices until OutOfMemoryError)
if [[ ${BASH_REMATCH[2]} == [gG] ]]; then heap_mb=$(( BASH_REMATCH[1] * 1024 )); else heap_mb=${BASH_REMATCH[1]}; fi
host_cache_mb=${AMOEBAS3_HOST_CACHE_MB:-$(( heap_mb / 4 ))}
[[ $host_cache_mb =~ ^[1-9][0-9]*$ ]] || { echo "AMOEBAS3_HOST_CACHE_MB must be a positive number of MB" >&2; exit 1; }
[[ $aspen_dir == /* ]] || aspen_dir="$PWD/$aspen_dir"

client="$dir/aspen-client-config.yaml"
hosts=(host-a host-b host-c)
declare -A port=([host-a]=7750 [host-b]=7760 [host-c]=7770)
read -ra serve_args <<< "${AMOEBAS3_SERVE_ARGS:-}"
jar_version=a8
service=validation
gateway=validation
# Aspen names a pool group's first pool <group>-1
pool_group=validation-pool
pool=$pool_group-1
data_pool_group=validation-data
data_pool=$data_pool_group-1
# An FSIF slot holds one object however small: one slot per segment. The data file grows only as slots are used, and
# each allocation-bitmap key covers 1024 slots, so many slots also spread allocations over many keys (64 here)
segment_count=65536
jars=()

log() { echo "[cluster $(date +%T)] $*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# Runs a command, logged as $1 (which leaves secrets out), with its output appended to commands.log, which is printed
# if it fails
run_logged() {
  echo "\$ $1" >> "$dir/commands.log"
  shift
  "$@" >> "$dir/commands.log" 2>&1 && return 0
  local status=$?
  grep -v '^WARNING: ' "$dir/commands.log" | tail -20 >&2
  return $status
}
run_aspen() { run_logged "aspen $*" "$aspen_dir/aspen" "$@"; }
run_amoebas3() { run_logged "amoebas3 $*" "$repo_root/amoebas3" "$@"; }

java_bin() {
  local j="${JAVA_HOME:+$JAVA_HOME/bin/java}"
  [[ -x $j ]] || j=$(command -v java)
  echo "$j"
}

pidfile() { echo "$dir/$1.pid"; }

# A pid file's process, if it still runs and is one of this cluster's (its command line names the cluster directory),
# so that a stale pid file never leads to killing an unrelated process that reused the pid
cluster_pid() {
  local pf; pf=$(pidfile "$1")
  [[ -f $pf ]] || return 1
  local pid; pid=$(cat "$pf")
  [[ -r /proc/$pid/cmdline ]] || return 1
  tr '\0' ' ' < "/proc/$pid/cmdline" | grep -qF -- "$dir" || return 1
  echo "$pid"
}

# Whether a process this run started still runs: right after the fork its command line is still this script's
alive() { kill -0 "$(cat "$(pidfile "$1")")" 2> /dev/null; }

kill_process() {
  local name=$1 pid
  if pid=$(cluster_pid "$name"); then
    kill -9 "$pid" 2> /dev/null || true
    while kill -0 "$pid" 2> /dev/null; do sleep 0.1; done
    log "killed $name (pid $pid)"
  fi
  rm -f "$(pidfile "$name")"
}

# The process name of gateway $1, which its files are named after
gateway_process() {
  if [[ $1 == "$gateway" ]]; then echo gateway; else echo "gateway-$1"; fi
}

endpoint_file() {
  if [[ $1 == "$gateway" ]]; then echo "$dir/endpoint"; else echo "$dir/gateway-$1.endpoint"; fi
}

# The names of the gateways other than "validation" that have a pid file: those started and not killed by this script
other_gateways() {
  local pf
  for pf in "$dir"/gateway-*.pid; do
    [[ -f $pf ]] || continue
    pf=$(basename "$pf" .pid)
    echo "${pf#gateway-}"
  done
}

cmd_down() {
  kill_process gateway
  local g
  for g in $(other_gateways); do kill_process "gateway-$g"; done
  local h
  for h in "${hosts[@]}"; do kill_process "$h"; done
}

cmd_status() {
  local name pid all=0 others
  others=$(other_gateways)
  for name in "${hosts[@]}" gateway ${others:+$(printf 'gateway-%s ' $others)}; do
    if pid=$(cluster_pid "$name"); then
      echo "$name: running (pid $pid)"
    else
      echo "$name: not running"
      all=1
    fi
  done
  echo "pools: $pool (metadata), $data_pool (object data, FSIF)"
  if cluster_pid gateway > /dev/null && [[ -f $dir/endpoint ]]; then
    echo "S3_ENDPOINT=$(cat "$dir/endpoint")"
  fi
  for name in $others; do
    if cluster_pid "gateway-$name" > /dev/null && [[ -f $(endpoint_file "$name") ]]; then
      echo "gateway-$name: S3_ENDPOINT=$(cat "$(endpoint_file "$name")")"
    fi
  done
  return $all
}

# The jars a host needs to load amoebas3's types: amoebas3's own, and every jar on amoebas3's runtime classpath that
# Aspen's classpath lacks (async-s3-server's core and netty, the netty codecs they use). Aspen's jar is left out: the
# hosts run Aspen itself.
host_jars() {
  local own
  own=$(ls "$repo_root"/target/scala-*/amoebas3_*.jar 2> /dev/null | grep -v -- '-sources\|-javadoc' | head -1)
  [[ -n $own ]] || die "sbt package made no amoebas3 jar under target/scala-*/"
  echo "$own"
  local aspen_names
  aspen_names=$(tr ':' '\n' < "$aspen_dir/target/aspen-classpath" | xargs -n1 basename | sort -u)
  local entry
  tr ':' '\n' < "$repo_root/target/amoebas3-classpath" | while read -r entry; do
    [[ $entry == *.jar ]] || continue
    local name; name=$(basename "$entry")
    [[ $name == aspen_3*.jar ]] && continue
    grep -qxF -- "$name" <<< "$aspen_names" || echo "$entry"
  done
}

install_jars() {
  local target="$dir/$1/jars/$jar_version"
  mkdir -p "$target"
  cp "${jars[@]}" "$target/"
}

start_host() {
  local h=$1
  grep -q '^object-cache-mb:' "$dir/$h/aspen-host-config.yaml" \
    || echo "object-cache-mb: $host_cache_mb" >> "$dir/$h/aspen-host-config.yaml"
  local cp; cp=$(cat "$aspen_dir/target/aspen-classpath")
  "$(java_bin)" --enable-native-access=ALL-UNNAMED -XX:+UseG1GC -Xmx"$host_heap" \
    -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath="$dir/$h.hprof" -cp "$cp" \
    io.github.aspen_ddp.aspen.cmdline.Main host --load-jars="$jar_version" "$dir/$h" >> "$dir/$h.out" 2>&1 &
  echo $! > "$(pidfile "$h")"
  disown
  log "started $h (pid $!)"
}

wait_http() {
  local h=$1 p=$(( ${port[$1]} + 1 ))
  local i
  for i in $(seq 1 120); do
    curl -sf "http://127.0.0.1:$p/bootstrap" > /dev/null && return 0
    alive "$h" || die "$h exited; see $dir/$h.out"
    sleep 0.5
  done
  die "$h did not answer on its HTTP port $p within 60 s; see $dir/$h.out"
}

host_ports() {
  local p=${port[$1]}
  echo --data-port "$p" --http-port $(( p + 1 )) --store-transfer-port $(( p + 2 ))
}

# Starts gateway $1, and returns once it listens, its endpoint in its endpoint file
start_gateway() {
  local name=$1 process out
  process=$(gateway_process "$name")
  out="$dir/$process.out"
  rm -f "$(endpoint_file "$name")"
  [[ ! -f $out ]] || mv "$out" "$dir/$process.before.out"
  local cp; cp=$(cat "$dir/gateway-classpath")
  "$(java_bin)" --enable-native-access=ALL-UNNAMED -XX:+UseG1GC -Xmx2g \
    -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath="$dir/$process.hprof" -cp "$cp" \
    io.github.aspen_ddp.amoebas3.cmdline.Main serve --config "$client" --host 127.0.0.1 --port 0 \
    --base-domain localhost "${serve_args[@]}" \
    "$service" "$name" > "$out" 2>&1 &
  echo $! > "$(pidfile "$process")"
  disown
  log "started gateway $name (pid $!)"

  local i line
  for i in $(seq 1 600); do
    line=$(grep -m1 -E '^listening on .+:[0-9]+$' "$out" || true)
    if [[ -n $line ]]; then
      echo "http://127.0.0.1:${line##*:}" > "$(endpoint_file "$name")"
      return 0
    fi
    alive "$process" || die "gateway $name exited before listening; see $out"
    sleep 0.2
  done
  die "gateway $name is not listening after 120 s; see $out"
}

# Whether a gateway may be named $1 (GatewayNames.validate)
valid_gateway_name() {
  local LC_ALL=C
  [[ $1 =~ ^[A-Za-z0-9._-]{1,64}$ ]]
}

started_process=
gateway_cleanup() {
  [[ -z $started_process ]] || kill_process "$started_process"
}

cmd_gateway_start() {
  (( $# == 1 )) && valid_gateway_name "$1" || die "gateway-start needs a gateway's name"
  local process; process=$(gateway_process "$1")
  [[ -f $client && -s $dir/gateway-classpath ]] || die "no cluster in $dir: run \"$0 up\" first"
  ! cluster_pid "$process" > /dev/null || die "gateway $1 already runs"
  trap gateway_cleanup EXIT
  started_process=$process
  start_gateway "$1"
  started_process=
  echo "S3_ENDPOINT=$(cat "$(endpoint_file "$1")")"
}

cmd_gateway_kill() {
  (( $# == 1 )) && valid_gateway_name "$1" || die "gateway-kill needs a gateway's name"
  local process; process=$(gateway_process "$1")
  cluster_pid "$process" > /dev/null || die "gateway $1 does not run"
  kill_process "$process"
}

# The last run's logs and heap dumps, without its storage, go to $dir.prev before "up" wipes $dir: a chained run
# must not destroy the evidence of the one before it
keep_logs() {
  [[ -d $dir ]] || return 0
  local prev="$dir.prev"
  rm -rf "$prev"
  mkdir -p "$prev"
  # Only the top level's process output, setup logs and heap dumps, and each host's logs/ directory: a store's RocksDB
  # write-ahead files are *.log too
  (cd "$dir" && find . -maxdepth 1 -type f \( -name '*.out' -o -name '*.log' -o -name '*.hprof' \) \
    -exec cp {} "$prev/" \;)
  local h
  for h in "$dir"/host-*/logs; do
    [[ -d $h ]] || continue
    mkdir -p "$prev/$(basename "$(dirname "$h")")"
    cp -r "$h" "$prev/$(basename "$(dirname "$h")")/"
  done
  log "kept the last run's logs in $prev"
}

# Whether an account may be named $1, as each --key's account is named after the key id (Accounts.validate)
valid_account_name() {
  local LC_ALL=C
  [[ $1 =~ ^[A-Za-z0-9._-]{1,64}$ && ! $1 =~ ^[0-9a-f]{64}$ ]]
}

up_done=0
up_cleanup() {
  if (( up_done == 0 )); then
    log "up failed: killing what it started"
    cmd_down
  fi
}

cmd_up() {
  local keys=()
  while (( $# > 0 )); do
    case $1 in
      --segment-count)
        (( $# >= 2 )) && [[ $2 =~ ^[1-9][0-9]*$ ]] || die "--segment-count needs a positive number"
        segment_count=$2
        shift 2
        ;;
      --key)
        (( $# >= 2 )) || die "--key needs ID:SECRET"
        [[ $2 == ?*:?* ]] || die "--key needs ID:SECRET"
        valid_account_name "${2%%:*}" || die "--key: the id \"${2%%:*}\" cannot be an account's name: 1 to 64" \
          "letters, digits, '.', '_' and '-', and not of the form of an account id"
        keys+=("$2")
        shift 2
        ;;
      *) die "unknown argument to up: $1" ;;
    esac
  done
  [[ -x $aspen_dir/aspen ]] || die "no Aspen launcher at $aspen_dir/aspen (set ASPEN_DIR)"
  [[ $dir != / ]] || die "AMOEBAS3_CLUSTER_DIR must not be /"

  trap up_cleanup EXIT
  cmd_down
  keep_logs
  rm -rf "$dir"
  mkdir -p "$dir"

  log "building amoebas3 (sbt package)"
  (cd "$repo_root" && sbt -batch package) > "$dir/build.log" 2>&1 || die "sbt package failed; see $dir/build.log"
  # Make each launcher refresh its classpath cache
  "$repo_root/amoebas3" --help > /dev/null 2>&1 || die "./amoebas3 --help failed"
  "$aspen_dir/aspen" --help > /dev/null 2>&1 || die "$aspen_dir/aspen --help failed"
  [[ -s $aspen_dir/target/aspen-classpath ]] || die "no classpath cache at $aspen_dir/target/aspen-classpath"
  [[ -s $repo_root/target/amoebas3-classpath ]] || die "no classpath cache at $repo_root/target/amoebas3-classpath"

  private_classpath "$(cat "$repo_root/target/amoebas3-classpath")" "$dir/gateway-jars" > "$dir/gateway-classpath" \
    || die "cannot copy the gateways' jars to $dir/gateway-jars"

  local host_jar_list
  host_jar_list=$(host_jars)
  mapfile -t jars <<< "$host_jar_list"
  log "jars for the hosts: $(for j in "${jars[@]}"; do basename "$j"; done | tr '\n' ' ')"

  log "bootstrapping host-a in $dir"
  # shellcheck disable=SC2046
  run_aspen bootstrap "$dir/host-a" host-a 127.0.0.1 replication 2 2 3 $(host_ports host-a) \
    --output-client-config "$client" || die "bootstrap failed"
  install_jars host-a
  start_host host-a
  wait_http host-a

  local h
  for h in host-b host-c; do
    log "adding $h"
    # shellcheck disable=SC2046
    run_aspen add-host --config "$client" "$dir/$h" "$h" 127.0.0.1 $(host_ports "$h") \
      || die "add-host $h failed"
    install_jars "$h"
    start_host "$h"
    wait_http "$h"
    mkdir -p "$dir/$h/storage-devices/dev0"
    run_aspen create-storage-device --config "$client" "$dir/$h" dev0 bootstrap \
      || die "create-storage-device $h failed"
  done

  log "creating $pool (replication, width 3, read 2, write 2) over the three devices"
  run_aspen create-pool-group --config "$client" "$pool_group" replication 3 2 2 bootstrap \
    --purpose "amoebas3 validation: the service's metadata" || die "create-pool-group $pool_group failed"
  run_aspen create-pool --config "$client" "$pool_group" || die "create-pool $pool_group failed"

  log "creating $data_pool (random-access-reed-solomon, width 3, read 2, write 2, FSIF,
      $segment_count slots, objects up to 8 MiB)"
  run_aspen create-pool-group --config "$client" "$data_pool_group" random-access-reed-solomon 3 2 2 bootstrap \
    --backend fsif --max-object-size 8388608 --segment-count "$segment_count" \
    --purpose "amoebas3 validation: object data" || die "create-pool-group $data_pool_group failed"
  run_aspen create-pool --config "$client" "$data_pool_group" || die "create-pool $data_pool_group failed"

  log "creating service $service"
  run_amoebas3 service-create --config "$client" --data-allocator "$data_pool" "$service" "$pool" \
    || die "service-create failed"
  local k
  for k in "${keys[@]}"; do
    run_amoebas3 account-create --config "$client" "$service" "${k%%:*}" || die "account-create ${k%%:*} failed"
    run_logged "amoebas3 key-add $service ${k%%:*} <secret>" \
      "$repo_root/amoebas3" key-add --config "$client" "$service" "${k%%:*}" "${k%%:*}" "${k#*:}" \
      || die "key-add ${k%%:*} failed"
  done
  (( ${#keys[@]} == 0 )) || log "added accounts and keys: $(for k in "${keys[@]}"; do printf '%s ' "${k%%:*}"; done)"

  start_gateway "$gateway"
  up_done=1
  log "cluster is up; gateway output in $dir/gateway.out"
  echo "S3_ENDPOINT=$(cat "$dir/endpoint")"
}

cmd=${1:-}
shift || true
case $cmd in
  up) cmd_up "$@" ;;
  down) cmd_down ;;
  gateway-start) cmd_gateway_start "$@" ;;
  gateway-kill) cmd_gateway_kill "$@" ;;
  status) cmd_status ;;
  *)
    echo "usage: $0 up [--segment-count N] [--key ID:SECRET ...] | gateway-start <name> | gateway-kill <name> |" \
      "status | down" >&2
    exit 2
    ;;
esac
