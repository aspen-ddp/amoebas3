#!/usr/bin/env bash
#
# Runs ceph's s3-tests against amoebas3 on three real Aspen hosts: brings up scripts/cluster.sh with the s3-tests keys,
# runs async-s3-server's runner against its endpoint with amoebas3's exceptions list, and takes the cluster down on exit
# however it ends. Exits with the runner's status: 0 when every test of the library's pass lists (Phase 1 and Phase 2)
# passed or is listed in scripts/s3-tests/exceptions.txt.
#
#   scripts/s3-tests.sh                  # the full run
#   scripts/s3-tests.sh -k bucket_list   # extra arguments go to pytest; only the pass-listed tests that ran are checked
#
# A day of a lifecycle rule lasts 10 s, for the gateway as for the tests that wait for objects to expire.
#
# Environment: ASYNC_S3_DIR (default ../async-s3-server), and those of scripts/cluster.sh and the library's
# scripts/s3-tests/run.sh but S3TESTS_LC_DAY, which this script sets. The runner's output is in
# $ASYNC_S3_DIR/target/s3-tests/.
set -euo pipefail

repo_root=$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
async_s3_dir=$(cd "${ASYNC_S3_DIR:-$repo_root/../async-s3-server}" && pwd)
source "$async_s3_dir/scripts/lib/keys.sh"

export S3TESTS_LC_DAY=10
export AMOEBAS3_SERVE_ARGS="${AMOEBAS3_SERVE_ARGS:-} --lifecycle-day ${S3TESTS_LC_DAY}s"

trap '"$repo_root/scripts/cluster.sh" down' EXIT
up=$("$repo_root/scripts/cluster.sh" up --key "$S3TESTS_MAIN_KEY:$S3TESTS_MAIN_SECRET" \
  --key "$S3TESTS_ALT_KEY:$S3TESTS_ALT_SECRET" --key "$S3TESTS_TENANT_KEY:$S3TESTS_TENANT_SECRET")
endpoint=$(sed -n 's/^S3_ENDPOINT=//p' <<< "$up")

status=0
S3_ENDPOINT=$endpoint S3TESTS_EXCEPTIONS="$repo_root/scripts/s3-tests/exceptions.txt" \
  "$async_s3_dir/scripts/s3-tests/run.sh" "$@" || status=$?
exit $status
