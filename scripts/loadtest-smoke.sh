#!/usr/bin/env bash
# k6 HTTP load smoke against a Docker-limited node (2 physical P-cores, 4 GiB RAM, no swap).
# Uses constant-arrival-rate open-model load. Prints one JSON report.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/loadtest-common.sh"
trap stop_load_node EXIT INT TERM
build_load_binaries
start_load_node
wait_load_node
export LOADTEST_MODE=load
export LOADTEST_WORKLOAD="${LOADGEN_WORKLOAD:-mixed}"
export LOADTEST_ORDER_SHARE="${LOADGEN_ORDER_SHARE:-60}"
export LOADTEST_RATE="${LOADGEN_RATE:-200}"
export LOADTEST_DURATION="${LOADGEN_DURATION:-10s}"
export LOADTEST_PRE_VUS="${LOADGEN_PRE_VUS:-200}"
export LOADTEST_MAX_VUS="${LOADGEN_MAX_VUS:-400}"
run_k6
