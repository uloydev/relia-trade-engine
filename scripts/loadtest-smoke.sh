#!/usr/bin/env bash
# stdout contains only the measurement report. Dedicated warm-up and phase markers go to stderr.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/loadtest-common.sh"
trap stop_load_node EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
export LOADTEST_MODE=load
export LOADTEST_WORKLOAD="${LOADGEN_WORKLOAD:-mixed}"
export LOADTEST_ORDER_SHARE="${LOADGEN_ORDER_SHARE:-60}"
export LOADTEST_RATE="${LOADGEN_RATE:-200}"
export LOADTEST_PRE_VUS="${LOADGEN_PRE_VUS:-200}"
export LOADTEST_MAX_VUS="${LOADGEN_MAX_VUS:-400}"
if [[ $LOADTEST_PROFILE != smoke ]]; then
  export LOADTEST_DURATION="${LOADGEN_DURATION:-5m}"
  export LOADTEST_WARMUP_DURATION="${LOADGEN_WARMUP_DURATION:-30s}"
  [[ $LOADTEST_WORKLOAD == mixed && $LOADTEST_ORDER_SHARE == 60 ]] || die 'use mixed workload, order selector share 60'
  if [[ $LOADTEST_PROFILE == dedicated ]]; then
    [[ $LOADTEST_RATE == 200 ]] || die 'dedicated requires LOADGEN_RATE=200'
  else
    [[ $LOADTEST_RATE =~ ^[1-9][0-9]{0,7}$ ]] && (( LOADTEST_RATE >= 200 )) || die 'step requires integer rate >=200'
  fi
  for n in "$LOADTEST_PRE_VUS" "$LOADTEST_MAX_VUS"; do
    [[ $n =~ ^[1-9][0-9]{0,8}$ ]] || die 'VU counts must be positive integers'
  done
  (( LOADTEST_PRE_VUS <= LOADTEST_MAX_VUS )) || die 'LOADGEN_MAX_VUS < LOADGEN_PRE_VUS'
  duration_seconds() {
    [[ $1 =~ ^([1-9][0-9]{0,8})([sm])$ ]] || die 'use a positive duration in whole seconds (s) or minutes (m)'
    local n="${BASH_REMATCH[1]}"
    [[ ${BASH_REMATCH[2]} == s ]] || n=$((n * 60))
    printf '%s\n' "$n"
  }
  measured="$(duration_seconds "$LOADTEST_DURATION")"
  warmup="$(duration_seconds "$LOADTEST_WARMUP_DURATION")"
  (( measured >= 300 && warmup >= 30 )) || die 'dedicated needs at least 30s warm-up and 5m measurement'
else
  export LOADTEST_DURATION="${LOADGEN_DURATION:-10s}"
  export LOADTEST_WARMUP_DURATION=0s
fi
start_load_node
wait_load_node
if [[ $LOADTEST_PROFILE != smoke ]]; then
  printf 'loadtest: %s starting warm-up (%s)\n' "$(date -u +%FT%TZ)" "$LOADTEST_WARMUP_DURATION" >&2
  LOADTEST_PROFILE=smoke LOADTEST_DURATION="$LOADTEST_WARMUP_DURATION" run_k6 >&2
  boundary_metrics() {
    printf 'loadtest: %s %s measurement (%s)\n' "$(date -u +%FT%TZ)" "$1" "$LOADTEST_DURATION" >&2
    local metrics ticks
    metrics=$(curl -fsS --max-time 5 "$BASE_URL/metrics") || die 'measurement boundary scrape failed'
    awk '/^(raft_last_applied|snapshots_total|raft_snapshot_index|raft_purged_index|ticks_ingested_total) /' <<<"$metrics" >&2
    ticks=$(awk '$1 == "ticks_ingested_total" {print $2}' <<<"$metrics")
    [[ $ticks =~ ^(0|[1-9][0-9]*)$ ]] || die 'missing ticks_ingested_total counter'
    printf '%s\n' "$ticks"
  }
  before=$(boundary_metrics starting)
  status=0
  run_k6 || status=$?
  after=$(boundary_metrics finished)
  (( after > before )) || die 'no tick progression during measurement'
  exit "$status"
fi
run_k6
