#!/usr/bin/env bash
# No network, containers, or builds. Test the runner, not the k6 measurements.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp="$(mktemp -d)"
trap 'rm -rf -- "$tmp"' EXIT
unset K6_IMAGE LOADGEN_DURATION LOADGEN_WARMUP_DURATION LOADGEN_RATE LOADGEN_WORKLOAD LOADGEN_ORDER_SHARE \
  LOADGEN_PRE_VUS LOADGEN_MAX_VUS PERF_CLIENT_PLACEMENT FAIL_PROFILE
export TRACE="$tmp/calls" LOADTEST_PROFILE=dedicated PERF_RUNNER=external LOADTEST_DISPOSABLE=1
export BASE_URL=http://127.0.0.1:18080 PERF_HARDWARE=test PERF_MEM_MB=4096 PERF_TOPOLOGY=single-voter
export PERF_GIT_SHA=1234567890123456789012345678901234567890 PERF_CPUS=0-2 CLIENT_CPUS=3-4
export PERF_CPU_SETTINGS=test PERF_STORAGE=test PERF_STATE=test
docker() {
  printf 'docker %s\n' "$1" >> "$TRACE"
  case "$1" in
    info) return 0 ;;
    run)
      [[ " $* " == *" --cpuset-cpus=$CLIENT_CPUS "* && " $* " == *' run --quiet /scripts/main.js '* ]] || return 99
      printf '%s %s\n' "$LOADTEST_PROFILE" "$LOADTEST_DURATION"
      [[ $LOADTEST_PROFILE != "${FAIL_PROFILE:-none}" ]] || return 42 ;;
    *) return 99 ;;
  esac
}
curl() {
  printf 'curl %s\n' "${*: -1}" >> "$TRACE"
  if [[ ${*: -1} == */metrics ]]; then
    printf 'ticks_ingested_total %s\n' "${FIXED_TICKS:-$(wc -l < "$TRACE")}"
  fi
}
cargo() { printf 'unexpected build\n' >> "$TRACE"; return 99; }
export -f docker curl cargo
run() {
  : > "$TRACE"
  env "$@" bash scripts/loadtest-smoke.sh > "$tmp/out" 2> "$tmp/log"
}
reject() {
  if run "$@" || [[ -s $TRACE ]]; then printf 'preflight did not reject %s\n' "$*" >&2; exit 1; fi
}
reject LOADTEST_DISPOSABLE=0
reject BASE_URL=
reject PERF_RUNNER=docker
reject PERF_HARDWARE=
reject PERF_GIT_SHA=invalid
reject PERF_TOPOLOGY=three-voter
reject CLIENT_CPUS=
reject CLIENT_CPUS=2-4
reject CLIENT_CPUS=4-2
reject K6_IMAGE=grafana/k6:latest
reject LOADGEN_DURATION=299s
reject LOADGEN_DURATION=bad
reject LOADGEN_WARMUP_DURATION=0s
reject LOADGEN_RATE=201
reject LOADGEN_WORKLOAD=orders
reject LOADGEN_ORDER_SHARE=80
reject LOADGEN_PRE_VUS=100 LOADGEN_MAX_VUS=99
reject LOADTEST_PROFILE=step LOADGEN_RATE=199

run
[[ $(<"$tmp/out") == 'dedicated 5m' ]]
grep -qx 'smoke 30s' "$tmp/log"
[[ $(grep -c '^docker run$' "$TRACE") == 2 ]]
run PERF_CLIENT_PLACEMENT=separate-host CLIENT_CPUS=0-2 LOADGEN_DURATION=6m
[[ $(<"$tmp/out") == 'dedicated 6m' ]]
run LOADTEST_PROFILE=smoke
[[ $(<"$tmp/out") == 'smoke 10s' && $(grep -c '^docker run$' "$TRACE") == 1 ]]
run LOADTEST_PROFILE=step LOADGEN_RATE=5000
[[ $(<"$tmp/out") == 'step 5m' ]]
if run LOADTEST_PROFILE=step FIXED_TICKS=12; then exit 1; fi
grep -q 'no tick progression' "$tmp/log"
rc=0; run FAIL_PROFILE=smoke || rc=$?
[[ $rc == 42 && ! -s $tmp/out && $(grep -c '^docker run$' "$TRACE") == 1 ]]
rc=0; run FAIL_PROFILE=dedicated || rc=$?
[[ $rc == 42 && $(<"$tmp/out") == 'dedicated 5m' ]]

if [[ $(stat -f -c %T /dev/shm) == tmpfs ]]; then
  if run LOADTEST_PROFILE=smoke PERF_RUNNER=docker TMPDIR=/dev/shm; then exit 1; fi
  grep -q 'is tmpfs' "$tmp/log"
  if TMPDIR=/dev/shm bash scripts/perf-smoke.sh 2> "$tmp/log"; then exit 1; fi
  grep -q 'is tmpfs' "$tmp/log"
fi
printf 'loadtest runner checks passed\n'
