#!/usr/bin/env bash
# Performance smoke harness; prints one JSON report for all broker-core suites,
# including orders_apply, pending_trigger, valuation, replay, WAL, and raft commit.
# Pins the measured process to PERF_CPUS (default two physical P-cores: 0,2) and caps
# RAM at PERF_MEM_MB (default 4096 MiB) with swap disabled. Uses Docker when available
# (PERF_RUNNER=auto|docker|host) so cgroup v2 CPU and memory limits are enforced cleanly.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/benchmark-wal-dir.sh
export TMPDIR="${TMPDIR:-/tmp}"
check_benchmark_wal_dir "$TMPDIR"
CPUS="${PERF_CPUS:-0,2}"
MEM_MB="${PERF_MEM_MB:-4096}"
RUNNER="${PERF_RUNNER:-auto}"
IMAGE="${PERF_IMAGE:-ubuntu:24.04}"
export PERF_CPUS="$CPUS"
export PERF_MEM_MB="$MEM_MB"
export PERF_HARDWARE="${PERF_HARDWARE:-dev}"
if [ -z "${PERF_GIT_SHA:-}" ] && command -v git >/dev/null 2>&1; then
  PERF_GIT_SHA="$(git rev-parse HEAD 2>/dev/null || true)"
  export PERF_GIT_SHA
fi
cargo build --quiet --release -p relia-node --example perf_suite
BIN="target/release/examples/perf_suite"

run_host() {
  export PERF_RUNNER=host
  if command -v taskset >/dev/null 2>&1 && taskset -c "$CPUS" true 2>/dev/null; then
    (
      ulimit -v $((MEM_MB * 1024))
      exec taskset -c "$CPUS" "$BIN"
    )
  else
    echo "perf-smoke: taskset unavailable for CPUs $CPUS; running unpinned" >&2
    (
      ulimit -v $((MEM_MB * 1024))
      exec "$BIN"
    )
  fi
}

if [ "$RUNNER" = "host" ]; then
  run_host
  exit 0
fi
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
    docker pull "$IMAGE" >/dev/null
  fi
  TMP_HOST="$(mktemp -d "${TMPDIR:-/tmp}/relia-perf.XXXXXX")"
  trap 'rm -rf "$TMP_HOST"' EXIT
  export PERF_RUNNER=docker
  docker run --rm \
    --cpuset-cpus="$CPUS" \
    --memory="${MEM_MB}m" \
    --memory-swap="${MEM_MB}m" \
    --network=none \
    --user "$(id -u):$(id -g)" \
    -e TMPDIR=/tmp -e PERF_CPUS -e PERF_MEM_MB -e PERF_HARDWARE -e PERF_GIT_SHA -e PERF_RUNNER \
    -v "$PWD/$BIN:/usr/local/bin/perf_suite:ro" \
    -v "$TMP_HOST:/tmp" \
    "$IMAGE" /usr/local/bin/perf_suite
else
  if [ "$RUNNER" = "docker" ]; then
    echo "perf-smoke: Docker unavailable (PERF_RUNNER=docker)" >&2
    exit 1
  fi
  echo "perf-smoke: Docker unavailable; falling back to host limits" >&2
  run_host
fi
