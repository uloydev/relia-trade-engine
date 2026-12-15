#!/usr/bin/env bash
# Shared Docker-backed node startup for k6 HTTP load and stress harnesses.
# Server resources: PERF_CPUS (default 0,2 = 2 physical P-cores) and PERF_MEM_MB (4096 MiB, no swap).
# The k6 client runs on the host network outside the server cpuset (CLIENT_CPUS default 4,5).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

PERF_CPUS="${PERF_CPUS:-0,2}"
PERF_MEM_MB="${PERF_MEM_MB:-4096}"
PERF_HARDWARE="${PERF_HARDWARE:-dev}"
PERF_RUNNER="${PERF_RUNNER:-docker}"
LOADGEN_IMAGE="${LOADGEN_IMAGE:-ubuntu:24.04}"
K6_IMAGE="${K6_IMAGE:-grafana/k6:latest}"
LOAD_PORT="${LOAD_PORT:-18080}"
LOAD_EMAIL="${LOAD_EMAIL:-trader@relia.local}"
LOAD_PASSWORD="${LOAD_PASSWORD:-relia-loadtest-pass}"
CLIENT_CPUS="${CLIENT_CPUS:-}"
NODE_CID=""
NODE_DATA_DIR=""

if [ -z "${PERF_GIT_SHA:-}" ] && command -v git >/dev/null 2>&1; then
  PERF_GIT_SHA="$(git rev-parse HEAD 2>/dev/null || true)"
fi
export PERF_CPUS PERF_MEM_MB PERF_HARDWARE PERF_RUNNER PERF_GIT_SHA
export LOAD_PORT LOAD_EMAIL LOAD_PASSWORD K6_IMAGE

build_load_binaries() {
  cargo build --quiet --release -p relia-node --bin relia-node
}

wait_load_node() {
  for _ in $(seq 1 120); do
    if curl -fsS "http://127.0.0.1:${LOAD_PORT}/healthz" >/dev/null 2>&1; then
      return 0
    fi
    if [ -n "$NODE_CID" ] && ! docker inspect "$NODE_CID" >/dev/null 2>&1; then
      echo "loadtest: node container exited early" >&2
      return 1
    fi
    sleep 0.25
  done
  echo "loadtest: node did not become healthy on port ${LOAD_PORT}" >&2
  return 1
}

start_load_node() {
  if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
    echo "loadtest: Docker is required (PERF_RUNNER=docker)" >&2
    exit 1
  fi
  for image in "$LOADGEN_IMAGE" "$K6_IMAGE"; do
    if ! docker image inspect "$image" >/dev/null 2>&1; then
      docker pull "$image" >/dev/null
    fi
  done
  NODE_DATA_DIR="$(mktemp -d "${TMPDIR:-/tmp}/relia-load-node.XXXXXX")"
  NODE_CID="$(docker run -d --rm \
    --name "relia-load-$$-${RANDOM}" \
    --cpuset-cpus="$PERF_CPUS" \
    --memory="${PERF_MEM_MB}m" \
    --memory-swap="${PERF_MEM_MB}m" \
    --user "$(id -u):$(id -g)" \
    --publish "127.0.0.1:${LOAD_PORT}:${LOAD_PORT}" \
    -e "RELIA_BIND=0.0.0.0:${LOAD_PORT}" \
    -e RELIA_DATA_DIR=/data \
    -e RELIA_SEED_FILE=/data/demo-seed.json \
    -e "RELIA_DEMO_EMAIL=${LOAD_EMAIL}" \
    -e "RELIA_DEMO_PASSWORD=${LOAD_PASSWORD}" \
    -e RUST_LOG=warn \
    -v "$PWD/target/release/relia-node:/usr/local/bin/relia-node:ro" \
    -v "$NODE_DATA_DIR:/data" \
    "$LOADGEN_IMAGE" /usr/local/bin/relia-node)"
}

stop_load_node() {
  if [ -n "$NODE_CID" ]; then
    docker rm -f "$NODE_CID" >/dev/null 2>&1 || true
  fi
  if [ -n "$NODE_DATA_DIR" ]; then
    rm -rf "$NODE_DATA_DIR"
  fi
}

run_k6() {
  local cpu_args=()
  if [ -n "$CLIENT_CPUS" ] && command -v taskset >/dev/null 2>&1 && taskset -c "$CLIENT_CPUS" true 2>/dev/null; then
    cpu_args=(--cpuset-cpus="$CLIENT_CPUS")
  fi
  docker run --rm --network host \
    "${cpu_args[@]}" \
    --ulimit nofile=65536:65536 \
    --user "$(id -u):$(id -g)" \
    -e "BASE_URL=http://127.0.0.1:${LOAD_PORT}" \
    -e "LOADGEN_EMAIL=${LOAD_EMAIL}" \
    -e "LOADGEN_PASSWORD=${LOAD_PASSWORD}" \
    -e LOADTEST_MODE -e LOADTEST_WORKLOAD -e LOADTEST_ORDER_SHARE -e LOADTEST_RATE -e LOADTEST_DURATION -e LOADTEST_VUS \
    -e LOADTEST_PRE_VUS -e LOADTEST_MAX_VUS -e LOADTEST_STRESS_RATES -e LOADTEST_STRESS_STAGE_SECONDS \
    -e PERF_HARDWARE -e PERF_RUNNER -e PERF_CPUS -e PERF_MEM_MB -e PERF_GIT_SHA \
    -e "LOADTEST_K6_IMAGE=${K6_IMAGE}" \
    -v "$PWD/loadtests:/scripts:ro" \
    "$K6_IMAGE" run --quiet /scripts/main.js
}
