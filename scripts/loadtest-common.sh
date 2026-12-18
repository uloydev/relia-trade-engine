#!/usr/bin/env bash
# Docker k6 client; either start a disposable Docker node or use the operator's running node.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source scripts/benchmark-wal-dir.sh

die() { printf 'loadtest: %s\n' "$*" >&2; exit 1; }

LOADTEST_PROFILE="${LOADTEST_PROFILE:-smoke}"
PERF_RUNNER="${PERF_RUNNER:-docker}"
LOADGEN_IMAGE="${LOADGEN_IMAGE:-ubuntu:24.04}"
# grafana/k6 v2.4.0, commit dd9395906d
PINNED_K6_IMAGE=grafana/k6@sha256:3d8e5c7f1d53ec59408c2ffbd9943602a0985ffcbd4a2430ec00f3ffca89796e
K6_IMAGE="${K6_IMAGE:-$PINNED_K6_IMAGE}"
LOAD_PORT="${LOAD_PORT:-18080}"
LOAD_EMAIL="${LOAD_EMAIL:-trader@relia.local}"
LOAD_PASSWORD="${LOAD_PASSWORD:-relia-loadtest-pass}"
CLIENT_CPUS="${CLIENT_CPUS:-}"
NODE_CID=""
NODE_DATA_DIR=""

case "$PERF_RUNNER" in
  docker)
    PERF_CPUS="${PERF_CPUS:-0,2}"
    PERF_MEM_MB="${PERF_MEM_MB:-4096}"
    PERF_HARDWARE="${PERF_HARDWARE:-dev}"
    PERF_GIT_SHA="${PERF_GIT_SHA:-$(git rev-parse HEAD 2>/dev/null || true)}"
    BASE_URL="http://127.0.0.1:${LOAD_PORT}"
    ;;
  external)
    [[ ${LOADTEST_DISPOSABLE:-} == 1 ]] || die 'set LOADTEST_DISPOSABLE=1 only for a disposable benchmark node'
    [[ -n ${BASE_URL:-} ]] || die 'external requires explicit BASE_URL'
    BASE_URL="${BASE_URL%/}"
    origin='^https?://([a-zA-Z0-9._-]+|\[[a-fA-F0-9:]+\])(:[0-9]+)?$'
    [[ $BASE_URL =~ $origin ]] || die 'set BASE_URL to the external HTTP(S) origin (no credentials, path or query)'
    ;;
  *) die 'PERF_RUNNER must be docker or external' ;;
esac
[[ $K6_IMAGE =~ @sha256:[0-9a-f]{64}$ ]] || die 'K6_IMAGE must be pinned by digest'
case "$LOADTEST_PROFILE" in
  smoke) ;;
  dedicated|step)
    [[ $PERF_RUNNER == external ]] || die 'dedicated requires PERF_RUNNER=external'
    [[ $K6_IMAGE == "$PINNED_K6_IMAGE" ]] || die 'dedicated requires the repository-pinned k6 image'
    for key in PERF_HARDWARE PERF_GIT_SHA PERF_CPUS CLIENT_CPUS PERF_MEM_MB PERF_TOPOLOGY PERF_STORAGE PERF_CPU_SETTINGS PERF_STATE; do
      [[ ${!key:-} =~ [^[:space:]] ]] || die "dedicated requires explicit $key"
    done
    [[ $PERF_HARDWARE != dev && $PERF_TOPOLOGY == single-voter ]] || die 'dedicated requires a named host and PERF_TOPOLOGY=single-voter'
    [[ $PERF_GIT_SHA =~ ^[0-9a-f]{40}$ ]] || die 'PERF_GIT_SHA must be the full SHA of the running release binary'
    [[ $PERF_MEM_MB =~ ^[1-9][0-9]*$ ]] || die 'PERF_MEM_MB must be the server memory limit in MiB'
    export PERF_CLIENT_PLACEMENT="${PERF_CLIENT_PLACEMENT:-same-host}"
    python3 - "$PERF_CPUS" "$CLIENT_CPUS" "$PERF_CLIENT_PLACEMENT" <<'PY'
import re
import sys

def intervals(spec):
    if not re.fullmatch(r"[0-9]+(?:-[0-9]+)?(?:,[0-9]+(?:-[0-9]+)?)*", spec):
        sys.exit("loadtest: use CPU lists/ranges such as 0,2-3")
    spans = [(int(s.split('-')[0]), int(s.split('-')[-1])) for s in spec.split(',')]
    if any(lo > hi for lo, hi in spans):
        sys.exit("loadtest: reversed CPU range")
    return spans

server, client = map(intervals, sys.argv[1:3])
placement = sys.argv[3]
if placement not in ("same-host", "separate-host"):
    sys.exit("loadtest: PERF_CLIENT_PLACEMENT must be same-host or separate-host")
if placement == "same-host" and any(a <= d and c <= b for a, b in server for c, d in client):
    sys.exit("loadtest: server and client CPUs overlap")
PY
    ;;
  *) die 'LOADTEST_PROFILE must be smoke, dedicated or step' ;;
esac

export PERF_CPUS PERF_MEM_MB PERF_HARDWARE PERF_RUNNER PERF_GIT_SHA CLIENT_CPUS LOADTEST_PROFILE

wait_load_node() {
  for _ in $(seq 1 120); do
    if curl --connect-timeout 1 --max-time 2 -fsS "$BASE_URL/readyz" >/dev/null 2>&1; then
      return 0
    fi
    [[ $PERF_RUNNER != external ]] || die 'external node must already be running and ready'
    if [ -n "$NODE_CID" ] && ! docker inspect "$NODE_CID" >/dev/null 2>&1; then
      echo "loadtest: node container exited early" >&2
      return 1
    fi
    sleep 0.25
  done
  echo "loadtest: node did not become healthy at $BASE_URL" >&2
  return 1
}

start_load_node() {
  docker info >/dev/null 2>&1 || die 'Docker required for k6 (including external runner)'
  if [[ $PERF_RUNNER == external ]]; then return; fi
  check_benchmark_wal_dir "${TMPDIR:-/tmp}"
  NODE_DATA_DIR="$(mktemp -d "${TMPDIR:-/tmp}/relia-load-node.XXXXXX")"
  cargo build --quiet --locked --release -p relia-node --bin relia-node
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
    rm -rf -- "$NODE_DATA_DIR"
  fi
}

run_k6() {
  local cpu_args=()
  if [[ -n $CLIENT_CPUS ]]; then
    cpu_args=(--cpuset-cpus="$CLIENT_CPUS")
  fi
  docker run --rm --network host \
    "${cpu_args[@]}" \
    --ulimit nofile=65536:65536 \
    --user "$(id -u):$(id -g)" \
    -e "BASE_URL=$BASE_URL" \
    -e "LOADGEN_EMAIL=${LOAD_EMAIL}" \
    -e "LOADGEN_PASSWORD=${LOAD_PASSWORD}" \
    -e LOADTEST_MODE -e LOADTEST_WORKLOAD -e LOADTEST_ORDER_SHARE -e LOADTEST_RATE -e LOADTEST_DURATION -e LOADTEST_VUS \
    -e LOADTEST_PRE_VUS -e LOADTEST_MAX_VUS -e LOADTEST_STRESS_RATES -e LOADTEST_STRESS_STAGE_SECONDS \
    -e LOADTEST_PROFILE -e LOADTEST_WARMUP_DURATION -e CLIENT_CPUS \
    -e PERF_HARDWARE -e PERF_RUNNER -e PERF_CPUS -e PERF_MEM_MB -e PERF_GIT_SHA \
    -e PERF_TOPOLOGY -e PERF_STORAGE -e PERF_CPU_SETTINGS -e PERF_STATE -e PERF_CLIENT_PLACEMENT \
    -e "LOADTEST_K6_IMAGE=${K6_IMAGE}" \
    -v "$PWD/loadtests:/scripts:ro" \
    "$K6_IMAGE" run --quiet /scripts/main.js
}
