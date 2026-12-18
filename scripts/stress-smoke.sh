#!/usr/bin/env bash
# k6 stress smoke: constant-vus staircase mixed HTTP load against a Docker-limited node while
# sampling container CPU and memory. Prints one JSON report with stage curve, resources, and health.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/loadtest-common.sh"
[[ $LOADTEST_PROFILE == smoke && $PERF_RUNNER == docker ]] || die 'stress resource sampling requires the smoke profile and Docker-managed node'
STATS_FILE="$(mktemp "${TMPDIR:-/tmp}/relia-stress-stats.XXXXXX")"
STAGE_DIR="$(mktemp -d "${TMPDIR:-/tmp}/relia-stress-stages.XXXXXX")"
SAMPLER_PID=""
cleanup() {
  if [ -n "$SAMPLER_PID" ]; then
    kill "$SAMPLER_PID" >/dev/null 2>&1 || true
    wait "$SAMPLER_PID" >/dev/null 2>&1 || true
  fi
  stop_load_node
  rm -rf "$STATS_FILE" "$STAGE_DIR"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
start_load_node
wait_load_node
(
  while [ -n "$NODE_CID" ] && docker inspect "$NODE_CID" >/dev/null 2>&1; do
    line="$(docker stats --no-stream --format '{{.CPUPerc}}|{{.MemUsage}}' "$NODE_CID" 2>/dev/null || true)"
    if [ -n "$line" ]; then
      printf '%s\n' "$line" >> "$STATS_FILE"
    fi
    sleep 1
  done
) &
SAMPLER_PID=$!
export LOADTEST_MODE=vus
export LOADTEST_WORKLOAD="${LOADGEN_WORKLOAD:-mixed}"
export LOADTEST_ORDER_SHARE="${LOADGEN_ORDER_SHARE:-60}"
STAGE_SECONDS="${LOADGEN_STAGE_SECONDS:-3}"
VUS_STAGES="${LOADGEN_STRESS_VUS:-1,8,32,128}"
STAGE_INDEX=0
OLD_IFS="$IFS"
IFS=','
for vus in $VUS_STAGES; do
  IFS="$OLD_IFS"
  vus="$(echo "$vus" | tr -d '[:space:]')"
  if [ -z "$vus" ]; then
    continue
  fi
  export LOADTEST_VUS="$vus"
  export LOADTEST_PRE_VUS="$vus"
  export LOADTEST_DURATION="${STAGE_SECONDS}s"
  run_k6 > "$STAGE_DIR/stage-${STAGE_INDEX}.json"
  STAGE_INDEX=$((STAGE_INDEX + 1))
  IFS=','
done
IFS="$OLD_IFS"
kill "$SAMPLER_PID" >/dev/null 2>&1 || true
wait "$SAMPLER_PID" >/dev/null 2>&1 || true
SAMPLER_PID=""
HEALTH_OK=false
if curl -fsS "http://127.0.0.1:${LOAD_PORT}/healthz" >/dev/null 2>&1; then
  HEALTH_OK=true
fi
python3 - "$STAGE_DIR" "$STATS_FILE" "$HEALTH_OK" <<'PY'
import glob
import json
import re
import sys

stage_dir, stats_path, health_ok_flag = sys.argv[1:4]
stages = []
for path in sorted(glob.glob(f"{stage_dir}/stage-*.json")):
    stage = json.load(open(path, encoding="utf-8"))
    target = stage.get("stages", [{}])[0].get("target_vus")
    stage["target_vus"] = target
    stages.append(stage)

if not stages:
    raise SystemExit("stress-smoke: no stage reports")
base = dict(stages[0])
errors_codes = {}
for stage in stages:
    for code, count in (stage.get("error_codes") or {}).items():
        errors_codes[code] = errors_codes.get(code, 0) + count

cpu_peak = None
mem_peak_mb = None
sample_count = 0
unit_to_mb = {"B": 1 / (1024 * 1024), "KiB": 1 / 1024, "MiB": 1.0, "GiB": 1024.0}

def to_mb(value: str):
    match = re.match(r"\s*([0-9.]+)\s*([A-Za-z]+)", value)
    if not match:
        return None
    factor = unit_to_mb.get(match.group(2))
    if factor is None:
        return None
    return float(match.group(1)) * factor

for line in open(stats_path, encoding="utf-8"):
    line = line.strip()
    if not line:
        continue
    sample_count += 1
    cpu_text, mem_text = line.split("|", 1)
    try:
        cpu = float(cpu_text.strip().rstrip("%"))
        cpu_peak = cpu if cpu_peak is None else max(cpu_peak, cpu)
    except ValueError:
        pass
    used_mb = to_mb(mem_text.split("/")[0].strip())
    if used_mb is not None:
        mem_peak_mb = used_mb if mem_peak_mb is None else max(mem_peak_mb, used_mb)

report = {
    "mode": "stress",
    "executor": "constant-vus-stages",
    "workload": base.get("workload"),
    "vus_stages": [stage.get("target_vus") for stage in stages],
    "hardware": base.get("hardware"),
    "runner": base.get("runner"),
    "cpus": base.get("cpus"),
    "client_cpus": base.get("client_cpus"),
    "memory_limit_mb": base.get("memory_limit_mb"),
    "git_sha": base.get("git_sha"),
    "k6_image": base.get("k6_image"),
    "stages": stages,
    "summary": {
        "max_throughput_rps": max((stage.get("throughput_rps") or 0) for stage in stages),
        "worst_p99_ms": max((stage.get("latency_ms", {}).get("p99_ms") or 0) for stage in stages),
        "worst_order_ack_p99_ms": max((stage.get("order_ack_ms", {}).get("p99_ms") or 0) for stage in stages),
        "total_requests": sum(stage.get("requests") or 0 for stage in stages),
        "total_errors": sum(stage.get("errors") or 0 for stage in stages),
        "total_dropped_iterations": sum(stage.get("dropped_iterations") or 0 for stage in stages),
        "error_codes": errors_codes,
    },
    "resources": {
        "samples": sample_count,
        "max_cpu_percent": cpu_peak,
        "max_memory_used_mb": round(mem_peak_mb, 1) if mem_peak_mb is not None else None,
        "memory_limit_mb": base.get("memory_limit_mb"),
    },
    "health_ok": health_ok_flag == "true",
}
print(json.dumps(report))
PY
if [ "$HEALTH_OK" != "true" ]; then
  echo "stress-smoke: node health check failed after stress run" >&2
  exit 1
fi
