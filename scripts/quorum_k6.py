"""One local Docker job for both the disposable responder and the disposable quorum leader."""

import asyncio
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import tempfile

from quorum_client import require


SCRIPT = Path(__file__).resolve().parents[1] / 'loadtests/main.js'
WINDOW_FILTER = Path(__file__).with_name('quorum_k6_windows.awk').resolve()
COLUMNS = ('issued_requests', 'measured_responses', 'dropped_iterations')
IMAGE = 'grafana/k6@sha256:3d8e5c7f1d53ec59408c2ffbd9943602a0985ffcbd4a2430ec00f3ffca89796e'
PIPE = asyncio.subprocess.PIPE
# Verify the kernel settings before reading credentials or running setup. Docker's
# --memory-reservation sets memory.low on v2, not the required throttle (memory.high).
ENTRY = '''set -eu
cd /sys/fs/cgroup
high=$(cat memory.high); max=$(cat memory.max); swap=$(cat memory.swap.max); cpus=$(cat cpuset.cpus.effective)
quota=$(cat cpu.max)
printf 'LIMITS %s %s %s %s %s\\n' "$high" "$max" "$swap" "$cpus" "$quota"
[ "$high $max $swap $cpus $quota" = "$2" ] || exit 78
IFS= read -r LOADGEN_PASSWORD; export LOADGEN_PASSWORD
rc=0
timeout_s=$1
run_k6() {
  timeout "$timeout_s" k6 run --no-usage-report --quiet \
    --system-tags=method,status,scenario,check,expected_response "$@" /client.js
}
if [ "${LOADTEST_QUALIFICATION_WINDOWS:-}" = 1 ]; then
  set -o pipefail
  exec 4>&1
  { run_k6 --out csv=/dev/fd/3 3>&1 >&4 || rc=$?; printf 'K6_EXIT %s\\n' "$rc" >&4; exit "$rc"; } |
    awk -v seconds="${LOADTEST_DURATION%s}" -f /windows.awk || rc=$?
else
  run_k6 || rc=$?
fi
printf 'PEAK %s\\n' "$(cat memory.peak)"
while read -r key value; do printf 'EVENT %s %s\\n' "$key" "$value"; done < memory.events
while read -r key value; do printf 'CPU %s %s\\n' "$key" "$value"; done < cpu.stat
exit "$rc"
'''


def job_env(address, run_id, rate, seconds, workload, pre_vus, max_vus):
    host, port = address
    require(ipaddress.IPv4Address(host).is_loopback and 0 < port <= 65535, 'only ephemeral loopback targets')
    require(re.fullmatch('[a-zA-Z0-9_-]{1,64}', run_id), 'invalid public run ID')
    require(type(rate) is int and 0 < rate <= 10000 and type(seconds) is int and 1 <= seconds <= 60,
            'bounded 1..10000 requests/s and 1..60 seconds only')
    require(workload in ('mixed', 'orders') and pre_vus == max_vus and max_vus in (256, 384, 512),
            'production-client requires orders|mixed and a fixed 256, 384 or 512 VUs')
    return dict(BASE_URL=f'http://{host}:{port}', LOADTEST_PROFILE='production-client', LOADTEST_MODE='load',
                LOADTEST_RUN_ID=run_id, LOADTEST_RATE=rate, LOADTEST_DURATION=f'{seconds}s', LOADTEST_WORKLOAD=workload,
                LOADTEST_ORDER_SHARE=60, LOADTEST_ACCOUNTS=1, LOADTEST_INFLIGHT=max_vus,
                LOADTEST_PRE_VUS=pre_vus, LOADTEST_MAX_VUS=max_vus, CLIENT_CPUS='6,7', GOMAXPROCS=2,
                LOADTEST_K6_IMAGE=IMAGE, K6_NO_USAGE_REPORT='true')


def checked_windows(data, summary, seconds):
    """Publish only numeric aggregates, after exact reconciliation with handleSummary."""
    require(isinstance(data, dict), 'missing k6 window recording')
    start = data['scenario_start_unix_ms']
    require(type(start) is int and start > 0 and start == summary['scenario_start_unix_ms'],
            'inconsistent k6 scenario start')
    buckets = data['buckets']
    require(isinstance(buckets, dict) and 0 < len(buckets) <= 512, 'invalid k6 window count')
    for key, row in buckets.items():
        require(re.fullmatch(r'[1-9][0-9]{0,11}', key) and isinstance(row, list) and len(row) == 3
                and all(type(n) is int and n >= 0 for n in row) and any(row), 'invalid k6 bucket')
    first, last, late = (data[k] for k in ('first_unix_ms', 'last_unix_ms', 'at_or_after_end'))
    require(all(isinstance(a, list) and len(a) == 3 for a in (first, last, late)), 'invalid k6 window metadata')
    end = start + seconds * 1000
    for i, name in enumerate(('issued_requests', 'returned_requests', 'dropped_iterations')):
        total = sum(row[i] for row in buckets.values())
        require(type(summary[name]) is int and total == summary[name], f'k6 window total differs from {name}')
        require(type(late[i]) is int and 0 <= late[i] <= total, 'invalid k6 count at or after end')
        keys = [int(k) for k, row in buckets.items() if row[i]]
        if total:
            require(type(first[i]) is int and type(last[i]) is int and start <= first[i] <= last[i]
                    and first[i] // 250 == min(keys) and last[i] // 250 == max(keys), 'invalid k6 sample timestamps')
            require((late[i] > 0) == (last[i] >= end) and (late[i] == total) == (first[i] >= end),
                    'inconsistent k6 count at or after end')
        else:
            require(first[i] is None and last[i] is None, 'unexpected timestamp for empty counter')
    require(summary['requests'] == summary['returned_requests'], 'inconsistent k6 response counters')
    return dict(width_ms=250, columns=COLUMNS, buckets=buckets, scenario_start_unix_ms=start,
                first_unix_ms=first, last_unix_ms=last, at_or_after_end=late)


async def run_job(*, address, password, run_id, rate, seconds, workload, pre_vus, max_vus, out,
                  extra_client_cores=False, qualification_windows=False):
    """Run on caller's private IPv4 endpoint. Return handleSummary even on a threshold failure.

    Caller must inspect k6-job.json exit_code as well as reconcile outcomes. No automatic retry.
    qualification_windows records k6 sample.Time.UnixMilli() into sparse epoch-aligned 250 ms
    bins in k6-windows.json. CSV serialization and filtering share k6's cgroup and can perturb load.
    """
    out = Path(out)
    report = dict(image=IMAGE, exit_code=None, status='failed', network='local Docker host', run_id=run_id)
    job_path = out / 'k6-job.json'
    with job_path.open('x') as f:
        json.dump(report, f)
    try:
        env = job_env(address, run_id, rate, seconds, workload, pre_vus, max_vus)
        require(password and not any(c in password for c in '\r\n\x00'), 'expected one-line disposable password')
        siblings = Path('/sys/devices/system/cpu/cpu6/topology/thread_siblings_list').read_text().strip()
        require(siblings in ('6,7', '6-7'), 'CPUs 6,7 must be one physical client core')
        if extra_client_cores:
            for cpu in range(8, 12):
                sibling_list = Path(f'/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list').read_text().strip()
                require(sibling_list == str(cpu), 'expected four non-SMT client cores on CPUs 8-11')
        cpuset, cpu_count = ('6-11', 6) if extra_client_cores else ('6-7', 2)
        env.update(CLIENT_CPUS=cpuset, GOMAXPROCS=cpu_count)
        limits = f'805306368 1073741824 0 {cpuset} {cpu_count * 100000} 100000'
        report.update(script_sha256=hashlib.sha256(SCRIPT.read_bytes()).hexdigest(), core_siblings=siblings,
                      workload=workload, rate=rate, seconds=seconds, fixed_vus=max_vus, gomaxprocs=cpu_count)
        # No ambient Docker contexts/proxy configuration, daemon logs, raw stderr or credential file.
        with tempfile.TemporaryDirectory() as config:
            docker = ['docker', '--config', config, '--host', 'unix:///var/run/docker.sock']
            name = 'relia-k6-' + secrets.token_hex(12)
            cmd = [*docker, 'run', '--name', name, '--rm', '-i', '--pull=never', '--network=host',
                   '--log-driver=none', '--read-only', '--cap-drop=ALL', '--security-opt=no-new-privileges',
                   '--cgroupns=private', f'--cpuset-cpus={cpuset}', f'--cpus={cpu_count}', '--memory=1g', '--memory-swap=1g',
                   '--annotation=org.systemd.property.MemoryHigh=uint64 805306368',
                   '--volume', f'{SCRIPT}:/client.js:ro', '--entrypoint', 'sh']
            if qualification_windows:
                env.update(LOADTEST_QUALIFICATION_WINDOWS=1, K6_CSV_TIME_FORMAT='unix_milli', K6_CSV_SAVE_INTERVAL='100ms')
                cmd.extend(['--volume', f'{WINDOW_FILTER}:/windows.awk:ro'])
                report.update(qualification_windows='pending', window_filter_sha256=hashlib.sha256(WINDOW_FILTER.read_bytes()).hexdigest())
            for key, value in env.items():
                cmd.extend(['-e', f'{key}={value}'])
            proc = await asyncio.create_subprocess_exec(*cmd, IMAGE, '-ec', ENTRY, 'sh', str(seconds + 60), limits,
                stdin=PIPE, stdout=PIPE, stderr=asyncio.subprocess.DEVNULL, env={'PATH': os.defpath}, limit=131072)
            summary = None
            windows = None
            try:
                async with asyncio.timeout(seconds + 80):
                    proc.stdin.write(password.encode() + b'\n')
                    await proc.stdin.drain()
                    proc.stdin.close()
                    while line := await proc.stdout.readline():
                        if line.startswith(b'LIMITS '):
                            high, maximum, swap, cpus, quota, period = line.decode().split()[1:]
                            report['limits'] = dict(memory_high=high, memory_max=maximum, memory_swap_max=swap,
                                                    cpuset_effective=cpus, cpu_max=f'{quota} {period}')
                            require(line.strip() == f'LIMITS {limits}'.encode(),
                                    'incorrect k6 kernel limits')
                        elif line.startswith(b'PEAK '):
                            report['memory_peak_bytes'] = int(line.split()[1])
                        elif line.startswith((b'EVENT ', b'CPU ')):
                            group, key, value = line.decode().split()
                            require(re.fullmatch(r'[a-z_]+(?:\.[a-z_]+)*', key), 'unexpected cgroup statistic')
                            report.setdefault('memory_events' if group == 'EVENT' else 'cpu_stat', {})[key] = int(value)
                        elif qualification_windows and line.startswith(b'K6_EXIT '):
                            report['k6_exit_code'] = int(line.split()[1])
                        elif qualification_windows and line.startswith(b'WINDOWS '):
                            require(windows is None, 'duplicate k6 window recording')
                            windows = json.loads(line[len(b'WINDOWS '):])
                        else:
                            # Only main.js's aggregate handleSummary, never k6 raw data (includes setup tokens).
                            data = json.loads(line)
                            require(summary is None and data.get('profile') == 'production-client'
                                    and data.get('workload') == workload and 'setup_data' not in data
                                    and 'operations' in data and password.encode() not in line,
                                    'missing or unexpected production-client summary')
                            summary = data
                    report['exit_code'] = await proc.wait()
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.communicate()
                if report['exit_code'] is None:
                    report['exit_code'] = proc.returncode
                    # Cancelled Docker CLI does not stop its container. Its own timeout also bounds orphan life.
                    cleanup = await asyncio.create_subprocess_exec(*docker, 'rm', '-f', name,
                        stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL, env={'PATH': os.defpath})
                    report['forced_container_cleanup_status'] = await asyncio.wait_for(cleanup.wait(), 10)
        if summary is not None:
            with (out / 'k6-summary.json').open('x') as f:
                json.dump(summary, f, indent=2)
                f.write('\n')
        require('limits' in report and 'memory_peak_bytes' in report and summary is not None
                and 'oom_kill' in report.get('memory_events', {}) and 'usage_usec' in report.get('cpu_stat', {}),
                f"missing resource evidence or k6 summary (exit {report['exit_code']})")
        if qualification_windows:
            try:
                require(report.get('k6_exit_code') == report['exit_code'], 'k6 window recorder failed')
                windows = checked_windows(windows, summary, seconds)
            except (KeyError, ValueError, TypeError) as exc:
                report['qualification_windows'] = 'failed'
                report['window_error'] = str(exc)
                raise
            with (out / 'k6-windows.json').open('x') as f:
                json.dump(windows, f, separators=(',', ':'))
                f.write('\n')
            report['qualification_windows'] = 'reconciled'
        report['status'] = 'completed' if report['exit_code'] == 0 else 'k6_failed'
        return summary
    except (Exception, asyncio.CancelledError) as exc:
        report['error_type'] = type(exc).__name__
        raise
    finally:
        job_path.write_text(json.dumps(report, indent=2) + '\n')
