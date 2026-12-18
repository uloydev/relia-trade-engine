#!/usr/bin/env python3
"""One disposable, disk-backed voter per stage; no external target option.

Use a private output root and frozen executables. Each invocation needs a fresh
systemd-run --user --quiet --collect --wait --pipe --same-dir
--unit=relia-single-UNIQUE -p 'Delegate=memory cpu' -p MemoryMax=3072M
-p MemorySwapMax=0 -p RuntimeMaxSec=240 python3 -B scripts/single_voter_runs.py
STAGE ROOT --baseline BIN --trace BIN --client BIN --client-sha256 HASH
--fixture STOPPED_DIR --parent-go. Stage ordering is enforced within ROOT.
"""
import argparse
from collections import Counter
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import secrets
import shutil
import signal
import socket
import subprocess
import tempfile
import time

from quorum_client import http, require
from quorum_diagnostic import ROOT, sha


BASE = '84d39ccc320040200b029987ddbe98fb95d987bca8a1c98319c84e017cf4de14'
TRACE = '93028e1fe3c06e72a925ca6f3a0590152aaaaf1fa24b29725dc4e2aac3d724e6'
GROWN = '28403b1cc632b8e2dca1a382855de1cdac8d9fb2cc6ef4695a94ba0ea21e4e5d'
CASES = {**{f's0-{n}': ('mixed', 200, 75) for n in range(1, 4)},
         's0-trace': ('mixed', 200, 75), 's2-trace': ('mixed', 1000, 10),
         's5-2000': ('markets', 2000, 3), 's5-5000': ('markets', 5000, 3),
         's5-10000': ('markets', 10000, 3), 's5-full': ('markets', 10000, 20)}
FRESH = {'fresh_market', 'fresh_protected_market', 'fresh_limit'}
FIXTURE_FILES = ('snapshot.bin', 'wal.log', 'wal.meta', 'compliance/audit.log',
                 'compliance/audit.head', 'compliance/subjects.json')
MIB = 1 << 20


def save(path, data):
    with path.open('x') as f:
        json.dump(data, f, indent=2, allow_nan=False)
        f.write('\n')


def memory_available():
    return int(re.search(r'^MemAvailable:\s+(\d+) kB$', Path('/proc/meminfo').read_text(), re.M)[1]) * 1024


def groups():
    path = Path('/sys/fs/cgroup') / Path('/proc/self/cgroup').read_text().strip().removeprefix('0::/')
    require(path.name.startswith('relia-single-') and path.name.endswith('.service') and
            (path / 'cgroup.procs').read_text().split() == [str(os.getpid())] and
            int((path / 'memory.max').read_text()) == 3072 * MIB and
            int((path / 'memory.swap.max').read_text()) == 0, 'expected fresh delegated capped service')
    client, voter = path / 'client', path / 'voter'
    client.mkdir()
    voter.mkdir()
    (client / 'cgroup.procs').write_text(str(os.getpid()))
    (path / 'cgroup.subtree_control').write_text('+memory +cpu')
    for group, high, hard in [(client, 768, 1024), (voter, 1536, 2048)]:
        (group / 'cpu.max').write_text('200000 100000')
        require((group/'cpu.max').read_text().split() == ['200000','100000'], 'CPU quota mismatch')
        for name, val in [('high', high), ('max', hard), ('swap.max', 0)]:
            p = group / f'memory.{name}'
            p.write_text(str(val * MIB))
            require(int(p.read_text()) == val * MIB, 'memory limit mismatch')
    return client, voter


def group_stats(group):
    return {n: (group / n).read_text().strip() for n in
            ['memory.high', 'memory.max', 'memory.peak', 'memory.swap.max', 'memory.events', 'cpu.stat', 'cpu.max']}


def require_legacy_fixture(src):
    wal = src / 'wal.log'
    require(not wal.is_symlink() and wal.is_file() and not os.path.lexists(src / 'fixture-compliance'),
            'legacy control requires regular wal.log; use segmented stopped_verify for candidate evidence')


def fixture(src, dest):
    require_legacy_fixture(src)
    require(sha(src / 'snapshot.bin') == GROWN, 'wrong historical grown snapshot')
    sums = {}
    for name in FIXTURE_FILES:
        origin, copy = src / name, dest / name
        require(origin.is_file() and origin.resolve() == src.resolve() / name, 'invalid fixture input')
        copy.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        shutil.copyfile(origin, copy)
        sums[name] = sha(copy)
        require(sums[name] == sha(origin), 'fixture changed during copy')
    return sums


def quantiles(ns):
    a = sorted(ns)
    return {'count': len(a), **{name: a[(len(a)*q + 999)//1000 - 1] if a else None
                               for name, q in [('p50_ns', 500), ('p99_ns', 990), ('p999_ns', 999), ('max_ns', 1000)]}}


def measurements(ledger, count, horizon, run_id):
    service, corrected, replies = [], [], []
    by_endpoint, outcomes, failed = Counter(), Counter(), None
    in_window = issued = validated = attempts = n = 0
    inflight = []
    h = hashlib.sha256()
    with ledger.open('rb') as f:
        for n, line in enumerate(f, 1):
            h.update(line)
            row = json.loads(line)
            require(row['slot'] == n - 1 and row['run_id'] == run_id, 'different run or incomplete ledger')
            endpoint, end, outcome = row['endpoint'], row['complete_ns'], row['outcome']
            by_endpoint[endpoint or 'none'] += 1
            outcomes[outcome] += 1
            issued += row['issue_ns'] is not None
            attempts += len(row['attempts'])
            if row['issue_ns'] is not None and row['terminal_ns'] is not None:
                inflight.extend(((row['issue_ns'], 1), (row['terminal_ns'], -1)))
            if end is not None:
                replies.append(end)
            if outcome != 'ok':
                if failed is None:
                    failed = {k: row.get(k) for k in ('slot', 'scheduled_ns', 'outcome', 'error', 'http_status')}
                continue
            validated += 1
            if endpoint in FRESH:
                require(0 <= row['scheduled_ns'] <= row['issue_ns'] <= end, 'invalid order timing')
                corrected.append(end - row['scheduled_ns'])
                service.append(end - row['issue_ns'])
                in_window += end < horizon
    require(n == count, 'wrong ledger length')
    replies.sort()
    active = peak = 0
    for _, change in sorted(inflight):
        active += change
        peak = max(peak, active)
    return dict(ledger_sha256=h.hexdigest(), planned=n, issued=issued, http_attempts=attempts,
                returned=len(replies), validated=validated, endpoint_counts=dict(by_endpoint),
                outcomes=dict(outcomes), first_non_ok_slot=failed, fresh_acks_before_deadline=in_window,
                logical_issue_to_terminal_peak_inflight=peak,
                fresh_acks_per_s_before_deadline=in_window*1e9/horizon,
                fresh_submit_to_full_body=quantiles(service), fresh_scheduled_to_full_body=quantiles(corrected),
                longest_between_full_replies_ns=max((b-a for a,b in zip(replies, replies[1:])), default=None),
                first_full_reply_ns=next(iter(replies), None), last_full_reply_ns=replies[-1] if replies else None)


def scrape(address, raw_file):
    status, raw, _, _ = http(address, '/metrics')
    require(status == 200, 'metrics failed')
    raw_file.write_text(raw)
    return {m[1]: int(m[2]) for m in re.finditer(r'^([a-z][a-z0-9_]+) (\d+)$', raw, re.M)}


def verify_previous(args):
    for stage in CASES:
        if stage == args.stage:
            break
        prev = json.loads((args.root / stage / 'run.json').read_text())
        require(prev['client_sha256'] == args.client_sha256 and prev.get('node_exit') == 0
                and 'measurements' in prev, f'prior stage {stage} not captured with same client')
        if stage.endswith('trace'):
            require(prev.get('trace_complete'), f'incomplete trace in {stage}')
        if stage.startswith('s5-'):
            require(prev['resource_safe'], f'prior stage {stage} unsafe to escalate')
            proof = json.loads((args.root/stage/'oracle-check.json').read_text())
            require(proof['safe_to_ramp'] and proof['ledger_sha256'] == prev['measurements']['ledger_sha256'],
                    f'prior stage {stage} lacks verified issued fills')


def run(args):
    mode, rate, seconds = CASES[args.stage]
    traced = args.stage.endswith('trace')
    require(args.parent_go, 'parent GO required after quote prerequisite')
    require(args.root.stat().st_uid == os.getuid() and args.root.stat().st_mode & 0o077 == 0,
            'output parent must be private')
    verify_previous(args)
    out = args.root / args.stage
    node = args.trace if traced else args.baseline
    require(sha(node) == (TRACE if traced else BASE) and sha(args.client) == args.client_sha256,
            'frozen executable mismatch')
    require(memory_available() >= 4608*MIB and shutil.disk_usage(args.root).free >= 8 << 30, 'insufficient RAM or disk')
    fs = subprocess.check_output(['stat', '-f', '-c', '%T', args.root], text=True).strip()
    require(fs in ('ext2/ext3', 'xfs', 'btrfs'), 'disk-backed WAL volume required')
    client_group, voter_group = groups()
    require({0,2,4,5,8} <= os.sched_getaffinity(0), 'historical CPU topology unavailable')
    os.sched_setaffinity(0, {8})
    out.mkdir(mode=0o700)
    data = out / 'data'
    data.mkdir(mode=0o700)
    run_id = args.stage + '-' + secrets.token_hex(6)
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        address = sock.getsockname()
    hostport = f'127.0.0.1:{address[1]}'
    report = dict(stage=args.stage, run_id=run_id, workload=mode, target_rps=rate, seconds=seconds,
                  trace=traced, node=str(node), node_sha256=sha(node), client=str(args.client),
                  client_sha256=args.client_sha256, node_cpus=[0,2], client_cpus=[4,5],
                  loopback=hostport, filesystem=fs, host=os.uname().nodename, kernel=os.uname().release,
                  free_disk_bytes=shutil.disk_usage(out).free, available_ram_bytes=memory_available(),
                  snapshot_and_audit='normal defaults; optional SQL export off; strict WAL sync unchanged',
                  evidence='full-body ACKs, not commit-only time. Max individual latency is not consecutive reply silence.',
                  resource_safe=False)
    try:
        if mode == 'mixed':
            report['initial_fixture_sha256'] = fixture(args.fixture, data)
            if args.stage != 's0-1':
                first = json.loads((args.root/'s0-1/run.json').read_text())
                require(first['initial_fixture_sha256'] == report['initial_fixture_sha256'], 'fixture drift')
        password = secrets.token_urlsafe(32)
        with tempfile.TemporaryDirectory(prefix='relia-private-') as tmp:
            env = dict(PATH=os.defpath, RUST_LOG='warn,relia_node=info', RELIA_DATA_DIR=str(data),
                       RELIA_BIND=hostport, RELIA_SEED_FILE=f'{tmp}/demo-seed.json', RELIA_DEMO_PASSWORD=password)
            if traced:
                env['RELIA_FRESH_TRACE_FILE'] = str(out/'server.jsonl')
            report['node_settings'] = {k:v for k,v in env.items() if k not in ('RELIA_DEMO_PASSWORD', 'PATH')}
            cmd = ['sh', '-ec', 'printf %s "$$" > "$1/cgroup.procs"; shift; exec "$@"', 'sh', str(voter_group),
                   'setpriv', '--pdeathsig', 'KILL', 'taskset', '-c', '0,2', str(node)]
            with (out/'node.stdout').open('xb') as so, (out/'node.stderr').open('xb') as se:
                p = subprocess.Popen(cmd, cwd=tmp, env=env, stdin=subprocess.DEVNULL, stdout=so, stderr=se)
            report['node_pid'] = p.pid
            try:
                deadline = time.monotonic()+30
                while True:
                    require(p.poll() is None and time.monotonic() < deadline, 'node did not become ready')
                    if b'relia node listening' in (out/'node.stdout').read_bytes():
                        if http(address, '/readyz')[1].get('ready'):
                            break
                    time.sleep(.1)
                require(os.path.samefile(f'/proc/{p.pid}/exe', node) and os.sched_getaffinity(p.pid) == {0,2}
                        and str(p.pid) in (voter_group/'cgroup.procs').read_text().split(), 'wrong process, affinity or limits')
                report['before'] = scrape(address, out/'before.prom')
                require(report['before']['raft_leader'] == 1 and (out/'server.jsonl').exists() == traced,
                        'unexpected leadership or trace state')
                job = ['setpriv', '--pdeathsig', 'KILL', 'taskset', '-c', '4,5', str(args.client), 'real-local', mode,
                       str(rate), str(rate*seconds), run_id, str(out/'client'), 'http://'+hostport]
                report['client_command'] = job
                report['client_start_unix_ns'] = time.time_ns()
                with (out/'client.stdout').open('xb') as so, (out/'client.stderr').open('xb') as se:
                    with subprocess.Popen(job, env=dict(PATH=os.defpath, LOADGEN_EMAIL='trader@relia.local',
                                          LOADGEN_PASSWORD=password), cwd=tmp, stdin=subprocess.DEVNULL,
                                          stdout=so, stderr=se) as result:
                        deadline = time.monotonic()+seconds+80
                        samples = []
                        try:
                            while result.poll() is None:
                                if mode == 'markets':
                                    begin = time.monotonic_ns()
                                    status, raw, _, end = http(address, '/metrics')
                                    require(status == 200, 'S5 metrics scrape failed')
                                    sample = {m[1]:int(m[2]) for m in re.finditer(
                                        r'^(command_queue_depth|raft_last_applied|raft_log_index|audit_entries|ticks_ingested_total) (\d+)$', raw, re.M)}
                                    samples.append(dict(begin_monotonic_ns=begin,end_monotonic_ns=end,**sample))
                                remaining = deadline-time.monotonic()
                                require(remaining>0, 'client deadline exceeded')
                                try:
                                    result.wait(timeout=min(remaining, .25 if mode=='markets' else remaining))
                                except subprocess.TimeoutExpired:
                                    pass
                        finally:
                            if result.poll() is None:
                                result.kill()
                                result.wait()
                            if mode == 'markets':
                                save(out/'sampled-queue.json', samples)
                report['client_exit'] = result.returncode
                report['client_stop_unix_ns'] = time.time_ns()
                report['after'] = scrape(address, out/'after.prom')
            finally:
                if p.poll() is None:
                    p.send_signal(signal.SIGTERM)
                try:
                    p.wait(timeout=45)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
                report['node_exit'] = p.returncode
        if traced:
            path = out/'server.jsonl'
            with path.open('rb') as trace:
                for count, line in enumerate(trace, 1):
                    if line.startswith(b'{"complete":'):
                        report['trace_complete'] = json.loads(line)['complete'] == count-1 and not trace.read(1)
                        break
            report['trace_sha256'] = sha(path)
        summary = json.loads((out/'client/summary.json').read_text())
        m = measurements(out/'client/slot-ledger.jsonl', seconds*rate, seconds*10**9, run_id)
        require(m['ledger_sha256'] == summary['ledger_sha256'] and all(m[k] == summary[k] for k in
                ('planned','issued','returned','validated')), 'client ledger/summary disagree')
        report.update(measurements=m, achieved_rps=summary['achieved_rps'],
                      errors=summary['errors'], drops=summary['dropped'])
        report['resource_safe'] = (p.returncode == 0 and shutil.disk_usage(out).free >= 8 << 30 and
                all(int((g/'memory.peak').read_text()) < int((g/'memory.high').read_text()) and
                    not any(int(v) for k,v in (s.split() for s in (g/'memory.events').read_text().splitlines())
                            if k in ('oom', 'oom_kill', 'max')) for g in (voter_group, client_group)))
        print(json.dumps({k: report[k] for k in ('stage','client_exit','node_exit','achieved_rps','errors','drops',
                                                'resource_safe','measurements')}), flush=True)
    finally:
        report['voter_cgroup'] = group_stats(voter_group)
        report['client_and_runner_cgroup'] = group_stats(client_group)
        save(out/'run.json', report)
        save(out/'manifest.json', {str(p.relative_to(out)): dict(sha256=sha(p), size=p.stat().st_size,
             mode=oct(p.stat().st_mode & 0o777)) for p in sorted(out.rglob('*')) if p.is_file()})


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('stage', choices=CASES)
    parser.add_argument('root', type=Path)
    for name in ('baseline','trace','client','fixture'):
        parser.add_argument('--'+name, required=True, type=lambda s: Path(s).resolve(strict=True))
    parser.add_argument('--client-sha256', required=True)
    parser.add_argument('--parent-go', action='store_true')
    args = parser.parse_args()
    args.root = args.root.resolve(strict=True)
    os.umask(0o077)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    with (ROOT/'scripts/quorum_diagnostic.py').open() as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args)
