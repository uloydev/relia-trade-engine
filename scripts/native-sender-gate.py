#!/usr/bin/env python3
"""Run relia-bench only against a new disposable local delay fixture (Linux)."""

import argparse
import fcntl
import hashlib
import json
import os
import re
import resource
import secrets
import select
import signal
import subprocess
import time
from pathlib import Path

from quorum_client import http, require
from quorum_diagnostic import ROOT, sha


def save(path, obj):
    path.write_text(json.dumps(obj, indent=2, allow_nan=False) + '\n')


def assess(summary, stats, report):
    n, latency, meta = report['count'], summary['scheduled_to_full_response'], summary['metadata']
    if not all(k in meta for k in ('connections', 'cpu', 'warmup')):
        return dict.fromkeys(('exact_counts', 'zero_drops', 'rate_including_drain', 'corrected_p99',
                              'corrected_max', 'cpu', 'no_late_handshakes'), False)
    elapsed = summary['elapsed_ns']
    tcp, cpu, warm = meta['connections'], meta['cpu'], meta['warmup']
    counts_ok = (report['client_exit'] == 0 and summary['client_rows_ok'] and report['verified_by_responder'] and
                 n == summary['planned'] == summary['issued'] == summary['returned'] == summary['validated'] == latency['count'])
    # The final independent stats GET opens one additional connection after the sender exits.
    accepts_match = (stats['accepted_connections_total'] == warm['accepted_after'] +
                     tcp['established_before_250ms'] + tcp['established_at_or_after_250ms'] + 1)
    return dict(exact_counts=counts_ok, zero_drops=(summary['dropped'] == summary['errors'] == 0),
                rate_including_drain=(isinstance(elapsed, int) and elapsed > 0 and n * 10**9 >= 9980 * elapsed
                                      and elapsed <= 20_040_000_000),
                corrected_p99=(latency['p99_ns'] is not None and latency['p99_ns'] <= 23_000_000),
                corrected_max=(latency['max_ns'] is not None and latency['max_ns'] <= 35_000_000),
                cpu=(0 < cpu['process_cpu_ns'] <= 2 * cpu['timed_wall_ns'] and
                     cpu['affinity_start'] == cpu['affinity_end'] == '6-7'),
                no_late_handshakes=(tcp['calls_at_or_after_250ms'] == tcp['established_at_or_after_250ms'] == tcp['failures'] == 0 and accepts_match))


def run_one(directory, count, bench, responder):
    directory.mkdir(mode=0o700)
    label = 'native-' + secrets.token_hex(8)
    report = dict(run_id=label, count=count, responder_cpus='0,1', generator_cpus='6,7',
                  delay_ms=20, generator_sha256=sha(bench), responder_sha256=sha(responder),
                  nofile=resource.getrlimit(resource.RLIMIT_NOFILE)[0], status='failed')
    proc = None
    try:
        with (directory / 'responder.log').open('wb') as log:
            proc = subprocess.Popen(['setpriv', '--pdeathsig', 'KILL', 'taskset', '-c', '0,1', str(responder)],
                                    stdin=subprocess.DEVNULL, stderr=log, stdout=subprocess.PIPE, text=True,
                                    env=dict(PATH=os.defpath, LOADTEST_RUN_ID=label, RESPONDER_PORT='0', RESPONDER_DELAY_MS='20',
                                             RESPONDER_WINDOWS='1'))
            require(select.select([proc.stdout], [], [], 10)[0], 'fixture startup timeout')
            banner = proc.stdout.readline().strip()
            match = re.fullmatch(r'http://127\.0\.0\.1:([1-9][0-9]{0,4})', banner)
            require(match and int(match[1]) <= 65535, 'expected ephemeral fixture URL')
            port = int(match[1])
            out = directory / 'client'
            cmd = ['/usr/bin/time', '-v', '-o', str(directory / 'time.txt'), 'taskset', '-c', '6,7',
                   str(bench), banner, label, str(count), str(out)]
            with (directory / 'client.log').open('wb') as client_log:
                child = subprocess.Popen(cmd, stdout=client_log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                         start_new_session=True)
                try:
                    deadline = time.monotonic() + 90
                    samples = []
                    while child.poll() is None:
                        require(time.monotonic() < deadline, 'generator did not exit')
                        if count == 30000:
                            # One direction only; ss sees both ends of each loopback connection.
                            sockets = subprocess.check_output(['ss', '-Htan', 'dport', '=', f':{port}'], text=True)
                            states = [line.split()[0] for line in sockets.splitlines()]
                            samples.append(dict(unix_ns=time.time_ns(), established=states.count('ESTAB'), syn_sent=states.count('SYN-SENT')))
                        try:
                            child.wait(timeout=0.25)
                        except subprocess.TimeoutExpired:
                            pass
                    if samples:
                        save(directory / 'ss-samples.json', samples)
                    report['client_exit'] = child.returncode
                finally:
                    if child.poll() is None:
                        os.killpg(child.pid, signal.SIGTERM)
                        try:
                            child.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            os.killpg(child.pid, signal.SIGKILL)
                            child.wait(timeout=5)
            status, stats, _, _ = http(('127.0.0.1', port), '/_control/stats')
            require(status == 200 and stats['run_id'] == label and stats['delay_ms'] == 20, 'wrong final responder')
            save(directory / 'responder-stats.json', stats)
            report['received'] = stats['observed_requests']
            report['completed'] = stats['completed_responses']
            windows = stats['windows']
            require(not windows['overflow'] and windows['width_ms'] == 250 and
                    [sum(v[i] for v in windows['buckets'].values()) for i in (0, 1)] == [report['received'], report['completed']],
                    'server windows did not reconcile')
            report['verified_by_responder'] = (count == stats['observed_requests'] == stats['completed_responses'] == stats['fresh_orders']
                                              and not any(stats[k] for k in ('in_flight', 'duplicate_orders', 'error_responses')))
            report['status'] = 'captured' if report['client_exit'] == 0 and report['verified_by_responder'] else 'failed'
            if count == 200000 and (out / 'summary.json').is_file():
                report['gates'] = assess(json.loads((out / 'summary.json').read_text()), stats, report)
                report['status'] = 'qualified' if all(report['gates'].values()) else 'failed'
    finally:
        if proc is not None:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=5)
        save(directory / 'run.json', report)
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('out', type=Path)
    parser.add_argument('--stage', choices=('C', 'D'), required=True)
    parser.add_argument('--binary', type=Path, default=ROOT / 'target/release/relia-bench')
    parser.add_argument('--responder', type=Path, default=ROOT / 'target/release/examples/k6_responder')
    args = parser.parse_args()
    os.umask(0o077)
    resource.setrlimit(resource.RLIMIT_NOFILE, (65535, resource.getrlimit(resource.RLIMIT_NOFILE)[1]))
    args.out.mkdir(mode=0o700, exist_ok=False)
    tracked_inputs = [ROOT / name for name in ('Cargo.toml', 'Cargo.lock', 'rust-toolchain.toml',
                                                'crates/relia-bench/Cargo.toml', 'scripts/native-sender-gate.py')]
    tracked_inputs.extend(sorted((ROOT / 'crates/relia-bench/src').glob('*.rs')))
    save(args.out / 'provenance.json', dict(base_commit=subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(),
        rustc=subprocess.check_output(['rustc', '-Vv'], text=True), build='cargo build --release --locked -p relia-bench',
        generator_sha256=sha(args.binary.resolve(strict=True)), inputs={str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in tracked_inputs}))
    with Path(__file__).with_name('quorum_diagnostic.py').open() as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        runs = []
        for i in range(1 if args.stage == 'C' else 3):
            if i:
                time.sleep(10)
            runs.append(run_one(args.out / f'run-{i + 1}', 30000 if args.stage == 'C' else 200000,
                                args.binary.resolve(strict=True), args.responder.resolve(strict=True)))
        save(args.out / 'runs.json', runs)
        required = 'qualified' if args.stage == 'D' else 'captured'
        require(all(r['status'] == required for r in runs), 'one or more runs failed; inspect artifacts')
