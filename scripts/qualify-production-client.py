#!/usr/bin/env python3
"""Qualify the capped k6 sender on loopback, not the trading engine."""

import argparse
import asyncio
import fcntl
import json
import os
import re
import secrets
import subprocess
from pathlib import Path

from quorum_client import checked_http, require
from quorum_diagnostic import ROOT, select_cpus, sha


def reconcile_windows(summary, stats, client, rate, seconds):
    start = summary['scenario_start_unix_ms']
    require(type(start) is int and start > 0, 'missing scenario start clock')
    width = 250
    server = stats['windows']
    require(client['width_ms'] == server['width_ms'] == width and server['overflow'] is False,
            'invalid or truncated window series')
    require(client['columns'] == ['issued_requests', 'measured_responses', 'dropped_iterations'], 'unexpected k6 window order')
    first, last = start // width, (start + seconds * 1000 - 1) // width
    indices = set(range(first, last + 1))
    for series, length in [(client, 3), (server, 2)]:
        for key, values in series['buckets'].items():
            i = int(key)
            require(key == str(i) and first - 1 <= i <= last + 240 and len(values) == length and
                    all(type(x) is int and x >= 0 for x in values), 'window outside scenario/drain bounds')
            indices.add(i)

    def slots_before(edge_ms):
        # Half-open schedule: slot j is due at start + j/rate seconds, including j=0.
        return max(0, min(rate * seconds, ((edge_ms - start) * rate + 999) // 1000))

    rows = []
    for i in range(min(indices), max(indices) + 1):
        edge = i * width
        planned = slots_before(edge + width) - slots_before(edge)
        issued, returned, drops = client['buckets'].get(str(i), (0, 0, 0))
        arrived, handled = server['buckets'].get(str(i), (0, 0))
        rows.append(dict(from_start_ms=edge-start, planned=planned, issued=issued, arrived=arrived,
                         handled=handled, returned=returned, reported_drops=drops,
                         issued_plus_drops_minus_planned=issued+drops-planned))
    totals = {k: sum(row[k] for row in rows) for k in rows[0] if k != 'from_start_ms'}
    expected = (rate * seconds, summary['issued_requests'], stats['observed_requests'], stats['completed_responses'],
                summary['requests'], summary['dropped_iterations'])
    require(tuple(totals[k] for k in ('planned', 'issued', 'arrived', 'handled', 'returned', 'reported_drops')) == expected,
            'diagnostic windows do not sum to workload counters')
    return dict(width_ms=width, scenario_start_unix_ms=start, windows=rows, totals=totals)


def validate(summary, stats, job, rate, seconds, label):
    n = summary['issued_requests']
    received = stats['observed_requests']
    first, last = stats['first_arrival_us'], stats['last_arrival_us']
    ops = summary['operations']
    counts = stats['operations']
    checks = {
        'measurement_phase': stats['run_id'] == label,
        'schedule': rate * seconds <= n <= rate * seconds + 1,
        'counts': n == summary['requests'] == summary['completed_iterations'] == received == stats['completed_responses'],
        'operation_mix': (counts['place'], counts['modify'], counts['cancel'], counts['quotes'], counts['account'], counts['positions'], counts['other']) ==
                         (ops['order']['place_requests'], ops['order']['modify_requests'], ops['order']['cancel_requests'],
                          ops['quotes']['requests'], ops['account']['requests'], ops['positions']['requests'], 0),
        'idempotency': stats['fresh_orders'] == summary['fresh_order_samples'] and stats['duplicate_orders'] == ops['order']['idempotent_replays'],
        'arrival_span': first is not None and last is not None and
                        abs((last - first) - (rate * seconds - 1) * 1e6 / rate) <= seconds * 0.02e6,
        'no_loss': not any(summary[k] for k in ('errors', 'dropped_iterations', 'unfinished_requests')),
        'responder_drained': stats['error_responses'] == stats['in_flight'] == 0,
        'reused_connections': 0 < stats['measured_connections'] < n and stats['reused_requests'] == n-stats['measured_connections'],
        'k6_passed': job['exit_code'] == 0,
    }
    return checks


async def run(args):
    from quorum_k6 import run_job

    binary = args.responder.resolve(strict=True)
    out = args.out.resolve()
    out.mkdir(mode=0o700, exist_ok=False)
    label = secrets.token_hex(8)
    password = secrets.token_urlsafe(24)
    cpus = select_cpus()
    server_cpus = cpus[0]['threads'] + cpus[1]['threads']
    report = dict(scope='generator only; synthetic HTTP responses, no WAL or Raft', status='failed',
                  rate=args.rate, seconds=args.seconds, delay_ms=args.delay_ms, workload=args.workload,
                  inflight=args.inflight, run_id=label, responder_sha256=sha(binary), responder_cpus=server_cpus)
    try:
        with (out / 'responder.log').open('xb') as log:
            process = await asyncio.create_subprocess_exec(
                'setpriv', '--pdeathsig', 'KILL', 'taskset', '-c', ','.join(map(str, server_cpus)), str(binary),
                stdin=subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=log,
                env=dict(PATH=os.defpath, LOADTEST_RUN_ID=label, RESPONDER_PORT='0', RESPONDER_DELAY_MS=str(args.delay_ms),
                         **({'RESPONDER_WINDOWS': '1'} if args.windows else {})))
            try:
                banner = (await asyncio.wait_for(process.stdout.readline(), 10)).decode().strip()
                match = re.fullmatch(r'http://127\.0\.0\.1:([0-9]{1,5})', banner)
                require(match is not None, 'missing responder loopback address')
                address = ('127.0.0.1', int(match[1]))
                summary = await run_job(address=address, password=password, run_id=label, rate=args.rate,
                                        seconds=args.seconds, workload=args.workload, pre_vus=args.inflight,
                                        max_vus=args.inflight, out=out, extra_client_cores=args.extra_client_cores,
                                        **({'qualification_windows': True} if args.windows else {}))
                stats = await checked_http(address, '/_control/stats')
                (out / 'responder-stats.json').write_text(json.dumps(stats, indent=2) + '\n')
                job = json.loads((out / 'k6-job.json').read_text())
                if args.windows:
                    windows = reconcile_windows(summary, stats, json.loads((out / 'k6-windows.json').read_text()), args.rate, args.seconds)
                    (out / 'slot-windows.json').write_text(json.dumps(windows, indent=2) + '\n')
                report['checks'] = validate(summary, stats, job, args.rate, args.seconds, label)
                report['issued'] = summary['issued_requests']
                report['received'] = stats['observed_requests']
                report['drops'] = summary['dropped_iterations']
                require(all(report['checks'].values()), 'generator qualification failed; inspect counts and checks')
                report['status'] = 'qualified_local_client'
            finally:
                if process.returncode is None:
                    process.terminate()
                    try:
                        await asyncio.wait_for(process.wait(), 3)
                    except TimeoutError:
                        process.kill()
                        await process.wait()
    except (Exception, asyncio.CancelledError) as err:
        report['error'] = type(err).__name__
        raise
    finally:
        (out / 'qualification.json').write_text(json.dumps(report, indent=2) + '\n')
        print(json.dumps(report), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--responder', type=Path, default=ROOT / 'target/release/examples/k6_responder')
    parser.add_argument('--rate', type=int, default=10000)
    parser.add_argument('--seconds', type=int, default=3)
    parser.add_argument('--delay-ms', type=int, default=20)
    parser.add_argument('--inflight', type=int, choices=(256, 384, 512), default=256)
    parser.add_argument('--workload', choices=('orders', 'mixed'), default='orders')
    parser.add_argument('--extra-client-cores', action='store_true', help='give Docker k6 CPUs 6-11 instead of 6-7')
    parser.add_argument('--windows', action='store_true', help='trace same-host 250 ms counters; diagnostic only')
    args = parser.parse_args()
    require(0 < args.rate <= 10000 and 0 < args.seconds <= 60 and args.rate * args.seconds <= 30000, 'local control limit: 30,000 slots')
    require(0 <= args.delay_ms <= 100, 'delay outside diagnostic limits')
    os.umask(0o077)
    with Path(__file__).with_name('quorum_diagnostic.py').open() as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        asyncio.run(run(args))
