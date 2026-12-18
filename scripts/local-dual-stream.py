#!/usr/bin/env python3
"""Generator headroom only: fixed-rate binary quotes and HTTP orders on the same CPU pair."""

import argparse
from bisect import bisect_right
import fcntl
import json
import multiprocessing as mp
import os
import resource
import socket
import struct
import subprocess
import time
from pathlib import Path

from quorum_client import require
from quorum_diagnostic import ROOT, sha


FRAME = struct.Struct('!QIqq')  # Sequence, symbol, bid and ask ticks.
PERIOD_NS = 100_000
QUOTE_COUNT = 130_000


def feed(sock, path):
    os.sched_setaffinity(0, {6, 7})
    sock.setblocking(False)
    start = time.monotonic_ns()
    samples = []
    missed = 0
    for i in range(QUOTE_COUNT):
        deadline = start + i * PERIOD_NS
        left = deadline - time.monotonic_ns()
        if left > 0:
            time.sleep(left / 1e9)
        if i % 100 == 0:
            samples.append([time.monotonic_ns(), time.process_time_ns(), i, missed])
        bid = 100_000 + (i // 6) % 50
        try:
            sock.send(FRAME.pack(i, i % 6, bid, bid + 2))
        except BlockingIOError:
            missed += 1
    samples.append([time.monotonic_ns(), time.process_time_ns(), QUOTE_COUNT, missed])
    path.write_text(json.dumps({'planned': QUOTE_COUNT, 'dropped': missed, 'samples': samples}))


def sink(sock, path):
    os.sched_setaffinity(0, {8})
    sock.settimeout(3)
    previous = -1
    count = 0
    while count < QUOTE_COUNT:
        try:
            seq, symbol, bid, ask = FRAME.unpack(sock.recv(64))
        except TimeoutError:
            break
        require(seq > previous and symbol == seq % 6 and bid == 100_000 + (seq // 6) % 50 and ask == bid + 2,
                'invalid or repeated quote')
        count += 1
        previous = seq
    path.write_text(json.dumps({'received': count, 'last_seq': previous}))


def run(out, binary, responder):
    out.mkdir(mode=0o700)
    ctx = mp.get_context('fork')
    run_id = 'dual-' + os.urandom(8).hex()
    workers = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as rx:
        rx.bind(('127.0.0.1', 0))
        tx.connect(rx.getsockname())
        proc = subprocess.Popen(['setpriv', '--pdeathsig', 'KILL', 'taskset', '-c', '0,1', str(responder)],
                                stdout=subprocess.PIPE, text=True, env=dict(PATH=os.defpath, LOADTEST_RUN_ID=run_id,
                                RESPONDER_DELAY_MS='20', RESPONDER_PORT='0'))
        try:
            url = proc.stdout.readline().strip()
            require(url.startswith('http://127.0.0.1:') and url[17:].isdigit(), 'not owned loopback responder')
            for fn, sock, name in [(sink, rx, 'sink'), (feed, tx, 'feed')]:
                worker = ctx.Process(target=fn, args=(sock, out / f'{name}.json'), daemon=True)
                worker.start()
                workers.append(worker)
            subprocess.run(['taskset', '-c', '6,7', str(binary), url, run_id, '100000', str(out / 'http')], check=True, timeout=35)
            for worker in workers:
                worker.join(18)
                require(worker.exitcode == 0, 'quote worker failed')
        finally:
            proc.terminate()
            proc.wait(timeout=5)
            for worker in workers:
                if worker.is_alive():
                    worker.terminate()
                worker.join(2)

    http = json.loads((out / 'http/summary.json').read_text())
    feed_data = json.loads((out / 'feed.json').read_text())
    received = json.loads((out / 'sink.json').read_text())['received']
    samples = feed_data['samples']
    wall = [s[0] for s in samples]
    t0 = http['metadata']['t0_monotonic_ns']
    cpu = http['metadata']['cpu']
    t1 = t0 + cpu['timed_wall_ns']
    require(wall[0] <= t0 < t1 < wall[-1], 'feed did not cover entire HTTP window')
    i, j = bisect_right(wall, t0)-1, bisect_right(wall, t1)
    # Bound CPU using samples immediately outside and inside both HTTP boundaries.
    lo = samples[j-1][1] - samples[i+1][1]
    hi = samples[j][1] - samples[i][1]
    result = dict(scope='sender CPU only; synthetic 20 ms HTTP plus independent 28-byte loopback UDP quotes, no Raft',
                  http_slots=100000, validated=http['validated'], quote_planned=QUOTE_COUNT, quote_received=received,
                  quotes_overlapping_bounds=[samples[j-1][2]-samples[i+1][2], samples[j][2]-samples[i][2]],
                  http_elapsed_ns=http['elapsed_ns'], http_cpu_pct=cpu['percent_one_cpu'],
                  combined_cpu_pct_bounds=[100*(cpu['process_cpu_ns']+v)/cpu['timed_wall_ns'] for v in (lo,hi)],
                  cpus='6,7', receiver_cpu='8', binary_sha256=sha(binary), dropped_quotes=feed_data['dropped'])
    (out / 'report.json').write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result))
    require(http['client_rows_ok'] and http['validated'] == 100000 and received == QUOTE_COUNT and not feed_data['dropped'],
            'dry run did not deliver both schedules')


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('out', type=Path)
    p.add_argument('--binary', type=Path, required=True)
    p.add_argument('--responder', type=Path, default=ROOT/'target/release/examples/k6_responder')
    args = p.parse_args()
    os.umask(0o077)
    resource.setrlimit(resource.RLIMIT_NOFILE, (65535, resource.getrlimit(resource.RLIMIT_NOFILE)[1]))
    with Path(__file__).with_name('quorum_diagnostic.py').open() as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args.out, args.binary.resolve(strict=True), args.responder.resolve(strict=True))
