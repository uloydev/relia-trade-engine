#!/usr/bin/env python3
"""Run the existing mixed workload on a disposable local node with bounded trace capture.

Build first: cargo build --locked --release -p relia-node --features fresh-trace --bin relia-node
Usage: python3 scripts/trace-fresh-orders.py NEW_ARTIFACT_DIR [--seconds 75]
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
K6 = 'grafana/k6@sha256:3d8e5c7f1d53ec59408c2ffbd9943602a0985ffcbd4a2430ec00f3ffca89796e'


def run(out, seconds, node_cpus, client_cpus):
    binary = ROOT / 'target/release/relia-node'
    if not 1 <= seconds <= 90:
        raise ValueError('diagnostic duration must be 1..90 seconds')
    out.mkdir(mode=0o700)  # Never overwrite a prior run.
    out = out.resolve()
    fs = subprocess.check_output(['stat', '-f', '-c', '%T', out], text=True).strip()
    if fs in ('tmpfs', 'ramfs', 'rootfs'):
        raise ValueError('strict WAL diagnostic requires a disk-backed directory')
    with tempfile.TemporaryDirectory(dir=out) as tmp, socket.socket() as reserve:
        temp = Path(tmp)
        reserve.bind(('127.0.0.1', 0))
        port = reserve.getsockname()[1]
        reserve.close()
        # Inject only an observation after k6's completed HTTP call/validation. Never log keys,
        # headers, URLs, bodies or credentials; never add identifiers to metric labels.
        source = (ROOT / 'loadtests/main.js').read_text()
        hook = 'const orderId = checkedOrderId(res, "order");'
        if source.count(hook) != 1:
            raise ValueError('mixed workload observation hook has changed')
        js = source.replace(hook, hook + '''
  if (orderId) console.log(["OBS", Number(reusedKey), orderId, res.timings.duration,
    res.timings.sending, res.timings.waiting, res.timings.receiving].join(","));''')
        script = temp / 'client.js'
        script.write_text(js)
        url = f'http://127.0.0.1:{port}'
        password = secrets.token_urlsafe(32)
        server_env = dict(PATH=os.environ['PATH'], RUST_LOG='warn,relia_node=info',
                          RELIA_BIND=f'127.0.0.1:{port}', RELIA_DATA_DIR=str(temp / 'data'),
                          RELIA_FRESH_TRACE_FILE=str(out / 'server.jsonl'), RELIA_DEMO_PASSWORD=password)
        spec = dict(node_cpus=node_cpus, client_cpus=client_cpus, seconds=seconds, rate=200,
                    binary_sha256=hashlib.file_digest(binary.open('rb'), 'sha256').hexdigest(),
                    workload_sha256=hashlib.sha256(source.encode()).hexdigest(),
                    client_sha256=hashlib.sha256(js.encode()).hexdigest(), k6=K6, filesystem=fs,
                    topology='single-voter local', endpoint=url, git_sha=subprocess.check_output(
                        ['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip())
        (out / 'run.json').write_text(json.dumps(spec, indent=2) + '\n')
        logfile = out / 'node.log'
        with logfile.open('xb') as log:
            proc = subprocess.Popen(['taskset', '-c', node_cpus, binary], cwd=temp, env=server_env,
                                    stdout=log, stderr=subprocess.STDOUT)
        try:
            for _ in range(300):
                if proc.poll() is not None:
                    raise RuntimeError('private node exited during startup')
                if b'relia node listening' in logfile.read_bytes():
                    break
                time.sleep(.1)
            else:
                raise TimeoutError('private node did not announce its bind')
            if not (out / 'server.jsonl').exists():
                raise RuntimeError('binary lacks active fresh-trace support')
            cmd = ['docker', 'run', '--rm', '--pull=never', '--network', 'host', '--cpuset-cpus', client_cpus,
                   '--user', f'{os.getuid()}:{os.getgid()}', '-v', f'{script}:/trace.js:ro',
                   '-e', 'LOADGEN_PASSWORD', '-e', f'BASE_URL={url}', '-e', 'LOADTEST_RATE=200',
                   '-e', 'LOADTEST_ORDER_SHARE=60', '-e', 'LOADTEST_MODE=load', '-e', 'LOADTEST_WORKLOAD=mixed',
                   '-e', 'LOADTEST_PRE_VUS=200', '-e', 'LOADTEST_MAX_VUS=400',
                   '-e', f'LOADTEST_DURATION={seconds}s', K6, 'run', '--no-usage-report', '--quiet',
                   '--log-format=raw', '--system-tags=method,status,scenario,check,expected_response', '/trace.js']
            with (out / 'summary.json').open('xb') as summary, (out / 'client.log').open('xb') as obs:
                subprocess.run(cmd, env={**os.environ, 'LOADGEN_PASSWORD': password}, stdout=summary,
                               stderr=obs, check=True, timeout=seconds + 90)
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise
        if proc.returncode != 0:
            raise RuntimeError(f'node exited with {proc.returncode}')


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('out', type=Path)
    p.add_argument('--seconds', type=int, default=75)
    p.add_argument('--node-cpus', default='0,2')
    p.add_argument('--client-cpus', default='4,5')
    args = p.parse_args()
    run(args.out, args.seconds, args.node_cpus, args.client_cpus)
    # A zero-status k6 run says nothing about the per-request join.
    subprocess.run([sys.executable, '-B', ROOT / 'scripts/analyze-fresh-trace.py', args.out], check=True)
