#!/usr/bin/env python3
"""Local-only, three native voters on one Linux host. One fresh cluster per invocation.

Run healthy and failover sequentially. No external targets, node reuse, sudo or netem.
In those control modes latency starts at the scheduled HTTP slot and ends after reading the full reply. Includes
dispatch, TCP, service, replication, apply and response; not a commit-stage measurement.
Link delay is per application frame, not per packet: no delayed SYN/ACK, loss, congestion
or separate disks/hosts. Idle echo calibration uses the same proxy code and loopback host,
with an echo backend in place of the replica. Timer resolution/load can exceed requested RTT.
Timed append intervals span full request received at proxy to reply forwarded, including
backend TCP setup, follower work and injected delay. Neither is a pure network RTT under load.
production-client requires --capped and runs the pinned persistent k6 client against its own
leader. k6 timings are client HTTP timings, not schedule-to-reply or Raft commit latency.
"""

import argparse
import asyncio
import fcntl
import hashlib
import json
import os
import platform
import re
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from time import monotonic_ns

from quorum_client import (check_export, checked_http, durable_identity, http, key_for, percentiles,
                           place, require, summarize)
from quorum_k6 import run_job
from quorum_link import KEY, Link, calibrate, echo_frame


ROOT = Path(__file__).resolve().parents[1]
IDS = (1, 2, 3)


def select_cpus():
    physical = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        path = Path(f'/sys/devices/system/cpu/cpu{cpu}/topology')
        core = tuple(int((path / name).read_text()) for name in ('physical_package_id', 'core_id'))
        require(min(core) >= 0, 'unknown physical CPU topology')
        physical.setdefault(core, []).append(cpu)
    require(len(physical) >= 4, 'need four distinct allowed physical cores: three voters + client/proxies')
    return [dict(package=p, core=c, cpu=threads[0], threads=threads) for (p, c), threads in list(physical.items())[:4]]


def capped_groups():
    rel = Path('/proc/self/cgroup').read_text().strip().removeprefix('0::/')
    root = Path('/sys/fs/cgroup') / rel
    require(root.name.startswith('relia-quorum-') and root.name.endswith('.service') and
            (root / 'cgroup.procs').read_text().split() == [str(os.getpid())] and
            int((root / 'memory.max').read_text()) == 7168 << 20 and
            (root / 'memory.swap.max').read_text().strip() == '0', 'use a fresh delegated relia-quorum-* user service')
    groups = {}
    for name in ('generator', 'voter1', 'voter2', 'voter3'):
        group = root / name
        group.mkdir()
        groups[name] = group
    (groups['generator'] / 'cgroup.procs').write_text(str(os.getpid()))
    (root / 'cgroup.subtree_control').write_text('+memory')
    for name, group in groups.items():
        for setting, size in [('high', 768 if name == 'generator' else 1536), ('max', 1024 if name == 'generator' else 2048), ('swap.max', 0)]:
            limit = group / f'memory.{setting}'
            limit.write_text(str(size << 20))
            require(int(limit.read_text()) == size << 20, f'failed to set {name} memory.{setting}')
    return groups


def sha(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def output(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def reserve(host, stack):
    s = stack.enter_context(socket.socket())
    s.bind((host, 0))
    return s


def leader_agreement(views):
    pairs = {(v['raft_term'], v['raft_leader']) for v in views.values()}
    if len(pairs) == 1 and len(views) >= 2:
        term, node = pairs.pop()
        if term > 0 and node in views:
            return term, node
    return None


class Drill:
    def __init__(self, args, report, scratch, cpus):
        self.args, self.report, self.scratch, self.cpus = args, report, scratch, cpus
        self.host = '127.%d.%d.%d' % tuple(secrets.randbelow(253) + 1 for _ in range(3))
        self.nodes, self.addr, self.links = {}, {}, {}
        self.password = secrets.token_urlsafe(32)
        self.route = self.agreed = self.arm_ns = self.killed = None
        self.pending, self.rows, self.retries = {}, [], []
        self.fault = asyncio.Event()
        self.key_pattern = KEY

    def observe(self, dest, source, keys):
        if (self.arm_ns is None or monotonic_ns() < self.arm_ns or self.killed or
                source != self.agreed or dest == source[1]):
            return
        active = [k for k in keys if k in self.pending and self.pending[k]['node'] == source[1]]
        if not active or not any(r['status'] == 'filled' for r in self.rows):
            return
        proc = self.nodes[source[1]]
        if proc.poll() is not None:
            return
        self.killed = source[1]
        self.route = None
        stamp = monotonic_ns()
        proc.kill()  # Popen handle only, never kill by name, port, process group or external PID.
        self.report['fault'] = dict(signal='SIGKILL', sent_ns=stamp, leader=self.killed, term=source[0],
                                    pid=proc.pid, append_destination=dest, in_flight_keys=active,
                                    outstanding=len(self.pending))
        self.fault.set()

    async def start(self, stack):
        http_ports = {n: reserve(self.host, stack) for n in IDS}
        rpc_ports = {n: reserve(self.host, stack) for n in IDS}
        endpoints = {}
        self.report['nodes'] = {}
        for n in IDS:
            bind = rpc_ports[n].getsockname()[1]
            link = self.links[n] = Link(n, self.host, bind, self.args.rtt_ms, self.observe, self.key_pattern)
            proxy = await asyncio.start_server(link.relay, self.host, 0)
            stack.callback(proxy.close)
            proxy_port = proxy.sockets[0].getsockname()[1]
            endpoints[n] = f'{self.host}:{proxy_port}'
            async with await asyncio.start_server(echo_frame, self.host, 0) as echo:
                link.port = echo.sockets[0].getsockname()[1]
                samples = await calibrate(self.host, proxy_port)
            link.port = bind
            self.addr[n] = http_ports[n].getsockname()
            self.report['nodes'][n] = dict(cpu=self.cpus[n-1], http=self.addr[n], rpc_bind=bind,
                                           advertised=endpoints[n], idle_echo_rtt_ns=percentiles(samples),
                                           idle_echo_samples_ns=samples)
        peers = ','.join(f'{n}={endpoints[n]}' for n in IDS)
        for n in (2, 3, 1):
            p = self.report['nodes'][n]
            env = dict(PATH=os.defpath, RUST_LOG='warn', RELIA_BIND='%s:%d' % self.addr[n],
                       RELIA_RAFT_ADDR=f"{self.host}:{p['rpc_bind']}", RELIA_RAFT_PEERS=peers,
                       RELIA_RAFT_INITIAL_MEMBERS='1,2,3', RELIA_NODE_ID=str(n),
                       RELIA_DEMO_PASSWORD=self.password, RELIA_DATA_DIR=str(self.scratch / str(n)),
                       RELIA_ACK_DIAGNOSTICS='0', RELIA_SQL_EXPORT='0')
            http_ports[n].close()
            rpc_ports[n].close()
            with (self.args.out / f'node-{n}.log').open('xb') as log:
                affinity = ','.join(map(str, p['cpu']['threads']))
                cmd = ['setpriv', '--pdeathsig', 'KILL', 'taskset', '-c', affinity, str(self.args.binary)]
                if self.args.groups:
                    group = self.args.groups[f'voter{n}']
                    cmd = ['sh', '-ec', 'printf "%s" "$$" > "$1/cgroup.procs"; shift; exec "$@"', 'sh', str(group), *cmd]
                proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                        env=env, cwd=self.scratch, start_new_session=True)
            self.nodes[n] = proc
            p['pid'] = proc.pid

    def alive(self):
        live = [n for n in IDS if n != self.killed]
        for n in live:
            require(self.nodes[n].poll() is None, f'node {n} exited; inspect node-{n}.log')
        return live

    async def view(self, n):
        raw = await checked_http(self.addr[n], '/metrics')
        view = {s[0]: int(s[1]) for line in raw.splitlines() if (s := line.split())
                and len(s) == 2 and s[0] in {'raft_term', 'raft_leader', 'raft_last_applied',
                                             'raft_log_index', 'raft_snapshot_index', 'raft_purged_index',
                                             'ticks_ingested_total', 'audit_entries', 'meta_writes_total'}}
        if self.args.mode == 'production-client':
            view['place_route_responses'] = sum(map(int, re.findall(
                r'^http_requests_total\{route="/v1/orders",status="[0-9]+"\} (\d+)$', raw, re.M)))
        return view

    async def stable(self, timeout):
        last = None
        async with asyncio.timeout(timeout):
            while True:
                live = self.alive()
                try:
                    views = dict(zip(live, await asyncio.gather(*(self.view(n) for n in live))))
                    agreed = leader_agreement(views)
                    if self.args.mode == 'production-client' and agreed:
                        readiness = await asyncio.gather(*(asyncio.to_thread(http, self.addr[n], '/readyz') for n in live))
                        if (not views[agreed[1]]['ticks_ingested_total'] or
                            not all(status == 200 and body.get('ready') is True for status, body, _, _ in readiness)):
                            agreed = None
                    if agreed and agreed == last:
                        return agreed, views
                    last = agreed
                except OSError:
                    last = None
                await asyncio.sleep(.15)

    async def login(self, n):
        data = await checked_http(self.addr[n], '/v1/auth/login', None,
                                  dict(email='trader@relia.local', password=self.password))
        return data['token']

    async def setup(self):
        self.agreed, self.report['initial_views'] = await self.stable(20)
        for n in self.alive():
            status = await checked_http(self.addr[n], '/readyz')
            require(status['ready'], f'node {n} not seeded/ready')
            proc = self.nodes[n]
            require(os.path.samefile(f'/proc/{proc.pid}/exe', self.args.binary), 'unexpected child executable')
            if self.args.groups:
                require(str(proc.pid) in (self.args.groups[f'voter{n}'] / 'cgroup.procs').read_text().split(), 'voter not in capped cgroup')
            for thread in Path(f'/proc/{proc.pid}/task').iterdir():
                require(os.sched_getaffinity(int(thread.name)) == set(self.cpus[n-1]['threads']), 'bad child affinity')
        leader = self.agreed[1]
        token = await self.login(leader)
        check_export(await checked_http(self.addr[leader], '/v1/compliance/export', token), [], {})
        self.route = leader, token

    async def recover_route(self):
        await self.fault.wait()
        agreed, views = await self.stable(12)
        require(agreed[0] > self.agreed[0], 'replacement must have a higher term')
        fault = self.report['fault']
        fault.update(new_leader=agreed[1], election_observed_ns=monotonic_ns(), survivor_views=views)
        token = await self.login(agreed[1])
        self.route = agreed[1], token
        fault['reauthenticated_ns'] = monotonic_ns()

    async def send(self, row, n, token):
        try:
            row.update(await asyncio.to_thread(place, self.addr[n], token, row['i']))
        finally:
            self.pending.pop(row['key'])

    async def traffic(self):
        args = self.args
        for link in self.links.values():
            link.counts.clear()
            link.success_intervals_ns.clear()
        start = monotonic_ns()
        count = args.rate * args.seconds
        end = start + args.seconds * 10**9
        self.report['schedule_start_ns'] = start
        if args.mode == 'failover':
            self.arm_ns = start + args.seconds * 10**9 // 3
        async with asyncio.TaskGroup() as group:
            recovery = group.create_task(self.recover_route()) if self.arm_ns else None
            for i in range(count):
                due = start + i * 10**9 // args.rate
                await asyncio.sleep(max(0, (due - monotonic_ns()) / 1e9))
                row = dict(i=i, key=key_for(i), scheduled_ns=due, status='pending')
                self.rows.append(row)
                if not self.route or len(self.pending) >= args.inflight:
                    row.update(status='drop_capacity' if self.route else 'drop_no_route', end_ns=monotonic_ns())
                else:
                    n, token = self.route
                    row['node'] = n
                    self.pending[row['key']] = row
                    group.create_task(self.send(row, n, token))
            self.arm_ns = None
            if recovery and not self.fault.is_set():
                recovery.cancel()
        self.report['first_attempts'] = summarize(self.rows)
        self.report['remote_during_traffic'] = {n: link.counts.copy() for n, link in self.links.items()}
        self.report['proxy_observed_workload_append_success_ns_last_32768'] = {
            n: percentiles(link.success_intervals_ns) for n, link in self.links.items()}
        if args.mode == 'failover':
            require(self.killed is not None, 'no timed placement append in flight: no fault injected')
            require(self.nodes[self.killed].wait(timeout=2) == -signal.SIGKILL, 'fault child not killed by SIGKILL')
            f = self.report['fault']
            f['confirmed_in_flight_keys'] = [r['key'] for r in self.rows if r['key'] in f['in_flight_keys']
                                             and r['issued_ns'] <= f['sent_ns'] <= r['end_ns']]
            require(f['confirmed_in_flight_keys'], 'no matching HTTP first attempt straddled the signal')
            fresh = [r['end_ns'] for r in self.rows if r['status'] == 'filled' and r['node'] == f['new_leader']
                     and f['sent_ns'] < r['scheduled_ns'] < end]
            f['kill_to_fresh_reply_ns'] = min(fresh) - f['sent_ns'] if fresh else None

    async def verify(self):
        agreed, self.report['final_views'] = await self.stable(10)
        n, token = self.route
        require(n == agreed[1], 'unexpected leader change')
        if not self.killed:
            require(agreed == self.agreed, 'healthy run changed term/leader')
        issued = {r['i'] for r in self.rows if 'issued_ns' in r}
        acked = {r['i']: durable_identity(r) for r in self.rows if r['status'] == 'filled'}
        recovered = check_export(await checked_http(self.addr[n], '/v1/compliance/export', token), issued, acked)
        self.report['before_retries'] = dict(acknowledged=len(acked), recovered=len(recovered),
                                             already_committed_uncertain=sorted(recovered.keys() - acked.keys()))
        expected = recovered.copy()
        first_fill_ns = {r['i']: r['end_ns'] for r in self.rows if r['status'] == 'filled'}
        if self.killed:
            # Replay one known ack as well as every ambiguous first attempt, never unissued drops.
            prior = next(r['i'] for r in self.rows if r['status'] == 'filled'
                         and r['end_ns'] <= self.report['fault']['sent_ns'])
            for i in sorted((issued - acked.keys()) | {prior}):
                result = await asyncio.to_thread(place, self.addr[n], token, i)
                self.retries.append(dict(i=i, key=key_for(i), node=n,
                                         original_scheduled_ns=self.rows[i]['scheduled_ns'], **result))
                require(result['status'] == 'filled', f'failed retry for {key_for(i)}')
                first_fill_ns.setdefault(i, result['end_ns'])
                identity = durable_identity(result)
                require(i not in recovered or identity == recovered[i], 'retry changed recovered fill')
                expected[i] = identity
        require(set(expected) == issued, 'issued keys not reconciled to fills')
        self.report['issued_keys_schedule_to_first_fill_reply_including_reconciliation_ns'] = percentiles(
            t - self.rows[i]['scheduled_ns'] for i, t in first_fill_ns.items())
        for replica in self.alive():
            local = token if replica == n else await self.login(replica)
            deadline = monotonic_ns() + 5_000_000_000
            while True:
                data = await checked_http(self.addr[replica], '/v1/compliance/export', local)
                try:
                    fills = check_export(data, issued, expected)
                    require(fills == expected, 'replica outcome mismatch')
                    break
                except ValueError:
                    if monotonic_ns() >= deadline:
                        raise
                    await asyncio.sleep(.1)
            self.report.setdefault('verified_audited_fills_per_node', {})[replica] = len(expected)
        counts = self.report['remote_during_traffic']
        for leader, replicas in [(self.agreed[1], IDS), (n, self.alive())]:
            for replica in replicas:
                if replica != leader:
                    require(counts[replica][f'workload_append_success_from_{leader}'] > 0,
                            f'no workload append success from leader {leader} to replica {replica}')
        bad = [r for r in self.rows if r['status'] not in ('filled', 'drop_no_route', 'transport', 'http_error')
               or (r['status'] == 'http_error' and not r['retryable'])]
        if self.killed:
            rto = self.report['fault']['kill_to_fresh_reply_ns']
            require(rto is not None and rto < 5_000_000_000, 'no fresh post-kill applied HTTP reply within 5s')
            stamp = self.report['fault']['sent_ns']
            require(all(r['end_ns'] >= stamp and r['node'] == self.killed for r in self.rows
                        if r['status'] in ('transport', 'http_error')), 'first attempt failed outside cutover')
        else:
            require(len(acked) == len(self.rows), 'healthy run has dropped or failed fresh placements')
        require(not bad, f'{len(bad)} unexpected first-attempt failures or capacity drops')

    async def stop(self):
        for p in self.nodes.values():
            if p.poll() is None:
                p.terminate()
        for n, p in self.nodes.items():
            try:
                await asyncio.to_thread(p.wait, 10)
            except subprocess.TimeoutExpired:
                p.kill()
                await asyncio.to_thread(p.wait)
                self.report.setdefault('forced_cleanup', []).append(n)
            self.report['nodes'][n]['exit'] = p.returncode


def audited_ids(data, only_market):
    """Discard subject/seed data. Check multiplicity before reducing to an ID set."""
    ids, clients, fills = set(), set(), {}
    for order in data['orders']:
        oid, cid, did = (order[k] for k in ('order_id', 'client_order_id', 'deal_id'))
        require(type(oid) is int and oid > 0 and oid not in ids, 'invalid/duplicate order ID')
        require(isinstance(cid, str) and cid and cid not in clients, 'invalid/duplicate client order ID')
        ids.add(oid)
        clients.add(cid)
        if only_market:
            require(order['order_type'] == 'market' and order['state'] == 'filled' and order['reject_code'] is None,
                    'fresh market order not filled')
        if did is not None or order['state'] == 'filled':
            require(type(did) is int and did > 0 and did not in fills and order['state'] == 'filled',
                    'invalid/duplicate filled deal ID')
            fills[did] = (oid, cid)
    audited = {}
    for record in data['subject']['audit']:
        if record['kind'] == 'deal_committed':
            oid, did = (record['deal'][k] for k in ('order_id', 'deal_id'))
            require(type(did) is int and type(oid) is int and did not in audited and did in fills and fills[did][0] == oid,
                    'duplicate, missing or inconsistent audited deal/order pair')
            audited[did] = oid
    require(fills.keys() == audited.keys(), 'filled orders missing from audit')
    digest = hashlib.sha256(json.dumps(sorted(fills.items()), separators=(',', ':')).encode()).hexdigest()
    return dict(all_orders=len(ids), audited_fills=len(fills), fill_identity_sha256=digest)


class ProductionDrill(Drill):
    def __init__(self, *args):
        super().__init__(*args)
        self.run_id = secrets.token_hex(12)
        self.key_pattern = re.compile(rb'k6-' + self.run_id.encode() + rb'-[0-9]+-[0-9]+')

    async def traffic(self):
        leader, _ = self.route
        for link in self.links.values():
            link.counts.clear()
            link.success_intervals_ns.clear()
        self.report.update(workload=self.args.workload, run_id=self.run_id,
            maintenance='native node ticker, periodic snapshot/compaction and audit worker enabled; strict default WAL, SQL export off',
            before_k6_leader=await self.view(leader))
        try:
            self.summary = await run_job(address=self.addr[leader], password=self.password, run_id=self.run_id,
                rate=self.args.rate, seconds=self.args.seconds, workload=self.args.workload,
                pre_vus=self.args.pre_vus, max_vus=self.args.max_vus, out=self.args.out, extra_client_cores=self.args.extra_client_cores)
        finally:
            self.report['remote_during_k6_job'] = {n: link.counts.copy() for n, link in self.links.items()}
            self.report['keyed_remote_append_success_ns_last_32768'] = {
                n: percentiles(link.success_intervals_ns) for n, link in self.links.items()}

    async def verify(self):
        leader, token = self.route
        post = self.report['post_k6_leader'] = await self.view(leader)
        before = self.report['before_k6_leader']
        require(post['ticks_ingested_total'] > before['ticks_ingested_total'], 'no leader tick progression across k6 job')
        cutoff = post['raft_last_applied']
        require(cutoff > before['raft_last_applied'], 'no applied log progression')
        for n in IDS:
            if n != leader:
                require(self.report['remote_during_k6_job'][n][f'workload_append_success_from_{leader}'] > 0,
                        f'no successful run-keyed remote append to voter {n}')
        async with asyncio.timeout(10):
            while True:
                agreed, views = await self.stable(5)
                require(agreed == self.agreed, 'unexpected leader or term change')
                if all(v['raft_last_applied'] >= cutoff for v in views.values()):
                    break
                await asyncio.sleep(.1)
        self.report['post_k6_applied_cutoff'] = cutoff
        self.report['final_views'] = views
        results = self.report['replica_audit'] = {}
        only_market = self.args.workload == 'orders'
        for n in IDS:
            local = token if n == leader else await self.login(n)
            # Endpoint verifies its hash chain and reconciles through current apply. Read serially
            # with existing 32 MiB limit; an oversized response fails verification, never sampled.
            results[n] = audited_ids(await checked_http(self.addr[n], '/v1/compliance/export', local), only_market)
        require(all(r == results[leader] for r in results.values()), 'replica audited identities/counts differ')
        require(results[leader]['audited_fills'] > 0, 'no audited fills')
        places = self.report['leader_place_route_responses'] = post['place_route_responses'] - before['place_route_responses']
        require(places == self.summary['operations']['order']['place_requests'],
                'leader /v1/orders response count differs from client place attempts')
        if only_market:
            require(0 < results[leader]['audited_fills'] == self.summary['fresh_order_samples'],
                    'audited market fills differ from acknowledged fresh placements')
        require(self.summary['expected_requests'] == self.args.seconds * self.args.rate and
                self.summary['expected_requests'] <= self.summary['issued_requests'] <= self.summary['expected_requests'] + 1 and
                self.summary['issued_requests'] == self.summary['requests'] == self.summary['completed_iterations'] and
                (not only_market or self.summary['requests'] == self.summary['fresh_order_samples']) and
                not any(self.summary[k] for k in ('errors', 'dropped_iterations', 'unfinished_requests')),
                'client outcomes do not reconcile; see retained k6 summary')
        require(json.loads((self.args.out / 'k6-job.json').read_text())['exit_code'] == 0, 'nonzero k6 exit')


def jsonl(path, rows):
    with path.open('x') as f:
        for row in rows:
            f.write(json.dumps(row) + '\n')


async def run(args, report):
    cpus = select_cpus()
    production = args.mode == 'production-client'
    if production:
        require([c['threads'] for c in cpus] == [[0, 1], [2, 3], [4, 5], [6, 7]],
                'expected four reserved physical cores with SMT pairs 0,1 / 2,3 / 4,5 / 6,7')
    report.update(cpus=cpus, host=platform.node(), kernel=platform.release(), python=sys.version,
                  binary=str(args.binary), binary_sha256=sha(args.binary), checkout_head=output('git', 'rev-parse', 'HEAD'),
                  scripts_sha256={p: sha(ROOT / 'scripts' / p) for p in
                                  ('quorum_diagnostic.py', 'quorum_client.py', 'quorum_link.py', 'quorum_k6.py')},
                  argv=sys.argv, shared_disk_mount=output('findmnt', '-n', '-T', str(args.out), '-o', 'SOURCE,FSTYPE,OPTIONS'),
                  configured_added_rtt_ms=args.rtt_ms, workload=args.workload if production else
                  'single fresh funded demo account, 0.01 EURUSD alternating market orders; new TCP per request',
                  notes=__doc__, clock='proxy: time.monotonic_ns; HTTP client: k6 summary' if production else
                  'time.monotonic_ns; all client, link and fault timestamps use one host clock')
    fs = output('stat', '-f', '-c', '%T', str(args.out))
    require(fs not in ('tmpfs', 'ramfs', 'rootfs'), 'choose output parent on disposable disk, not RAM')
    os.sched_setaffinity(0, cpus[3]['threads'])
    loop = asyncio.get_running_loop()
    loop.set_default_executor(ThreadPoolExecutor(max_workers=args.inflight + 4))
    task = asyncio.current_task()
    loop.add_signal_handler(signal.SIGTERM, task.cancel)
    with tempfile.TemporaryDirectory(dir=args.out, prefix='cluster-') as data, ExitStack() as stack:
        drill = (ProductionDrill if production else Drill)(args, report, Path(data), cpus)
        try:
            await drill.start(stack)
            await drill.setup()
            await drill.traffic()
            await drill.verify()
            if not drill.killed:
                require(all(drill.links[n].counts['relay_errors'] == 0 for n in drill.alive()),
                        'unexpected peer relay error on healthy run')
        finally:
            await drill.stop()
            if not production:
                jsonl(args.out / 'first-attempts.jsonl', drill.rows)
                jsonl(args.out / 'retries.jsonl', drill.retries)
            if 'first_attempts' not in report and drill.rows:
                complete = [r for r in drill.rows if 'end_ns' in r]
                report['partial_slots'] = dict(planned=args.rate * args.seconds, scheduled=len(drill.rows),
                                               completed=len(complete), unfinished=len(drill.rows)-len(complete))
                if complete:
                    report['completed_slots_only'] = summarize(complete)
        require(all(p.returncode == (-signal.SIGKILL if n == drill.killed else 0)
                    for n, p in drill.nodes.items()), 'unexpected shutdown status; inspect node logs')


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('mode', choices=('healthy', 'failover', 'production-client'))
    parser.add_argument('--out', type=Path, required=True, help='new directory; parent must exist on disk')
    parser.add_argument('--binary', type=Path, default=ROOT / 'target/release/relia-node')
    parser.add_argument('--rate', type=int, default=100, help='fresh slots per second')
    parser.add_argument('--seconds', type=int, default=9)
    parser.add_argument('--inflight', type=int, default=32, help='control-mode requests; k6 uses --pre-vus/--max-vus')
    parser.add_argument('--workload', choices=('orders', 'mixed'), default='orders', help='production-client workload')
    parser.add_argument('--extra-client-cores', action='store_true', help='give Docker k6 CPUs 6-11 instead of 6-7')
    parser.add_argument('--pre-vus', type=int, choices=(256, 384, 512), default=384)
    parser.add_argument('--max-vus', type=int, choices=(256, 384, 512), default=384)
    parser.add_argument('--capped', action='store_true', help='enforce per-process budgets in a fresh systemd delegated user service')
    parser.add_argument('--rtt-ms', type=float, default=2, help='added application-frame RTT through peer proxy')
    args = parser.parse_args()
    require(not args.extra_client_cores or args.mode == 'production-client', 'extra CPUs apply only to Docker k6')
    if args.mode == 'production-client':
        require(args.capped and args.pre_vus == args.max_vus, 'production-client requires --capped and fixed VUs')
    rate_cap, slot_cap = (10000, 30000) if args.mode != 'failover' and args.capped else (1000, 3000)
    require(0 < args.rate <= rate_cap and 1 <= args.seconds <= 60 and args.seconds * args.rate <= slot_cap,
            f'small diagnostic only: at most {rate_cap} slots/s, 60s and {slot_cap} slots')
    require(0 <= args.rtt_ms <= 50 and 1 <= args.inflight <= 64, 'RTT or inflight outside diagnostic limits')
    args.out = args.out.resolve()
    os.umask(0o077)
    # All invocations from this checkout share a non-mutating advisory lock, across output paths.
    with Path(__file__).open() as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        args.out.mkdir(mode=0o700, exist_ok=False)
        report = dict(mode=args.mode, status='failed', scope='shared-host diagnostic only')
        print(args.out / 'report.json', flush=True)
        try:
            (args.out / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
            args.binary = args.binary.resolve(strict=True)
            args.groups = capped_groups() if args.capped else {}
            asyncio.run(run(args, report))
            report['status'] = 'verified_local_diagnostic'
        except (Exception, KeyboardInterrupt, asyncio.CancelledError) as e:
            report['error'] = repr(e)
            raise
        finally:
            for name, group in getattr(args, 'groups', {}).items():
                report.setdefault('memory_cgroups', {})[name] = {k: (group / f'memory.{k}').read_text().strip()
                    for k in ('high', 'max', 'swap.max', 'peak', 'events')}
            (args.out / 'report.json').write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    main()
