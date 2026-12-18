"""Owned private Docker network + voter lifecycle for local_fault_drills.py."""

import asyncio
import json
import os
import re
import select
import secrets
import shutil
import signal
import subprocess
from contextlib import suppress
from pathlib import Path
from time import monotonic_ns

from local_netem_probe import DOCKER, IMAGE, bridge, copy_tools, docker, output
from quorum_client import require


IDS = (1, 2, 3)
MEM = 1024 * 1024


class Cluster:
    def __init__(self, out, stack, report):
        self.out, self.stack, self.report = out, stack, report
        self.tag = 'relia-d-' + secrets.token_hex(6)
        self.password = secrets.token_urlsafe(32)
        self.nodes, self.fds, self.servers = {}, {}, {}
        self.dead_fds = {}
        self.trigger = None
        self.relays = set()
        self.report.update(owner=self.tag, nodes=self.nodes, signals=[], routes={},
                           netem='250us egress each direction; 500us configured added RTT, not measured total RTT')

    def tool(self, n, cmd, *args):
        v = self.nodes[n]
        return docker('exec', v['cid'], *v['loader'], '/tmp/relia-tools/'+cmd, *args)

    def prepare(self, node=None):
        image = docker('image', 'inspect', IMAGE, '--format', '{{.Id}}')
        self.report['image'] = image
        self.report['networks'] = networks = {}
        for name in ('peer', 'mgmt'):
            nid, subnet = bridge(self.tag+'-'+name, self.stack)
            networks[name] = dict(id=nid, subnet=str(subnet), name=self.tag+'-'+name)
        self.report['host_netns'] = os.readlink('/proc/self/ns/net')
        namespaces = {self.report['host_netns']}
        for n in IDS:
            cpus = f'{2*n-2},{2*n-1}'
            # Keep namespace alive across SIGKILL. relia-node itself runs unprivileged, with zero CapEff.
            cid = docker('create', '--pull=never', '--name', self.tag+f'-{n}', '--label', 'relia.owner='+self.tag,
                         '--network', networks['peer']['id'], '--cap-drop=ALL', '--cap-add=NET_ADMIN',
                         '--security-opt=no-new-privileges', '--memory=1g', '--memory-swap=1g',
                         '--annotation', f'org.systemd.property.MemoryHigh=uint64 {768*MEM}', '--cpus=2',
                         '--cpuset-cpus', cpus, '--pids-limit=128', '--entrypoint=/bin/sleep', image, '3600')
            self.stack.callback(docker, 'rm', '-fv', cid)
            docker('network', 'connect', networks['mgmt']['id'], cid)
            docker('start', cid)
            info = json.loads(docker('inspect', cid))[0]
            hc = info['HostConfig']
            require(not info['Mounts'] and not hc['Privileged'] and hc['NetworkMode']==networks['peer']['id']
                    and len(info['NetworkSettings']['Networks']) == 2 and not hc['PortBindings'], 'unsafe container')
            ns = docker('exec', cid, 'readlink', '/proc/self/ns/net')
            cap = docker('exec', cid, 'cat', '/proc/self/status')
            require(ns not in namespaces and re.search(r'^CapEff:\s*0*1000$', cap, re.M), 'invalid namespace isolation')
            namespaces.add(ns)
            v = self.nodes[n] = dict(cid=cid, netns=ns, cpus=cpus, launches=[])
            limits = ['cpuset.cpus.effective','cpu.max','memory.high','memory.max','memory.swap.max']
            v['limits'] = dict(zip(limits, docker('exec', cid, 'cat', *['/sys/fs/cgroup/'+k for k in limits]).splitlines(), strict=True))
            require(list(v['limits'].values()) == [cpus.replace(',', '-'), '200000 100000', str(768*MEM),
                    str(1024*MEM), '0'], 'effective container limits mismatch')
            bins = ['/usr/sbin/tc','/usr/sbin/ip','/usr/bin/ping']
            if node:
                bins.append(str(node))
            v['loader'] = copy_tools(cid, *bins)
            for name, network in networks.items():
                addr = info['NetworkSettings']['Networks'][network['name']]['IPAddress']
                ifaces = json.loads(self.tool(n, 'ip', '-j', '-4', 'addr'))
                dev, = [r['ifname'] for r in ifaces if any(a['local']==addr for a in r['addr_info'])]
                v[name] = dict(ip=addr, dev=dev)
            require(v['peer']['dev'] != v['mgmt']['dev'], 'peer and HTTP interfaces alias')
            require(not self.tool(n, 'ip', 'route', 'show', 'default'), 'unexpected default route')
            v['base_qdisc'] = self.tool(n, 'tc', 'qdisc', 'show', 'dev', v['mgmt']['dev'])
        for n in IDS:
            v = self.nodes[n]
            self.tool(n, 'tc', 'qdisc', 'add', 'dev', v['peer']['dev'], 'root','netem','delay','250us')
            v['peer_qdisc'] = self.tool(n, 'tc','qdisc','show','dev',v['peer']['dev'])
            require('netem' in v['peer_qdisc'] and 'netem' not in v['base_qdisc'], 'qdisc on wrong interface')
        for n in IDS:
            v = self.nodes[n]
            for m in IDS:
                if m != n:
                    addr = self.nodes[m]['peer']['ip']
                    route, = json.loads(self.tool(n,'ip','-j','route','get',addr))
                    require(route['dev'] == v['peer']['dev'] and route['prefsrc']==v['peer']['ip'], 'bad peer route')
                    self.report['routes'][f'{n}:{m}'] = dict(route=route, ping=self.ping(n,m))
            if node:
                seed = json.dumps(dict(email='trader@relia.local', password=self.password, tenant_id=1)).encode()
                subprocess.run([*DOCKER,'exec','-i','--user',str(os.getuid()),v['cid'],'sh','-ec',
                                'umask 077; cat > /tmp/relia-seed.json'], input=seed, check=True)
        self.node = node

    def ping(self, src, dst):
        return self.tool(src, 'ping', '-4', '-n', '-c', '3', '-i', '0.1', '-W', '1', self.nodes[dst]['peer']['ip'])

    def peer_up(self, n, up):
        dev = self.nodes[n]['peer']['dev']
        self.tool(n, 'ip','link','set','dev',dev,'up' if up else 'down')
        flags = json.loads(self.tool(n, 'ip','-j','link','show','dev',dev))[0]['flags']
        require(('UP' in flags) == up, 'peer link state mismatch')
        if up:
            require('netem' in self.tool(n,'tc','qdisc','show','dev',dev), 'peer delay lost on heal')

    def launch(self,n):
        v = self.nodes[n]
        cid = v['cid']
        if v['launches']:
            poll = select.poll(); poll.register(self.dead_fds[n],select.POLLIN)
            require(poll.poll(2000), 'last writer still alive')
            procs=docker('top',cid,'-eo','pid,comm').splitlines()[1:]
            require([p.split()[-1] for p in procs]==['sleep'], 'unexpected process in owned namespace')
            lock='/tmp/voter/compliance/write.lock'; saved=lock+'.stale-'+str(len(v['launches']))
            docker('exec','--user',str(os.getuid()),cid,'sh','-ec',
                   'test -f "$1" && test ! -L "$1" && test ! -s "$1" && test ! -e "$2" && mv -- "$1" "$2"',
                   'sh',lock,saved)
            v.setdefault('verified_stale_locks_moved',[]).append(saved)
        # Avoid exposing even disposable credentials in Docker config, output or argv.
        env = dict(RELIA_RAFT_ADDR=v['peer']['ip']+':9400', RELIA_RAFT_PEERS=','.join(
            f"{i}={self.nodes[i]['peer']['ip']}:9400" for i in IDS), RELIA_RAFT_INITIAL_MEMBERS='1,2,3',
            RELIA_NODE_ID=str(n), RELIA_BIND=v['mgmt']['ip']+':8080', RELIA_DATA_DIR='/tmp/voter',
            RELIA_SEED_FILE='/tmp/relia-seed.json', RELIA_SQL_EXPORT='0', RELIA_ACK_DIAGNOSTICS='0', RUST_LOG='warn')
        docker('exec','-d','--user',f'{os.getuid()}:{os.getgid()}',*[a for k,val in env.items() for a in ('-e',k+'='+val)],
               cid,'sh','-ec','umask 077; echo $$ >/tmp/voter.pid; exec "$@" >>/tmp/voter.log 2>&1', 'sh',
               *v['loader'], '/tmp/relia-tools/'+self.node.name)
        import time
        deadline = monotonic_ns()+4_000_000_000
        while monotonic_ns()<deadline:
            top = docker('top',cid,'-eo','pid,uid,args')
            candidates = re.findall(r'^\s*(\d+)\s+'+str(os.getuid())+r'\s+'+re.escape(v['loader'][0])+r' .*'+
                                    re.escape('/tmp/relia-tools/'+self.node.name)+r'\s*$', top, re.M)
            if len(candidates)==1:
                break
            time.sleep(.03)
        else:
            raise RuntimeError(f'cannot identify live owned node {n}')
        pid = int(candidates[0]); fd = os.pidfd_open(pid)
        self.stack.callback(os.close,fd)
        proc = Path('/proc')/str(pid)
        status = (proc/'status').read_text()
        require(cid in (proc/'cgroup').read_text() and re.search(r'^CapEff:\s*0+$',status,re.M) and
                re.search(r'^Uid:\s*'+str(os.getuid())+r'\s',status,re.M),'refusing signals: identity or capabilities mismatch')
        require(os.sched_getaffinity(pid)==set(map(int,v['cpus'].split(','))), 'bad voter affinity')
        ns_pid=int(re.search(r'^NSpid:(.+)$',status,re.M)[1].split()[-1])
        v['launches'].append(dict(host_pid=pid,start_ns=monotonic_ns(),namespace_pid=ns_pid))
        self.fds[n] = fd

    def send(self,n,sig):
        fd = self.fds[n]
        start = monotonic_ns(); signal.pidfd_send_signal(fd,sig); end = monotonic_ns()
        event = dict(node=n,signal=sig.name,issue_ns=start,return_ns=end,pid=self.nodes[n]['launches'][-1]['host_pid'])
        self.report['signals'].append(event)
        if sig==signal.SIGKILL:
            self.dead_fds[n]=self.fds.pop(n)
        return event

    def copy(self, n, dest):
        pid = self.nodes[n]['launches'][-1]['host_pid']
        if n in self.fds:
            require(re.search(r'^State:\s*T',Path(f'/proc/{pid}/status').read_text(),re.M),'refusing live copy')
        else:
            require(str(pid) not in docker('top',self.nodes[n]['cid'],'-eo','pid').split(), 'voter has not exited')
        cid = self.nodes[n]['cid']
        docker('exec', cid, 'sh', '-ec',
               'if [ -d /tmp/voter/wal.log ] || [ -L /tmp/voter/wal.log ] || '
               '[ -e /tmp/voter/fixture-compliance ] || [ -L /tmp/voter/fixture-compliance ]; then '
               'echo "legacy drill refuses candidate or linked WAL: use stopped_verify --proof raw" >&2; exit 1; fi')
        docker('cp', cid+':/tmp/voter', str(dest))

    async def forwarders(self):
        # Driver accepts only literal loopback. Transparent TCP relays carry HTTP, never any Raft packet.
        for n in IDS:
            server = self.servers[n] = await asyncio.start_server(lambda r,w,n=n:self.track(n,r,w),'127.0.0.1',0,backlog=512)
            self.nodes[n]['http'] = 'http://127.0.0.1:'+str(server.sockets[0].getsockname()[1])

    def track(self,n,r,w):
        task=asyncio.create_task(self.relay(n,r,w)); self.relays.add(task); task.add_done_callback(self.relays.discard)

    async def relay(self,n,reader,writer):
        other=None
        try:
            upstream, other=await asyncio.open_connection(self.nodes[n]['mgmt']['ip'],8080)
            async def pipe(r,w,observe):
                carry=b''
                while chunk:=await r.read(65536):
                    w.write(chunk); await w.drain()
                    if observe and self.trigger:
                        self.trigger(n,carry+chunk,len(carry)); carry=(carry+chunk)[-256:]
                if w.can_write_eof(): w.write_eof()
            tasks=[asyncio.create_task(pipe(reader,other,True)),asyncio.create_task(pipe(upstream,writer,False))]
            try:
                done,_=await asyncio.wait(tasks,return_when=asyncio.FIRST_COMPLETED)
                for t in done: t.result()
            finally:
                for t in tasks: t.cancel()
                await asyncio.gather(*tasks,return_exceptions=True)
        except (OSError, EOFError):
            pass
        finally:
            for stream in (other,writer):
                if stream:
                    stream.close()
                    with suppress(OSError): await stream.wait_closed()

    async def close(self):
        for s in self.servers.values(): s.close(); await s.wait_closed()
        tasks=list(self.relays)
        for t in tasks: t.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
        for n,v in self.nodes.items():
            if v['launches']:
                docker('cp', v['cid']+':/tmp/voter.log',str(self.out/f'node-{n}.log'))
            events = docker('exec',v['cid'],'cat','/sys/fs/cgroup/memory.events')
            v.update(memory_events=events,memory_peak=int(docker('exec',v['cid'],'cat','/sys/fs/cgroup/memory.peak')))
            require(re.search(r'^oom_kill 0$',events,re.M), 'voter cgroup OOM kill')


def headroom(out):
    avail=int(re.search(r'^MemAvailable:\s*(\d+)', Path('/proc/meminfo').read_text(),re.M)[1])*1024
    require(avail>=5*1024*MEM, 'need 5 GiB available: 3 GiB voters, 1 GiB driver, 1 GiB reserve')
    require(shutil.disk_usage(out).free>=2*1024*MEM and output('stat','-f','-c','%T',str(out)) not in ('tmpfs','ramfs'), 'insufficient real disk')
