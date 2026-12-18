#!/usr/bin/env python3
"""Test netem inside a disposable Docker netns; never apply qdiscs on the host."""

import argparse
import ipaddress
import json
import os
import re
import secrets
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path


DOCKER = ['docker', '--host', 'unix:///var/run/docker.sock']
IMAGE = 'ubuntu:24.04'


def output(*args):
    p = subprocess.run(args, capture_output=True, text=True)
    if p.returncode:
        raise RuntimeError(f'{args[0]} exited {p.returncode}: {p.stderr.strip()}')
    return p.stdout.strip()


def docker(*args):
    return output(*DOCKER, *args)


def bridge(prefix, stack):
    routes = json.loads(output('ip', '-j', '-4', 'route', 'show', 'table', 'all'))
    used = [ipaddress.ip_network(r['dst'], strict=False) for r in routes
            if r.get('dst') not in (None, 'default')]
    for _ in range(100):
        subnet = ipaddress.ip_network(f'10.{secrets.randbelow(254)+1}.{secrets.randbelow(256)}.0/28')
        if not any(subnet.overlaps(other) for other in used):
            break
    else:
        raise ValueError('no non-overlapping private /28 found; no bridge created')
    nid = docker('network', 'create', '--internal', '-d', 'bridge', '--subnet', str(subnet),
                 '--label', 'relia.owner=' + prefix, prefix)
    stack.callback(docker, 'network', 'rm', nid)
    return nid, subnet


def copy_tools(cid, *bins):
    docker('exec', cid, 'mkdir', '-p', '/tmp/relia-tools')
    files = {}
    for b in bins:
        # Only installed distro binaries or explicitly trusted locally built node executables.
        files[Path(b).name] = b
        for lib in re.findall(r'(/[^\s()]+)\s+\(0x', output('ldd', str(b))):
            files[Path(lib).name] = lib
    for name, src in files.items():
        docker('cp', '-L', str(src), f'{cid}:/tmp/relia-tools/{name}')
    loaders = [x for x in files if x.startswith(('ld-linux', 'ld-musl'))]
    if len(loaders) != 1:
        raise RuntimeError('expected one dynamic loader for trusted binaries')
    return [f'/tmp/relia-tools/{loaders[0]}', '--library-path', '/tmp/relia-tools']


def probe():
    prefix = 'relia-netem-' + secrets.token_hex(8)
    image = docker('image', 'inspect', IMAGE, '--format', '{{.Id}}')
    report = dict(label=prefix, image=image, kernel=os.uname().release, status='blocked')
    try:
        with ExitStack() as stack:
            nid, subnet = bridge(prefix, stack)
            report.update(network_id=nid, subnet=str(subnet))
            cid = docker('create', '--pull=never', '--network', nid, '--name', prefix+'-probe',
                         '--label', 'relia.owner='+prefix, '--cap-drop=ALL', '--cap-add=NET_ADMIN',
                         '--security-opt=no-new-privileges', '--memory=64m', '--memory-swap=64m',
                         '--cpus=0.25', '--pids-limit=24', '--entrypoint=/bin/sleep', image, '120')
            stack.callback(docker, 'rm', '-fv', cid)
            docker('start', cid)
            info = json.loads(docker('inspect', cid))[0]
            config = info['HostConfig']
            if (config['NetworkMode'] != nid or config['Privileged'] or info['Mounts'] or
                    config['CapAdd'] != ['CAP_NET_ADMIN'] and config['CapAdd'] != ['NET_ADMIN'] or
                    config['CapDrop'] not in (['ALL'], ['CAP_ALL'])):
                raise RuntimeError('unexpected sandbox; no tc invoked')
            ns = docker('exec', cid, 'readlink', '/proc/self/ns/net')
            cap = re.search(r'^CapEff:\s*([\da-f]+)$', docker('exec', cid, 'cat', '/proc/self/status'), re.M)
            if ns == os.readlink('/proc/self/ns/net') or not cap or int(cap[1], 16) != 1 << 12:
                raise RuntimeError('netns or effective capabilities did not match; no tc invoked')
            report.update(container_id=cid, netns=ns, cap_eff=cap[1], interface='eth0')
            loader = copy_tools(cid, '/usr/sbin/tc')
            tc = ['exec', cid, *loader, '/tmp/relia-tools/tc', 'qdisc']
            report['before'] = docker(*tc, 'show', 'dev', 'eth0')
            docker(*tc, 'add', 'dev', 'eth0', 'root', 'netem', 'delay', '250us')
            report['after'] = docker(*tc, 'show', 'dev', 'eth0')
            if 'netem' not in report['after']:
                raise RuntimeError('tc succeeded but qdisc absent')
            report['status'] = 'private_netem_installed'
        report['cleaned'] = True
    except (ValueError, RuntimeError, OSError) as e:
        report.update(error=str(e), status='blocked')
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, help='new JSON evidence file')
    args = parser.parse_args()
    report = probe()
    data = json.dumps(report, indent=2) + '\n'
    if args.out:
        with args.out.open('x') as f:
            f.write(data)
    print(data, end='')
    sys.exit(report['status'] != 'private_netem_installed')
