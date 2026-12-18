#!/usr/bin/env python3
"""Owned three-voter correctness drills on two internal bridges. No existing cluster or target input.

`topology` starts only sleep containers, probes six private routes and a bidirectional partition.
`run` requires explicit parent confirmation of S5. A nonzero exit or missing oracle is not a pass.
All cuts are Linux monotonic timestamps. Retained copies contain disposable test trading data only.
"""

import argparse
import asyncio
import fcntl
import hashlib
import json
import os
import platform
import re
import signal
import subprocess
from collections import Counter
from contextlib import ExitStack
from http.client import HTTPConnection, HTTPException
from pathlib import Path
from time import monotonic_ns

from local_fault_cluster import Cluster, IDS, headroom
from local_netem_probe import output
from quorum_client import checked_http, require
from quorum_diagnostic import ROOT, leader_agreement, sha


COUNT, RATE = 800, 100


def write(path, value):
    with path.open('x') as f:
        json.dump(value, f, indent=2)
        f.write('\n')


def cid(key):
    return 'web-'+hashlib.sha256(key.encode()).hexdigest()[:12]


def identity(order):
    raw = json.dumps(order,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
    return order['order_id'], order['deal_id'], hashlib.sha256(raw).hexdigest()


def parity(report, count, expected=None):
    require(report.get('verified') is True and len(report['copies'])==count, 'oracle incomplete')
    first=report['copies'][0]
    for copy in report['copies']:
        require(copy['cut_log_id']==first['cut_log_id'] and copy['state_sha256']==first['state_sha256']
                and copy['canonical_bytes']==first['canonical_bytes'], 'different canonical cut or state')
        require(copy['rows']['deals']==copy['audited_deals']==first['audited_deals'], 'unmatched replicated audit')
        if expected is not None: require(copy['audited_deals']==expected,'missing reconciled fill at exact cut')


def crash_prefix(report):
    require(report.get('verified') is False and len(report.get('copies',[]))==1, 'unexpected raw recovery result')
    copy=report['copies'][0]
    require(copy.get('core_verified') is True and copy.get('audit_complete') is False and
            copy['missing_audit_tail_deals']>0 and copy['audited_deals']+copy['missing_audit_tail_deals']==copy['rows']['deals'],
            'raw crash copy failed for reason other than validated trailing audit lag')


class AuditTailPending(ValueError):
    pass


def export_ids(data):
    orders, audited = {}, Counter()
    for o in data['orders']:
        key = o['client_order_id']
        require(key not in orders and o['state']=='filled' and o['reject_code'] is None and
                o['order_type']=='market' and o['symbol']=='EURUSD' and o['qty']=='0.01', 'bad or duplicate market fill')
        orders[key] = identity(o)
    for r in data['subject']['audit']:
        if r['kind']=='deal_committed': audited[(r['deal']['order_id'],r['deal']['deal_id'])]+=1
    require(all(len({o[i] for o in orders.values()})==len(orders) for i in (0,1)), 'nonunique order or deal')
    pairs=sorted(((o,d) for o,d,_ in orders.values()),key=lambda pair:pair[1])
    require(all(n==1 for n in audited.values()) and list(audited)==pairs[:len(audited)], 'audit is not an exact prefix')
    if len(audited)!=len(pairs): raise AuditTailPending(f'audited {len(audited)}/{len(pairs)}')
    return orders


def validate_ledger(path,run):
    summary=json.loads((path/'summary.json').read_bytes()); ledger=path/'slot-ledger.jsonl'
    require(sha(ledger)==summary['ledger_sha256'], 'ledger checksum mismatch')
    rows=[json.loads(s) for s in ledger.read_bytes().splitlines()]
    require(len(rows)==summary['planned']==COUNT, 'planned rows mismatch')
    for i,r in enumerate(rows):
        require(r['slot']==i, 'sparse/misordered ledger')
        if r['issue_ns'] is not None:
            require(r['idempotency_key']==r['request_id']==r['placement_key']==f'n-{run}-{i}' and
                    r['method']=='POST' and r['path']=='/v1/orders' and r['endpoint']=='fresh_market', 'unstable logical identity')
        require(r['outcome']!='ok' or all(r[k] for k in ('order_id','deal_id','order_sha256','attempts')), 'invalid ACK row')
    return summary,rows


def request(addr,token,body,key,request_id):
    c=HTTPConnection(*addr,timeout=3)
    payload=json.dumps(body,separators=(',',':')) if not isinstance(body,str) else body
    start=monotonic_ns()
    try:
        c.request('POST','/v1/orders',payload.encode(),{'Authorization':'Bearer '+token,'Content-Type':'application/json',
            'Idempotency-Key':key,'X-Relia-Request-Id':request_id})
        resp=c.getresponse(); raw=resp.read(2**20+1); require(len(raw)<=2**20,'oversized order reply')
        obj=json.loads(raw); order=obj.get('order')
        if resp.status==200:
            require(order and order['client_order_id']==cid(key) and order['state']=='filled', 'bad replay ACK')
        return dict(status=resp.status,ident=identity(order) if resp.status==200 else None,code=obj.get('code'),
                    issue_ns=start,end_ns=monotonic_ns())
    except (OSError,HTTPException) as e:
        return dict(status=None,error=type(e).__name__,issue_ns=start,end_ns=monotonic_ns())
    finally: c.close()


def assert_cut(report,rows,summary,origin):
    t0=summary['metadata']['t0_monotonic_ns']; slot=report['slot']; cut=report['leader_signal']
    row=rows[slot]
    hits=[a for a in row['attempts'] if a['voter']==origin and t0+a['issue_ns']<=cut['issue_ns'] and
          a.get('reply_ns') is not None and cut['return_ns']<=t0+a['reply_ns']]
    # A partial/failed attempt need not have a reply; use its observed terminal boundary if available.
    if not hits:
        for a in row['attempts']:
            if a['voter']!=origin or a['reply_ns'] is not None or t0+a['issue_ns']>cut['issue_ns']: continue
            if cut['return_ns']<=t0+a['terminal_ns']: hits.append(a)
    require(hits, 'no matching old-leader attempt straddled complete SIGKILL syscall')
    report['confirmed_inflight_key']=row['idempotency_key']


async def isolate_check(c,n):
    c.peer_up(n,False)
    result={}
    for a,b in [(a,b) for a in IDS for b in IDS if a!=b and n in (a,b)]:
        try: c.ping(a,b)
        except RuntimeError as e: result[f'{a}:{b}']=str(e)
        else: raise ValueError(f'partition leaked {a}:{b}')
    return result


class Drills:
    def __init__(self,c,args):
        self.c,self.out,self.args=c,c.out,args
        self.paths=[]; self.issued={}; self.required={}; self.absent=[]
        self.addr={n:(v['mgmt']['ip'],8080) for n,v in c.nodes.items()}
        self.tokens={}; self.stages=c.report['stages']={}

    async def metrics(self,n):
        raw=await checked_http(self.addr[n],'/metrics')
        return {k:int(v) for k,v in re.findall(r'^(raft_term|raft_leader|raft_log_index|raft_last_applied|ticks_ingested_total) (\d+)$',raw,re.M)}

    async def stable(self,ns=IDS):
        last=None
        async with asyncio.timeout(25):
            while True:
                try:
                    views=dict(zip(ns,await asyncio.gather(*(self.metrics(n) for n in ns))))
                    agree=leader_agreement(views)
                    if agree and agree==last and views[agree[1]]['ticks_ingested_total']>0:
                        ready=await asyncio.gather(*(checked_http(self.addr[n],'/readyz') for n in ns))
                        if all(r['ready'] for r in ready): return agree,views
                    last=agree
                except (OSError,HTTPException,ValueError): last=None
                await asyncio.sleep(.1)

    async def token(self,n):
        if n not in self.tokens:
            data=await checked_http(self.addr[n],'/v1/auth/login',None,dict(email='trader@relia.local',password=self.c.password))
            self.tokens[n]=data['token']
        return self.tokens[n]

    async def export(self,n):
        return export_ids(await checked_http(self.addr[n],'/v1/compliance/export',await self.token(n)))

    async def check(self,n,all_issued=False):
        async with asyncio.timeout(12):
            while True:
                try: ids=await self.export(n)
                except AuditTailPending:
                    await asyncio.sleep(.12); continue
                require(ids.keys()<=self.issued.keys(), 'unexpected order (including minority-only key)')
                require(all(ids[k]==self.required[k] for k in ids.keys() & self.required.keys()), 'ACK changed')
                if self.required.keys()<=ids.keys() and (not all_issued or ids.keys()==self.issued.keys()): return ids
                await asyncio.sleep(.1)

    def oracle(self,name,dirs,ledgers=None,common=True,expected=None,crashed=False):
        args=[str(self.args.oracle),'--account','1','--funding','10000000']
        if common: args+=['--cut-index','common']
        for p in self.paths if ledgers is None else ledgers: args+=['--ledger',str(p/'slot-ledger.jsonl'),'--slots',str(COUNT)]
        for k in self.absent: args+=['--absent-key',k]
        for d in dirs: args+=['--data',str(d)]
        p=subprocess.run(args,capture_output=True,text=True,timeout=120)
        (self.out/(name+'-oracle.json')).write_text(p.stdout); (self.out/(name+'-oracle.stderr')).write_text(p.stderr)
        report=json.loads(p.stdout)
        if crashed and p.returncode==1:
            crash_prefix(report)
        else:
            require(p.returncode==0, f'{name}: stopped-copy verification failed; see retained output')
            parity(report,len(dirs),expected)
        return report

    async def freeze_copies(self,name,ns):
        for n in ns: self.c.send(n,signal.SIGSTOP)
        try:
            await asyncio.sleep(.04)
            dirs=[self.out/f'{name}-node-{n}' for n in ns]
            for n,d in zip(ns,dirs): self.c.copy(n,d)
            return dirs
        finally:
            for n in ns: self.c.send(n,signal.SIGCONT)

    async def drive(self,stage,leader,origins,kill=()):
        run=self.c.tag[6:]+'-'+stage.lower(); dest=self.out/(stage+'-client')
        urls=[self.c.nodes[n]['http'] for n in origins]
        meta=self.stages.setdefault(stage,{})
        meta.update(run_id=run,leader=leader,urls=urls,rate=RATE,slots=COUNT,cut={})
        cut=meta['cut']; observed=re.compile(rb'(?im)^idempotency-key:[ \t]*n-'+re.escape(run.encode())+rb'-(\d+)\r\n')
        def trigger(n,chunk,carry_len):
            threshold=COUNT-12 if stage=='D4' else RATE
            m=next((m for m in observed.finditer(chunk) if m.end()>carry_len and int(m[1])>=threshold),None)
            if n!=leader or m is None: return
            self.c.trigger=None
            cut.update(slot=int(m[1]),observed_ns=monotonic_ns(),semantics='complete HTTP header forwarded to old leader; require observed old-target attempt to straddle signal')
            for victim in kill:
                event=self.c.send(victim,signal.SIGKILL)
                self.tokens.pop(victim,None)
                if victim==leader: cut['leader_signal']=event
                elif stage=='D1': cut['follower_signal']=event
        self.c.trigger=trigger if kill else None
        cmd=['setpriv','--pdeathsig','KILL','taskset','-c','6,7',str(self.args.driver),'real-local','markets',str(RATE),str(COUNT),run,str(dest),*urls]
        with (self.out/(stage+'-client.log')).open('xb') as log:
            client=await asyncio.create_subprocess_exec(*cmd,env=dict(PATH=os.defpath,LOADGEN_PASSWORD=self.c.password,LOADGEN_EMAIL='trader@relia.local'),
                stdin=subprocess.DEVNULL,stdout=log,stderr=log)
            try: meta['client_exit']=await asyncio.wait_for(client.wait(),40)
            finally:
                self.c.trigger=None
                if client.returncode is None: client.kill(); await client.wait()
        summary,rows=validate_ledger(dest,run)
        meta['summary']=str(dest/'summary.json')
        if kill: require(cut, 'fault trigger not reached')
        if leader in kill: assert_cut(cut,rows,summary,urls[0])
        self.paths.append(dest)
        for r in rows:
            if r['issue_ns'] is None: continue
            if r['outcome']!='ok':
                require(r['outcome']=='transport_error' or
                        (r['outcome']=='http_error' and r['attempts'][-1]['result']=='not_leader'),
                        'non-retryable or invalid first outcome; refusing to mask with retry')
            k=cid(r['idempotency_key']); require(k not in self.issued, 'nonunique placement key')
            self.issued[k]=r
            if r['outcome']=='ok': self.required[k]=(r['order_id'],r['deal_id'],r['order_sha256'])
        require(summary['issued']==COUNT and summary['dropped']==0,'lost admissions; not all scheduled requests issued')
        if stage in ('D1','D3'): require(meta['client_exit']==0 and len([r for r in rows if r['outcome']=='ok'])==COUNT, 'healthy majority lost requests')
        return summary,rows

    async def reconcile(self,stage,n,witness):
        before=await self.check(n)
        keys=self.issued.keys()-self.required.keys() | {cid(witness)}
        meta=self.stages[stage]; meta.update(before_retry_orders=len(before),before_retry_ambiguous_committed=sorted(before.keys()-self.required.keys()))
        retries=[]
        try:
            for k in sorted(keys):
                row=self.issued[k]; ident=before.get(k)
                reply=await asyncio.to_thread(request,self.addr[n],await self.token(n),row['payload'],row['idempotency_key'],row['request_id'])
                retries.append(dict(key=row['idempotency_key'],request_id=row['request_id'],node=n,prior_identity=ident,**reply))
                require(reply['status']==200 and (ident is None or reply['ident']==ident),'same-key resolution failed or changed committed result')
                self.required[k]=reply['ident']
        finally: write(self.out/(stage+'-retries.json'),retries)
        await self.check(n,True)

    async def run(self):
        c=self.c
        await c.forwarders()
        for n in (2,3,1): c.launch(n)
        (term,leader),views=await self.stable(); follower=next(n for n in IDS if n!=leader)
        c.report['initial']=views
        for n in IDS: require(not await self.export(n),'dirty seed')
        order=lambda n:[n,*[i for i in IDS if i!=n]]
        s,rows=await self.drive('D1',leader,order(leader),[follower]); d=self.stages['D1']; stamp=d['cut']['follower_signal']['return_ns']
        d['fresh_acks_while_follower_down']=sum(s['metadata']['t0_monotonic_ns']+r['scheduled_ns']>stamp and r['outcome']=='ok' for r in rows)
        require(d['fresh_acks_while_follower_down']>0,'no new majority work after follower kill')
        c.launch(follower); await self.stable(); await self.check(follower,True)
        (term,leader),_=await self.stable(); majority=[n for n in IDS if n!=leader]
        s,rows=await self.drive('D2',leader,order(leader),[leader]); d=self.stages['D2']; t0=s['metadata']['t0_monotonic_ns']
        (newterm,new),d['survivor_views']=await self.stable(majority)
        require(newterm>term,'no higher-term replacement')
        stamp=d['cut']['leader_signal']['issue_ns']
        fresh=[t0+r['complete_ns'] for r in rows if r['outcome']=='ok' and t0+r['scheduled_ns']>=stamp and r['attempts'][-1]['voter']==c.nodes[new]['http']]
        require(fresh,'no fresh validated replacement ACK'); d['kill_to_fresh_ack_ns']=min(fresh)-stamp
        d['prekill_successes']=sum(r['outcome']=='ok' and t0+r['complete_ns']<=stamp for r in rows)
        require(d['prekill_successes']>0,'no precrash D2 ACK')
        require(d['kill_to_fresh_ack_ns']<5_000_000_000,'fresh ACK gap exceeded 5 seconds')
        await self.reconcile('D2',new,d['cut']['confirmed_inflight_key']); c.launch(leader); await self.stable(); await self.check(leader,True)

        (_,minor),_=await self.stable(); majority=[n for n in IDS if n!=minor]; d=self.stages['D3']={}
        await self.token(minor); d['minority']=minor; d['link_down_ns']=monotonic_ns(); d['unreachable_peer_routes']=await isolate_check(c,minor)
        (_,major),d['isolated_majority_views']=await self.stable(majority)
        before=await self.export(minor); pre=await self.freeze_copies('D3-before',[minor]); prior=self.paths.copy()
        key=c.tag+'-minority-only'; self.absent=[key]; d['absent_key']=key
        rejected=asyncio.create_task(asyncio.to_thread(request,self.addr[minor],await self.token(minor),
            dict(order_type='market',symbol='EURUSD',qty='0.01',side='buy'),key,key))
        await self.drive('D3',major,[major]); d['direct_minority_attempt']=await rejected
        result=d['direct_minority_attempt']
        require(result['status'] is None or (result['status']==503 and result.get('code') in ('NOT_LEADER','UNAVAILABLE')),
                'minority write ACK or unrelated rejection')
        after=await self.export(minor); require(before==after and cid(key) not in after,'isolated minority changed committed orders')
        for n in majority: await self.check(n,True)
        post=await self.freeze_copies('D3-after',[minor]); major_dirs=await self.freeze_copies('D3-majority',majority)
        self.oracle('D3-minority',pre+post,prior,common=False,expected=len(before)); self.oracle('D3-majority',major_dirs,expected=len(self.required))
        d.update(before_minority_orders=len(before),after_minority_orders=len(after),majority_orders=len(self.required))
        c.peer_up(minor,True); d['healed_ns']=monotonic_ns(); await self.stable()
        for n in IDS: await self.check(n,True)

        (_,leader),_=await self.stable(); s,rows=await self.drive('D4',leader,order(leader),order(leader))
        d=self.stages['D4']; d['at_crash_dirs']=[]
        for n in IDS:
            dest=self.out/f'D4-crashed-{n}'; c.copy(n,dest); d['at_crash_dirs'].append(str(dest))
        raw=self.oracle('D4-crashed-leader',[self.out/f'D4-crashed-{leader}'],crashed=True)
        d['raw_leader_core']=raw['copies'][0]['rows']; d['raw_leader_audit_complete']=raw['verified']
        for n in (2,3,1): c.launch(n)
        (_,leader),d['reopened_views']=await self.stable()
        # Verify reconstructed ACKs incl D2 retries on ALL three voters before issuing any D4 replay.
        for n in IDS: await self.check(n)
        pre=await self.freeze_copies('D4-before-retry',order(leader))
        proof=self.oracle('D4-before-retry',pre)
        d['persisted_before_retry']=proof['copies'][0]['rows']
        await self.reconcile('D4',leader,d['cut']['confirmed_inflight_key'])
        for n in IDS: await self.check(n,True)

        # Stop writer first, while all three are caught up. Verification rejects any cut before a final fill.
        d=self.stages['D5']={}; (_,leader),d['before_stop_views']=await self.stable()
        dirs=await self.freeze_copies('D5',order(leader))
        self.oracle('D5',dirs,expected=len(self.required))
        d.update(oracle='D5-oracle.json',scope='full committed LogId common to three copies; local auth records not canonical replicated audit')


async def execute(args,report):
    with ExitStack() as stack:
        c=Cluster(args.out,stack,report); c.prepare(args.node if args.mode=='run' else None)
        try:
            if args.mode=='run': await Drills(c,args).run()
            else:
                report['cuts']=await isolate_check(c,1); c.peer_up(1,True)
                report['healed']={f'{a}:{b}':c.ping(a,b) for a,b in ((1,2),(2,1),(1,3),(3,1))}
        except BaseException:
            for n in list(c.fds):
                try: c.send(n,signal.SIGSTOP)
                except ProcessLookupError: del c.fds[n]
            await asyncio.sleep(.08)
            for n,v in c.nodes.items():
                if v['launches']:
                    try: c.copy(n,args.out/f'failed-stopped-{n}')
                    except Exception as e: report.setdefault('preservation_errors',{})[n]=repr(e)
            raise
        finally: await c.close()
    report['cleanup']='all owned Docker resources removed'


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('mode',choices=['topology','run'])
    p.add_argument('--out',type=Path,required=True); p.add_argument('--parent-confirmed-s5',action='store_true')
    for k,v in [('node','relia-node'),('driver','relia-bench'),('oracle','examples/stopped_verify')]:
        p.add_argument('--'+k,type=Path,default=ROOT/'target/release'/v)
    args=p.parse_args()
    if args.mode=='run' and not args.parent_confirmed_s5: p.error('D1-D5 held until parent confirms S5')
    os.umask(0o077); args.out=args.out.resolve()
    with (ROOT/'scripts/quorum_diagnostic.py').open() as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB); args.out.mkdir(mode=0o700)
        report=dict(mode=args.mode,status='failed',shared_host=True,kernel=platform.release(),stages={},clock='CLOCK_MONOTONIC',
            software={},checkout=output('git','rev-parse','HEAD'),scripts={p.name:sha(p) for p in Path(__file__).parent.glob('local_*py')})
        try:
            if args.mode=='run':
                headroom(args.out)
                for k in ('node','driver','oracle'):
                    path=getattr(args,k).resolve(strict=True); setattr(args,k,path); report['software'][k]=dict(binary=str(path),sha256=sha(path))
            def terminate(signum,frame): raise KeyboardInterrupt('termination requested')
            signal.signal(signal.SIGTERM,terminate)
            asyncio.run(execute(args,report)); report['status']='verified_local_'+args.mode
        except BaseException as e: report['error']=repr(e); raise
        finally: write(args.out/'manifest.json',report)


if __name__=='__main__': main()
