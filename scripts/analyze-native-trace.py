#!/usr/bin/env python3
"""Offline Step 2 attribution for one stopped, isolated, strict single voter.

python3 -B scripts/analyze-native-trace.py --server STAGE/server.jsonl \
    --client STAGE/client --out STAGE/trace-analysis

Requires single_voter_runs.py run.json, fresh-trace footer, slot-ledger.jsonl and summary.json.
No warmup placements, redirect attempts, sampled logs, clock alignment or engine access.
spans.csv has one row per fresh validated POST, with server's process-relative us marks.
report.json gates quantiles on complete joins; partial spans never qualify a run.
"""

import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import json
from pathlib import Path
import re
import sys


FRESH = {'fresh_market', 'fresh_protected_market', 'fresh_limit'}
OTHER = {'replay', 'modify', 'cancel', 'local_quotes', 'local_account', 'local_positions'}
STAGES = ('client_write', 'committed_meta_persist', 'meta_slot_sync', 'sm_apply')
SEMANTICS = {
    'identity': 'Same isolated process/run required: order ID on fresh ACK = order on non-replay reply. '
                'Reply supplies server request, command, and [term, leader, index]. Server has no run nonce.',
    'ingress': 'Edge middleware entry to post-JSON-extraction handler entry; not kernel receipt or parser CPU.',
    'queue': 'queue.start is timer immediately before permit.send; queue.end is admission to writer batch. '
             'No direct timestamp for admission inside OpenRaft.',
    'wal': 'Batched frame encode; preallocation/pwrite; strict sync_all success. '
           'LogFlushed callback follows append return, not itself timed.',
    'single_voter_proof': 'One voter is its own majority. Exact-LogId WAL flush, save_committed persist '
                          'and nested meta slot sync, successful client_write/apply and reply are evidence. '
                          'WAL alone is not commit. No timestamp for Raft decision or callback; no remote ACK.',
    'sm_apply': 'State-machine adapter interval per log entry, including decode, deterministic apply, observer '
                'and response encoding. No isolated core CPU or per-command timer inside a batch.',
    'response': 'Reply.span measures applied-state view construction; created is BEFORE Json.into_response. '
                'available is middleware return path (response object ready), not completed socket write.',
    'outside_edge': 'Submit-to-full-body minus server edge elapsed, not pure network; no cross-clock '
                    'timestamp subtraction. Up to 1 us negative residual allowed for server clock quantization.',
    'accounting': 'Request wall time, not additive CPU/disk cost across requests. Each waiting request sees '
                  'whole shared batch intervals. Within request, nested sync is removed from persist and '
                  'peer overlap is charged once to concurrent_unknown. Gaps include unprobed work/scheduling.',
}


def need(ok, message):
    if not ok:
        raise ValueError(message)


def uint(value):
    need(type(value) is int and 0 <= value < 2**64, 'expected unsigned integer')
    return value


def positive(value):
    need(uint(value) > 0, 'expected positive integer')
    return value


def ordered(*points):
    need(all(uint(x) <= uint(y) for x, y in zip(points, points[1:])), 'reversed or noncausal timestamps')


def distinct(table, key, value, label):
    need(key not in table, f'duplicate {label} ID {key}')
    table[key] = value


def read_server(path):
    by = defaultdict(dict)
    sha = hashlib.sha256()
    n = 0
    footer = False
    with path.open('rb') as src:
        for line in src:
            sha.update(line)
            need(not footer, 'data after server footer')
            r = json.loads(line)
            if 'complete' in r:
                need(set(r) == {'complete'} and uint(r['complete']) == n, 'server footer count mismatch')
                footer = True
                continue
            n += 1
            need(n <= 160_000, 'trace exceeds capture capacity')
            kind = r['kind']
            if kind in ('reply', 'wal', 'stage'):
                need(type(r['log']) is list and len(r['log']) == 3, 'bad full LogId')
                log = tuple(uint(x) for x in r['log'])
                r['log'] = log
            if kind in ('http', 'reply'):
                key = positive(r['request'])
                if kind == 'reply':
                    positive(r['order'])
                    positive(r['command'])
                    need(type(r['replay']) is bool, 'bad replay bit')
            elif kind in ('reserve', 'queue'):
                key = positive(r['command'])
            elif kind in ('wal', 'stage'):
                key = log
                if kind == 'stage':
                    kind = r['stage']
                    need(kind in STAGES, 'unexpected stage')
                    positive(r['items'])
                else:
                    positive(r['entries'])
            else:
                raise ValueError('unexpected trace kind')
            distinct(by[kind], key, r, kind)
    need(footer, 'missing server shutdown footer (overflow, crash or probes off)')
    return by, n, sha.hexdigest()


def read_client(folder):
    data = (folder / 'summary.json').read_bytes()
    s = json.loads(data)
    run = s['run_id']
    need(re.fullmatch('[A-Za-z0-9_-]{1,64}', run), 'invalid run label')
    n = positive(s['planned'])
    need(n <= 200_000 and all(uint(s[k]) == n for k in ('issued', 'returned', 'validated'))
         and all(uint(s[k]) == 0 for k in ('dropped', 'errors')), 'incomplete native workload')
    fresh = {}
    replay = Counter()
    endpoints = Counter()
    sha = hashlib.sha256()
    with (folder / 'slot-ledger.jsonl').open('rb') as src:
        for i, line in enumerate(src):
            sha.update(line)
            r = json.loads(line)
            need(i < n and uint(r['slot']) == i and r['run_id'] == run, f'slot/run mismatch at {i}')
            op = r['endpoint']
            need(op in FRESH | OTHER and r['outcome'] == 'ok' and r['http_status'] == 200
                 and len(r['attempts']) == 1, f'not a validated direct attempt at slot {i}')
            endpoints[op] += 1
            sched, issue, done = (r[k] for k in ('scheduled_ns', 'issue_ns', 'complete_ns'))
            ordered(sched, issue, done)
            attempt, = r['attempts']
            need(attempt['issue_ns'] == issue and attempt['reply_ns'] == done and attempt['http_status'] == 200,
                 f'logical times/status do not match observed attempt at {i}')
            if op in FRESH | {'replay'}:
                need(r['method'] == 'POST' and r['path'] == '/v1/orders', f'wrong placement route at {i}')
                order = positive(r['order_id'])
                if op == 'replay':
                    replay[order] += 1
                    continue
                distinct(fresh, order, dict(slot=i, endpoint=op, order_id=order, deal_id=r['deal_id'],
                         dispatch_ns=issue-sched, service_ns=done-issue, corrected_ns=done-sched), 'fresh order')
    need(sum(endpoints.values()) == n and sha.hexdigest() == s['ledger_sha256'], 'incomplete or wrong native ledger')
    need(fresh and replay.keys() <= fresh.keys(), 'no fresh placements or replay without fresh placement')
    return run, fresh, replay, endpoints, sha.hexdigest(), hashlib.sha256(data).hexdigest()


def partition(row, by, reply, log_placements):
    req, cmd, log = reply['request'], reply['command'], reply['log']
    row.update(server_request=req, command=cmd, term=log[0], leader=log[1], log_index=log[2])
    h = by['http'][req]
    a, parsed, created, b = (h[k] for k in ('arrival', 'parsed', 'created', 'available'))
    ordered(a, parsed, created, b)
    row.update(arrival_us=a, parsed_us=parsed, created_us=created, available_us=b, server_us=b-a)
    spans = {'response_view': reply['span']}
    missing = []
    for kind in ('reserve', 'queue', 'wal', *STAGES):
        event = by[kind].get(cmd if kind in ('reserve', 'queue') else log)
        if not event:
            missing.append(kind)
        elif kind == 'wal':
            row['wal_entries'] = event['entries']
            spans.update({f'wal_{k}': event[k] for k in ('encode', 'write', 'sync')})
        else:
            spans[kind] = event['span']
    for name, (x, y) in spans.items():
        ordered(a, x, y, b)
        row.update({name+'_start_us': x, name+'_end_us': y})
    need(not missing, 'missing exact-ID event(s): ' + ','.join(missing))
    batch = by['client_write'][log]['items']
    need(log_placements <= batch == by['sm_apply'][log]['items'], 'log batch cardinality mismatch')
    row['batch_commands'] = batch
    reserve, queue, writer, view = (spans[k] for k in ('reserve', 'queue', 'client_write', 'response_view'))
    ordered(a, parsed, *reserve, *queue, *writer, *view, created, b)
    p = dict(ingress_to_parsed=parsed-a, parsed_to_reserve_gap=reserve[0]-parsed,
             permit_reserve=reserve[1]-reserve[0], prepare_enqueue=queue[0]-reserve[1],
             writer_queue_wait=queue[1]-queue[0], writer_batch_prepare=writer[0]-queue[1],
             writer_to_handler_gap=view[0]-writer[1], response_view=view[1]-view[0],
             view_to_json_gap=created-view[1], json_to_available=b-created)
    encode, write, sync = (spans['wal_'+k] for k in ('encode', 'write', 'sync'))
    commit, meta, apply = (spans[k] for k in ('committed_meta_persist', 'meta_slot_sync', 'sm_apply'))
    ordered(writer[0], *encode, *write, *sync, commit[0], *meta, commit[1], writer[1])
    ordered(sync[1], *apply, writer[1])
    # Cut the persist wrapper around its child. Never add client_write itself to its children.
    intervals = {'wal_encode': encode, 'wal_write': write, 'wal_fsync': sync,
                 'commit_prepare': (commit[0], meta[0]), 'commit_slot_fsync': meta,
                 'commit_finish': (meta[1], commit[1]), 'sm_apply': apply}
    cuts = sorted(set(writer) | {t for pair in intervals.values() for t in pair})
    for name in (*intervals, 'concurrent_unknown', 'raft_dispatch_gap', 'wal_internal_gap',
                 'wal_to_pointer_gap', 'pointer_to_apply_gap', 'raft_return_gap', 'raft_other_gap'):
        p[name] = 0
    for x, y in zip(cuts, cuts[1:]):
        active = [k for k, (start, end) in intervals.items() if start <= x < end]
        if active:
            name = active[0] if len(active) == 1 else 'concurrent_unknown'
        elif y <= encode[0]:
            name = 'raft_dispatch_gap'
        elif y <= sync[1]:
            name = 'wal_internal_gap'
        elif y <= commit[0] and y <= apply[0]:
            name = 'wal_to_pointer_gap'
        elif commit[1] <= x and y <= apply[0]:
            name = 'pointer_to_apply_gap'
        elif x >= max(commit[1], apply[1]):
            name = 'raft_return_gap'
        else:
            name = 'raft_other_gap'
        p[name] += y-x
    row['exclusive_sum_us'] = sum(p.values())
    row['reconciliation_delta_us'] = row['exclusive_sum_us'] - row['server_us']
    need(row['reconciliation_delta_us'] == 0, 'server span does not reconcile')
    row['outside_edge_ns'] = row['service_ns'] - 1000*row['server_us']
    need(row['outside_edge_ns'] >= -1000, 'edge span exceeds native service duration')
    row.update({f'excl_{k}_us': v for k, v in p.items()})


def stats(values):
    xs = sorted(values)
    n = len(xs)
    return dict(p50=xs[(n-1)//2], p99=xs[n-1-n//100], max=xs[-1])


def analyze(server, client):
    need(server.resolve().parent == client.resolve().parent, 'inputs must share an isolated stage directory')
    run, fresh, replay, endpoints, ledger_sha, summary_sha = read_client(client)
    by, events, server_sha = read_server(server)
    manifest_bytes = (server.parent / 'run.json').read_bytes()
    m = json.loads(manifest_bytes)
    need(m['run_id'] == run and m['trace'] is True and m['trace_complete'] is True and
         m['node_exit'] == m['client_exit'] == 0 and m['trace_sha256'] == server_sha and
         m['measurements']['ledger_sha256'] == ledger_sha, 'trace and client not sealed by same completed run')
    replies = by['reply']
    need(replies.keys() == by['http'].keys(), 'unmatched request/reply ID')
    commands = {r['command'] for r in replies.values()}
    need(len(commands) == len(replies) and by['reserve'].keys() <= commands and by['queue'].keys() <= commands,
         'unexpected or reused placement command ID')
    need(Counter(r['order'] for r in replies.values() if r['replay']) == replay, 'replay order counts differ')
    observed = {}
    for r in replies.values():
        if not r['replay']:
            distinct(observed, r['order'], r, 'server fresh order')
    need(observed.keys() == fresh.keys(), 'server/client fresh order IDs differ')
    sizes = Counter(r['log'] for r in replies.values())
    errors = Counter()
    rows = list(fresh.values())
    for row in rows:
        reply = observed[row['order_id']]
        try:
            partition(row, by, reply, sizes[reply['log']])
            row['span_status'] = 'complete'
        except (ValueError, KeyError, TypeError) as exc:
            row['span_status'] = str(exc)
            errors[str(exc)] += 1
    report = dict(schema_version=1, run_id=run, complete=not errors, native_slots=sum(endpoints.values()),
                  endpoints=endpoints, server_events=events, server_placements=len(replies),
                  replay_count=sum(replay.values()), fresh_joined=len(rows), complete_spans=len(rows)-sum(errors.values()),
                  stage_errors=errors, full_log_ids=len({r['log'] for r in observed.values()}),
                  input_sha256=dict(server=server_sha, ledger=ledger_sha, summary=summary_sha,
                                    run_manifest=hashlib.sha256(manifest_bytes).hexdigest()), semantics=SEMANTICS)
    if errors:
        return rows, report
    keys = [k for k in rows[0] if k.startswith('excl_')]
    report['exclusive_stage_us'] = {k[5:-3]: stats(r[k] for r in rows) for k in keys}
    report['durations'] = {k: stats(r[k] for r in rows) for k in ('server_us', 'corrected_ns', 'service_ns',
                                                                    'dispatch_ns', 'outside_edge_ns')}
    report['max_abs_reconciliation_delta_us'] = max(abs(r['reconciliation_delta_us']) for r in rows)
    report['p99_method'] = 'exact nearest rank; cohort includes every tie at threshold; no sum of quantiles'
    cohorts = {}
    for clock in ('server_us', 'service_ns', 'corrected_ns'):
        cutoff = report['durations'][clock]['p99']
        tail = []
        for r in rows:
            r['tail_'+clock] = r[clock] >= cutoff
            if r['tail_'+clock]:
                tail.append(r)
        totals = {k[5:-3]: 1000*sum(r[k] for r in tail) for k in keys}
        if clock != 'server_us':
            totals['outside_edge'] = sum(r['outside_edge_ns'] for r in tail)
        if clock == 'corrected_ns':
            totals['dispatch'] = sum(r['dispatch_ns'] for r in tail)
        wall_ns = sum(r[clock] for r in tail) * (1000 if clock == 'server_us' else 1)
        need(sum(totals.values()) == wall_ns, 'cohort wall time does not reconcile')
        cohorts[clock] = dict(count=len(tail), threshold=cutoff, mean_wall_us=wall_ns/len(tail)/1000,
                              contributors=[dict(stage=k, mean_us=v/len(tail)/1000, total_ns=v)
                                            for k, v in sorted(totals.items(), key=lambda kv: -kv[1])])
    report['p99_cohorts'] = cohorts
    return rows, report


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for opt in ('server', 'client', 'out'):
        p.add_argument('--'+opt, type=Path, required=True)
    args = p.parse_args()
    args.out.mkdir(mode=0o700)  # Preserve earlier evidence, including failed analyses.
    try:
        rows, report = analyze(args.server, args.client)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        report = dict(schema_version=1, complete=False, error=str(exc))
    else:
        with (args.out / 'spans.csv').open('x', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=list(dict.fromkeys(k for r in rows for k in r)))
            writer.writeheader()
            writer.writerows(rows)
    with (args.out / 'report.json').open('x') as f:
        print(json.dumps(report, indent=2), file=f)
    print(json.dumps({k: report[k] for k in ('complete', 'fresh_joined', 'complete_spans', 'stage_errors', 'error')
                      if k in report}))
    return 0 if report['complete'] else 1


if __name__ == '__main__':
    sys.exit(main())
