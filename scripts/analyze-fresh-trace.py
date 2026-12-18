#!/usr/bin/env python3
"""Fail closed unless every fresh order joins k6, edge, queue, writer and strict storage.

Usage: python3 scripts/analyze-fresh-trace.py ARTIFACT_DIR [--check-only]
Output: fresh.jsonl (exclusive per-request us and IDs), attribution.json (client p99 strata).
"""

from collections import Counter, defaultdict
import argparse
import json
import math
from pathlib import Path
import statistics


def need(condition, message):
    if not condition:
        raise ValueError(message)


def quantile(values, q):
    ordered = sorted(values)
    rank = (len(ordered) - 1) * q
    lo = math.floor(rank)
    return ordered[lo] + (ordered[math.ceil(rank)] - ordered[lo]) * (rank - lo)


def index(store, key, row):
    need(key not in store, f'ambiguous duplicate {key}')
    store[key] = row


def analyze(folder):
    report = json.loads((folder / 'summary.json').read_text())
    n = report['requests']
    need(report['completed_iterations'] == n and n in (report['expected_requests'], report['expected_requests'] + 1)
         and not any(report[k] for k in ('errors', 'dropped_iterations', 'unfinished_requests')),
         'incomplete or failed HTTP workload')
    ops = report['operations']
    split = {'fresh': report['fresh_order_samples'], 'retry': ops['order']['retry_requests'],
             'modify': ops['order']['modify_requests'], 'cancel': ops['order']['cancel_requests'],
             **{k: ops[k]['requests'] for k in ('quotes', 'account', 'positions')}}
    need(sum(split.values()) == n and min(split.values()) > 0, f'incomplete workload mix {split}')
    need(ops['order']['requests'] == sum(split[k] for k in ('fresh', 'retry', 'modify', 'cancel'))
         and ops['order']['place_requests'] == split['fresh'] + split['retry']
         and ops['order']['idempotent_replays'] == split['retry']
         and report['checks']['passes'] == n and report['checks']['fails'] == 0,
         'HTTP counts/checks disagree')
    by_order = {}
    observed = Counter()
    retry_orders = Counter()
    for line in (folder / 'client.log').read_text().splitlines():
        if not line.startswith('OBS,'):
            continue
        _, reused, order, *raw = line.split(',')
        need(reused in ('0', '1') and int(order) > 0, 'invalid observation')
        total, sending, waiting, receiving = [float(x) * 1000 for x in raw]
        need(all(math.isfinite(v) and v >= 0 for v in (total, sending, waiting, receiving)) and
             abs(total - sending - waiting - receiving) < .01, 'invalid k6 timing')
        observed[reused] += 1
        if reused == '0':
            index(by_order, int(order), dict(client_us=total, sending_us=sending, waiting_us=waiting, receiving_us=receiving))
        else:
            retry_orders[int(order)] += 1
    need(observed == {'0': split['fresh'], '1': split['retry']}, 'missing client observations')
    by_kind = defaultdict(dict)
    replies = {}
    seen_orders = set()
    rows = [json.loads(s) for s in (folder / 'server.jsonl').read_text().splitlines()]
    need(rows and rows[-1] == {'complete': len(rows) - 1}, 'incomplete or overflowed server trace')
    rows.pop()
    for row in rows:
        kind = row['kind']
        if kind == 'reply':
            index(replies, row['request'], row)
            if not row['replay']:
                need(row['order'] not in seen_orders, 'duplicate fresh order ID')
                seen_orders.add(row['order'])
        elif kind in ('reserve', 'queue'):
            index(by_kind[kind], row['command'], row)
        elif kind == 'http':
            index(by_kind[kind], row['request'], row)
        elif kind in ('wal', 'stage'):
            index(by_kind[row.get('stage', kind)], tuple(row['log']), row)
        else:
            raise ValueError(f'unknown trace record {kind}')
    need(replies.keys() == by_kind['http'].keys() and len(replies) == sum(observed.values())
         and seen_orders == by_order.keys() and len({r['command'] for r in replies.values()}) == len(replies),
         'unmatched server request, command, order or client observation')
    need(Counter(r['order'] for r in replies.values() if r['replay']) == retry_orders,
         'retry order IDs disagree')
    joined = []
    for req, r in replies.items():
        if r['replay']:
            continue
        order, log, command = r['order'], tuple(r['log']), r['command']
        h = by_kind['http'][req]
        reserve, queue = [by_kind[k][command]['span'] for k in ('reserve', 'queue')]
        w = by_kind['wal'][log]
        raft, commit, sync, apply = [by_kind[k][log]['span'] for k in
                                     ('client_write', 'committed_meta_persist', 'meta_slot_sync', 'sm_apply')]
        size = by_kind['client_write'][log]['items']
        need(size == by_kind['sm_apply'][log]['items'] and size > 0 and w['entries'] > 0, 'batch mismatch')
        names = ('http_arrival_to_parsed', 'auth_validation_to_reserve', 'queue_reserve', 'prepare_enqueue',
                 'queue_wait', 'batch_prepare', 'raft_to_wal', 'wal_encode', 'encode_to_write', 'wal_write',
                 'write_to_sync', 'wal_fsync', 'wal_to_commit', 'commit_prepare', 'commit_slot_fsync',
                 'commit_finish', 'commit_to_apply', 'apply', 'apply_to_writer_return', 'writer_to_handler',
                 'response_view', 'view_to_json', 'json_to_available')
        points = [h['arrival'], h['parsed'], *reserve, *queue, raft[0], *w['encode'], *w['write'], *w['sync'],
                  commit[0], *sync, commit[1], *apply, raft[1], *r['span'], h['created'], h['available']]
        need(all(type(x) is int and x >= 0 for x in points), 'invalid server timestamps')
        parts = {k: end - start for k, start, end in zip(names, points[:-1], points[1:], strict=True)}
        need(min(parts.values()) >= 0, f'overlapping/reversed boundaries on {log}: {parts}')
        client = by_order[order]
        parts['outside_edge'] = client['client_us'] - (points[-1] - points[0])
        need(parts['outside_edge'] >= -1, 'server duration exceeds client duration beyond clock resolution')
        joined.append(dict(request=req, command=command, order=order, log=log, batch_commands=size,
                           wal_entries=w['entries'], **client, exclusive_us=parts))
    fresh_p99 = quantile([r['client_us'] for r in joined], .99)
    need(abs(fresh_p99 - report['fresh_order_ack_ms']['p99_ms'] * 1000) < .01, 'client p99 disagrees with k6')
    tail = [r for r in joined if r['client_us'] >= fresh_p99]
    closest = min(joined, key=lambda r: abs(r['client_us'] - fresh_p99))

    def means(stratum):
        return {k: statistics.mean(r['exclusive_us'][k] for r in stratum) for k in closest['exclusive_us']}

    result = dict(fresh_complete=len(joined), split=split, fresh_p99_us=fresh_p99,
                  batch_commands=Counter(r['batch_commands'] for r in joined),
                  all_mean_us=means(joined), nearest_p99=closest, p99_and_above_n=len(tail),
                  p99_and_above_mean_client_us=statistics.mean(r['client_us'] for r in tail),
                  p99_and_above_mean_us=means(tail))
    return joined, result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('folder', type=Path)
    parser.add_argument('--check-only', action='store_true')
    args = parser.parse_args()
    folder = args.folder
    joined, result = analyze(folder)
    if not args.check_only:
        with (folder / 'fresh.jsonl').open('x') as out:
            for row in joined:
                print(json.dumps(row, separators=(',', ':')), file=out)
        with (folder / 'attribution.json').open('x') as out:
            print(json.dumps(result, indent=2), file=out)
    print(json.dumps(result, indent=2))
