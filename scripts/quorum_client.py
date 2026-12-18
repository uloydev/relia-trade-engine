"""First-use HTTP placement accounting. No HTTP retries, redirects or ambient proxies."""

import asyncio
import hashlib
from http.client import HTTPConnection, HTTPException
import json
import math
from collections import Counter
from time import monotonic_ns


def require(condition, message):
    if not condition:
        raise ValueError(message)


def percentiles(samples):
    ordered = sorted(samples)
    if not ordered:
        return {'count': 0}
    return {'count': len(ordered), **{name: ordered[math.ceil(q * len(ordered)) - 1]
            for name, q in [('p50', .50), ('p95', .95), ('p99', .99), ('p999', .999), ('max', 1)]}}


def http(address, path, token=None, body=None, key=None):
    conn = HTTPConnection(*address, timeout=5)
    headers = {'Connection': 'close', 'Content-Type': 'application/json'}
    if token:
        headers['Authorization'] = 'Bearer ' + token
    if key:
        headers['Idempotency-Key'] = key
    wire = json.dumps(body).encode() if body is not None else None
    issued = monotonic_ns()
    try:
        conn.request('POST' if wire else 'GET', path, wire, headers)
        response = conn.getresponse()
        raw = response.read(32 * 1024 * 1024 + 1)
        received = monotonic_ns()
        require(len(raw) <= 32 * 1024 * 1024, 'HTTP response exceeds diagnostic limit')
        data = raw.decode() if path == '/metrics' else json.loads(raw)
        return response.status, data, issued, received
    finally:
        conn.close()


async def checked_http(*args):
    status, body, _, _ = await asyncio.to_thread(http, *args)
    require(status == 200, f'{args[1]} returned HTTP {status}')
    return body


def key_for(i):
    return f'qd-fill-{i:06d}'


def client_id(i):
    return 'web-' + hashlib.sha256(key_for(i).encode()).hexdigest()[:12]


def identity(order, i):
    require(order['client_order_id'] == client_id(i) and order['state'] == 'filled'
            and order['side'] == ('sell' if i % 2 else 'buy')
            and order['symbol'] == 'EURUSD' and order['qty'] == '0.01'
            and order['order_type'] == 'market' and order['fill_price'] is not None
            and order['reject_code'] is None, f'wrong fill for {key_for(i)}')
    for k in ('order_id', 'deal_id'):
        require(type(order[k]) is int and order[k] > 0, f'invalid {k} for {key_for(i)}')
    digest = hashlib.sha256(json.dumps(order, sort_keys=True).encode()).hexdigest()
    return {'order_id': order['order_id'], 'deal_id': order['deal_id'], 'order_sha256': digest}


def place(address, token, i):
    body = {'side': 'sell' if i % 2 else 'buy', 'symbol': 'EURUSD', 'qty': '0.01', 'order_type': 'market'}
    started = monotonic_ns()
    try:
        status, data, started, finished = http(address, '/v1/orders', token, body, key_for(i))
    except (OSError, HTTPException, EOFError) as e:
        return dict(status='transport', error=type(e).__name__, issued_ns=started, end_ns=monotonic_ns())
    except ValueError as e:
        return dict(status='invalid_reply', error=type(e).__name__, issued_ns=started, end_ns=monotonic_ns())
    result = dict(http_status=status, issued_ns=started, end_ns=finished)
    if status != 200:
        return dict(result, status='http_error', code=data.get('code'), retryable=data.get('retryable'))
    try:
        return dict(result, status='filled', **identity(data['order'], i))
    except (ValueError, KeyError, TypeError) as e:
        return dict(result, status='invalid_reply', error=str(e))


def summarize(rows):
    counts = Counter(row['status'] for row in rows)
    issued = [r for r in rows if 'issued_ns' in r]
    ok = [r for r in issued if r['status'] == 'filled']
    require(len(issued) + counts['drop_no_route'] + counts['drop_capacity'] == len(rows),
            'incomplete scheduling or drain')
    span = max(r['end_ns'] for r in rows) - rows[0]['scheduled_ns']
    return dict(scheduled=len(rows), issued=len(issued), fresh_success=len(ok),
                dropped=counts['drop_no_route'] + counts['drop_capacity'],
                counts=dict(counts), first_slot_to_last_completion_ns=span,
                fresh_success_per_s=len(ok) * 1e9 / span if span > 0 else None,
                success_schedule_to_reply_ns=percentiles(r['end_ns'] - r['scheduled_ns'] for r in ok),
                all_http_schedule_to_reply_ns=percentiles(r['end_ns'] - r['scheduled_ns'] for r in issued
                                                          if 'http_status' in r),
                dispatch_lateness_ns=percentiles(r['issued_ns'] - r['scheduled_ns'] for r in issued))


def check_export(data, allowed, required):
    """Reject loss before any retries could recreate it. Require exact key/deal multiplicity."""
    ids = {client_id(i): i for i in allowed}
    fills = {}
    for order in data['orders']:
        i = ids.get(order['client_order_id'])
        require(i is not None and i not in fills, 'unexpected or duplicate client order')
        fills[i] = identity(order, i)
    pairs = [(f['order_id'], f['deal_id']) for f in fills.values()]
    require(all(len({p[n] for p in pairs}) == len(pairs) for n in (0, 1)), 'reused order/deal ID')
    audit = [(r['deal']['order_id'], r['deal']['deal_id']) for r in data['subject']['audit']
             if r['kind'] == 'deal_committed']
    require(Counter(audit) == Counter(pairs), 'audited deals differ from filled orders')
    for i, f in required.items():
        require(fills.get(i) == f, f'missing/changed acknowledged fill {key_for(i)}')
    return fills


def durable_identity(row):
    return {k: row[k] for k in ('order_id', 'deal_id', 'order_sha256')}
