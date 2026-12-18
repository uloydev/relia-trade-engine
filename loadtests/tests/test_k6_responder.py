"""Functional HTTP/1.1 contract only. No arrival-rate or latency measurements."""

import hashlib
import http.client
import json
import os
from pathlib import Path
import secrets
import selectors
import subprocess
import time
import unittest
from urllib.parse import urlsplit


ROOT = Path(__file__).resolve().parents[2]
RUN = 'fixture-test-1'


class Responder(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        subprocess.run(['cargo', 'build', '--locked', '--offline', '-p', 'relia-node', '--example', 'k6_responder'],
                       cwd=ROOT, check=True)
        cls.binary = ROOT / os.environ.get('CARGO_TARGET_DIR', 'target') / 'debug/examples/k6_responder'

    def start(self, *, windows=False, delay_ms=20):
        self.env = {**os.environ, 'LOADTEST_RUN_ID': RUN, 'RESPONDER_PORT': '0', 'RESPONDER_DELAY_MS': str(delay_ms)}
        self.env.pop('RESPONDER_WINDOWS', None)
        if windows:
            self.env['RESPONDER_WINDOWS'] = '1'
        self.proc = subprocess.Popen([self.binary], env=self.env, stdout=subprocess.PIPE, text=True)
        self.addCleanup(self.stop)
        with selectors.DefaultSelector() as selector:
            selector.register(self.proc.stdout, selectors.EVENT_READ)
            self.assertTrue(selector.select(5), 'no startup URL')
        url = urlsplit(self.proc.stdout.readline().strip())
        self.assertEqual((url.scheme, url.hostname), ('http', '127.0.0.1'))
        self.port = url.port
        self.conn = self.connect()
        self.auth = {}

    def connect(self):
        conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=5)
        self.addCleanup(conn.close)
        return conn

    def stop(self):
        self.proc.terminate()
        self.proc.wait(timeout=5)
        self.proc.stdout.close()

    def request(self, method, path, body=None, *, run=None, key=None, status=200, conn=None):
        conn = conn or self.conn
        headers = self.auth.copy()
        if run is not None:
            headers['X-Relia-Run'] = run
        if key is not None:
            headers['Idempotency-Key'] = key
        if body is not None:
            headers['Content-Type'] = 'application/json'
        conn.request(method, path, None if body is None else json.dumps(body), headers)
        res = conn.getresponse()
        data = res.read()
        self.assertEqual(res.status, status)
        if status == 200:
            return json.loads(data)

    def login(self):
        data = self.request('POST', '/v1/auth/login', {'email': 'fixture@example.invalid', 'password': secrets.token_hex(8)})
        self.auth = {'Authorization': 'Bearer ' + data['token']}
        return data['account_id']

    def test_control_scope_identity_and_reuse(self):
        self.start()
        account_id = self.login()
        symbols = self.request('GET', '/v1/symbols')
        names = [s['symbol'] for s in symbols]
        quotes = self.request('GET', '/v1/quotes?symbols=' + '%2C'.join(names))
        self.assertEqual([q['symbol'] for q in quotes], names)
        ac = f'/v1/accounts/{account_id}'
        self.request('GET', ac, run='another-run', status=409)
        before = self.request('GET', '/_control/stats', run=RUN)
        self.assertNotIn('windows', before)
        self.assertEqual(before['observed_requests'], 0)
        self.assertIsNone(before['first_arrival_us'])

        key = f'k6-{RUN}-1-0'
        place = {'symbol': 'BTCUSD', 'side': 'sell', 'qty': '0.0100', 'order_type': 'market', 'tp': '67000.00'}
        def post(body, key, status=200):
            return self.request('POST', '/v1/orders', body, run=RUN, key=key, status=status)

        result = post(place, key)
        order = result['order']
        self.assertEqual(result['account']['account_id'], account_id)
        self.assertEqual(order['client_order_id'], 'web-' + hashlib.sha256(key.encode()).hexdigest()[:12])
        self.assertEqual((order['state'], order['fill_price'], order['tp']), ('filled', '67250.00', '67000.00'))
        self.assertGreater(order['deal_id'], 0)
        self.assertEqual(result, post(place, key))
        post({**place, 'side': 'buy'}, key, 409)

        limit = {**place, 'symbol': 'EURUSD', 'qty': '0.01', 'order_type': 'limit', 'limit_price': '1.08933', 'tp': None}
        pending = post(limit, f'k6-{RUN}-1-3-place')['order']
        ticket = pending['order_id']
        self.assertNotEqual(ticket, order['order_id'])
        path = f'/v1/orders/{ticket}'
        prefix = f'k6-{RUN}-1-{ticket}'
        changed = self.request('PATCH', path, {'limit_price': '1.08938'}, run=RUN, key=prefix + '-modify')['order']
        self.assertEqual(changed, {**pending, 'limit_price': '1.08938'})
        cancelled = self.request('DELETE', path, run=RUN, key=prefix + '-cancel')['order']
        self.assertEqual(cancelled, {**changed, 'state': 'cancelled'})
        self.assertIsNone(cancelled['deal_id'])
        post(place, key, 409)  # Older slot than retained placement; never remint identity.

        self.assertEqual(self.request('GET', ac, run=RUN)['account_id'], account_id)
        self.assertEqual(self.request('GET', ac + '/positions', run=RUN, conn=self.connect()), [])
        self.assertEqual(self.request('GET', '/v1/quotes?symbols=USDJPY', run=RUN)[0]['symbol_id'], 1003)
        after = self.request('GET', '/_control/stats')
        expected = dict(run_id=RUN, delay_ms=20, observed_requests=10, completed_responses=10,
                        error_responses=2, measured_connections=2, reused_requests=8, in_flight=0, peak_in_flight=1,
                        fresh_orders=2, duplicate_orders=1, accepted_connections_total=2,
                        operations=dict(place=5, modify=1, cancel=1, quotes=1, account=1, positions=1, other=0))
        self.assertEqual({k: after[k] for k in expected}, expected)
        self.assertLessEqual(after['first_arrival_us'], after['last_arrival_us'])

    def test_input_bounds(self):
        self.start()
        self.login()
        self.request('POST', '/v1/auth/login', {'email': 'x' * 4097, 'password': 'unused'}, status=413)
        self.request('POST', '/v1/orders', {'symbol': 'EURUSD', 'qty': '0.01', 'side': 'buy'},
                     run=RUN, key=f'k6-{RUN}-1025-1', status=400)
        for var, value in [('RESPONDER_DELAY_MS', '251'), ('RESPONDER_PORT', '65536'),
                           ('RESPONDER_WINDOWS', '2'), ('LOADTEST_RUN_ID', '')]:
            with self.subTest(var=var):
                proc = subprocess.run([self.binary], env={**self.env, var: value}, capture_output=True, timeout=5)
                self.assertNotEqual(proc.returncode, 0)
                self.assertEqual(proc.stdout, b'')

    def test_tagged_arrival_before_body_and_return_after_delay(self):
        self.start(windows=True, delay_ms=250)
        self.login()
        self.request('GET', '/v1/symbols', run='wrong', status=409)

        def stats():
            return self.request('GET', '/_control/stats', run=RUN)['windows']

        def current_bucket():
            return time.time_ns() // 250_000_000

        self.assertEqual(stats(), {'width_ms': 250, 'buckets': {}, 'overflow': False})
        conn = self.connect()
        first = current_bucket()
        conn.request('POST', '/v1/orders', headers={**self.auth, 'Content-Type': 'application/json',
                     'Content-Length': '2', 'X-Relia-Run': RUN})  # Hold body until receipt is visible.
        deadline = time.monotonic() + 5
        while not (buckets := stats()['buckets']):
            self.assertLess(time.monotonic(), deadline, 'no arrival recorded before body')
            time.sleep(0.01)
        received, = buckets
        self.assertEqual(buckets, {received: [1, 0]})
        self.assertLessEqual(first, int(received))
        release = current_bucket()
        self.assertLessEqual(int(received), release)
        conn.send(b'{}')
        response = conn.getresponse()
        self.assertEqual(response.status, 422)
        response.read()
        last = current_bucket()
        after = stats()
        completed, = (k for k in after['buckets'] if k != received)
        self.assertLessEqual(release + 1, int(completed))
        self.assertLessEqual(int(completed), last)
        self.assertEqual(after, {'width_ms': 250, 'buckets': {received: [1, 0], completed: [0, 1]}, 'overflow': False})


if __name__ == '__main__':
    unittest.main()
