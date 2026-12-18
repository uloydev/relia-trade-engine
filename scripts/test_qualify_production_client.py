import runpy
import unittest
from pathlib import Path


module = runpy.run_path(str(Path(__file__).with_name('qualify-production-client.py')))
validate, reconcile_windows = module['validate'], module['reconcile_windows']


class Qualification(unittest.TestCase):
    def test_unaligned_schedule_and_returns_during_drain(self):
        # Five due times: 1100, 1300, 1500, 1700 and 1900 ms. Last reply is in the next window.
        summary = dict(scenario_start_unix_ms=1100, issued_requests=4, requests=4, dropped_iterations=2)
        client = dict(width_ms=250, columns=['issued_requests', 'measured_responses', 'dropped_iterations'],
                      buckets={'4': [1, 0, 0], '5': [1, 1, 0], '6': [1, 1, 2], '7': [1, 1, 0], '8': [0, 1, 0]})
        stats = dict(observed_requests=4, completed_responses=4, windows=dict(width_ms=250, overflow=False,
                     buckets={'4': [1, 0], '5': [1, 1], '6': [1, 1], '7': [1, 1], '8': [0, 1]}))
        result = reconcile_windows(summary, stats, client, 5, 1)
        self.assertEqual([r['planned'] for r in result['windows']], [1, 1, 2, 1, 0])
        self.assertEqual(result['totals']['issued_plus_drops_minus_planned'], 1)
        with self.assertRaisesRegex(ValueError, 'sum'):
            reconcile_windows({**summary, 'requests': 3}, stats, client, 5, 1)
        stats['windows']['overflow'] = True
        with self.assertRaisesRegex(ValueError, 'truncated'):
            reconcile_windows(summary, stats, client, 5, 1)

    def test_counts_and_connections_must_be_observed(self):
        summary = dict(issued_requests=1000, requests=1000, completed_iterations=1000, fresh_order_samples=1000,
                       errors=0, dropped_iterations=0, unfinished_requests=0,
                       operations=dict(order=dict(place_requests=1000, modify_requests=0, cancel_requests=0, idempotent_replays=0),
                                       **{k: dict(requests=0) for k in ('quotes', 'account', 'positions')}))
        stats = dict(run_id='local', observed_requests=1000, completed_responses=1000, fresh_orders=1000, duplicate_orders=0,
                     first_arrival_us=100, last_arrival_us=999100, measured_connections=20, reused_requests=980,
                     operations=dict(place=1000, modify=0, cancel=0, account=0, quotes=0, positions=0, other=0),
                     error_responses=0, in_flight=0)
        def check(observed):
            return validate(summary, observed, dict(exit_code=0), 1000, 1, 'local')

        self.assertTrue(all(check(stats).values()))
        for field, value in [('run_id', 'warmup'), ('observed_requests', 999), ('measured_connections', 1000),
                             ('fresh_orders', 999), ('last_arrival_us', 1100100), ('in_flight', 1)]:
            with self.subTest(field=field):
                self.assertFalse(all(check({**stats, field: value}).values()))


if __name__ == '__main__':
    unittest.main()
