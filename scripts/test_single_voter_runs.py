import json
from pathlib import Path
import tempfile
import unittest

from single_voter_runs import fixture, measurements, quantiles, require_legacy_fixture


class SampleTest(unittest.TestCase):
    def test_control_refuses_candidate_before_copying_any_files(self):
        with tempfile.TemporaryDirectory() as d:
            src = Path(d)
            wal = src / 'wal.log'
            wal.mkdir()
            dest = src / 'copy'
            with self.assertRaisesRegex(ValueError, 'legacy control'):
                fixture(src, dest)
            self.assertFalse(dest.exists())
            wal.rmdir()
            wal.touch()
            require_legacy_fixture(src)
            (src / 'fixture-compliance').mkdir()
            with self.assertRaises(ValueError):
                require_legacy_fixture(src)

    def test_distinct_populations_deadline_and_out_of_order_return(self):
        def row(slot, ep, planned, issue, end, ok=True):
            return dict(slot=slot, run_id='test', endpoint=ep, scheduled_ns=planned, issue_ns=issue,
                        complete_ns=end, terminal_ns=end, outcome='ok' if ok else 'dropped',
                        attempts=[{}] if issue else [])
        rows = [row(0, 'fresh_market', 0, 10, 100), row(1, 'replay', 25, 28, 49),
                row(2, 'fresh_limit', 50, 51, 99), row(3, None, 75, None, None, False)]
        with tempfile.TemporaryDirectory() as d:
            ledger = Path(d)/'ledger'
            ledger.write_text(''.join(json.dumps(r)+'\n' for r in rows))
            m = measurements(ledger, 4, 100, 'test')
            self.assertEqual((m['planned'],m['issued'],m['returned'],m['validated']), (4,3,3,3))
            self.assertEqual(m['fresh_submit_to_full_body']['p99_ns'], 90)
            self.assertEqual(m['fresh_scheduled_to_full_body']['p99_ns'], 100)
            self.assertEqual(m['longest_between_full_replies_ns'], 50)
            self.assertEqual(m['fresh_acks_before_deadline'], 1)
            self.assertEqual(m['logical_issue_to_terminal_peak_inflight'], 2)
            with self.assertRaises(ValueError):
                measurements(ledger, 3, 100, 'test')
            with self.assertRaises(ValueError):
                measurements(ledger, 4, 100, 'other')

    def test_nearest_rank(self):
        self.assertEqual(quantiles(range(100))['p99_ns'], 98)
        self.assertIsNone(quantiles([])['p99_ns'])


if __name__ == '__main__':
    unittest.main()
