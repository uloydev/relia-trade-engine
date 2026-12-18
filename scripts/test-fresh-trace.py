#!/usr/bin/env python3
"""Tiny complete fixture plus missing, ambiguous and reversed correlation cases. No node or network."""

import json
from pathlib import Path
import runpy
import tempfile
import unittest

analyze = runpy.run_path(str(Path(__file__).with_name('analyze-fresh-trace.py')))['analyze']


class TraceCoverage(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        order = dict(requests=4, place_requests=2, modify_requests=1, cancel_requests=1, retry_requests=1, idempotent_replays=1)
        ops = {k: {'requests': 1} for k in ('quotes', 'account', 'positions')}
        report = dict(requests=7, completed_iterations=7, expected_requests=7, errors=0,
                      dropped_iterations=0, unfinished_requests=0, fresh_order_samples=1,
                      checks={'passes': 7, 'fails': 0}, fresh_order_ack_ms={'p99_ms': .04}, operations={**ops, 'order': order})
        (self.folder / 'summary.json').write_text(json.dumps(report))
        (self.folder / 'client.log').write_text('OBS,0,71,.04,.001,.038,.001\nOBS,1,71,.04,.001,.038,.001\n')
        log = [2, 3, 7]
        self.rows = [dict(kind='http', request=1, arrival=0, parsed=1, created=22, available=23),
                     dict(kind='http', request=2, arrival=25, parsed=26, created=38, available=39),
                     dict(kind='reply', request=1, order=71, command=81, log=log, replay=False, span=[20, 21]),
                     dict(kind='reply', request=2, order=71, command=83, log=[2,3,8], replay=True, span=[36, 37]),
                     dict(kind='reserve', command=81, span=[2, 3]), dict(kind='queue', command=81, span=[4, 5]),
                     dict(kind='wal', log=log, entries=1, encode=[7, 8], write=[9, 10], sync=[10, 11])]
        for stage, span in [('client_write', [6, 19]), ('committed_meta_persist', [12, 16]),
                            ('meta_slot_sync', [13, 15]), ('sm_apply', [17, 18])]:
            self.rows.append(dict(kind='stage', stage=stage, log=log, span=span, items=1))

    def analyze_rows(self, footer=True):
        rows = self.rows + ([{'complete': len(self.rows)}] if footer else [])
        (self.folder / 'server.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in rows))
        return analyze(self.folder)

    def test_joined_totals(self):
        rows, report = self.analyze_rows()
        self.assertEqual(report['fresh_complete'], 1)
        self.assertEqual(sum(rows[0]['exclusive_us'].values()), 40)
        self.assertEqual(rows[0]['exclusive_us']['commit_slot_fsync'], 2)

    def test_missing_footer_or_marker(self):
        with self.assertRaisesRegex(ValueError, 'incomplete'):
            self.analyze_rows(footer=False)
        self.rows.pop()
        with self.assertRaises(KeyError):
            self.analyze_rows()

    def test_duplicate_stage(self):
        self.rows.append(self.rows[-1])
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            self.analyze_rows()

    def test_wrong_leader_or_reversed_clock(self):
        self.rows[-1]['log'] = [2, 4, 7]
        with self.assertRaises(KeyError):
            self.analyze_rows()
        self.rows[-1].update(log=[2, 3, 7], span=[16, 15])
        with self.assertRaisesRegex(ValueError, 'reversed'):
            self.analyze_rows()


if __name__ == '__main__':
    unittest.main()
