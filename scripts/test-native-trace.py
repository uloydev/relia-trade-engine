#!/usr/bin/env python3
"""Offline fixtures for exact request joins and exclusive elapsed-time accounting."""

import csv
import hashlib
import json
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).with_name('analyze-native-trace.py')
module = runpy.run_path(str(SCRIPT))


class NativeTrace(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.server = self.root / 'server.jsonl'
        self.client = self.root / 'client'
        self.client.mkdir()
        self.log = [2, 1, 98]
        self.events = [dict(kind='wal', entries=1, log=self.log, encode=[11, 13], write=[14, 16], sync=[16, 20])]
        for k, span, items in [('client_write', [10, 42], 2), ('committed_meta_persist', [21, 34], 1),
                               ('meta_slot_sync', [25, 32], 1), ('sm_apply', [30, 35], 2)]:
            self.events.append(dict(kind='stage', stage=k, span=span, items=items, log=self.log))
        self.slots = []
        for i, (op, order) in enumerate([('fresh_market', 888), ('fresh_limit', 123), ('replay', 888),
                                         ('local_quotes', None)]):
            req = 4-i
            if i < 3:
                log = self.log if i < 2 else [2, 1, 99]
                self.events.extend([dict(kind='http', request=req, arrival=i, parsed=2, created=51, available=57-i),
                                    dict(kind='reply', request=req, command=91+i, order=order, log=log,
                                         replay=i == 2, span=[45, 50]),
                                    dict(kind='reserve', command=91+i, span=[4, 5]),
                                    dict(kind='queue', command=91+i, span=[6, 8])])
            self.slots.append(dict(slot=i, run_id='unit', endpoint=op, order_id=order, deal_id=1 if i == 0 else None,
                                   scheduled_ns=i*200000, issue_ns=i*200000+i*18000,
                                   complete_ns=i*200000+60000+i*18000, method='POST' if i < 3 else 'GET',
                                   path='/v1/orders' if i < 3 else '/v1/quotes',
                                   attempts=[dict(issue_ns=i*218000, reply_ns=i*218000+60000, http_status=200)],
                                   outcome='ok', http_status=200))
        self.summary = dict(planned=4, issued=4, returned=4, validated=4, dropped=0, errors=0, run_id='unit')

    def save(self, footer=True):
        events = list(reversed(self.events))
        if footer:
            events.append({'complete': len(events)})
        self.server.write_text(''.join(json.dumps(e)+'\n' for e in events))
        ledger = ''.join(json.dumps(s)+'\n' for s in self.slots).encode()
        (self.client / 'slot-ledger.jsonl').write_bytes(ledger)
        self.summary['ledger_sha256'] = hashlib.sha256(ledger).hexdigest()
        (self.client / 'summary.json').write_text(json.dumps(self.summary))
        manifest = dict(run_id='unit', trace=True, trace_complete=True, node_exit=0, client_exit=0,
                        trace_sha256=hashlib.sha256(self.server.read_bytes()).hexdigest(),
                        measurements=dict(ledger_sha256=self.summary['ledger_sha256']))
        (self.root / 'run.json').write_text(json.dumps(manifest))

    def analyze(self, footer=True):
        self.save(footer)
        return module['analyze'](self.server, self.client)

    def test_unsorted_shared_batch_overlap_occupies_exactly_one_interval(self):
        rows, result = self.analyze()
        self.assertTrue(result['complete'])
        self.assertEqual((result['full_log_ids'], result['replay_count']), (1, 1))
        for i, row in enumerate(rows):
            self.assertEqual((row['order_id'], row['server_request'], row['batch_commands']),
                             (self.slots[i]['order_id'], 4-i, 2))
            # [30,34) is opaque concurrency: 2 us nested sync + 2 us outer persist vs apply.
            self.assertEqual(row['excl_concurrent_unknown_us'], 4)
            self.assertEqual(row['excl_commit_slot_fsync_us'], 5)
            self.assertEqual(row['excl_sm_apply_us'], 1)
            self.assertEqual(row['excl_wal_fsync_us'], 4)
            self.assertEqual(row['exclusive_sum_us'], 57-2*i)
            self.assertEqual(row['reconciliation_delta_us'], 0)

    def test_cohorts_use_same_rows_and_client_clocks_stay_separate(self):
        rows, result = self.analyze()
        self.assertEqual([r['slot'] for r in rows if r['tail_corrected_ns']], [1])
        self.assertEqual([r['slot'] for r in rows if r['tail_server_us']], [0])
        tail = result['p99_cohorts']['corrected_ns']
        self.assertEqual(tail['contributors'][0], dict(stage='dispatch', mean_us=18, total_ns=18000))
        self.assertEqual(tail['mean_wall_us'], 78)
        self.assertEqual(sum(c['total_ns'] for c in tail['contributors']), 78000)
        self.assertEqual(result['p99_cohorts']['service_ns']['count'], 2)  # tied full bodies
        self.assertEqual(module['stats'](range(1, 101)), dict(p50=50, p99=99, max=100))

    def test_normal_serial_sequence_and_zero_resolution_edges(self):
        self.events[4]['span'] = [34, 35]
        rows, result = self.analyze()
        self.assertTrue(result['complete'])
        self.assertEqual(rows[0]['excl_concurrent_unknown_us'], 0)
        self.assertEqual(rows[0]['excl_commit_slot_fsync_us'], 7)

    def test_missing_exact_pointer_not_substituted_from_other_log(self):
        self.events[2]['log'] = [2, 2, 98]
        rows, result = self.analyze()
        self.assertFalse(result['complete'])
        self.assertNotIn('p99_cohorts', result)
        self.assertEqual(result['complete_spans'], 0)
        self.assertIn('missing exact-ID event(s): committed_meta_persist', rows[0]['span_status'])
        self.assertEqual(rows[0]['wal_sync_end_us'], 20)

    def test_reversed_or_impossible_intervals_not_silently_clipped(self):
        self.events[3]['span'] = [20, 32]  # slot sync cannot start outside its own persist scope
        rows, result = self.analyze()
        self.assertFalse(result['complete'])
        self.assertIn('noncausal', rows[0]['span_status'])
        self.events[3]['span'] = [25, 32]
        self.slots[0]['complete_ns'] = 50000
        self.slots[0]['attempts'][0]['reply_ns'] = 50000
        rows, result = self.analyze()
        self.assertEqual(result['complete_spans'], 1)
        self.assertIn('exceeds', rows[0]['span_status'])
        self.assertNotIn('durations', result)

    def test_ambiguous_or_truncated_server_rejected(self):
        with self.assertRaisesRegex(ValueError, 'footer'):
            self.analyze(footer=False)
        self.events.append(self.events[0])
        with self.assertRaisesRegex(ValueError, 'duplicate wal'):
            self.analyze()

    def test_replay_not_fresh_and_no_warmup_order_elision(self):
        self.slots[2]['order_id'] = 123
        with self.assertRaisesRegex(ValueError, 'replay order counts'):
            self.analyze()
        self.slots[2]['order_id'] = 888
        self.slots[1]['order_id'] = 912
        with self.assertRaisesRegex(ValueError, 'fresh order IDs differ'):
            self.analyze()

    def test_ledger_footer_and_dense_slots(self):
        self.save()
        with (self.client / 'slot-ledger.jsonl').open('ab') as f:
            f.write(b' ')
        with self.assertRaises(ValueError):
            module['analyze'](self.server, self.client)
        self.slots[2]['slot'] = 1
        with self.assertRaisesRegex(ValueError, 'slot/run'):
            self.analyze()
        self.slots[2]['slot'] = 2
        self.slots[1]['attempts'].append({})
        with self.assertRaisesRegex(ValueError, 'direct attempt'):
            self.analyze()

    def test_different_grown_run_cannot_match_by_order_numbers(self):
        self.save()
        path = self.root / 'run.json'
        manifest = json.loads(path.read_bytes())
        manifest['trace_sha256'] = 'a'*64
        path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, 'same completed run'):
            module['analyze'](self.server, self.client)

    def test_artifacts_and_no_overwrite(self):
        self.save()
        out = self.root / 'diagnostic'
        cmd = [sys.executable, '-B', SCRIPT, '--server', self.server, '--client', self.client, '--out', out]
        subprocess.run(cmd, check=True, capture_output=True)
        with (out / 'spans.csv').open() as f:
            self.assertEqual(len(list(csv.DictReader(f))), 2)
        self.assertTrue(json.loads((out / 'report.json').read_text())['complete'])
        self.assertNotEqual(subprocess.run(cmd, capture_output=True).returncode, 0)


if __name__ == '__main__':
    unittest.main()
