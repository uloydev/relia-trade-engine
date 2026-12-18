"""Offline only: no processes, sockets, calibration or placement traffic."""

import asyncio
import json
import secrets
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock, patch

from quorum_client import check_export, client_id, durable_identity, http, key_for, summarize
from quorum_diagnostic import Drill, ProductionDrill, audited_ids, leader_agreement
from quorum_k6 import job_env, run_job
from quorum_link import append_source


class DiagnosticTest(unittest.TestCase):
    def test_report_only_id_agreement_not_seed_or_subject(self):
        order = dict(client_order_id='web-abcdef', order_id=1, deal_id=2, state='filled', order_type='market', reject_code=None)
        deal = dict(kind='deal_committed', deal=dict(order_id=1, deal_id=2))
        unfilled = dict(order, order_id=3, client_order_id='tp-3', order_type='limit', deal_id=None, state='active')

        def data(orders, deals):
            return dict(orders=orders, subject=dict(audit=deals, email='private'))

        valid = audited_ids(data([order, unfilled], [deal]), False)
        self.assertEqual((2, 1), (valid['all_orders'], valid['audited_fills']))
        self.assertNotIn('private', str(valid))
        self.assertNotEqual(valid, audited_ids(data([unfilled, dict(order, client_order_id='other')], [deal]), False))
        for orders, deals in [([order, order], [deal]), ([order, dict(order, order_id=2)], [deal]),
                              ([order, dict(order, order_id=2, client_order_id='other')], [deal]),
                              ([order], []), ([order], [deal, deal]), ([order], [dict(deal, deal=dict(order_id=5, deal_id=2))])]:
            with self.assertRaises(ValueError):
                audited_ids(data(orders, deals), False)
        with self.assertRaisesRegex(ValueError, 'not filled'):
            audited_ids(data([order, unfilled], [deal]), True)

    def test_production_classifies_this_run_only(self):
        drill = ProductionDrill(SimpleNamespace(), {}, None, [])
        self.assertIsNotNone(drill.key_pattern.search(f'k6-{drill.run_id}-123-42-place'.encode()))
        self.assertIsNone(drill.key_pattern.search(b'k6-other-123-42-place qd-fill-000003'))

    def test_oversized_export_refused_without_parsing_partial_data(self):
        with patch('quorum_client.HTTPConnection') as cls:
            # Exercise the read bound without allocating a fixture the size of an export.
            raw = MagicMock(spec=bytes)
            raw.__len__.return_value = 32 * 1024 * 1024 + 1
            read = cls.return_value.getresponse.return_value.read
            read.return_value = raw
            with self.assertRaisesRegex(ValueError, 'exceeds'):
                http(('127.0.0.1', 1234), '/v1/compliance/export')
            read.assert_called_once_with(32 * 1024 * 1024 + 1)
            raw.decode.assert_not_called()
            cls.return_value.close.assert_called_once()

    def test_k6_job_requires_loopback_and_fixed_bounded_vus(self):
        for address, cap in [(('192.0.2.1', 123), 256), (('127.0.0.1', 123), 255)]:
            with self.assertRaises(ValueError):
                job_env(address, 'id', 10000, 2, 'mixed', cap, cap)

    def test_failed_k6_attempt_keeps_summary_and_no_password_in_docker_config(self):
        pw = secrets.token_hex(16)
        summary = dict(profile='production-client', workload='orders', operations={}, errors=3)
        proc = Mock(returncode=99)
        proc.stdin.drain = AsyncMock()
        proc.stdout.readline = AsyncMock(side_effect=[b'LIMITS 805306368 1073741824 0 6-7 200000 100000\n',
            json.dumps(summary).encode(), b'PEAK 123\n', b'EVENT oom_kill 0\n', b'CPU usage_usec 12\n', b''])
        proc.wait = AsyncMock(return_value=99)
        with tempfile.TemporaryDirectory() as d, patch('quorum_k6.asyncio.create_subprocess_exec',
                new_callable=AsyncMock, return_value=proc) as create, patch('quorum_k6.Path.read_text', return_value='6-7'):
            args = dict(address=('127.1.1.1', 3456), password=pw, run_id='attempt-1', rate=1,
                        seconds=3, workload='orders', pre_vus=256, max_vus=256, out=Path(d))
            self.assertEqual(summary, asyncio.run(run_job(**args)))
            with (Path(d) / 'k6-job.json').open() as f, (Path(d) / 'k6-summary.json').open() as sf:
                job, saved = json.load(f), json.load(sf)
            self.assertEqual(('k6_failed', 99, summary), (job['status'], job['exit_code'], saved))
            self.assertIn('--network=host', create.call_args.args)
            self.assertNotIn(pw, str((create.call_args, job, saved)))
            proc.stdin.write.assert_called_once_with(pw.encode() + b'\n')
            with self.assertRaises(FileExistsError):
                asyncio.run(run_job(**args))

    def test_metrics_http_helper_reads_and_closes_connection(self):
        with patch('quorum_client.HTTPConnection') as cls:
            response = cls.return_value.getresponse.return_value
            response.status = 200
            response.read.return_value = b'raft_term 1\n'
            status, body, issued, received = http(('127.0.0.1', 1234), '/metrics')
            self.assertEqual((200, 'raft_term 1\n'), (status, body))
            self.assertLessEqual(issued, received)
            cls.return_value.close.assert_called_once()

    def test_agree_on_live_leader_and_term(self):
        v = dict(raft_term=4, raft_leader=2)
        self.assertEqual((4, 2), leader_agreement({2: v, 3: v}))
        for bad in ({1: v, 3: v}, {2: v}, {2: v, 3: dict(v, raft_term=3)},
                    {2: v, 3: dict(v, raft_leader=0)}):
            self.assertIsNone(leader_agreement(bad))

    def test_signal_only_once_on_live_original_key_in_leaders_append(self):
        drill = Drill(SimpleNamespace(), {}, None, [])
        drill.arm_ns, drill.agreed = 0, (131, 2)
        old = drill.nodes[2] = Mock()
        old.poll.return_value = None
        drill.nodes[3] = Mock()
        key = key_for(3)
        drill.pending[key] = dict(node=2)
        drill.rows.append(dict(status='filled'))
        packet = bytes([7, 0, 0, 0, 1, 131, 1, 2, 1, 0, 0])
        self.assertIsNone(append_source(packet[:4] + b'\0' + packet[5:]))
        source = append_source(packet)
        self.assertEqual((131, 2), source)
        for dest, vote, keys in [(3, (131, 3), [key]), (3, (130, 2), [key]),
                                 (2, source, [key]), (1, source, [key_for(4)])]:
            drill.observe(dest, vote, keys)
        old.kill.assert_not_called()
        drill.observe(1, source, [key])
        drill.observe(3, source, [key])
        old.kill.assert_called_once_with()
        drill.nodes[3].kill.assert_not_called()
        self.assertIsNone(drill.route)
        self.assertTrue(drill.fault.is_set())

    def test_late_slots_and_drops_not_hidden_by_retry(self):
        rows = [dict(status='filled', scheduled_ns=10, issued_ns=50, end_ns=110, http_status=200),
                dict(status='transport', scheduled_ns=20, issued_ns=55, end_ns=220),
                dict(status='drop_no_route', scheduled_ns=30, end_ns=52),
                dict(status='drop_capacity', scheduled_ns=40, end_ns=53)]
        summary = summarize(rows)
        self.assertEqual(100, summary['success_schedule_to_reply_ns']['p99'])
        self.assertEqual(210, summary['first_slot_to_last_completion_ns'])
        self.assertEqual((4, 2, 1, 2), tuple(summary[k] for k in ('scheduled', 'issued', 'fresh_success', 'dropped')))
        with self.assertRaisesRegex(ValueError, 'drain'):
            summarize(rows + [dict(status='pending')])

    def test_missing_changed_duplicate_or_unaudited_fill_fails(self):
        order = dict(client_order_id=client_id(0), state='filled', side='buy', symbol='EURUSD',
                     qty='0.01', order_type='market', fill_price='1.08500', reject_code=None,
                     order_id=1, deal_id=3)
        audit = {'kind': 'deal_committed', 'deal': {'order_id': 1, 'deal_id': 3}}

        def export(orders, deals):
            return {'orders': orders, 'subject': {'audit': deals}}

        saved = check_export(export([order], [audit]), [0], {})
        self.assertEqual(saved[0], durable_identity(saved[0]))
        for orders, deals in [([], []), ([dict(order, fill_price='1.08000')], [audit]),
                              ([order, order], [audit]), ([order], [audit, audit]), ([order], []),
                              ([dict(order, state='rejected')], [audit])]:
            with self.assertRaises(ValueError):
                check_export(export(orders, deals), [0], saved)


if __name__ == '__main__':
    unittest.main()
