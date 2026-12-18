"""Offline counter recording tests. Optional one-VU pinned Docker check uses network=none."""

import asyncio
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from quorum_k6 import WINDOW_FILTER, checked_windows, run_job


START = 1797492300000
HEADER = 'metric_name,timestamp,metric_value,check,scenario,extra_tags,metadata\n'


def filter_csv(rows):
    return subprocess.run(['awk', '-v', 'seconds=1', '-f', WINDOW_FILTER],
                          input=HEADER + ''.join(line + '\n' for line in rows), text=True, capture_output=True,
                          timeout=3)


def point(name, offset, value='1.000000'):
    return f'{name},{START + offset},{value},,,,private-tag'


def summary(issued=1, returned=1, drops=0):
    return dict(scenario_start_unix_ms=START, issued_requests=issued, requests=returned,
                returned_requests=returned, dropped_iterations=drops)


class WindowsTest(unittest.TestCase):
    start = point('qualification_scenario_start_ms', 13, f'{START}.000000')

    def test_source_timestamps_not_export_order(self):
        result = filter_csv([point('dropped_iterations', 1000), self.start,
                             point('http_reqs', 30), point('issued_requests', 250), point('issued_requests', 249),
                             point('measured_responses', 999), point('dropped_iterations', 1001)])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn('private-tag', result.stdout)
        data = json.loads(result.stdout.removeprefix('WINDOWS '))
        report = checked_windows(data, summary(2, 1, 2), 1)
        b = START // 250
        self.assertEqual(report['buckets'], {str(b): [1, 0, 0], str(b+1): [1, 0, 0],
                                             str(b+3): [0, 1, 0], str(b+4): [0, 0, 2]})
        self.assertEqual(report['at_or_after_end'], [0, 0, 2])
        self.assertEqual(report['first_unix_ms'], [START+249, START+999, START+1000])
        self.assertEqual(report['last_unix_ms'], [START+250, START+999, START+1001])

    def test_summary_mismatch_and_missing_counter_fail(self):
        data = json.loads(filter_csv([self.start, point('issued_requests', 1000)]).stdout.removeprefix('WINDOWS '))
        self.assertEqual(checked_windows(data, summary(1, 0), 1)['last_unix_ms'], [START+1000, None, None])
        for change in [dict(issued_requests=9), dict(returned_requests=1), dict(dropped_iterations=1),
                       dict(requests=1), dict(scenario_start_unix_ms=START+1)]:
            with self.assertRaises(ValueError):
                checked_windows(data, {**summary(1, 0), **change}, 1)
        for key in summary():
            with self.assertRaises(KeyError):
                checked_windows(data, {k: v for k, v in summary(1, 0).items() if k != key}, 1)

    def test_filter_fails_closed_without_echoing_raw_rows(self):
        issue = point('issued_requests', 0)
        for rows in [[issue], [self.start], [self.start, issue, point('issued_requests', 0, '-1.0')],
                     [self.start, issue.replace(str(START), '1')],
                     [self.start, issue, self.start.replace(f'{START}.0', f'{START+1}.0')],
                     [self.start, *(point('dropped_iterations', 250*i) for i in range(513))]]:
            result = filter_csv(rows)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, '')

    @unittest.skipUnless(os.environ.get('K6_OFFLINE_WINDOW_TEST') == '1', 'opt in to pinned, network=none container')
    def test_job_preserves_threshold_failure(self):
        # No HTTP import, one iteration. Exercise real k6 metrics, pipe, summary and cgroup checks.
        js = '''import exec from "k6/execution";
import {Counter, Gauge} from "k6/metrics";
const start = new Gauge("qualification_scenario_start_ms"), issued = new Counter("issued_requests"),
      returned = new Counter("measured_responses");
export const options = {iterations:1, vus:1, thresholds:{issued_requests:["count>1"]}};
export default function(){ start.add(exec.scenario.startTime); issued.add(1); returned.add(1); }
export function handleSummary(data){const m=data.metrics;
  return {stdout:JSON.stringify({profile:"production-client",workload:"mixed",operations:{},
    scenario_start_unix_ms:m.qualification_scenario_start_ms.values.max, issued_requests:m.issued_requests.values.count,
    requests:m.measured_responses.values.count, returned_requests:m.measured_responses.values.count,
    dropped_iterations:0})+"\\n"};}
'''
        spawn = asyncio.create_subprocess_exec

        async def isolated(*args, **kwargs):
            return await spawn(*('--network=none' if a == '--network=host' else a for a in args), **kwargs)

        with tempfile.TemporaryDirectory() as d:
            out = Path(d)
            script = out / 'client.js'
            script.write_text(js)
            script.chmod(0o644)
            password = secrets.token_urlsafe(24)
            with patch('quorum_k6.SCRIPT', script), patch('quorum_k6.asyncio.create_subprocess_exec', isolated):
                saved = asyncio.run(run_job(address=('127.0.0.1', 1234), password=password, run_id='offline',
                    rate=1, seconds=1, workload='mixed', pre_vus=256, max_vus=256, out=out, qualification_windows=True))
            job = json.loads((out / 'k6-job.json').read_text())
            windows = json.loads((out / 'k6-windows.json').read_text())
            self.assertEqual((job['exit_code'], job['k6_exit_code'], job['status']), (99, 99, 'k6_failed'))
            self.assertEqual(job['qualification_windows'], 'reconciled')
            self.assertEqual(windows['scenario_start_unix_ms'], saved['scenario_start_unix_ms'])
            self.assertEqual(tuple(map(sum, zip(*windows['buckets'].values()))), (1, 1, 0))
            self.assertNotIn(password, str([saved, job, windows]))


if __name__ == '__main__':
    unittest.main()
