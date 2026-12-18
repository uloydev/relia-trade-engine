import runpy
import unittest
from pathlib import Path


assess = runpy.run_path(str(Path(__file__).with_name('native-sender-gate.py')))['assess']


class Qualification(unittest.TestCase):
    def test_all_seven_gates_include_boundary_values(self):
        n = 200000
        latency = dict(count=n, p99_ns=23000000, max_ns=35000000)
        tcp = dict(calls_at_or_after_250ms=0, established_at_or_after_250ms=0, established_before_250ms=0, failures=0)
        cpu = dict(process_cpu_ns=40080000000, timed_wall_ns=20040000000, affinity_start='6-7', affinity_end='6-7')
        stats = dict(accepted_connections_total=351)
        run = dict(count=n, client_exit=0, verified_by_responder=True)
        s = dict(planned=n, issued=n, returned=n, validated=n, dropped=0, errors=0, client_rows_ok=True,
                 elapsed_ns=20040000000, scheduled_to_full_response=latency,
                 metadata=dict(cpu=cpu, connections=tcp, warmup=dict(accepted_after=350)))
        results = assess(s, stats, run)
        self.assertEqual(len(results), 7)
        self.assertTrue(all(results.values()))
        for obj, key, gate in [(s, 'elapsed_ns', 'rate_including_drain'), (latency, 'p99_ns', 'corrected_p99'),
                               (latency, 'max_ns', 'corrected_max'), (cpu, 'process_cpu_ns', 'cpu'),
                               (tcp, 'calls_at_or_after_250ms', 'no_late_handshakes'), (stats, 'accepted_connections_total', 'no_late_handshakes'),
                               (s, 'dropped', 'zero_drops'), (s, 'returned', 'exact_counts')]:
            obj[key] += 1
            self.assertFalse(assess(s, stats, run)[gate], gate)
            obj[key] -= 1


if __name__ == '__main__':
    unittest.main()
