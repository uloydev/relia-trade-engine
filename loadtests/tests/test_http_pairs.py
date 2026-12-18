"""Paired run statistics; fixtures are synthetic and never benchmark evidence."""

import json
import runpy
import tempfile
import unittest
from pathlib import Path


summarize = runpy.run_path(str(Path(__file__).resolve().parents[2] / "scripts/summarize-http-pairs.py"))["summarize"]


class Pairs(unittest.TestCase):
    def test_paired_deltas_and_failed_runs(self):
        report = dict(profile="step", runner="external", topology="single-voter", executor="constant-arrival-rate",
                      workload="mixed", configured_order_share=60, stages=[dict(target_rps=1000, duration="5m")],
                      hardware="test", storage="test", cpus="0", cpu_settings="test", client_cpus="1",
                      client_placement="same-host", state_fixture="test", configured_pre_vus=200, configured_max_vus=400,
                      k6_image="test", warmup_duration="30s", memory_limit_mb=4096, git_sha="test", requests=300000,
                      operations={k: dict(requests=v) for k, v in [("quotes", 42000), ("positions", 19000),
                                                                   ("account", 16000), ("order", 223000)]},
                      expected_requests=300000, completed_iterations=300000, errors=0, dropped_iterations=0,
                      unfinished_requests=0, throughput_rps=1000, fresh_order_samples=120000)
        with tempfile.TemporaryDirectory() as tmp:
            pairs = []
            for i in range(3):
                pair = []
                for j in range(2):
                    path = Path(tmp) / f"{i}-{j}.json"
                    report["fresh_order_ack_ms"] = dict(count=120000, p50_ms=1, p99_ms=5+i-j, p999_ms=9, max_ms=53)
                    path.write_text(json.dumps(report))
                    pair.append(path)
                pairs.append(pair)
            result = summarize(1000, pairs)
            self.assertEqual(result["fresh_p99_ms_between_runs"]["baseline"]["sample_sd"], 1)
            self.assertEqual(result["paired_candidate_minus_baseline_ms"]["per_run"], [-1, -1, -1])
            report["dropped_iterations"] = 1
            pair[-1].write_text(json.dumps(report))
            invalid = summarize(1000, pairs)
            self.assertIsNone(invalid["paired_candidate_minus_baseline_ms"])
            self.assertTrue(invalid["runs"]["candidate"][-1]["issues"])
            with self.assertRaisesRegex(ValueError, "duplicate"):
                summarize(1000, pairs + [pair])


if __name__ == "__main__":
    unittest.main()
