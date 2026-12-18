"""Offline classification and gate tests; no Relia node and no benchmark traffic."""

import json
from pathlib import Path
import subprocess
import unittest


ROOT = Path(__file__).resolve().parents[1]
IMAGE = "grafana/k6@sha256:3d8e5c7f1d53ec59408c2ffbd9943602a0985ffcbd4a2430ec00f3ffca89796e"


def k6(command, script, docker_args=(), **env):
    args = ["docker", "run", "--rm", "--network", "none", "-v", f"{ROOT}:/scripts:ro", *docker_args, IMAGE, command]
    if command == "run":
        args += ["--no-usage-report", "--quiet"]
    for key, value in env.items():
        args += ["-e", f"{key}={value}"]
    return subprocess.run([*args, f"/scripts/{script}"], capture_output=True, text=True, timeout=30)


class Measurement(unittest.TestCase):
    def test_classify_actual_workload(self):
        run = k6("run", "tests/measurement.js", FIXTURE="mix", LOADTEST_MODE="vus")
        self.assertEqual(run.returncode, 0, run.stderr)
        r = json.loads(run.stdout)
        order = r["operations"]["order"]
        self.assertEqual(r["profile"], "smoke")
        self.assertEqual(r["requests"], 100)
        self.assertEqual(r["requests"], r["completed_iterations"])
        self.assertEqual(r["actual_mix"]["order_calls"], order["requests"])
        self.assertEqual(r["actual_mix"]["local_view_gets"], sum(r["operations"][op]["requests"] for op in ("quotes", "account", "positions")))
        self.assertEqual(r["error_codes"], {"RATE_LIMITED": 1, "OTHER": 1})
        self.assertEqual(r["errors"], 2)
        self.assertEqual(order["retry_requests"], order["idempotent_replays"])
        self.assertGreater(order["retry_requests"], 0)
        self.assertGreater(order["modify_requests"], 0)
        self.assertGreater(order["cancel_requests"], 0)
        self.assertEqual(r["order_ack_ms"]["count"], order["place_requests"])
        self.assertEqual(r["order_ack_ms"]["max_ms"], 15)
        self.assertEqual(order["retry_latency_ms"]["max_ms"], 8)
        self.assertEqual(r["fresh_order_ack_ms"]["max_ms"], 1.2)
        self.assertEqual(r["fresh_order_ack_ms"]["count"], r["fresh_order_samples"])
        self.assertEqual(r["fresh_order_samples"], order["place_requests"] - order["retry_requests"] - 2)

    def test_dedicated_threshold_exits(self):
        cases = {
            "bounds": None, "median": "fresh_order_ack_latency", "tail": "fresh_order_ack_latency",
            "few": "fresh_order_samples", "empty": "fresh_order_samples", "drop": "dropped_iterations",
            "short": "iterations", "partial": "measured_responses", "unfinished": "unfinished_requests",
            "error": "load_errors", "missing_retry": "order_retry_requests",
        }
        for fixture, metric in cases.items():
            with self.subTest(fixture=fixture):
                run = k6("run", "tests/measurement.js", FIXTURE=fixture, LOADTEST_PROFILE="dedicated")
                self.assertEqual(run.returncode, 99 if metric else 0, run.stderr)
                if metric:
                    self.assertIn(metric, run.stderr)
                else:
                    report = json.loads(run.stdout)
                    self.assertEqual(report["fresh_order_ack_ms"]["p50_ms"], 1.2)
                    self.assertEqual(report["fresh_order_ack_ms"]["p99_ms"], 5)

    def test_dedicated_setup(self):
        for fixture, reason in [("no_symbols", "invalid setup symbols"), ("no_quotes", "missing or invalid setup quotes")]:
            with self.subTest(fixture=fixture):
                run = k6("run", "tests/measurement.js", FIXTURE=fixture, LOADTEST_PROFILE="dedicated")
                self.assertNotEqual(run.returncode, 0)
                self.assertIn(reason, run.stderr)

    def test_config(self):
        for invalid in [dict(LOADTEST_DURATION="299s"), dict(LOADTEST_RATE="199"), dict(LOADTEST_WORKLOAD="orders"),
                        dict(LOADTEST_MODE="vus"), dict(LOADTEST_ORDER_SHARE="59"), dict(LOADTEST_PROFILE="other")]:
            with self.subTest(invalid=invalid):
                env = {"LOADTEST_PROFILE": "dedicated", **invalid}
                self.assertNotEqual(k6("inspect", "main.js", **env).returncode, 0)
        run = k6("inspect", "main.js", LOADTEST_PROFILE="dedicated", LOADTEST_DURATION="300s")
        self.assertEqual(run.returncode, 0, run.stderr)
        scenarios = json.loads(run.stdout)["scenarios"]
        self.assertEqual(list(scenarios), ["load"])
        self.assertEqual(scenarios["load"]["executor"], "constant-arrival-rate")
        self.assertEqual(scenarios["load"]["rate"], 200)

    def test_step_is_not_dedicated_gate(self):
        env = {"LOADTEST_PROFILE": "step", "LOADTEST_RATE": "5000", "LOADTEST_DURATION": "5m"}
        run = k6("inspect", "main.js", **env)
        self.assertEqual(run.returncode, 0, run.stderr)
        config = json.loads(run.stdout)
        self.assertEqual(config["scenarios"]["load"]["rate"], 5000)
        self.assertNotIn("fresh_order_ack_latency", config["thresholds"])
        self.assertIn("unfinished_requests", config["thresholds"])


if __name__ == "__main__":
    unittest.main()
