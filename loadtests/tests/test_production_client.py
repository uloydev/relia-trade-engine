"""Production-client profile contract, verified with pinned offline k6 and no sockets."""

import json
import os
import tempfile
import unittest

from test_measurement import k6


ENV = dict(LOADTEST_PROFILE="production-client", LOADTEST_RATE="100", LOADTEST_DURATION="1s", LOADTEST_RUN_ID="unit")


class ProductionClient(unittest.TestCase):
    def invoke(self, fault=None, docker_args=(), **env):
        return k6("run", "tests/production-client.js", docker_args=docker_args, **{
            **ENV, **env, **({"FIXTURE": fault} if fault else {})})

    def test_executor(self):
        for cap in (256, 384, 512):
            env = {**ENV, **({"LOADTEST_INFLIGHT": str(cap)} if cap != 384 else {})}
            proc = k6("inspect", "main.js", **env)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            options = json.loads(proc.stdout)
            scenario = options["scenarios"]["load"]
            self.assertEqual([scenario[k] for k in ("executor", "preAllocatedVUs", "maxVUs")], ["constant-arrival-rate", cap, cap])
            self.assertIs(options["noConnectionReuse"], False)
            self.assertIs(options["noVUConnectionReuse"], False)
        for env in ({"LOADTEST_MODE": "vus"}, {"LOADTEST_WORKLOAD": "invalid"}, {"LOADTEST_RATE": "0"},
                    {"LOADTEST_INFLIGHT": "64"}, {"LOADTEST_PRE_VUS": "32"}, {"LOADTEST_MAX_VUS": "256"},
                    {"LOADTEST_DURATION": "0s"}, {"LOADTEST_ACCOUNTS": "2"}, {"LOADTEST_RUN_ID": "bad\nheader"}):
            with self.subTest(env=env):
                self.assertNotEqual(k6("inspect", "main.js", **{**ENV, **env}).returncode, 0)

    def test_workload(self):
        for workload in ("mixed", "orders"):
            proc = self.invoke(LOADTEST_WORKLOAD=workload)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            report = json.loads(proc.stdout)
            self.assertNotIn("scenario_start_unix_ms", report)
            for name in ("expected_requests", "requests", "issued_requests", "returned_requests", "completed_iterations"):
                self.assertEqual(report[name], 100)
            for name in ("errors", "unfinished_requests", "dropped_iterations", "transport_error_returns"):
                self.assertEqual(report[name], 0)
            self.assertEqual(report["measured_distinct_accounts"], 1)
            self.assertEqual(report["latency_ms"]["max_ms"], 2)
            self.assertEqual(report["latency_ms"]["count"], 100)
            self.assertEqual(report["positive_connecting_requests"], 25)
            self.assertEqual(report["zero_connecting_requests"], 75)
            order = report["operations"]["order"]
            self.assertEqual(order["idempotent_replays"], order["retry_requests"])
            self.assertEqual(report["fresh_order_samples"], order["place_requests"] - order["retry_requests"])
            if workload == "orders":
                self.assertEqual(report["fresh_order_samples"], 100)
            else:
                self.assertGreater(order["idempotent_replays"], 0)

    def test_diagnostic_scenario_origin(self):
        run = self.invoke(LOADTEST_QUALIFICATION_WINDOWS="1")
        self.assertEqual(run.returncode, 0, run.stderr)
        start = json.loads(run.stdout)["scenario_start_unix_ms"]
        self.assertIsInstance(start, int)
        self.assertGreater(start, 0)

    def test_connecting_cutoff_at_issue(self):
        run = self.invoke("cutoff", LOADTEST_QUALIFICATION_CONNECTING="1")
        self.assertEqual(run.returncode, 0, run.stderr)
        r = json.loads(run.stdout)
        self.assertEqual(r["positive_connecting_requests"], 25)
        self.assertEqual(r["positive_connecting_issued_at_or_after_200ms"], 24)

    def test_qualification_status_only(self):
        env = dict(LOADTEST_PROFILE="qualification-status-only", LOADTEST_WORKLOAD="orders", BASE_URL="http://127.0.0.1:1234")
        options = json.loads(k6("inspect", "main.js", **{**ENV, **env}).stdout)
        self.assertIs(options["discardResponseBodies"], True)
        self.assertNotIn("fresh_order_samples", options["thresholds"])
        for fault, code in [("wrong_key", 0), ("transport", 99)]:
            run = self.invoke(fault, LOADTEST_QUALIFICATION_CONNECTING="1", **env)
            self.assertEqual(run.returncode, code, run.stderr)
            r = json.loads(run.stdout)
            self.assertEqual(r["profile"], "qualification-status-only")
            self.assertEqual(r["fresh_order_samples"], 0)
            self.assertEqual(r["requests"], 100)
            self.assertIn("positive_connecting_issued_at_or_after_200ms", r)
        run = self.invoke("wrong_responder", **env)
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("fresh matching synthetic responder", run.stderr)
        for changes in [dict(LOADTEST_WORKLOAD="mixed"), dict(LOADTEST_RUN_ID=""), dict(BASE_URL="https://example.org")]:
            run = k6("inspect", "main.js", **{**ENV, **env, **changes})
            self.assertNotEqual(run.returncode, 0)

    def test_failures(self):
        for fault in ("retry_id", "retry_deal", "retry_price", "wrong_key", "missing_deal", "wrong_mutation", "bad_quote",
                      "bad_positions", "bad_account", "transport", "interrupted", "short"):
            with self.subTest(fault=fault):
                proc = self.invoke(fault)
                self.assertEqual(proc.returncode, 99, proc.stderr)
                r = json.loads(proc.stdout)
                if fault == "short":
                    self.assertEqual(r["issued_requests"], 99)
                    self.assertEqual(r["errors"], 0)
                else:
                    self.assertGreater(r["errors"], 0)
                    self.assertEqual(r["unfinished_requests"], int(fault == "interrupted"))
                    self.assertEqual(r["transport_error_returns"], int(fault == "transport"))
                    self.assertEqual(r["issued_requests"] - r["returned_requests"], r["unfinished_requests"])
                if fault.startswith("retry_"):
                    self.assertGreater(r["operations"]["order"]["retry_requests"], 0)
                    self.assertEqual(r["operations"]["order"]["idempotent_replays"], 0)
                if fault == "wrong_key":
                    self.assertEqual(r["fresh_order_samples"], 0)

    def test_credentials(self):
        with tempfile.NamedTemporaryFile(mode="w") as f:
            rows = [{"email": e, "password": f"{e}-fixture"} for e in ["one@invalid", "two@invalid"]]
            json.dump(rows, f)
            f.flush()
            args = ["--user", str(os.getuid()), "-v", f"{f.name}:/inputs/test.json:ro"]
            env = dict(LOADTEST_CREDENTIALS_FILE="/inputs/test.json", LOADTEST_ACCOUNTS="2")
            for fault in (None, "alias"):
                proc = self.invoke(fault, docker_args=args, **env)
                if fault:
                    self.assertNotEqual(proc.returncode, 0)
                    self.assertIn("distinct authenticated test accounts", proc.stderr)
                else:
                    self.assertEqual(proc.returncode, 0, proc.stderr)
                    self.assertEqual(json.loads(proc.stdout)["measured_distinct_accounts"], 2)
                for secret in ["one@invalid", "two@invalid", "test-1", "test-2"]:
                    self.assertNotIn(secret, proc.stdout + proc.stderr)


if __name__ == "__main__":
    unittest.main()
