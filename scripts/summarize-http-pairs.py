#!/usr/bin/env python3
"""Summarize between-run variation, not pooled k6 samples. See loadtests/README.md."""

import argparse
import json
import math
import statistics
from pathlib import Path


def spread(values):
    return {"per_run": values, "min": min(values), "max": max(values),
            "mean": statistics.mean(values), "sample_sd": statistics.stdev(values)}


def summarize(rate, pairs):
    if rate < 200 or not (3 <= len(pairs) <= 5):
        raise ValueError("use a single rate >=200 and three to five independent pairs")
    seen, setup, runs = set(), set(), {"baseline": [], "candidate": []}
    for pair, paths in enumerate(pairs, 1):
        for label, path in zip(runs, paths, strict=True):
            if path.resolve() in seen:
                raise ValueError(f"duplicate input: {path}")
            seen.add(path.resolve())
            r = json.loads(path.read_text())
            if (r["profile"] != ("dedicated" if rate == 200 else "step") or
                    r["runner"] != "external" or r["topology"] != "single-voter" or
                    r["executor"] != "constant-arrival-rate" or r["workload"] != "mixed" or
                    r["configured_order_share"] != 60 or len(r["stages"]) != 1 or
                    r["stages"][0]["target_rps"] != rate):
                raise ValueError(f"{path}: not a matched external run at {rate} req/s")
            setup.add(tuple(r[k] for k in ("hardware", "storage", "cpus", "cpu_settings", "client_cpus", "client_placement",
                                           "configured_pre_vus", "configured_max_vus", "state_fixture", "k6_image", "warmup_duration", "memory_limit_mb")) +
                      (r["stages"][0]["duration"],))
            ops = r["operations"]
            reads = sum(ops[k]["requests"] for k in ("quotes", "account", "positions"))
            n, expected = r["requests"], r["expected_requests"]
            if not (n == reads + ops["order"]["requests"] and expected >= rate * 300):
                raise ValueError(f"{path}: inconsistent counts or short schedule")
            trend = r["fresh_order_ack_ms"]
            issues = []
            if r["errors"] or r["dropped_iterations"] or r["unfinished_requests"] or n < expected or r["completed_iterations"] < expected:
                issues.append("errors, drops, unfinished or missing work")
            if trend["count"] != r["fresh_order_samples"] or trend["count"] < 20000:
                issues.append("insufficient fresh-order samples")
            if not all(isinstance(trend.get(k), (int, float)) and math.isfinite(trend[k]) and trend[k] >= 0 for k in ("p50_ms", "p99_ms", "p999_ms", "max_ms")):
                issues.append("missing latency data")
            if rate == 200 and not issues and (trend["p50_ms"] > 1.2 or trend["p99_ms"] > 5):
                issues.append("HTTP latency target missed")
            runs[label].append({"pair": pair, "report": str(path), "issues": issues, "fresh": trend,
                                "order_calls": ops["order"]["requests"], "gets": reads,
                                "requests": n, "expected": expected, "errors": r["errors"],
                                "dropped": r["dropped_iterations"], "throughput_rps": r["throughput_rps"],
                                "git_sha": r["git_sha"]})
    if len(setup) != 1 or any(len({r["git_sha"] for r in side}) != 1 for side in runs.values()):
        raise ValueError("fixture, resources, duration, or build changed across repetitions")
    groups = {}
    for label, side in runs.items():
        # Failed runs stay visible. A percentile of successful replies is not evidence for a lost schedule.
        if any(any(issue != "HTTP latency target missed" for issue in r["issues"]) for r in side):
            groups[label] = None
        else:
            groups[label] = spread([r["fresh"]["p99_ms"] for r in side])
    differences = None if not all(groups.values()) else spread([
        b["fresh"]["p99_ms"] - a["fresh"]["p99_ms"] for a, b in zip(*runs.values())])
    return {"offered_mixed_http_rps": rate, "runs": runs, "fresh_p99_ms_between_runs": groups,
            "paired_candidate_minus_baseline_ms": differences,
            "note": "Descriptive only. Check exit codes, warm-up, maintenance and operator inventory separately."}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rate", type=int, required=True)
    parser.add_argument("--pair", type=Path, action="append", nargs=2, required=True,
                        metavar=("BASELINE_JSON", "CANDIDATE_JSON"))
    args = parser.parse_args()
    try:
        print(json.dumps(summarize(args.rate, args.pair), indent=2, allow_nan=False))
    except (OSError, ValueError, KeyError, TypeError) as err:
        parser.exit(2, f"cannot summarize pairs: {err}\n")
