#!/usr/bin/env python3
"""Compare perf-suite JSON against stored baselines and smoke ceilings.

The report from scripts/perf-smoke.sh includes broker-core suites such as `orders_apply`,
`pending_trigger`, `valuation`, `replay`, `wal_append_fsync_batch`, and `raft_single_commit`.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys


def suites_from(data: object) -> dict[str, dict]:
    if isinstance(data, dict) and isinstance(data.get("suites"), list):
        return {item["suite"]: item for item in data["suites"] if isinstance(item, dict) and "suite" in item}
    if isinstance(data, dict) and "suite" in data:
        return {data["suite"]: data}
    raise ValueError("report must be a suite object or an object with a suites array")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("report", help="JSON produced by scripts/perf-smoke.sh")
    parser.add_argument("--baseline-dir", default="bench/baselines")
    parser.add_argument("--threshold", type=float, default=0.10, help="allowed p99 regression ratio")
    parser.add_argument("--ceiling-us", type=int, default=5_000_000, help="absolute smoke p99 ceiling")
    args = parser.parse_args()

    report_path = pathlib.Path(args.report)
    try:
        current_suites = suites_from(json.loads(report_path.read_text(encoding="utf-8")))
    except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
        print(f"perf-compare: invalid report: {exc}", file=sys.stderr)
        return 1

    baseline_dir = pathlib.Path(args.baseline_dir)
    failures = 0
    for name, current in sorted(current_suites.items()):
        p99 = current.get("p99_us")
        if not isinstance(p99, (int, float)) or p99 < 0:
            print(f"perf-compare: {name}: missing p99_us")
            failures += 1
            continue
        if args.ceiling_us > 0 and p99 > args.ceiling_us:
            print(f"perf-compare: {name}: p99 {p99}us exceeds smoke ceiling {args.ceiling_us}us")
            failures += 1
        baseline_path = baseline_dir / f"{name}.json"
        if not baseline_path.exists():
            print(f"perf-compare: {name}: p99={p99}us, no baseline, skip regression gate")
            continue
        try:
            baseline_suites = suites_from(json.loads(baseline_path.read_text(encoding="utf-8")))
            baseline = baseline_suites.get(name)
            baseline_p99 = baseline["p99_us"] if baseline else None
            if not isinstance(baseline_p99, (int, float)) or baseline_p99 < 0:
                raise ValueError("baseline missing p99_us")
        except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
            print(f"perf-compare: {name}: invalid baseline {baseline_path}: {exc}")
            failures += 1
            continue
        limit = baseline_p99 * (1.0 + args.threshold)
        if p99 > limit:
            print(
                f"perf-compare: {name}: regression p99 {p99}us > baseline {baseline_p99}us "
                f"+{args.threshold * 100:.0f}% ({limit:.1f}us)"
            )
            failures += 1
        else:
            print(f"perf-compare: {name}: ok p99={p99}us baseline={baseline_p99}us")

    if failures:
        print(f"perf-compare: {failures} failure(s)")
        return 1
    print("perf-compare: clean")
    return 0


if __name__ == "__main__":
    sys.exit(main())
