#!/usr/bin/env python3
"""Compare perf-suite JSON against stored baselines and smoke ceilings.

The report from scripts/perf-smoke.sh includes broker-core suites such as `orders_apply`,
`pending_trigger`, `valuation`, `replay`, `wal_append_fsync_batch`, and `raft_single_commit`.
`--write-baseline` stores per-suite baseline files with the report hardware metadata. Regression
gates are applied only when the report hardware, runner, and memory limit match the baseline
file.
"""
from __future__ import annotations

import argparse
import json
import math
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
    parser.add_argument(
        "--write-baseline",
        action="store_true",
        help="write current suites into baseline-dir and exit",
    )
    parser.add_argument(
        "--p99-margin",
        type=float,
        default=1.0,
        help="multiply p99_us when writing baselines (shared-host headroom)",
    )
    args = parser.parse_args()

    report_path = pathlib.Path(args.report)
    try:
        raw = json.loads(report_path.read_text(encoding="utf-8"))
        current_suites = suites_from(raw)
    except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
        print(f"perf-compare: invalid report: {exc}", file=sys.stderr)
        return 1

    baseline_dir = pathlib.Path(args.baseline_dir)
    report_meta = {}
    if isinstance(raw, dict):
        for key in ("hardware", "profile", "cpus", "memory_limit_mb", "runner", "git_sha"):
            if key in raw:
                report_meta[key] = raw[key]
    if args.write_baseline:
        if args.p99_margin < 1.0:
            print("perf-compare: p99-margin must be >= 1.0", file=sys.stderr)
            return 1
        try:
            baseline_dir.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            print(f"perf-compare: cannot create baseline dir {baseline_dir}: {exc}", file=sys.stderr)
            return 1
        for name, current in sorted(current_suites.items()):
            p99 = current.get("p99_us")
            if not isinstance(p99, (int, float)) or p99 < 0:
                print(f"perf-compare: {name}: missing p99_us")
                return 1
            payload = dict(current)
            payload.update(report_meta)
            if args.p99_margin != 1.0:
                envelope_p99 = math.ceil(p99 * args.p99_margin)
                payload["p99_us"] = envelope_p99
                p999 = payload.get("p999_us", envelope_p99)
                payload["p999_us"] = max(p999, envelope_p99)
                payload["max_us"] = max(payload.get("max_us", payload["p999_us"]), payload["p999_us"])
                payload["p99_margin"] = args.p99_margin
                note = payload.get("notes", "")
                payload["notes"] = (
                    f"{note} Baseline p99 is {args.p99_margin:g}x observed p99 for shared-host headroom."
                ).strip()
                p99 = envelope_p99
            path = baseline_dir / f"{name}.json"
            path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            print(f"perf-compare: wrote baseline {path} p99={p99}us")
        return 0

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
            baseline_raw = json.loads(baseline_path.read_text(encoding="utf-8"))
            baseline_suites = suites_from(baseline_raw)
            baseline = baseline_suites.get(name)
            baseline_p99 = baseline["p99_us"] if baseline else None
            if not isinstance(baseline_p99, (int, float)) or baseline_p99 < 0:
                raise ValueError("baseline missing p99_us")
            baseline_meta = {}
            if isinstance(baseline, dict):
                baseline_meta = baseline
            elif isinstance(baseline_raw, dict):
                baseline_meta = baseline_raw
        except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
            print(f"perf-compare: {name}: invalid baseline {baseline_path}: {exc}")
            failures += 1
            continue
        mismatches = []
        for key in ("hardware", "runner", "memory_limit_mb"):
            current_value = report_meta.get(key)
            baseline_value = baseline_meta.get(key)
            if (
                current_value is not None
                and baseline_value is not None
                and current_value != baseline_value
            ):
                mismatches.append(f"{key} {baseline_value} != {current_value}")
        if mismatches:
            print(
                f"perf-compare: {name}: baseline {', '.join(mismatches)}; "
                "skip regression gate"
            )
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
