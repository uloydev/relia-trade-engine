#!/usr/bin/env bash
# Performance smoke harness; prints one JSON report for all broker-core suites,
# including orders_apply, pending_trigger, valuation, replay, WAL, and raft commit.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo run --quiet --release -p relia-node --example perf_suite
