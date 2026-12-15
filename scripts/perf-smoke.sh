#!/usr/bin/env bash
# Performance smoke harness; prints p50/p99/p999 for the core order path.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo run --quiet --release -p relia-node --example perf_smoke
