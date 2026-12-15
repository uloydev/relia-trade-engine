#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
rm -rf .relia-smoke
export RELIA_DEMO_EMAIL="${RELIA_DEMO_EMAIL:-trader@relia.local}"
export RELIA_DEMO_PASSWORD="${RELIA_DEMO_PASSWORD:-relia-demo-pass}"
export RELIA_BIND="${RELIA_BIND:-127.0.0.1:8080}"
export RELIA_DATA_DIR=".relia-smoke"
./target/debug/relia-node
