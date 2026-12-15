#!/usr/bin/env bash
# Determinism and purity gates. Fails the build on violations.
set -euo pipefail

fail=0

check_absent() {
    local pattern="$1"
    local path="$2"
    local message="$3"
    if grep -RInE --include='*.rs' "$pattern" "$path" 2>/dev/null; then
        echo "error: $message" >&2
        fail=1
    fi
}

# No floating point in money-sensitive crates.
check_absent '\b(f64|f32)\b' "crates/relia-types crates/relia-core crates/relia-store" \
    "floating point type in money-sensitive crates"

# The core must stay deterministic and I/O-free.
check_absent 'SystemTime|Instant::now|std::env|std::fs|std::net|std::process|rand::|tokio::' \
    "crates/relia-core/src" \
    "clock, RNG, or I/O import in relia-core"

exit "$fail"
