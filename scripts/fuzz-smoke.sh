#!/usr/bin/env bash
# Time-boxed AFL++ smoke for pure decoder targets on stable Rust.
set -euo pipefail
cd "$(dirname "$0")/.."
MAX_TIME="${FUZZ_MAX_TIME:-10}"
TARGETS=(wal_decode snapshot_decode api_json command_decode)
if cargo afl --version >/dev/null 2>&1; then
  (cd fuzz && cargo afl build --bins)
  export AFL_NO_UI=1
  export AFL_I_DONT_CARE_ABOUT_MISSING_CRASHES=1
  export AFL_SKIP_CPUFREQ=1
  export AFLRS_NO_UPDATE_CHECK=1
  for target in "${TARGETS[@]}"; do
    input="fuzz/corpus/${target}"
    output="fuzz/out/${target}"
    mkdir -p "${input}"
    if [ -z "$(ls -A "${input}")" ]; then
      printf 'seed' > "${input}/seed"
    fi
    rm -rf "${output}"
    mkdir -p "$(dirname "${output}")"
    echo "fuzz: running ${target} for ${MAX_TIME}s"
    cargo afl fuzz -V "${MAX_TIME}" -i "${input}" -o "${output}" -- "fuzz/target/debug/${target}"
    if find "${output}" -path '*/crashes/*' -type f ! -name 'README.txt' | grep -q .; then
      echo "fuzz: crash found in ${target}" >&2
      exit 1
    fi
  done
else
  echo "fuzz: cargo-afl not installed; running deterministic decoder smoke tests" >&2
  cargo test -p relia-store --test properties arbitrary_
  cargo test -p relia-store decoder_never_panics_on_truncations_and_bitflips
  cargo test -p relia-api --lib
fi
