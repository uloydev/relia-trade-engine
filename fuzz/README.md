# Fuzz targets

Targets use `cargo-afl` (AFL++ 5.x) and run on the pinned stable Rust toolchain. AFL++ coverage
instrumentation comes from `cargo-afl`; no Rust nightly compiler or unstable sanitizer flag is
required. The targets exercise the pure decoders without filesystem or network I/O:

- `wal_decode`: framed WAL header and frame decoder on arbitrary bytes, including short input,
  oversized payload lengths, bad tags, non-contiguous sequences, and bad CRCs.
- `snapshot_decode`: postcard snapshot record decoder with version and CRC validation.
- `api_json`: serde_json parsing of API request DTOs followed by decimal validation helpers.

Prerequisites: a C compiler, GNU make, and `cargo install cargo-afl --locked`.

Corpus files live under `fuzz/corpus/<target>/`; fuzzer output and crash findings live under
`fuzz/out/<target>/` (crashes in `fuzz/out/<target>/default/crashes/`). Both directories are
generated local state and are gitignored. Small fixed seeds may be committed under
`fuzz/corpus/` only after review; do not commit generated corpus blobs or crash artifacts.

Run a time-boxed smoke:

```sh
./scripts/fuzz-smoke.sh
# or per target:
(cd fuzz && cargo afl build --bins)
cargo afl fuzz -V 30 -i fuzz/corpus/wal_decode -o fuzz/out/wal_decode -- fuzz/target/debug/wal_decode
cargo afl fuzz -V 30 -i fuzz/corpus/snapshot_decode -o fuzz/out/snapshot_decode -- fuzz/target/debug/snapshot_decode
cargo afl fuzz -V 30 -i fuzz/corpus/api_json -o fuzz/out/api_json -- fuzz/target/debug/api_json
```

When `cargo-afl` is unavailable, `scripts/fuzz-smoke.sh` runs the deterministic decoder smoke
tests instead and exits green.
