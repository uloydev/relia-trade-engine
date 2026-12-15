# Test Data & Fixtures

Golden data is immutable. Regenerating a fixture is a reviewed change, never an automatic
side effect of a test run.

## Layout

```
testdata/
  golden/<case>/            deterministic replay cases
    commands.jsonl          ordered commands (one envelope per line)
    config.toml             case config (fake clock, seeds)
    expected_state_hash.txt BLAKE3 of the canonical state
    expected_events.jsonl   optional event digest
  marketdata/<case>/        quote streams (recorded, sequenced)
  wal_corruption/<case>/    truncated/bitflipped WAL images + expected outcome
  api/                      request/response fixtures for contract tests
  schemas/                  JSON Schema snapshots for command/event envelopes
```

## Rules

- Cases never contain real client data, credentials, or licensed market data without permission.
- Every fixture records: purpose, source, license, and creation tool/version in `README` metadata.
- A failing property-test seed becomes a new golden case.
- Replay cases must be independent of wall clock and hardware (fake clock, injected rate).
- Corrupt-WAL cases must specify expected recovery (`torn_tail_ok`, `corrupt_hard_fail`).

## Minimum corpus (before Bit 8)

| Case | Purpose |
| --- | --- |
| `deposit-order-equity` | end-to-end vertical slice |
| `netting-flip` | buy→sell through zero |
| `stopout-boundary` | threshold exact/below/above |
| `nbp-negative` | negative equity write-off |
| `idempotent-retry` | duplicate command, same result |
| `raft-crash-recover` | kill mid-commit, no committed loss |
| `torn-tail` | partial frame discarded |
| `crc-bitflip` | corruption detected, hard fail |

## Regeneration

Only via a tool in `relia-testkit` (added in Bit 3) with an explicit `--write` flag; the diff is
reviewed like code. CI runs read-only and fails if a golden file changes.
