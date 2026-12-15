# ADR-003 — Fixed-point integer money, no floating point

## Status
Accepted.

## Context
Money, prices, and quantities require exact, reproducible arithmetic. Binary floating point
(`f64`) cannot represent most decimal values exactly, produces platform-dependent rounding, and
is a classic source of trading losses and audit failures.

## Decision
Represent all monetary values as **scaled 64-bit integers**:
- `Price`, `Qty`, `Money` = `i64` with a per-instrument/currency `scale`.
- All arithmetic is checked (overflow rejects the operation; never wraps).
- Rounding is explicit and applied only at defined boundaries (spread markup, FX conversion,
  commission), with a documented rounding mode (default round-half-even, half-up where required).
- Multiplication of scaled values uses `i128` intermediates, then rescales.
- No `f64` anywhere in money paths; enforced by a CI grep/lint gate.

## Rationale
- Exact decimal behavior, cross-platform determinism.
- Integer ops are fast and branch-predictable.
- Auditable: every value is an exact minor unit.

## Alternatives
- **`f64`**: rejected — precision loss, non-deterministic rounding.
- **Arbitrary-precision decimal crate** (e.g. `rust_decimal`, `bigdecimal`): correct but slower and
  heap-allocating; unnecessary for bounded monetary ranges. Fixed-point covers the domain.
- **i128 everywhere**: overkill; `i64` + careful `i128` intermediates suffice and stays cache-friendly.

## Consequences
- Scales must be part of contract specs and validated on every cross-scale operation.
- API encodes money as strings/minor units, never JSON floats.
- Conversion rates are themselves fixed-point (`Price`-scaled), not floats.
- Tests must cover overflow, scale mismatch, and rounding boundaries.
