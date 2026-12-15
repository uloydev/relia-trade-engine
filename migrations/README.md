# Migrations

Postgres migrations for the control plane and read projections (`docs/22`).

## Rules

- Filename: `NNNN_short_description.sql`, zero-padded, strictly increasing.
- Expand → backfill → contract. Never drop/rename a column in the same release that stops writing
  it.
- Migrations are forward-only in production; rollbacks are separate, reviewed migrations.
- The engine never writes SQL. Projections are rebuildable from events (`seq 0` or snapshot).
- Every projection/schema change ships with a rebuild test from `seq 0`.
- No secrets, no seed data, no destructive statements without an explicit backup step.

## Status

No migrations yet. The first migration lands with Bit 4 (accounts + ledger) and the control-plane
tables it needs.
