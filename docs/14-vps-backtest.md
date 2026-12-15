# 14 — VPS & Distributed Backtesting

## 1. Goal

Run user algos 24/7 on co-located low-latency nodes and dispatch large parameter sweeps across
workers, using the exact broker tick/spread/swap/margin rules.

## 2. Algo hosting (VPS)

- One-click package: user algo (Wasm plugin or sandboxed binary) + config → container/VM on a
  co-located node near the engine edge.
- **State sync**: desktop client ↔ VPS holds the authoritative algo instance; reconnect resumes
  from a checkpoint (deterministic state + last processed seq).
- Isolation: per-user resource limits (CPU/mem/net), no cross-tenant access.
- Local latency advantage: node shares the edge/DC network path; documented latency profile.

## 3. Distributed strategy tester

- Coordinator splits a parameter grid/GA into jobs; workers run them against an exact,
  point-in-time dataset.
- **Replay fidelity**: same tick stream, spread markup, commission, swap, margin model, symbol
  specs as production at the chosen date. A backtest is a deterministic replay through the same
  `relia-core` (or a faithful fast-path that is proven bit-equivalent).
- **Determinism guarantee**: distributed run == single-node replay, bit-for-bit. Any divergence is
  a test failure, not a tolerance.
- Resume/retry per job; results aggregated; resource-aware scheduling.

## 4. Tick archive

- Source: the recorded per-symbol quote stream (03/§9) + corporate actions + symbol version
  history.
- Stored columnar, compressed, indexed by symbol/time; immutable versions per trading day.
- Licensing: exchange/LP data redistribution terms govern who may backtest against it; enforced
  by entitlement.

## 5. Anti-cheat / fairness (prop-firm context)

- Backtests and live use the same specs; no look-ahead (no future ticks), no mid-bar fills unless
  configured.
- Results signed with dataset version + engine version + config hash for reproducibility.

## 6. Resource management

- Worker pool with queueing, priority, quotas per tenant.
- Cost accounting per job (compute time) optionally billed via subscriptions (13).
- Autoscale workers; isolate noisy jobs.

## 7. Acceptance

- Desktop→VPS state sync resumes correctly after reconnect.
- Distributed sweep matches single-node replay bit-for-bit on a reference config.
- Backtest on a historical day reproduces the live engine's decisions given the same inputs.
