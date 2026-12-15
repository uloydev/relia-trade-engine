# ADR-006 — Wasm-only plugins

## Status
Accepted.

## Context
The original roadmap proposed an in-process Plugin SDK with C++/Rust/Wasm hooks
(`OnTick`, `OnTradeRequest`, `OnPositionUpdate`). Native in-process plugins can crash, deadlock,
or corrupt the trade server, which is incompatible with the HA and determinism goals.

## Decision
Plugins are **WebAssembly only**, run in a sandbox (wasmtime) with capability-based permissions,
CPU (fuel/epoch) and memory limits, and no ambient filesystem/network access. Deterministic hooks
run off the apply thread; their outputs re-enter as validated commands.

## Rationale
- Sandbox contains faults: a trap/timeout is a plugin failure, not an engine crash.
- Capability model prevents data exfiltration and unauthorized mutation.
- Determinism preserved: plugins submit commands like any client; the core stays pure.
- One plugin model across hosts; no ABI/OS coupling.

## Alternatives
- **Native in-process C++/Rust**: fastest but maximal blast radius; rejected.
- **Out-of-process native plugins**: safer than in-process but heavier IPC and ops; possible later.

## Consequences
- Some CPU-heavy algos pay Wasm overhead; mitigate by running them off-thread and, where needed,
  in user VPS containers (14) rather than engine plugins.
- Host import surface must be designed and versioned as a strict ABI.
