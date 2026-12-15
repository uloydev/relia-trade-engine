# 16 — Security

## 1. Threat model

| Actor | Threat |
| --- | --- |
| External attacker | credential stuffing, DDoS, protocol abuse, injection |
| Malicious client | latency arbitrage, quote stuffing, flood, duplicate abuse |
| Malicious plugin | escape sandbox, crash engine, exfiltrate data |
| Malicious tenant manager | cross-tenant access, unauthorized balance ops |
| Compromised LP/feed | spoofed prices, malformed messages |
| Insider | unauthorized adjustments, audit tampering |
| Supply chain | compromised dependency |

## 2. Authentication

- Session tokens (opaque/JWT) with short TTL + refresh; revocation list.
- Master (trade) vs investor (read-only) credentials (Phase 2).
- TOTP 2FA optional/required per role (Phase 2).
- TLS client certificates for institutional/LP connections (Phase 2).
- IP allowlists per account/group (Phase 2).
- Failed-auth rate limiting + lockout with backoff.

## 3. Authorization

- Scope-based (`trade`, `read`, `admin`, `dealer`, `tenant_admin`, `report`).
- Every query scoped by tenant; super-role access audited.
- Admin balance ops require elevated scope + audit + optional dual control (Phase 3).

## 4. Transport & secrets

- TLS everywhere (edge + inter-node).
- Secrets from env/secret manager; never in repo/logs; redaction in logging.
- Inter-node Raft traffic authenticated (mTLS) and encrypted (Phase 2).

## 5. Plugin sandbox (Wasm)

- wasmtime with fuel/epoch limits (CPU), memory cap, no filesystem/network unless explicitly
  granted, deterministic host imports only for required hooks.
- A plugin fault (trap/timeout) is contained; it cannot crash the apply thread — runs off-thread
  with results submitted back as validated commands.
- Plugin manifest: requested capabilities, signed by operator; unsigned refused.

## 6. Input validation

- Strict schema validation at the edge (types, ranges, lengths); reject unknown fields on
  mutating endpoints where safe.
- Fixed-point parsing with overflow checks; no float coercion.
- Symbol/account existence checked before apply.

## 7. Malicious trading behavior

- Rate limits, deduplication, toxicity heuristics (10/§7).
- Max order size/exposure limits; circuit breakers (dealing desk, Phase 3).
- Anomaly alerts on abnormal P/L, repeated rejects, burst patterns.

## 8. Audit tamper-evidence

- Hash-chained journal + append-only storage + WORM export.
- Admin/security actions logged with actor, IP, time, target.

## 9. Supply chain

- Pinned dependency versions + lockfile committed; license/security audit in CI.
- Minimal dependency surface; `cargo-deny` / audit in CI.
- Reproducible builds where feasible; signed release artifacts.

## 10. Data protection

- Least-privilege DB roles; encryption at rest for control-plane DB and backups.
- PII minimization; KYC data isolated with stricter access (Phase 3).
- Retention/deletion per compliance (10/§3).

## 11. Acceptance

- Cross-tenant access denied + audited.
- Sandboxed plugin cannot crash or read outside its grant (fault-injection tests).
- Secrets never appear in logs (grep test on log fixtures).
- Dependency audit clean or documented exceptions.
