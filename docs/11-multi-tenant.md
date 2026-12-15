# 11 — Multi-Tenant & White-Label

## 1. Goal

One cluster hosts multiple isolated brokerage brands, each with its own groups, symbol naming,
managers, statements, and exposure views — with hard isolation guarantees.

## 2. Isolation model

| Data | Isolation |
| --- | --- |
| Accounts, positions, orders | tagged `TenantId`; shard routing includes tenant |
| Symbol namespace | per-tenant symbol suffixes (`.pro`, `.raw`) over a shared instrument set |
| Manager roles | scoped to tenant; cannot query siblings |
| Config (leverage, spread, swap) | per-tenant group overrides |
| Statements/SMTP | per-tenant templates + servers |
| Exposure views | per-tenant aggregate; broker-wide vision is a separate super-role |
| Audit | append-only and tenant-tagged; cross-tenant access requires super-role + audit |

## 3. Enforcement

- Every API call carries a tenant claim; the gateway injects `TenantId` into commands.
- The engine treats `TenantId` as part of every account key; cross-tenant reads are impossible by
  construction (no query path without a tenant filter).
- Manager tokens include `tenant_id` + scopes; a query for another tenant returns `403` and is
  audited.
- **Test:** automated cross-tenant denial suite — sibling manager cannot read/modify accounts,
  journals, exposure, statements.

## 4. Symbol namespaces

- A physical instrument (e.g. EURUSD) can be exposed per tenant under different names and
  spreads, sharing the same price stream but with per-tenant markup/rounding.
- Registry maps `(tenant, display_symbol) -> (instrument, overrides)`.

## 5. Noisy-neighbor controls

- Per-tenant quotas: accounts, orders/sec, open positions, API calls.
- Per-tenant rate limits at the edge, independent of others.
- Shard placement can pin large tenants to dedicated groups (Phase 4).

## 6. Provisioning

- Control plane creates tenant, groups, default symbols, SMTP, branding.
- Tenant config changes are events (auditable, replayable).
- Offboarding: freeze → settle → archive, retaining audit per retention policy.

## 7. Broker-wide vs. tenant views

- Tenant managers see only their tenant.
- A super-role (platform operator) sees all, every access audited.
- Exposure aggregation (Phase 3) can be per-tenant or broker-wide depending on role.

## 8. Acceptance

- Cross-tenant queries fail and are logged.
- Symbol suffix resolution is deterministic per tenant.
- Per-tenant quotas enforced without affecting other tenants.
