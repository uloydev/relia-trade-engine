# ADR-010 — No MT5 terminal protocol compatibility; bridge-only integration

## Status
Accepted (2026-12-14).

## Context
MetaTrader 5 (MT5) is the dominant retail terminal. Prospects may expect their existing MT5
terminals to connect to our engine. The MT5 client/server protocol is proprietary, undocumented,
authenticated/encrypted, and has no public server-side specification or license. A server that
MT5 terminals can connect to is the MetaQuotes MT5 server product, licensed separately.

Implementing the MT5 server protocol would require reverse engineering a proprietary, protected
protocol — legally risky under the vendor EULA and technically fragile across client versions.
It is not a viable foundation for a regulated brokerage platform.

## Decision
1. **We do not implement the MT5 client protocol.** MT5 terminals cannot connect directly to
   `relia-node`. There is no compatibility layer, emulation, or protocol shim in scope.
2. **We do not reverse engineer** the MT5 protocol or redistribute MetaQuotes components.
3. **The only legitimate MT5 path is a bridge**: a customer requiring MT5 runs a licensed MT5
   server and connects it to us through a supported gateway/FIX bridge. Our engine is the system
   of record behind the bridge, or an LP to it, depending on topology. This is an integration
   project with the bridge vendor, not a core feature.
4. Our clients use the web trader, later desktop/mobile clients, and the public APIs/SDKs.

## Backward compatibility (our contracts, not MT5)

| Contract | Policy |
| --- | --- |
| REST API | `/v1`; additive fields only; deprecation + `Sunset`; new major for breaks |
| Events | versioned; additive changes; upcasters on replay; meaning never rewritten |
| WAL | format version in header; unknown major refuses to open |
| Snapshots | `schema_version` + upcasters; old snapshots load after migration |
| Wire protocol | version negotiated at handshake; server supports the last K versions |
| Projections | rebuildable from `seq 0`; schema changes ship with rebuild tests |

Old **our** clients keep working across server upgrades within a major version. Old **MT5**
clients are unaffected because they never spoke our protocol.

## Consequences
- Sales/onboarding must not promise "MT5 terminal support".
- Migration from MT5 requires either a bridge vendor or clients moving to our terminal/API.
- No MetaQuotes dependency, no protocol reverse-engineering risk, no legal ambiguity.
- The terminal ecosystem is ours to build (web first), which is slower to adopt but controllable.

## Alternatives
- **Licensed MT5 server + bridge**: supported integration path; keeps MT5 clients but adds a
  vendor and a bridge in the critical path. Offered as a project, not core.
- **Reverse-engineered MT5 server**: rejected (legal and maintenance risk).
- **Emulate MT5 via a third-party bridge**: allowed only as a vetted integration, not shipped code.
