# 29. Terminal & Ecosystem Strategy

## 1. Principle

The engine is the platform; the terminal is a **consumer of the API**, not part of the apply path.
Build the smallest client that proves the platform, then widen. The terminal track must never delay
engine bits.

MT5's moat is the terminal + ecosystem, not the server. Competing means owning clients and APIs,
but over years, in phases, not in the MVP.

## 2. Surface roadmap

| Surface | Phase | Stack | Scope |
| --- | --- | --- | --- |
| Web trader | MVP (Bit 10) | TypeScript + React + Vite + PWA | order ticket, positions, equity/margin, quotes, full states (`docs/30`) |
| Public API + SDKs | MVP → 2 | OpenAPI 3, generated TS/Python clients, WS client | trading, accounts, market data |
| Mobile | 2 | PWA first; native later | account monitor, close/modify, push, biometrics |
| Desktop | 3 | Tauri 2 (Rust + web UI) | multi-window, DOM, charts, auto-update |
| Institutional | 3 | FIX 4.4 + gRPC | order routing, reports, manager API |
| Plugin/strategy ecosystem | 3–4 | Wasm ABI + marketplace | algos, indicators, copy-trading integrations |
| White-label | 4 | per-tenant theming/config | branded web/mobile |

## 3. Web trader (the only MVP client)

- React + TypeScript + Vite; TanStack Query for REST; 1s polling for quotes in MVP, WebSocket in
  Phase 2.
- Charts are Phase 2, after the bars API exists (Bit 15). The MVP has no chart, fake or otherwise.
- PWA: installable, offline shell, responsive down to phone width. This is also the "mobile app"
  until native is justified.
- Auth: bearer session, refresh, logout-all, CSP, no secrets in the bundle.
- Fails visibly: stale quote banners, reconnect state, order reject reasons from `27`.
- Visual and interaction contract: `docs/31-design-system.md`.
- Lives in `web/` in this repo for MVP integration; split out when it grows.
- Framework choice and the benchmark gate: `adr/ADR-011-frontend-framework.md`.

### 3.1 Client performance rules

- **Coalesce, don't render per tick.** Buffer quotes in a ring; apply the latest once per
  `requestAnimationFrame`. A 50k/s feed still renders at ≤ 60 Hz.
- **Keep hot data out of reactive state.** Charts and price cells are updated imperatively; React
  state is for UI structure, not every tick.
- **Virtualize** market watch and order tables; render only visible rows.
- **Canvas/WebGL charts**, never SVG/DOM per data point.
- **Cache formatting:** precompute decimal strings per symbol scale; avoid `Intl` per tick.
- **Parse off the main thread** where useful (Worker) and use binary WS frames (Phase 2).
- Measure p99 frame time, long tasks, memory, and TTI on mid-range hardware, not vendor
  benchmarks.

## 4. Mobile

- **PWA first.** One codebase, instant updates, no store review.
- Native only when retention/UX demands it: React Native (shared TS) or platform-native.
- Push notifications, biometric unlock, quick close/modify, account widgets.
- Never a separate trading stack; same API and error codes.

## 5. Desktop

- **Tauri 2**, not Electron: Rust backend, system webview, low memory, small installers.
- Multi-window charts, depth of market, hotkeys, auto-update, crash reporting.
- Algos do **not** run in the terminal; they run server-side (Wasm plugins) or in hosted VPS
  containers (Epic 14). The terminal is a control surface.

## 6. Open APIs and SDKs

- REST/JSON is the contract (`openapi/openapi-v1.yaml`); SDKs are generated, not hand-written,
  where possible.
- SDK targets: TypeScript/JavaScript, Python, Rust; C#/Java later for institutional.
- WebSocket binary client for streams; resume by `seq`.
- FIX 4.4 for institutional order flow; gRPC for manager/dealing.
- API keys + scopes, sandbox environment, rate-limit headers, webhooks for CRM/payments.
- Server API (Wasm) for plugins, Gateway API for LP adapters, separate from public APIs.

## 7. Ecosystem (later, deliberate)

- Developer portal: reference, guides, changelog, status, sandbox keys.
- Marketplace: strategies/indicators/copy providers, with review and revenue share.
- Demo/challenge sandbox tied to prop-firm rules.
- Certification/compatibility tests for third-party bridges and plugins.

## 8. Repository split

| Artifact | Location |
| --- | --- |
| Engine + MVP web trader | this repo (`crates/`, `web/`) |
| Public SDKs | `relia-sdk-ts`, `relia-sdk-python`, `relia-sdk-rust` (separate) |
| Desktop terminal | `relia-terminal` (separate, depends on API/SDK) |
| Mobile | separate, consumes SDK |
| Docs portal | separate site generated from `openapi/` + `docs/` |

Contract tests run the SDKs against the OpenAPI spec and a running node, so drift fails CI.

## 9. Security requirements for clients

- OAuth2-style access + refresh, device/session list, revoke-all.
- TOTP 2FA (Phase 2), biometric unlock on mobile.
- No long-lived credentials in browser storage; short TTL + refresh.
- CSP, no eval in the web bundle, dependency audit.
- TLS pinning optional for desktop; certificate validation always.

## 10. Non-goals (early)

- Native iOS/Android apps before PWA proves demand.
- A full charting/indicators engine from scratch.
- Running EAs/algorithms inside the terminal.
- MT5 terminal compatibility (ADR-010).

## 11. Milestones

| Milestone | Exit |
| --- | --- |
| Web trader MVP (Bit 10) | deposit → order → position → equity in a browser |
| Public API v1 | OpenAPI published, TS/Python SDKs pass contract tests |
| Mobile PWA (Phase 2) | installable, push, biometrics, reconnect |
| Desktop (Phase 3) | Tauri app with charts/DOM, auto-update |
| Ecosystem (3–4) | plugin/strategy marketplace + certified bridges |
