# 09 — Edge, Wire Protocol & Clients

## 1. Edge / Access Servers (Phase 2, Epic 15)

- Stateless or session-affine nodes in front of the core; hide the Trade Server IP.
- Responsibilities: TLS termination, auth handshake, rate limiting, DDoS absorption, recent
  bar/tick cache, client protocol translation, reconnect handling.
- A client may resume a session on another edge after failover (session state is replicated or
  re-establishable from a token + seq).

## 2. Wire protocol

- **Stateful binary**, versioned, message-framed: `[len][type][flags][payload][crc]`.
- **Delta-compressed tick streaming:** snapshot then deltas; client acks last-applied seq;
  server resends on gap.
- **Session multiplexing:** quotes, orders, account updates, heartbeats share one connection with
  independent logical streams.
- **End-to-end encryption:** TLS in transit; optional app-layer encryption for sensitive fields.
- **Resume:** client reconnects with `(session_id, last_seq)`; server replays from cache or
  signals resnapshot.

## 3. Bandwidth budget

- Target "< 15 KB/s per client" is only meaningful with a defined subscription set. We define it
  per profile:
  - Market watch (N symbols, top-of-book): delta-compressed, coalesced to ~1–4 Hz per symbol.
  - 1 active chart (1m bars): snapshot + closed-bar deltas.
- Budget is measured against a named profile in the benchmark doc; not asserted abstractly.

## 4. Clients

| Client | Phase | Notes |
| --- | --- | --- |
| Thin web trader | MVP (Bit 10) | order ticket, positions, equity/margin, quotes |
| Desktop terminal | later | full charting, EAs, DOM |
| Mobile | later | account monitor, close/modify |
| MT5 terminal | **not supported** | proprietary protocol; bridge via a licensed MT5 server only (ADR-010) |

The web trader is deliberately small: it exists to prove the vertical slice end-to-end, not to
compete with MT5's terminal on day one.

## 5. Auto-routing / failover

- Client resolves a list of edges (from a bootstrap endpoint), tries in order, migrates session
  on failure without dropping open orders (orders live in the engine, not the connection).
- Edge health is published; clients back off and rebalance.

## 6. Protocol versioning

- Protocol version negotiated at handshake; server supports the last K versions.
- Unknown message types are ignored-with-log, never fatal.
- Breaking changes require a new major and a client rollout gate.

## 7. Security at the edge

- Per-IP and per-session rate limits, connection caps, SYN/DoS protection upstream.
- Auth failures rate-limited and logged; credential stuffing detection.
- No direct database or engine exposure from the internet.

Bit 18 implements the HTTP access subset. Set `RELIA_TLS_CERT` and `RELIA_TLS_KEY` together
for PEM-based HTTPS. `RELIA_RATE_LIMIT_RPS` and `RELIA_RATE_LIMIT_BURST` set the per-peer
request budget. `RELIA_BAR_CACHE_MS` controls the bounded closed-bar cache; use it only for
session-independent data. IP masking is on by default (`RELIA_MASK_CLIENT_IPS`).

The limiter uses the connected socket address and ignores forwarded headers. Behind a proxy,
enforce end-client limits at that trusted proxy. Keep the engine listener private; upstream
connection limits and DDoS protection remain deployment responsibilities.
