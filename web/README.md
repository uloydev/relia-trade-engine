# Relia Web Trader (Bit 10)

Thin web client for the MVP from `design/handoff.md` and `docs/30-mvp-scope.md`.
React 19 + TypeScript + Vite. No charts, no landing page, no UI kit.

## Run locally

The node needs a built binary and a local demo seed file. The seed file is created on first start
under `.relia/demo-seed.json` (gitignored, mode 600). The password is never committed.

```sh
cargo build -p relia-node
RELIA_DEMO_EMAIL=trader@relia.local \
RELIA_DEMO_PASSWORD=relia-demo-pass \
RELIA_DATA_DIR=.relia \
./target/debug/relia-node

cd web
npm install
npm run dev
```

Open `http://127.0.0.1:5173`. Vite proxies `/v1`, `/healthz`, `/readyz`, and `/metrics` to
`http://127.0.0.1:8080`.

Without `RELIA_DEMO_PASSWORD`, the node generates a password and writes the same local seed file;
read the file to sign in. The default e-mail is `trader@relia.local` unless `RELIA_DEMO_EMAIL` is
set.

## Checks

```sh
npm run build      # typecheck + production bundle
npm run test:smoke # Playwright: login, order, close, reject, stale, theme, mobile 390
```

`playwright.config.ts` starts the node (`scripts/start-smoke-node.sh`, fresh `.relia-smoke`)
and Vite if they are not already running. The smoke suite expects Chromium from Playwright.

Build size from `npm run build`: about 77 KB gzip JavaScript and 3 KB gzip CSS for the initial
route, within the 250 KB budget.

## What is covered

- Session login, logout, AUTH_INVALID copy, expired-token sign-out, expired-token handling in
  polling.
- Account summary: balance, equity, used margin, free margin, margin level, status.
- Watchlist of six seeded symbols with bid, ask, change, and 1 s polling.
- Quote header, order ticket with side, quantity client validation, estimated margin in BigInt
  minor units, submit disabled for stale/disconnected/inactive account.
- Positions with Close dialog (Cancel, Escape, Confirm, focus return) and realized P/L notice.
- Orders history with state and reject code or close P/L.
- Read-only challenge summary panel: phase, profit progress against target, daily loss and max
  drawdown limits, trading days, status, violated rules, and reason. Shows "No active challenge."
  when the account has none.
- States: loading, empty, inline load error with Retry and request id, stale banner with `--`
  values, disconnected banner and automatic reconnect, submitting, filled, rejected.
- Light and dark themes stored under `relia.theme`; 360 px to 1440 px layouts; 44 px targets;
  keyboard order and visible focus; `aria-live` for fills and close results.
- No em dashes, emojis, gradients, fake charts, dead controls, or invented data.

## Local data reset after openraft migration

`relia-node` now writes commands through a single-voter openraft log. A `.relia` directory created
by the earlier direct WAL loop is rejected at startup with a legacy WAL error instead of being
silently mixed with openraft metadata. Delete the local data directory (`rm -rf .relia`, or the
configured `RELIA_DATA_DIR`) and restart the node to create a fresh demo log. The seed account is
recreated automatically; do not delete production data.

Copy comes from `design/copy.md`; tokens match `docs/31-design-system.md`; states match
`design/flows.md` and `design/accessibility.md`.
