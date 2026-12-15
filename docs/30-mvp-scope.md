# 30. MVP Scope Contract

The MVP is a working trading console for one demo account, not a marketing site and not a full
terminal. If a feature is not listed as in scope, it is out of scope for Bit 10.

## 1. Definition

A logged-in user can see one account, watch quotes, place a market order, see the position and
equity change, close the position, and understand every failure state. It runs against the real
API and the real engine, with seeded demo data. It is usable with a keyboard, on a phone, and in
both themes.

## 2. In scope

| Area | Included |
| --- | --- |
| Auth | Login with demo credentials, logout, session expiry handling |
| Account | Balance, credit, equity, used margin, free margin, margin level, status |
| Quotes | Watchlist of seeded symbols, bid/ask, change, staleness indicator, 1s polling |
| Order ticket | Symbol, side, quantity, min/max/step hints, estimated margin, submit, disabled states |
| Orders | Market buy/sell only; recent orders with state and reject reason |
| Positions | Open netting positions, close action with confirmation |
| Feedback | Fill confirmation, rejection with code, inline error, retry |
| States | Loading, empty, error, stale quotes, disconnected, submitting |
| Theme | Light and dark, toggle persisted, both pass contrast |
| Layout | Responsive 360 px to 1440 px, no horizontal overflow, 44 px touch targets |
| Access | Keyboard navigation, visible focus, Escape closes dialogs, ARIA live for fills |
| Observability | Client errors and slow API calls reported with request id |

## 3. Out of scope

| Excluded | Reason |
| --- | --- |
| Signup, KYC, password reset | Control-plane work, later |
| Deposit and withdrawal UI | Admin API only in MVP |
| Charts and indicators | Needs the bars API (Bit 15); a fake chart is worse than none |
| Pending orders, SL/TP, modify | Bits 11 and 12 |
| WebSocket streaming | Phase 2; MVP polls every 1s |
| Native mobile and desktop apps | PWA covers mobile first |
| Copy-trading, payments, VPS | Separate programs |
| Admin, dealer, CRM screens | Phase 3 |
| Multi-account and multi-tenant UI | One demo account |
| Market depth, news, notifications | Later |
| Public landing page, pricing, testimonials | Not a product surface |
| Localization | English only |

## 4. Primary flow

1. Open the app, sign in with the demo credentials.
2. Console loads the account, watchlist, positions, and recent orders.
3. Select a symbol in the watchlist.
4. Enter quantity, review estimated margin, press Buy or Sell.
5. Order submits, shows pending, then filled at a price.
6. Position appears or changes; account equity and margin update; the order appears in history.
7. Close the position, confirm, see it closed and the realized P/L recorded.
8. Any failure shows a code, a plain message, and a next action.

## 5. Acceptance criteria

### A1. Auth
- Wrong credentials return `AUTH_INVALID` and a readable message.
- Expired token returns `AUTH_EXPIRED`, the app signs out cleanly, no blank screen.
- Logout clears the session and cached account data.

### A2. Load
- Initial load shows a loading state, then data; no layout jump larger than 8 px.
- Empty positions show "No open positions" with the order ticket still usable.
- API failure shows an inline error with a Retry control and request id.

### A3. Quotes
- Quotes refresh every 1s; the last update time is visible.
- Older than 3s: values render as `--`, a stale banner appears, and submit is disabled.
- Disconnected: a persistent banner appears; reconnect resumes polling without a reload.

### A4. Order
- Quantity enforces min, max, and step from the symbol spec before submit.
- Buy shows the ask, Sell shows the bid, spread is visible.
- Estimated margin is computed from the current price and leverage, labeled as an estimate.
- Submit sends one request with an `Idempotency-Key`; double click cannot send twice.
- Success shows the fill price and updates position, orders, equity, and margin.
- `NO_MONEY`, `MARKET_CLOSED`, `SYMBOL_STALE`, `RATE_LIMITED`, and `INTERNAL` each show the
  correct message and preserve the form.
- The order state shown matches the server response; no optimistic balance changes.

### A5. Close
- Close opens a confirmation dialog with symbol and quantity.
- Confirm sends `ClosePosition`; success removes the position and records the deal.
- Cancel closes the dialog and changes nothing.
- Closing an already closed position shows a conflict message and refreshes state.

### A6. Theme
- Toggle switches light and dark; the choice persists across reloads.
- Both themes meet WCAG AA for text and controls.
- Tables, focus rings, banners, dialogs, and disabled states are verified in both themes.

### A7. Responsive and keyboard
- 360, 768, 1024, and 1440 px: no horizontal overflow, no clipped text, no overlapping panels.
- Touch targets are at least 44 px.
- Tab order follows visual order; Enter submits; Escape closes dialogs; focus is always visible.
- All numeric columns stay aligned and readable at every breakpoint.

### A8. Content and trust
- No fabricated statistics, testimonials, user counts, or performance claims.
- No emojis, no em dashes, no marketing buzzwords.
- Every number comes from the API or a documented seed.

### A9. Quality gates
- Production build runs with zero console errors.
- Client bundle budget: 250 KB gzip for the initial route, excluding fonts.
- No blocking work over 50 ms during quote updates at 1s polling.
- Playwright smoke covers login, order, close, reject, stale, theme, and mobile viewport.

## 6. API dependencies

MVP needs these endpoints, which are part of the v1 contract:

| Need | Endpoint |
| --- | --- |
| Session | `POST /v1/auth/login` |
| Account | `GET /v1/accounts/{accountId}` |
| Positions | `GET /v1/accounts/{accountId}/positions` |
| Close | `POST /v1/accounts/{accountId}/positions/{symbol}/close` |
| Orders | `GET /v1/accounts/{accountId}/orders` |
| Place order | `POST /v1/orders` |
| Quotes | `GET /v1/quotes?symbols=...` |
| Symbols | `GET /v1/symbols` |

## 7. Demo seed

- One tenant, one account, USD, balance 100,000.00, leverage 100.
- Symbols: EURUSD, GBPUSD, USDJPY, XAUUSD, US500, BTCUSD.
- Quotes come from the synthetic feed with a fixed seed; they are clearly demo data.
- Credentials live in a local seed file and are documented; no secrets in the repo.

## 8. Non-functional budgets

| Item | Budget |
| --- | --- |
| First contentful paint | < 1.5 s on broadband |
| Interaction to next paint | < 200 ms |
| Quote render | one update per frame, max 60 Hz |
| Initial JS | < 250 KB gzip |
| Console errors | 0 |
| Contrast | AA in both themes |

## 9. Definition of done

All acceptance criteria pass in a browser, in both themes, at 360 px and 1440 px, with keyboard
only, against a running node. The Playwright suite is green. The design review checklist in
`31-design-system.md` is attached with evidence.

## 10. Explicit exclusions to prevent scope creep

No landing page. No signup funnel. No onboarding tour. No charts. No news feed. No social proof.
No settings beyond the theme toggle. No admin screens. No placeholder buttons. If a control does
nothing, it is removed.
