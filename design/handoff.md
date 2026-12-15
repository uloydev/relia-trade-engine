# G5 handoff package

Bit 10A design handoff for the Relia web trader MVP. Implements `docs/30` scope, `docs/31` visual
contract, and `docs/32` process gates G1 to G5.

## 1. Penpot source of truth

- Stack: `infra/penpot/docker-compose.yaml`, project `penpot`, Penpot 2.20.0.
- URL: `http://localhost:9010`. Local account `admin@relia.local`; password is in
  `/home/engineer/.penpot-local-credentials` (mode 600, outside the repo).
- Team `Relia`, project `Web Trader`, file `Relia Web Trader v1`
  (file id `537f2cf9-3396-804f-8009-1888e0a73400`).
- Active token sets in the delivered state: `core`, `theme-light`, `component`. Toggle
  `theme-light` and `theme-dark` to review both themes.

| Page | Contents |
| --- | --- |
| `00 Tokens` | `core`, `theme-light`, `theme-dark`, `component` token sets |
| `01 Components` | `components.sheet` (8 core controls) and `components.states` (panels, banners, dialog, table row, disabled and focus) |
| `10 Screens` | `screens.console.light` (1440), `screens.sign-in` (1440), `screens.dialog.close` (1440), `screens.pending-delta.light` (1440), `screens.pending-delta.dark` (1440), `screens.sltp-delta.light` (1440), `screens.sltp-delta.dark` (1440) |
| `20 Mobile` | `screens.mobile.light` (390), `screens.mobile.360` (360), `responsive.breakpoints` (1024 and 768 redlines) |
| `30 States` | `states.console` (stale, disconnected, rejected, empty, loading, load error), `states.extended` (submitting, invalid quantity, filled, close result, invalid credentials, expired session) |
| `40 Prototype` | `prototype.index`, `annotations.accessibility` |

## 2. Exported images

All exports live in `design/exports/v1/`.

| File | Frame |
| --- | --- |
| `console-light.png`, `console-dark.png` | `screens.console.light` |
| `sign-in-light.png`, `sign-in-dark.png` | `screens.sign-in` |
| `dialog-close-light.png`, `dialog-close-dark.png` | `screens.dialog.close` |
| `mobile-light.png`, `mobile-dark.png` | `screens.mobile.light` (390) |
| `mobile-360-light.png`, `mobile-360-dark.png` | `screens.mobile.360` |
| `states-light.png`, `states-dark.png` | `states.console` |
| `states-extended-light.png`, `states-extended-dark.png` | `states.extended` |
| `components-light.png`, `components-dark.png` | `components.sheet` |
| `components-states-light.png`, `components-states-dark.png` | `components.states` |
| `responsive-breakpoints-light.png`, `responsive-breakpoints-dark.png` | `responsive.breakpoints` |
| `prototype-index-light.png` | `prototype.index` |
| `accessibility-light.png` | `annotations.accessibility` |
| `pending-delta-light.png`, `pending-delta-dark.png` | `screens.pending-delta.light`, `screens.pending-delta.dark` (Bit 11 delta) |
| `sltp-delta-light.png`, `sltp-delta-dark.png` | `screens.sltp-delta.light`, `screens.sltp-delta.dark` (Bit 12 delta) |

## 3. Token map to CSS variables

### 3.1 Core tokens (`core`)

| Penpot token | Value | CSS variable |
| --- | --- | --- |
| `space.4` | 4 | `--space-4` |
| `space.8` | 8 | `--space-8` |
| `space.12` | 12 | `--space-12` |
| `space.16` | 16 | `--space-16` |
| `space.24` | 24 | `--space-24` |
| `space.32` | 32 | `--space-32` |
| `radius.0` | 0 | `--radius-0` |
| `radius.2` | 2 | `--radius-2` |
| `radius.4` | 4 | `--radius-4` |
| `radius.6` | 6 | `--radius-6` |
| `border.1` | 1 | `--border-1` |
| `font.family.sans` | IBM Plex Sans | `--font-sans` |
| `font.family.mono` | IBM Plex Mono | `--font-mono` |
| `font.size.9` to `font.size.20` | 9, 10, 11, 12, 13, 14, 16, 20 | `--font-size-9` to `--font-size-20` |
| `font.weight.400`, `font.weight.600` | 400, 600 | `--font-weight-400`, `--font-weight-600` |

Penpot's IBM Plex Sans exposes 400 and 600 in this stack; labels and numerals use 600 where
`docs/31` lists 500. Sizes, line rules, and uppercase rules follow `docs/31` section 2.

### 3.2 Semantic color tokens (`theme-light`, `theme-dark`)

| Penpot token | CSS variable | Light | Dark |
| --- | --- | --- | --- |
| `color.bg` | `--bg` | `#F6F6F4` | `#0F1113` |
| `color.surface` | `--surface` | `#FFFFFF` | `#16191C` |
| `color.surface-2` | `--surface-2` | `#EFEFEC` | `#1D2125` |
| `color.border` | `--border` | `#D8D8D2` | `#2B3136` |
| `color.border-strong` | `--border-strong` | `#7C8288` | `#707880` |
| `color.text` | `--text` | `#151719` | `#E7E9EA` |
| `color.muted` | `--muted` | `#5A6068` | `#9AA1A8` |
| `color.accent` | `--accent` | `#A33A00` | `#E07A3F` |
| `color.on-accent` | `--on-accent` | `#FFFFFF` | `#0F1113` |
| `color.buy` | `--buy` | `#0B6B3A` | `#56C596` |
| `color.on-buy` | `--on-buy` | `#FFFFFF` | `#0F1113` |
| `color.sell` | `--sell` | `#A32020` | `#F0736A` |
| `color.on-sell` | `--on-sell` | `#FFFFFF` | `#0F1113` |
| `color.warning` | `--warning` | `#7A4E00` | `#E0B252` |

Exact CSS blocks and measured contrast ratios are in `docs/31` sections 3 and 10, and in
`design/accessibility.md`.

### 3.3 Component tokens (`component`)

| Penpot token | Maps to | Use |
| --- | --- | --- |
| `color.button.primary.bg` | `{color.buy}` | primary action fill |
| `color.button.primary.text` | `{color.on-buy}` | primary action label |
| `color.button.secondary.border` | `{color.border-strong}` | secondary action outline |
| `color.input.bg` | `{color.surface-2}` | input fields |
| `color.input.border` | `{color.border-strong}` | input outline |
| `color.panel.bg` | `{color.surface}` | panels and tables |
| `color.panel.border` | `{color.border}` | panel hairline |
| `radius.button.sm` | `{radius.4}` | button radius |
| `space.panel.padding` | `{space.16}` | panel padding |

## 4. Spacing and grid

- Spacing unit: 8 px. Tokens: 4, 8, 12, 16, 24, 32.
- 1440 desktop: 48 px top bar, 280 px watchlist, fluid center, 304 px order ticket; panels change
  size by content only.
- 1024 desktop: 48 px top bar, 240 px watchlist, fluid center, 320 px ticket.
- 768: single column; 48 px top bar, 44 px account strip, 80 px quote header, order ticket below
  the quote header, positions, orders. Tabs replace columns below 768 px.
- 360 and 390: top bar, account strip, quote header, order ticket, positions, four tabs (Quotes,
  Trade, Positions, Orders). One panel at a time; ticket is a screen, not a modal.
- Desktop table rows: 32 px visual height with 44 px hit areas through padding.
- Controls and touch targets: at least 44 px. Focus ring: 2 px accent outline with 2 px offset.
- Panel hairline: 1 px `color.border`; interactive control outlines use `color.border-strong`.

## 5. Components and states

| Component | States shown | Notes |
| --- | --- | --- |
| `button.primary` | default, focus, disabled | labels are specific, no icon-only actions |
| `button.primary.focus` | focus | 2 px accent ring, 2 px offset |
| `button.primary.disabled` | disabled | disabled with visible reason text in context |
| `button.secondary` | default | Cancel and secondary actions |
| `button.submit` | default | sign-in submit |
| `button.sell` | default | sell action and destructive confirm |
| `form.input.text` | default | quantity and auth inputs; helper text and aria-describedby |
| `segmented.buy-sell` | selected Buy, unselected Sell | text labels, not icon-only |
| `badge.status` | connected | connection state text plus dot |
| `panel.panel` | default | hairline border, 16 px padding |
| `table.row.position` | default | symbol, side, quantity, entry, P/L, Close |
| `banner.stale` | warning | role=status text |
| `banner.disconnected` | error | persistent until polling succeeds |
| `dialog.confirm` | default | close position confirmation |

Component source lives on `01 Components`. Screen frames are token-bound layouts at v1 density;
implementation composes the shared components above and does not add local visual styles.

## 6. Copy

`design/copy.md` maps every visible string to error codes from `docs/27`. Added for the extended
states:

| Key | Text |
| --- | --- |
| `order_filled` | Order filled: {qty} {symbol} at {price}. |
| `close_result` | Position closed. Realized P/L {pl}. |
| `auth_invalid` | Login or password is incorrect. Code AUTH_INVALID. |

## 7. Acceptance mapping (A1 to A9)

| Criterion | Design evidence | Implementation check |
| --- | --- | --- |
| A1 Auth | `screens.sign-in`, `state.auth-invalid`, `state.auth-expired`; sign out and submit links in prototype | Login, AUTH_INVALID, AUTH_EXPIRED, logout clears cache |
| A2 Load | `state.loading`, `state.load-error`, `state.empty`; Retry and request id annotations | Loading text, empty copy, inline error plus Retry |
| A3 Quotes | Quote header, `state.stale`, `state.disconnected`; stale values `--` | 1 s polling, 3 s threshold, banners, disable submit |
| A4 Order | Ticket in `screens.console.light`, `screens.mobile.360`; `state.submitting`, `state.invalid-quantity`, `state.filled`, `state.rejected`; codes in copy deck | Enforce min/max/step, idempotency, server-driven updates |
| A5 Close | `screens.dialog.close` overlay, `state.close-result`, Close/Cancel/Confirm links | Confirmation, conflict refresh, deal recorded, Escape returns focus |
| A6 Theme | `theme-light` and `theme-dark` sets; light and dark exports for all key screens and states | Toggle persists under `relia.theme`, AA verified in both themes |
| A7 Responsive and keyboard | 1440, 1024 and 768 redlines, 360 and 390 frames; accessibility annotations | No overflow at 360/768/1024/1440, 44 px targets, Tab/Enter/Escape |
| A8 Content and trust | Seeded values only, no charts, copy deck, anti-slop report PASS | No fabricated data, no em dash/emoji, seed values match API |
| A9 Quality gates | Design complete; engineering owns build budgets and Playwright suite | Zero console errors, 250 KB gzip budget, 50 ms frame budget, smoke coverage |

## 8. Accessibility and anti-slop

- `design/accessibility.md` and Penpot `annotations.accessibility`: per-frame focus order,
  aria-live regions, accessible names, 44 px targets, reduced motion, contrast pairs.
- `design/anti-slop-report.md`: PASS on every checklist item.
- `design/flows.md`: G1 flows and screen inventory mapping.
- `design/review-gates.md`: G1 to G5 evidence and sign-off.

## 9. Open questions

None. Changes after this handoff go through a change request and a new review, per `docs/32`
section 13.


## 10. Bit 11 pending orders design delta

Reviewed in Penpot on `10 Screens` and exported as `design/exports/v1/pending-delta-light.png`
and `design/exports/v1/pending-delta-dark.png`.

- Order ticket adds order type (Market, Limit, Stop, Stop limit), limit price, stop price, time in
  force (GTC, Day, GTD), GTD expiry, reference price, and the pending margin note. Disabled fields
  stay visible with text reasons.
- Orders table adds type, limit and stop prices, TIF and expiry, Pending and Triggered states, and
  Modify and Cancel text actions on pending rows.
- Modify panel reuses the ticket field layout and confirms the pending order id. Triggered Stop
  limit orders keep the stop price; limit price, quantity, TIF and expiry may change.
- Confirmation and error states name the cancel action, modified and cancelled confirmations, and
  stable codes `NO_MONEY`, `ORDER_TOO_CLOSE`, `ORDER_FROZEN`, `ORDER_NOT_CANCELLABLE`,
  `VOLUME_STEP`, and `INVALID_ARGUMENT`.
- Light and dark boards use the same token palette and 44 px controls. Copy additions are in
  `design/copy.md`; accessibility notes are in `design/accessibility.md`.
