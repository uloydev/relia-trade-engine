# Accessibility annotations

Penpot board: `annotations.accessibility` on `40 Prototype` (export
`design/exports/v1/accessibility-light.png`). Applies to every v1 frame.

## 1. Desktop console (`screens.console.light`)

- Default focus: none on load. Tab order follows visual order: top bar, watchlist, ticket,
  positions, orders.
- Top bar: theme segmented control (Light / Dark, persisted under `relia.theme`) and a Sign out
  text button. No icon-only controls.
- Watchlist: selected row has `aria-selected`, `--surface-2` fill, and a 2 px accent inset at the
  inline start. Rows are 32 px visual with a 44 px hit area.
- Order ticket: Buy / Sell segmented text labels, quantity input with visible limit helper text
  linked by `aria-describedby`, and a specific submit label.
- Submit is disabled while submitting, stale, disconnected, or invalid. The reason is visible
  text next to the control, not color alone.
- Positions: each Close is a text button with accessible name "Close EURUSD position". Hit area
  is at least 44 px.
- Orders: real table semantics with captions and `scope` on headers. Rejected rows show the
  stable code as text.
- `aria-live="polite"` near the order ticket announces fill price and rejection code. Balances
  never change optimistically.
- Stale and disconnected banners use `role="status"` and stay until resolved. Inline errors use
  `role="alert"` and `aria-describedby`.
- Motion: 120 ms transitions for background, border, and opacity only. `prefers-reduced-motion:
  reduce` disables them.

## 2. Sign in (`screens.sign-in`)

- Default focus: Login input. Tab order: Login, Password, Sign in. Enter submits from either
  field.
- Invalid credentials show the AUTH_INVALID message below the card, linked by
  `aria-describedby`; form values stay.
- Expired session signs out cleanly to this screen with a `role="status"` message; no blank frame.
- Button is 44 px high with a visible text label. Error and success are never color-only.

## 3. Close dialog (`screens.dialog.close`)

- Opened only from Close. Title names the action and symbol. Body states quantity and that P/L is
  set at fill.
- Default focus: Cancel. Focus is trapped in the dialog. Escape and Cancel close it with no
  change.
- On close, focus returns to the Close trigger that opened the dialog.
- Cancel and Confirm are text buttons at least 44 px high. Confirm is not a color-only destructive
  action.
- Under the scrim the console is inert; screen readers stay inside the dialog until it closes.

## 4. Mobile 360 / 390 (`screens.mobile.360`, `screens.mobile.light`)

- Top bar, account strip, quote header, order ticket, positions, and tabs. No horizontal
  overflow.
- Tabs: Quotes, Trade, Positions, Orders. Trade is the default; `aria-selected` marks the active
  tab.
- One panel is visible at a time. The order ticket is a screen, not a modal. No hover-only
  actions.
- Touch targets: tabs, segmented Buy / Sell, inputs, positions Close, and buttons are at least
  44 px.
- Numerals stay mono and right-aligned; quantities and prices use symbol scale. Stale values
  show `--`.

## 5. States (`states.console`, `states.extended`)

- Loading: static text "Loading account." with an indeterminate bar, not a fake skeleton.
- Empty positions: "No open positions." with the ticket still usable. Empty orders: "No orders
  yet."
- Stale: "Quotes are 4s old. Trading is paused." warning token, `role="status"`, values show `--`
  and submit is disabled.
- Disconnected: "Connection lost. Reconnecting." persistent until polling succeeds; no reload.
- Rejected: stable code and plain message in the ticket area and order row. Retry keeps the form.
- Load error: inline error with request id and a Retry button.
- Submitting: "Placing order.", submit disabled, no second request, `aria-busy="true"`.
- Filled and close result: announced through `aria-live="polite"`; server response drives
  position, orders, equity, and margin updates.
- Auth invalid and expired: messages linked to the form; expired signs out cleanly.
- All status colors (buy, sell, warning, accent) also use text labels and signs.

## 6. Contrast token pairs

Measured per WCAG 2.1 relative luminance in `docs/31` section 3.

| Pair | Light | Dark |
| --- | --- | --- |
| text on bg | `#151719` on `#F6F6F4` 16.61:1 | `#E7E9EA` on `#0F1113` 15.53:1 |
| muted on bg | `#5A6068` on `#F6F6F4` 5.87:1 | `#9AA1A8` on `#0F1113` 7.24:1 |
| buy on bg | `#0B6B3A` on `#F6F6F4` 6.11:1 | `#56C596` on `#0F1113` 8.85:1 |
| sell on bg | `#A32020` on `#F6F6F4` 6.97:1 | `#F0736A` on `#0F1113` 6.64:1 |
| accent on bg | `#A33A00` on `#F6F6F4` 6.14:1 | `#E07A3F` on `#0F1113` 6.33:1 |
| on-buy | `#FFFFFF` on `#0B6B3A` 6.61:1 | `#0F1113` on `#56C596` 8.85:1 |
| on-sell | `#FFFFFF` on `#A32020` 7.54:1 | `#0F1113` on `#F0736A` 6.64:1 |
| warning on bg | `#7A4E00` on `#F6F6F4` 6.65:1 | `#E0B252` on `#0F1113` 9.60:1 |
| border-strong on surface | `#7C8288` on `#FFFFFF` 3.88:1 | `#707880` on `#16191C` 3.94:1 |

Focus ring: 2 px accent outline with 2 px offset. Never `outline: none`.

## 7. Keyboard order summary

| Frame | Default focus | Order | Escape |
| --- | --- | --- | --- |
| Sign in | Login | Login, Password, Sign in | none |
| Console | none | top bar, watchlist, ticket, positions, orders | none |
| Close dialog | Cancel | Cancel, Confirm | closes, focus returns to Close |
| Mobile | Trade tab | top bar, account strip, active panel, tabs | none |


## 8. Pending order delta (Bit 11)

- Ticket adds labelled controls for Order type, Limit price, Stop price, Time in force, and GTD
  expiry. Disabled price and expiry inputs keep visible text reasons and stay out of the tab
  order. Order type and TIF segments are text controls at least 44 px high.
- Pending rows expose type, prices, TIF or expiry, Pending or Triggered state, and text actions
  Modify and Cancel. Actions have accessible names with symbol and order id.
- Modify panel has default focus on Quantity, confirms the pending order id, and returns focus to
  the Modify trigger on close. Escape and Cancel close without changing the order.
- Cancel confirmation names the symbol, side, type, quantity, and order id. Default focus is Keep
  order. Escape closes with no change.
- Modified, cancelled, filled, rejected, expired, and triggered outcomes are announced in the
  existing polite live region. `ORDER_TOO_CLOSE`, `ORDER_FROZEN`, `ORDER_NOT_CANCELLABLE`,
  `NO_MONEY`, and `VOLUME_STEP` errors remain text codes plus plain messages, never color-only.
- Both themes use the same semantic token pairs recorded in section 6. No new contrast pairs.


## 9. SL/TP and partial close delta (Bit 12)

- Stop loss and Take profit inputs are labelled, optional, side-aware text fields with plain error
  text and no color-only indicators. Errors remain associated with `aria-describedby`.
- Positions stop loss and take profit cells use data labels on mobile cards and `--` when
  unprotected. The Close dialog adds a labelled Quantity to close input with default focus
  behaviour unchanged and explicit over-quantity and empty errors.
- Active protective rows keep Modify hidden, expose Cancel, and Cancel confirmation names the
  active order and OCO consequence. Result messages announce `Position reduced.` or
  `Position closed.` in the polite live region.
- Both themes reuse the existing semantic token palette; no new contrast pairs.
