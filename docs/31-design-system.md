# 31. Web Trader Design System

Applies to the MVP web trader (`docs/30`). Both themes ship now. Dense, quiet, data first.

## 0. Design read

Reading this as: an authenticated trading console for active retail and prop-firm traders, in a
restrained industrial data-console language, dial ENERGY 1 / RHYTHM 1 / MOTION 1.

- **ENERGY 1:** the data is the loudest thing on screen. No hero, no marketing, no decoration.
- **RHYTHM 1:** one predictable grid. Panels change size by content, not by decorative variation.
- **MOTION 1:** hover, focus, and 120 ms state transitions only. No entrance animation.

**Identity motif:** the quiet ledger. Hairline rules, right-aligned tabular numerals, and a single
oxide accent used only for focus, selection, and links. If the wordmark were swapped, the terminal
would still read as this product because of the density and numeric treatment, not a logo.

## 1. Decisions and reasons

| Decision | Reason |
| --- | --- |
| Dense rows, 32 px desktop | Traders scan many symbols; density is the feature |
| Both themes at launch | Long sessions, bright and dark rooms; a half-working toggle is a defect |
| IBM Plex Sans and Mono | Engineered neutrality, excellent numerals, open license, not the default AI stack |
| Oxide accent | Distinguishes focus and selection without competing with green/red semantics |
| Hairline dividers, few cards | Panels, not floating cards; hierarchy from rules and spacing |
| Numeric right alignment | Comparison down a column is the primary reading task |
| Text labels on all controls | Icon-only trading actions cause costly mistakes |
| No charts in MVP | No bars API yet; a fake chart is worse than no chart |
| Polling at 1 s | No WebSocket in MVP; still proves live data and staleness handling |

## 2. Typography

| Role | Family | Size / line | Weight | Notes |
| --- | --- | --- | --- | --- |
| UI text | IBM Plex Sans | 13 / 18 | 400, 600 | Sentence case |
| Labels | IBM Plex Sans | 11 / 14 | 600 | Uppercase only for column headers |
| Numerals | IBM Plex Mono | 13 / 18 | 600 | `font-variant-numeric: tabular-nums` |
| Symbol title | IBM Plex Sans | 20 / 26 | 600 | No monospace headings |
| Page title | IBM Plex Sans | 16 / 22 | 600 | Only one per screen |

Rules:
- Prices, quantities, money, percentages, and timestamps use the mono face.
- Never use letter-spacing on body text. Column headers may use 0.04em.
- No monospace headings, no all-caps sentences.
- Fonts are self-hosted, subset to Latin and digits; fallback is `system-ui` / `ui-monospace`.

## 3. Color tokens

Measured with WCAG 2.1 relative luminance. Text and controls meet AA.

### Light

| Token | Hex | Use | Contrast |
| --- | --- | --- | --- |
| `--bg` | `#F6F6F4` | app background | |
| `--surface` | `#FFFFFF` | panels, tables | text 17.97:1 |
| `--surface-2` | `#EFEFEC` | selected row, inputs | |
| `--border` | `#D8D8D2` | dividers, non-text | decorative only |
| `--border-strong` | `#7C8288` | input and control outlines | 3.88:1 on surface |
| `--text` | `#151719` | primary text | 16.61:1 on bg |
| `--muted` | `#5A6068` | secondary text | 5.87:1 on bg |
| `--accent` | `#A33A00` | focus, selection, links | 6.14:1 on bg |
| `--on-accent` | `#FFFFFF` | text on accent | 6.64:1 |
| `--buy` | `#0B6B3A` | buy, positive P/L | 6.11:1 on bg |
| `--on-buy` | `#FFFFFF` | text on buy | 6.61:1 |
| `--sell` | `#A32020` | sell, negative P/L | 6.97:1 on bg |
| `--on-sell` | `#FFFFFF` | text on sell | 7.54:1 |
| `--warning` | `#7A4E00` | stale, caution | 6.65:1 on bg |

### Dark

| Token | Hex | Use | Contrast |
| --- | --- | --- | --- |
| `--bg` | `#0F1113` | app background | |
| `--surface` | `#16191C` | panels, tables | text 14.49:1 |
| `--surface-2` | `#1D2125` | selected row, inputs | |
| `--border` | `#2B3136` | dividers, non-text | decorative only |
| `--border-strong` | `#707880` | input and control outlines | 3.94:1 on surface |
| `--text` | `#E7E9EA` | primary text | 15.53:1 on bg |
| `--muted` | `#9AA1A8` | secondary text | 7.24:1 on bg |
| `--accent` | `#E07A3F` | focus, selection, links | 6.33:1 on bg |
| `--on-accent` | `#0F1113` | text on accent | 6.33:1 |
| `--buy` | `#56C596` | buy, positive P/L | 8.85:1 on bg |
| `--on-buy` | `#0F1113` | text on buy | 8.85:1 |
| `--sell` | `#F0736A` | sell, negative P/L | 6.64:1 on bg |
| `--on-sell` | `#0F1113` | text on sell | 6.64:1 |
| `--warning` | `#E0B252` | stale, caution | 9.60:1 on bg |

Rules:
- Accent is for focus, selected row, active tab, and links only. It is not a button color.
- Buy and sell never rely on color alone: the label and the signed value carry the meaning.
- No gradients, glows, glass, noise, or background grids.
- Borders are 1 px. `--border` is decorative; interactive controls use `--border-strong`.

```css
:root[data-theme="light"] {
  --bg: #F6F6F4; --surface: #FFFFFF; --surface-2: #EFEFEC;
  --border: #D8D8D2; --border-strong: #7C8288;
  --text: #151719; --muted: #5A6068;
  --accent: #A33A00; --on-accent: #FFFFFF;
  --buy: #0B6B3A; --on-buy: #FFFFFF;
  --sell: #A32020; --on-sell: #FFFFFF;
  --warning: #7A4E00;
}
:root[data-theme="dark"] {
  --bg: #0F1113; --surface: #16191C; --surface-2: #1D2125;
  --border: #2B3136; --border-strong: #707880;
  --text: #E7E9EA; --muted: #9AA1A8;
  --accent: #E07A3F; --on-accent: #0F1113;
  --buy: #56C596; --on-buy: #0F1113;
  --sell: #F0736A; --on-sell: #0F1113;
  --warning: #E0B252;
}
```

## 4. Layout

Desktop grid: 48 px top bar, 240 px watchlist, fluid center, 320 px order and position detail.
Tables span the center. No card grid.

```
+--------------------------------------------------------------------------+
| RELIA   DEMO-10042   USD 100,000.00   [Light|Dark]   Connected            |
+----------------+-----------------------------------------+---------------+
| WATCHLIST      | EURUSD  1.08421 / 1.08433   spread 1.2  | ORDER TICKET  |
| EURUSD  1.08421|-----------------------------------------| Side [Buy][Sell]
| GBPUSD  1.26310| POSITIONS                               | Qty  [0.10]   |
| USDJPY  151.204| EURUSD  Buy  0.10  @1.08421   +12.40    | Margin  108.42|
| XAUUSD  2321.4 | GBPUSD  Sell 0.05  @1.26310    -3.10    | [Buy EURUSD]  |
| US500   5210.3 |                                         |               |
| BTCUSD  67310  |                                         |               |
+----------------+-----------------------------------------+---------------+
| ORDERS                                                                    |
| 14:32:08  EURUSD  Buy  0.10  @1.08421  Filled                            |
| 14:30:55  XAUUSD  Sell 0.02  @2321.4   Rejected  MARKET_CLOSED           |
+--------------------------------------------------------------------------+
```

Mobile (360 px): top bar, account strip, four tabs: Quotes, Trade, Positions, Orders. One panel
visible at a time. The order ticket is one screen, not a modal. No horizontal scrolling.

Breakpoints: 360, 768, 1024, 1440. At 768 the order ticket moves below the quote header; below 768
the tabs replace the columns.

## 5. Components

### Top bar
- 48 px, sticky. Text wordmark `RELIA` until a real logo is supplied; the marker `[LOGO]` is
  acceptable in a draft, never a generated logo.
- Account id, currency balance, connection state, theme segmented control.
- No navigation links to pages that do not exist.

### Account summary
- One row, five labeled values: Balance, Equity, Used margin, Free margin, Margin level.
- Hairline separators, no cards, no icons, no sparklines.
- Values right-aligned in mono; margin level shows `--` when used margin is zero.

### Watchlist
- Table with symbol, bid, ask, change. Sticky header. 32 px rows.
- Selected row uses `--surface-2` plus a 2 px accent inset at the inline start, and `aria-selected`.
- Sortable columns are out of scope; do not render fake sort arrows.

### Quote header
- Symbol, bid and ask in 20 px mono, spread in ticks, change with explicit sign.
- Last update timestamp. Stale state replaces values with `--` and shows a banner.

### Order ticket
- Side segmented control with text labels Buy and Sell.
- Quantity input with step, min, and max from the symbol spec; helper text shows the limits.
- Estimated margin is labeled "Estimated margin" and updates from the current price.
- Submit label is specific: "Buy 0.10 EURUSD" or "Sell 0.10 EURUSD".
- Disabled while submitting, stale, disconnected, or invalid; the reason is visible.
- No confirmation dialog for market orders; the button label and quantity are the confirmation.

### Positions
- Columns: Symbol, Side, Quantity, Entry, Unrealized P/L, Close.
- P/L shows sign and color; the sign is text, not color alone.
- Close is a text button; it opens a confirmation dialog. No icon-only destructive control.

### Orders
- Columns: Time, Symbol, Side, Quantity, Fill price, State, Reason.
- Rejected rows show the stable code and a plain message. No invented statuses.
- Empty state: "No orders yet."

### Banners and errors
- Stale: warning color, `role="status"`, text "Quotes are 4s old. Trading is paused."
- Disconnected: "Connection lost. Reconnecting." Persistent until polling succeeds.
- Inline form error: text below the field, linked with `aria-describedby`.
- No toast stack; state lives where the action happened.

### Dialog
- Used only for closing a position.
- Title names the action and symbol. Body states quantity and that P/L is set at fill.
- Escape and Cancel close it; focus returns to the trigger.

### Theme control
- Segmented Light and Dark with text labels. Persists in `localStorage` under `relia.theme`.
- Honors `prefers-color-scheme` on first visit, then the user choice wins.

## 6. Data formatting

| Value | Format | Example |
| --- | --- | --- |
| Price | symbol `price_scale`, mono, right | `1.08421` |
| Quantity | symbol `qty_scale` | `0.10` |
| Money | account scale, grouping | `100,000.00` |
| Change | sign plus percent | `+0.12%` |
| P/L | sign, color, mono | `+12.40` |
| Time | 24h local with seconds | `14:32:08` |
| Stale value | two hyphens | `--` |

- Precompute formatted strings per symbol scale; do not call `Intl` per tick.
- Do not show more precision than the instrument supports.
- Unknown or stale values are `--`, never zero and never a guessed number.

## 7. Interaction and keyboard

- Tab order follows visual order: top bar, watchlist, ticket, positions, orders.
- Enter submits the focused form; Space activates buttons and toggles.
- Escape closes the dialog and returns focus.
- Focus ring: 2 px `--accent` outline with 2 px offset. Never `outline: none`.
- All controls have a text label or an accessible name. Icon-only controls are not allowed.
- Touch targets are at least 44 px; desktop visuals may be 32 px with padding to 44 px.
- No hover-only actions. Row actions are always visible and keyboard reachable.

## 8. States and microcopy

| State | Text |
| --- | --- |
| Loading | "Loading account." |
| Empty positions | "No open positions." |
| Empty orders | "No orders yet." |
| Stale | "Quotes are 4s old. Trading is paused." |
| Disconnected | "Connection lost. Reconnecting." |
| Submitting | "Placing order." |
| No margin | "Not enough free margin. Required $108.42, available $0.00." |
| Market closed | "EURUSD is closed. Trading resumes at 08:00." |
| Rate limited | "Too many requests. Try again in 2s." |
| Internal | "Order rejected. Code INTERNAL. Request id 018f..." |
| Close dialog | "Close EURUSD?" then "Market close of 0.10 lots. Realized P/L is set at fill." |
| Buttons | Sign in, Sign out, Retry, Buy EURUSD, Sell EURUSD, Close position |

Copy rules: sentence case, no exclamation marks, no emojis, no em dash, no buzzwords. State the
fact and the next action.

## 9. Motion

- 120 ms ease for background, border, and opacity changes.
- No entrance, slide, bounce, scale, or parallax animation.
- Honor `prefers-reduced-motion: reduce` by disabling transitions.
- Loading uses a static text state or an indeterminate bar, not a skeleton fake of the UI.

## 10. Accessibility

- AA contrast in both themes, verified with the measured ratios above.
- `--border-strong` at 3.88:1 (light) and 3.94:1 (dark) for control boundaries.
- Tables use real `table` semantics with captions and scope on headers.
- Fill and rejection announcements use `aria-live="polite"` near the order ticket.
- Stale and disconnected banners use `role="status"`.
- Color is never the only signal: signs, labels, and state text carry meaning.
- Full keyboard operation, visible focus, 44 px touch targets.

## 11. Anti-slop rules for this product

Banned outright:
- Landing page, hero, marketing CTA, pricing, testimonials, logo bar, fake statistics.
- Gradients, glows, glassmorphism, noise, background grids, 3D illustrations.
- Pill-shaped buttons, cards, inputs, and badges.
- Sparkle, star, lightning, robot, orb, or generic icon sets used as decoration.
- Icon-only trading or destructive actions.
- Fake charts, fake quotes, fake P/L, placeholder numbers presented as real.
- Emojis, em dashes, exclamation marks, and AI marketing words.
- Dead controls, links to pages that do not exist, hover-only actions.
- Dark mode that breaks light mode, or a toggle that does not persist.

Allowed with a reason already written above:
- Oxide accent, used only for focus, selection, and links.
- Semantic buy and sell colors, always paired with a text label and sign.
- One 120 ms transition, used for state feedback only.

## 12. Delivery gate (run at Bit 10)

Do not mark the UI done until every line has evidence:

1. Build runs, console has zero errors, click-through recorded for every control.
2. Both themes checked for contrast, focus, disabled, error, and empty states.
3. 360, 768, 1024, 1440 px checked for overflow and clipping.
4. Keyboard-only pass: Tab order, Enter, Space, Escape, focus visible.
5. No fabricated data, no dead controls, no missing states.
6. Em dash, emoji, and buzzword grep clean.
7. Bundle budget and quote render budget measured.
8. Playwright suite green.

Attach the PASS/FAIL report to the Bit 10 change.
