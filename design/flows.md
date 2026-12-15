# Flows and screen inventory (G1)

Source of truth: Penpot file `Relia Web Trader v1`, pages `10 Screens`, `20 Mobile`, `30 States`,
and `40 Prototype`.

## 1. Flows

### 1.1 Sign in

```mermaid
flowchart LR
  A[Open app] --> B{Session valid?}
  B -->|yes| C[Console]
  B -->|no| D[Sign in]
  D --> E{Credentials valid?}
  E -->|no| F[Show AUTH_INVALID, keep form]
  E -->|yes| C
  C --> G[Load account, quotes, positions, orders]
  G --> H{Any failure?}
  H -->|yes| I[Inline error with Retry]
  H -->|no| J[Ready]
```

Penpot: `screens.sign-in` submit click navigates to `screens.console.light`. Invalid credentials
are shown in the `state.auth-invalid` card on `states.extended`; expired session in
`state.auth-expired`.

### 1.2 Place a market order

```mermaid
flowchart LR
  A[Select symbol] --> B[Enter quantity]
  B --> C{Valid min, max, step?}
  C -->|no| D[Inline validation, submit disabled]
  C -->|yes| E{Quotes fresh and connected?}
  E -->|no| F[Disable submit, show reason]
  E -->|yes| G[Submit once with Idempotency-Key]
  G --> H{Response}
  H -->|filled| I[Update position, orders, equity, announce]
  H -->|rejected| J[Show code and message, keep form]
  H -->|timeout| K[Offer retry with same key]
```

Penpot: `screens.console.light` order ticket and `screens.mobile.360` Trade tab. Submitting,
invalid quantity, filled, and rejected states are on `states.console` and `states.extended`.
Idempotency and aria-live annotations are in `annotations.accessibility`.

### 1.3 Close a position

```mermaid
flowchart LR
  A[Close position] --> B[Confirmation dialog]
  B -->|cancel or Escape| C[No change]
  B -->|confirm| D[Submit ClosePosition]
  D --> E{Success?}
  E -->|yes| F[Remove position, record deal, announce P/L]
  E -->|conflict| G[Refresh state, explain]
  E -->|error| H[Keep position, show error]
```

Penpot: Close buttons on `screens.console.light` open the `screens.dialog.close` overlay. Cancel
and Confirm close the overlay and return to the console. `state.close-result` is on
`states.extended`. Conflict and error reuse the inline error pattern.

## 2. Screen inventory

| Item | Desktop | Mobile | States | Exports |
| --- | --- | --- | --- | --- |
| Sign in | `screens.sign-in` | same card at 360 via components | invalid, expired on `states.extended` | `sign-in-light.png`, `sign-in-dark.png` |
| Console default | `screens.console.light` | `screens.mobile.light` (390), `screens.mobile.360` | default | `console-light.png`, `console-dark.png`, `mobile-light.png`, `mobile-dark.png`, `mobile-360-light.png`, `mobile-360-dark.png` |
| Console loading | `state.loading` | same pattern | loading | `states-light.png`, `states-dark.png` |
| Console empty | `state.empty` | same pattern | empty positions and orders | `states-light.png`, `states-dark.png` |
| Position and order history | `screens.console.light` | `screens.mobile.360` | seeded rows | `console-*.png`, `mobile-360-*.png` |
| Quote stale / disconnected | `screens.console.light` patterns | same pattern | stale, disconnected | `states-light.png`, `states-dark.png` |
| Order ticket states | ticket in `screens.console.light` | Trade tab in `screens.mobile.360` | idle, invalid quantity, submitting, rejected | `states-extended-light.png`, `states-extended-dark.png` |
| Order filled feedback | ticket and orders in `screens.console.light` | Trade tab | filled | `states-extended-light.png`, `states-extended-dark.png` |
| Close position dialog and result | `screens.dialog.close` | same dialog component | close result | `dialog-close-light.png`, `dialog-close-dark.png`, `states-extended-*.png` |
| Theme light and dark | `screens.console.light`, `screens.sign-in` | mobile frames | both token sets | all light and dark exports |
| Component sheet | `01 Components`: `components.sheet`, `components.states` | shared | states per component | `components-light.png` |
| Failed initial load | `state.load-error` | same pattern | load error with retry | `states-light.png`, `states-dark.png` |
| Responsive redlines | `responsive.breakpoints` (1024 and 768) | `responsive.breakpoints` | breakpoint rules | `responsive-breakpoints-light.png`, `responsive-breakpoints-dark.png` |

## 3. Viewport coverage

- 1440: `screens.console.light`, `screens.sign-in`, `screens.dialog.close`, `states.console`,
  `states.extended`.
- 1024 and 768: redlines and component rules in `responsive.breakpoints` (20 Mobile). The layout
  at 768 is single column with the ticket below the quote header; tabs replace columns below 768.
- 360 and 390: `screens.mobile.360`, `screens.mobile.light`.

## 4. Prototype

`40 Prototype` holds `prototype.index` (flow checklist) and `annotations.accessibility`.
Interactive links live on source shapes:

- `screens.sign-in`: submit click goes to `screens.console.light`.
- `screens.console.light`: sign out goes to `screens.sign-in`; each Close opens
  `screens.dialog.close` as an overlay.
- `screens.dialog.close`: cancel and confirm close the overlay.


## 5. Pending order management (Bit 11)

```mermaid
flowchart LR
  A[Choose Limit, Stop, Stop limit] --> B[Enter quantity, prices, TIF]
  B --> C{Valid fields?}
  C -->|no| D[Inline field error, submit disabled]
  C -->|yes| E{Marketable now?}
  E -->|yes| F[Fill at side quote, update order and position]
  E -->|no| G[Order Pending with TIF expiry]
  G --> H[Modify pending order]
  G --> I[Cancel pending order]
  I --> J[Confirmation dialog]
  J -->|cancel| G
  J -->|confirm| K[Order Cancelled]
  H --> L{Accepted?}
  L -->|no| M[Show code ORDER_TOO_CLOSE or ORDER_FROZEN]
  L -->|yes| N[Re-evaluate trigger and fill]
  N --> O[Order Modified, Pending or Filled]
```

Penpot delta: `screens.pending-delta.light` and `screens.pending-delta.dark` on `10 Screens`.
Ticket fields, pending order row, modify panel, cancel confirmation, and error states are drawn
in both themes. Pending trigger, expiry, modify, and cancel behavior is backend driven; the
client sends commands with Idempotency-Key and re-renders from server state.


## 6. Protection and partial close (Bit 12)

```mermaid
flowchart LR
  A[Place market or pending order] --> B[Optional SL and TP validated by side]
  B --> C[Entry fills]
  C --> D[Create active Stop loss and Take profit protective orders]
  D --> E{Quote crosses SL or TP}
  E --> F[Protective fills at side quote reduce-only]
  F --> G[Sibling cancelled by OCO]
  E --> H[Cancel one protective]
  H --> G
  G --> I[Position stays open without protection or closes]
  D --> J[Partial close from Positions]
  J --> K[Shape protective quantity to remaining position]
  K --> L[Remaining position keeps SL and TP]
  L --> M[Full close cancels active protection]
```

Penpot delta: `screens.sltp-delta.light` and `screens.sltp-delta.dark`.
