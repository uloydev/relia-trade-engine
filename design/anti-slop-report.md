# Anti-slop review report

Scope: Penpot file `Relia Web Trader v1` and `design/exports/v1/*.png`, including the Bit 11 pending delta boards. Result: PASS.

| Rule | Result | Evidence |
| --- | --- | --- |
| No landing page, hero, pricing, testimonials, logo bar, fake stats | PASS | Entry screen is `screens.sign-in`; no marketing surfaces exist. |
| No gradients, glows, glass, noise, background grids, 3D illustration | PASS | All fills are flat semantic tokens; borders are 1 px hairlines. |
| No pill shapes for buttons, cards, inputs, badges | PASS | Radius tokens are 0, 2, 4, 6; no fully rounded controls. |
| No decorative icons, sparkles, or icon-only destructive actions | PASS | Text labels on every control; Close and Sign out are text buttons. |
| No fake charts or invented data | PASS | No charts. All values are demo seed values in `docs/30` section 7. |
| No em dash, emoji, exclamation marks, or marketing buzzwords | PASS | Copy deck and exports use sentence case with full stops. |
| No dead controls or hover-only actions | PASS | Prototype links on sign-in submit, sign out, Close, Cancel, Confirm. Row actions are always visible. |
| No dark mode that breaks light mode | PASS | Same tokens and components in both sets; light and dark exports reviewed for console, mobile, sign-in, dialog, states, extended states, and responsive redlines. |
| Density matches quiet ledger motif | PASS | 32 px desktop rows, hairline rules, right-aligned mono numerals, one oxide accent for focus and selection. |
| Color is never the only signal | PASS | Buy, sell, stale, disconnected, filled, rejected, invalid, and expired states all carry text labels and signs. |
| No hidden setup work in the UI | PASS | Theme toggle only; no settings page, onboarding tour, or navigation to missing pages. |
| No fake skeleton loading | PASS | `state.loading` uses static text and an indeterminate bar. |

Allowed items with reasons: oxide accent for focus, selection, and links; semantic buy and sell
colors always paired with labels and signs; 120 ms state-feedback transition only.
