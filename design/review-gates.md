# Design gate review (G1 to G5)

File: `Relia Web Trader v1` at `http://localhost:9010`.
Process: `docs/32`. Visual contract: `docs/31`. Scope: `docs/30`.

## G1 Flows and screen inventory

Result: PASS.

- `design/flows.md` has the three flows from `docs/30`: sign in, place market order, close
  position, each with a diagram and Penpot board mapping.
- Screen inventory maps all 12 items in `docs/32` section 5 to desktop, mobile, or shared state
  frames, with no missing state.
- Primary prototype links exist on `screens.sign-in` (submit to console), `screens.console.light`
  (sign out, Close opens dialog overlay), and `screens.dialog.close` (Cancel and Confirm close).
- `prototype.index` lists the flows and surfaces.

## G2 Wireframes and layout

Result: PASS.

- `screens.console.light` fixes the desktop layout: 48 px top bar, 280 px watchlist, fluid
  center, 304 px ticket; density and hierarchy reviewed in light and dark exports.
- `screens.mobile.360` and `screens.mobile.light` fix the mobile layout: top bar, account strip,
  quote header, ticket, positions, tabs; one panel at a time; no horizontal overflow.
- `responsive.breakpoints` gives 1024 and 768 layouts and spacing rules, including the ticket
  moving below the quote header at 768.
- The quiet ledger motif drives hierarchy: hairline rules, numeric alignment, no cards or
  decoration.

## G3 Hi-fi light and dark

Result: PASS.

- Tokens match `docs/31`: `core`, `theme-light`, `theme-dark`, `component`; no hard-coded colors
  in screens.
- Key screens have light and dark exports: console, sign-in, dialog, mobile 390, mobile 360,
  states, extended states, component sheet, component states, responsive redlines.
- States shown: loading, empty, error, stale, disconnected, submitting, invalid quantity,
  filled, rejected, close result, invalid credentials, expired session, disabled, focus.
- Contrast pairs are measured and documented in `docs/31` and `design/accessibility.md`; AA
  passes in both themes.
- Anti-slop rules verified in `design/anti-slop-report.md` with PASS.

## G4 Component sheet and clickable prototype

Result: PASS.

- `components.sheet` covers buttons, inputs, badge, segmented control; `components.states`
  covers panel, banners, dialog, table row, disabled and focus. Both reviewed in light and dark.
- Every control has a visible text label; icon-only controls are absent.
- Keyboard order, default focus, Escape behavior, aria-live regions, and 44 px targets are
  documented per frame in `design/accessibility.md` and in `annotations.accessibility`.
- Prototype click-through covers sign in to console, sign out to sign in, Close opening the
  dialog overlay, and Cancel/Confirm closing it.

## G5 Handoff package

Result: PASS.

- `design/handoff.md` includes Penpot file link and ids, export list, token map to CSS variables,
  spacing and grid, component states, copy mapping, and acceptance mapping A1 to A9.
- Copy strings in `design/copy.md` are mapped to `docs/27` codes, including extended states.
- `design/anti-slop-report.md` is PASS on every item.
- Accessibility annotations are present in Penpot and in `design/accessibility.md`.
- Open questions: none.

## Review notes

- Bit 10 implementation builds from this package; visual drift is a defect and goes back through
  the design gate.
- Engineering must verify implementation budgets in `docs/30` A9 (bundle, frame budget, console
  errors, Playwright suite) during Bit 10.


## Bit 11 design delta review

Result: PASS for the pending orders delta.

- Penpot `10 Screens` adds `screens.pending-delta.light` and `screens.pending-delta.dark`.
- Exports: `design/exports/v1/pending-delta-light.png` and `pending-delta-dark.png`.
- Reviewed: ticket pending fields, pending and triggered order rows, modify panel, cancel
  confirmation, success and error states (`NO_MONEY`, `ORDER_TOO_CLOSE`, `ORDER_FROZEN`,
  `ORDER_NOT_CANCELLABLE`, `VOLUME_STEP`) in both themes.
- Accessibility annotations and copy mapping updated in `design/accessibility.md`,
  `design/flows.md`, and `design/copy.md`.


## Bit 12 design delta review

Result: PASS for SL/TP, OCO protection, and partial close.

- Penpot `10 Screens` adds `screens.sltp-delta.light` and `screens.sltp-delta.dark`.
- Exports: `design/exports/v1/sltp-delta-light.png` and `sltp-delta-dark.png`.
- Reviewed: optional SL/TP ticket fields, protection validation errors, positions protection
  columns, active protective rows with Cancel confirmation, partial close quantity dialog, and
  reduced/closed confirmation states in both themes.
