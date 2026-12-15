# 32. UI/UX Design Process

A real design phase sits between scope and code. It produces reviewable artifacts in Penpot, not
ad hoc styling during implementation.

## 1. Position in the build

- Runs after `docs/30` (scope) and `docs/31` (design system) are approved.
- Can run in parallel with engine bits 1 to 9.
- **No web trader implementation starts until gate G5 is signed off.**
- Bit 10A in `PLAN.md` owns this phase; Bit 10 owns the build.

## 2. Source of truth

| Artifact | Owner | Location |
| --- | --- | --- |
| Scope and acceptance | product | `docs/30-mvp-scope.md` |
| Tokens and rules | design | `docs/31-design-system.md` |
| Flows, wireframes, hi-fi, prototype | design | Penpot at `http://localhost:9010` |
| Review exports | design | `design/exports/` |
| Copy strings | product + design | `design/copy.md` |
| Implementation | engineering | `web/` |

The code does not invent a layout, color, or component that is not in the approved Penpot file.
If code needs something new, it goes back through the design gate.

## 3. Penpot setup

- Stack: `infra/penpot/docker-compose.yaml`, started with `docker compose -p penpot up -d`.
- URL: `http://localhost:9010` (port 9001 is used by another local service).
- Version pinned in `infra/penpot/.env` (`PENPOT_VERSION=2.20.0`).
- Create a local account, then a team `Relia` and a project `Web Trader`.
- Design file: `Relia Web Trader v1`.
- No VS Code, no `.pen` files, no desktop design app. A browser is enough.

Pages inside the file:

| Page | Contents |
| --- | --- |
| `00 Tokens` | global, semantic, and component tokens from `docs/31` |
| `01 Components` | buttons, inputs, tabs, table rows, banners, dialog, focus, disabled |
| `10 Screens` | desktop frames at 1440 and 1024 |
| `20 Mobile` | mobile frames at 768 and 360 |
| `30 States` | loading, empty, error, stale, disconnected, submitting |
| `40 Prototype` | clickable flow links |

Frame names use dots because Penpot sanitizes `/` in layer names: `screens.console`,
`screens.sign-in`, `components.button.primary`, and so on. Names are stable IDs used in review notes and handoff.

## 3.1 Penpot structure rules

Follow the official Penpot guidance instead of drawing a flat canvas.

- **Tokens before screens.** Create tier 1 global tokens, tier 2 semantic tokens, then tier 3
  component tokens. No hard-coded colors, type sizes, spacing, or radii on screens.
- **Components before screens.** Build controls once on `01 Components`; screens use instances.
  Name them by function: `button.primary`, `form.input.text`, `table.row.position`.
- **Layout over coordinates.** Use flex for rows and stacks, grid for dashboards and tables.
  Fixed boards are only for decorative frames. Use the 8 px spacing unit for margins and padding.
- **Layer names by function.** `background`, `title`, `bid`, `ask`, never `rectangle 23`.
  Depth stays at 3 to 4 levels.
- **One source of truth.** No duplicate styles or detached copies for shared controls.
- **Text and status.** Every color-coded state also has a text label. Contrast passes AA.

## 3.2 MCP session rules

The plugin runs inside the Penpot browser tab. The connection is only alive while the plugin
window is open and the tab is running.

- Keep the Penpot tab visible and pinned. In Chrome, add the site to
  `Settings → Performance → Always keep these sites active`.
- Keep the small plugin window open. Closing it closes the WebSocket (`code 1001`).
- Do not reload the tab during a session. If it reloads, run the plugin and connect again.
- If the tab is merely suspended, focus it and retry after it reconnects.
- Start every session with a read-only check: list pages, then read the file name.

## 4. Deliverables and gates

| Gate | Deliverable | Exit criteria |
| --- | --- | --- |
| G1 | Task flows and screen inventory | Every flow in `docs/30` has a diagram, no missing state |
| G2 | Lo-fi wireframes, desktop and mobile | Layout, density, hierarchy approved; no styling debate yet |
| G3 | Hi-fi light and dark for all key screens | Tokens from `docs/31`; contrast measured; states shown |
| G4 | Component sheet and clickable prototype | Every control has states; keyboard order documented; prototype click-through |
| G5 | Handoff package | Specs, copy, redlines, acceptance mapping, anti-slop report |

No gate is skipped. A gate with a FAIL does not proceed.

## 5. Screen inventory

Desktop and mobile versions for every screen and state:

1. Sign in, invalid credentials, expired session.
2. Console default.
3. Console loading.
4. Console with no positions and no orders.
5. Console with a position and order history.
6. Quote stale and disconnected banners.
7. Order ticket idle, invalid quantity, submitting, rejected.
8. Order filled feedback.
9. Close position dialog and result.
10. Theme light and dark.
11. Component sheet: buttons, inputs, tabs, tables, banners, dialog, focus, disabled.
12. Error page for a failed initial load.

No screen may exist only as a happy path.

## 6. Flows

### 6.1 Sign in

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

### 6.2 Place a market order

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

### 6.3 Close a position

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

## 7. Working in Penpot

1. Start the stack: `cd infra/penpot && docker compose -p penpot up -d`.
2. Open `http://localhost:9010`, create the local account, team, and file.
3. Set tokens on `00 Tokens` exactly as `docs/31`. A mismatch is a design defect.
4. Build components before screens. Instances only, no detached copies for shared controls.
5. Design desktop and mobile frames from the same components. No separate ad hoc styles.
6. Annotate focus order, `aria-live` regions, 44 px targets, and contrast pairs next to each frame.
7. Export review images to `design/exports/v1/` only after a gate passes.
8. Do not create a logo, avatars, or people assets. Use the text wordmark `RELIA` or the `[LOGO]`
   marker until the owner supplies one.

## 8. Optional Penpot MCP

Penpot MCP is an accelerator, not a dependency. A Kilo MCP entry already points at
`http://localhost:4401/mcp`.

- Enable MCP under **Your account → Integrations → MCP Server**, generate the key, and keep the
  Penpot tab open.
- The local MCP server and plugin must be running and connected before agent edits work.
- Read-only first: list pages, components, tokens. Then request small, reversible changes.
- Never let the agent make bulk edits without a described plan and a saved version.
- If MCP is unavailable, design by hand in Penpot. Do not block the phase on MCP.

## 9. Review checklist

At each gate, reviewers answer yes or no, with evidence:

- Every screen in section 5 exists, desktop and mobile, light and dark.
- Every state exists: loading, empty, error, stale, disconnected, disabled, focus.
- Every control has a real action and a visible label.
- Contrast tokens match `docs/31` and pass AA in both themes.
- Keyboard order and Escape behavior are documented.
- Numbers come from the API or the documented seed; no invented data.
- No em dash, emoji, marketing word, gradient, glass, glow, fake chart, or testimonial.
- Density and numeric alignment match the quiet ledger motif.
- Copy uses sentence case and names the failure and the next action.
- No landing page, pricing, or onboarding tour sneaks into the console.

## 10. Accessibility annotations

Each frame carries annotations for:

- Focus order and the intended default focus.
- `aria-live` regions for fill and rejection.
- Accessible names for controls whose visible label is short.
- Touch target boxes at 44 px.
- Reduced motion behavior.
- Contrast token pair used for text on each surface.

## 11. Handoff

The G5 package contains:

1. Penpot file URL and exported images per screen.
2. Token map to the CSS variables in `docs/31`.
3. Spacing and grid values.
4. Component states and variants.
5. Copy strings in `design/copy.md`, mapped to error codes.
6. Acceptance mapping: screen and state to criteria A1 to A9 in `docs/30`.
7. Anti-slop review report with PASS or FAIL per item.
8. Open questions with owners, or none.

Engineering implements only from this package. Visual changes after G5 go through a change
request and a new review, not a silent edit in `web/`.

## 12. Not in this phase

- User interviews or usability labs. MVP uses domain conventions and an expert heuristic review;
  research starts after a real user cohort exists.
- Brand identity beyond the approved tokens and text wordmark.
- Illustrations, photography, avatars, or a logo.
- Charts. They need the bars API and their own design pass.
- Motion beyond state feedback.
- Dark-only styling or a partial theme.
- MT5 parity. We are not cloning another terminal.

## 13. Change management

- Approved versions are archived in Penpot history and exported. Fixes create `v1.1` or `v2` with
  a short changelog.
- A change that affects layout, flow, or copy needs the same gate that introduced it.
- Implementation diverging from the Penpot file is a defect in either the design or the code, and
  is resolved explicitly.

## 14. Definition of done

All gates G1 to G5 passed, the handoff package is complete, accessibility annotations are present,
the anti-slop report is PASS, and the implementation plan maps every screen to acceptance criteria.
