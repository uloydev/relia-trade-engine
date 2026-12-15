# Design

Design artifacts for the web trader and later clients. Scope: `docs/30`. Visual rules:
`docs/31`. Process and gates: `docs/32`.

## Tool

Penpot, self-hosted in Docker at `http://localhost:9010`.

- Stack: `infra/penpot/docker-compose.yaml`.
- Start: `cd infra/penpot && docker compose -p penpot up -d`.
- Stop: `cd infra/penpot && docker compose -p penpot down`.
- No VS Code, no `.pen` files, no desktop design app. A browser is enough.

## Rules

- Approved versions are archived in Penpot history and exported. A fix or redesign takes a new
  version number.
- Tokens in the file must match `docs/31`. A mismatch is a defect.
- No generated logos, avatars, people photos, testimonials, or fake data.
- Export review images only after a gate passes.
- Penpot MCP is optional. Read-only first, small reversible edits, keep the tab open.

## Layout

```
design/
  exports/
    v1/                 gate-approved images
  copy.md               user-facing strings mapped to error codes
  README.md
```

## Status

- Penpot stack is running at `http://localhost:9010`.
- Local admin: `admin@relia.local`. Password is in `/home/engineer/.penpot-local-credentials`
  (mode 600, outside the repo). Change it in the Penpot UI if needed.
- Team `Relia`, project `Web Trader`, file `Relia Web Trader v1` created.
- Local MCP server is running on `http://localhost:4401/mcp`; plugin server on
  `http://localhost:4400/manifest.json`.
- The plugin must stay open and the Penpot tab must stay active. Closing the plugin window or
  suspending the tab drops the WebSocket. Pin the tab and keep it visible during a session.
- Design starts with tokens, then components, then screens. See `docs/32` §3.1.
- Design v1 is complete in the file: tokens (`core`, `theme-light`, `theme-dark`, `component`),
  components on `01 Components`, desktop console, sign-in, close dialog, mobile 360 and 390,
  responsive redlines, states and extended states, prototype index, and accessibility
  annotations.
- Exports: `design/exports/v1/` contains light and dark PNGs for key screens and states, plus
  component sheets, responsive redlines, prototype index, and accessibility annotations.
- Gates G1 to G5 passed; see `review-gates.md` and `handoff.md`. Bit 10 starts from the G5
  package.
- Handoff: `handoff.md` (source of truth, exports, token map, grid, components, copy, A1 to A9
  mapping), `flows.md`, `accessibility.md`, `anti-slop-report.md`, `review-gates.md`.
- The active token set in the file is reset to `theme-light` for handoff review; toggle
  `theme-light` and `theme-dark` to review both themes.
