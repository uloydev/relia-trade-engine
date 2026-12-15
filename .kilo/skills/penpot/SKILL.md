---
name: penpot
description: Design and edit the Relia web trader in self-hosted Penpot through the Penpot MCP server. Use for Penpot setup, MCP connection troubleshooting, design tokens, components, screens, states, exports, and design-file structure. Covers local ports, session lifecycle, Plugin API patterns, and project conventions.
---

# Penpot MCP for Relia

Self-hosted Penpot is the design tool for the web trader. Design work happens in the browser at
`http://localhost:9010`. There are no `.pen` files and no VS Code dependency.

## Stack

| Piece | Location | Notes |
| --- | --- | --- |
| Penpot 2.20.0 | `infra/penpot/docker-compose.yaml` | Frontend on `http://localhost:9010` |
| Postgres, Valkey, exporter, MCP | same compose project `penpot` | Internal ports |
| Mailpit | `http://localhost:8026` | Local only |
| Local MCP server | `http://localhost:4401/mcp` | `penpot-mcp` |
| Plugin server | `http://localhost:4400/manifest.json` | Vite live preview |
| Plugin WebSocket | `ws://localhost:4402` | Plugin to MCP server |
| Admin credentials | `/home/engineer/.penpot-local-credentials` | Mode 600, never print |
| Instance IDs | `/home/engineer/.penpot-local-instance` | Team, project, file |

Port 9001 is used by Portainer Agent. Do not move Penpot there.

## Start, stop, verify

```sh
cd infra/penpot && docker compose -p penpot up -d
cd infra/penpot && docker compose -p penpot down
docker compose -p penpot -f infra/penpot/docker-compose.yaml ps
/home/engineer/.local/bin/penpot-mcp
```

```sh
curl -sS -o /dev/null -w '%{http_code}\n' http://localhost:9010
ss -ltnp | grep -E ':4400|:4401|:4402|:9010'
```

Version policy: keep Penpot and `@penpot/mcp` on the same version. Current pair is 2.20.0.

## MCP session lifecycle

```
Kilo -> http://localhost:4401/mcp -> ws://localhost:4402 -> Penpot plugin -> open file
```

The plugin runs inside the Penpot tab. The session only lives while the plugin window is open and
the tab is running.

- Keep the plugin window open. Closing it drops the WebSocket with code `1001`.
- Keep the Penpot tab active and pinned. In Chrome add the site to
  `Settings -> Performance -> Always keep these sites active`.
- Do not reload the tab during a session. If it reloads, run the plugin and click Connect again.
- If the tab is suspended, focus it, wait for reconnect, then retry.
- With several connected tabs, the server asks for a session ID. One tab selects automatically.
- Always start with a read-only call: file name, pages, page roots.
- `execute_code` waits for layout and save. Do not call `waitForSave` yourself.

If `execute_code` says no sessions are connected, the plugin is closed or the tab was suspended.
Ask the user to reopen the plugin and keep the tab active. Do not restart the MCP server for this.

## Tools

| Tool | Use |
| --- | --- |
| `penpot_high_level_overview` | Read once per session before design work |
| `penpot_penpot_api_info` | Exact type and member signatures |
| `penpot_execute_code` | Read and write the active page |
| `penpot_export_shape` | Visual review PNG/SVG |
| `penpot_import_image` | Local image into a rectangle fill |

## Workflow

1. Read-only check: `penpot.location`, `penpot.currentFile`, `penpotUtils.getPages()`.
2. Tokens: tier 1 global, tier 2 semantic, tier 3 component tokens. No hard-coded values.
3. Components: buttons, inputs, segmented controls, table rows, badges, banners.
4. Screens: desktop then mobile, using component instances and flex/grid layouts.
5. States: loading, empty, error, stale, disconnected, submitting, disabled, focus.
6. Export the board and inspect it visually before claiming a gate passed.
7. Update `design/copy.md` and the gate notes with evidence.

Follow `docs/30` for scope, `docs/31` for tokens and visual rules, `docs/32` for gates and handoff.

## Penpot API essentials

```js
// Pages
const pages = penpotUtils.getPages();
const page = penpot.createPage();
page.name = "00 Tokens";
await penpot.openPage(page);

// Board, rectangle, text
const board = penpot.createBoard();
board.name = "/screens/console";
board.resize(1440, 900);
board.x = 0; board.y = 0;
board.fills = [{ fillColor: "#F6F6F4", fillOpacity: 1 }];

const rect = penpot.createRectangle();
rect.name = "background";
rect.resize(240, 48);
rect.fills = [{ fillColor: "#FFFFFF", fillOpacity: 1 }];
rect.strokes = [{ strokeColor: "#D8D8D2", strokeWidth: 1, strokeAlignment: "inner" }];
board.appendChild(rect);

const text = penpot.createText("EURUSD");
text.name = "symbol";
text.fontSize = "13";          // strings
text.fontWeight = "500";
text.lineHeight = "1.25";
text.fills = [{ fillColor: "#151719", fillOpacity: 1 }];
text.growType = "auto-width";
text.x = board.x + 12;
text.y = board.y + 12;
board.appendChild(text);
```

Rules that save time:

- `width` and `height` are read-only. Use `resize(w, h)`.
- Text sizes, weights, line heights, and letter spacing are strings.
- `resize` sets `growType` to `fixed`. Set `auto-width` or `auto-height` after resizing.
- Colors are uppercase hex. Replace the whole `fills` or `strokes` array to change style.
- Shapes can only be created on the active page. `openPage` first.
- Append background shapes first. Z-order follows the children array.
- Use `penpotUtils.setParentXY` for parent-relative positions.
- Prefer `penpotUtils.findShape` and `findShapes` over custom traversal.
- Use `penpotUtils.shapeStructure(page.root, 3)` to verify structure.
- `penpot.waitForLayoutUpdate()` is only needed inside a call before reading layout.

## Tokens

```js
const catalog = penpot.library.local.tokens;
const set = catalog.addSet({ name: "core" });
set.addToken({ type: "color", name: "color/bg", value: "#F6F6F4" });
set.addToken({ type: "spacing", name: "space.8", value: "8" });
const token = penpotUtils.findTokenByName("color/bg");
shape.applyToken(token, ["fill"]);
```

Use three tiers and name tokens with dots. Toggle theme sets for light and dark. A hard-coded color on a
screen is a defect unless it is inside a component token definition.

## Components

```js
const button = penpot.library.local.createComponent([board]);
button.name = "button/primary";
const instance = button.instance();
instance.x = 24; instance.y = 24;
penpot.root.appendChild(instance);
```

Name by function: `button.primary`, `button.buy`, `form.input.text`, `table.row.position`. Penpot sanitizes `/` in layer names, so use dots.
Use instances on screens. Detach only for a documented one-off.

## Layout

- Flex for rows and stacks: `penpotUtils.addFlexLayout(container, "row")`.
- Grid for dashboards and tables: `board.addGridLayout()`.
- Base spacing unit is 8. Derive padding and gaps from it.
- Keep visual depth at 3 to 4 levels.
- Use `layoutChild` for sizing and margins, not invisible spacer rectangles.

## Review and export

```js
const png = await board.export({ type: "png", scale: 2 });
```

Or use `penpot_export_shape` with the board id. Inspect the PNG before reporting a gate result.
Check contrast pairs from `docs/31`, both themes, 360 and 1440 widths, keyboard states, and every
empty, error, stale, and disabled state.

## Common failures

| Symptom | Cause | Fix |
| --- | --- | --- |
| `No Penpot sessions are connected` | Plugin window closed or tab suspended | Reopen plugin, Connect, keep tab active |
| WebSocket `1001` | Plugin UI closed, tab navigated or reloaded | Reconnect |
| `Failed to access document ""` | MCP attached to a tab with no file | Open the design file in the connected tab |
| Text overflows | `growType` left `fixed` | Set `auto-width` or `auto-height` |
| Shapes rejected | Wrong active page | `await penpot.openPage(page)` |
| Style does not change | Mutating a fill object | Replace the whole `fills` array |
| Save fails or file read-only | Backend rejected the change | Stop, reopen the file, read state again |

## Do not

- Do not create or edit `.pen` files. This project does not use Pencil.
- Do not use filesystem tools on design files.
- Do not print credentials or MCP keys.
- Do not build a landing page, fake charts, fake data, or dead controls.
- Do not add charts before the bars API exists.
- Do not skip tokens or components and draw a flat mockup.
- Do not claim a design gate passed without an exported image and a checklist.
