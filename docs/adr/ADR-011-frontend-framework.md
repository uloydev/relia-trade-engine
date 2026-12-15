# ADR-011 — Frontend framework: React for MVP, benchmark-gated

## Status
Accepted (2026-12-14), revisitable before Bit 10.

## Context
The web trader must render high-frequency quotes, positions, and charts in a browser and later
reuse code on mobile/desktop. Candidate frameworks: React, Svelte/SvelteKit, Solid, Vue.

Raw UI benchmarks favor Svelte and Solid: no virtual DOM, smaller runtime/bundle, fine-grained
updates. React ships a larger runtime and historically re-renders more.

But a trading UI's cost is dominated by things the framework does not control:
- chart rendering (canvas/WebGL library, not the framework),
- number formatting and DOM text updates at 10–60 Hz per visible row,
- list virtualization for thousands of rows,
- WebSocket parsing/backpressure and state coalescing,
- layout/paint and GC, not VDOM diffing.

A correct architecture batches ticks to animation frames, keeps hot data out of reactive state,
and updates charts/canvas imperatively. Then React vs Svelte differences shrink to bundle size and
developer ergonomics, not tick throughput.

## Decision
1. **React + TypeScript for the MVP web trader**, with the performance architecture below.
2. The framework is **not on the hot path**: quotes are coalesced and applied imperatively at
   `requestAnimationFrame`; no per-tick `setState`.
3. **Virtualize** tables/market watch; render only visible rows.
4. Charts use a canvas/WebGL library (TradingView Lightweight Charts), never SVG per tick.
5. Add a **benchmark gate before Bit 10**: if a Svelte prototype beats React by >20% on p99 frame
   time or memory on the real workload *and* meets ecosystem needs, switch. Otherwise keep React.

## Rationale
- Ecosystem: TanStack Query/Table/Virtual, Playwright, form/validation, chart wrappers.
- One language/stack across web and React Native for the later mobile app.
- Hiring and long-term maintenance are easier.
- The performance-critical paths bypass the framework, so the raw-runtime advantage of Svelte is
  not decisive.
- Svelte remains a legitimate fallback; the gate prevents ideology-driven choice.

## Alternatives
- **Svelte/SvelteKit**: best raw UI efficiency and smallest bundle; weaker ecosystem for complex
  trading UIs and no direct mobile reuse path. Revisit on measured evidence.
- **Solid**: excellent fine-grained performance, smaller ecosystem/team pool.
- **Vue**: strong middle ground; no decisive advantage here.

## Consequences
- Client performance work focuses on batching, virtualization, canvas, and formatting caches.
- A framework swap before Bit 10 is cheap; after the terminal grows, it is expensive — hence the
  gate now.
- The web trader lives in `web/` and talks only to the public API; the framework is replaceable
  behind that boundary.
