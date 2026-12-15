## Grouped Delivery Roadmap

The 15 epics organize into **four sequential delivery phases**, moving from a single-node internal matching core to a multi-tenant, institutional-grade brokerage platform.

| Phase | Milestone Name | Included Epics | Unlock / Business Capability |
| --- | --- | --- | --- |
| **Phase 1** | **Core Execution & Risk MVP** | **Epic 1, 2, 3, 5** | Ingest market feeds, manage accounts/groups, execute orders in-memory, and enforce real-time margin & Stop-Out. (Demo & Prop-Firm Challenge ready) |
| **Phase 2** | **Liquidity, EOD & HA Production** | **Epic 4, 6, 7, 15** | Connect to external LPs via FIX (A-Book/Hybrid), run daily swaps/statements, encrypt/compress client traffic, and survive node crashes. (Live retail launch ready) |
| **Phase 3** | **Dealing Desk, Compliance & APIs** | **Epic 8, 12, 13** | Give risk teams live net-exposure controls, microsecond regulatory audit trails, anti-toxicity shields, and full CRM/SQL/Plugin APIs. (Regulated broker ready) |
| **Phase 4** | **Multi-Tenant & Ecosystem Scale** | **Epic 9, 10, 11, 14** | Monetize via white-label hosting, native copy-trading/PAMM, integrated PSP payments/subscriptions, and co-located algo/backtest compute. (Enterprise scale) |

---

## Complete 15-Epic Specification

### Phase 1: Core Execution & Risk MVP

#### Epic 1: Pricing, Symbol & Market Data Engine

* **Goal:** Ingest, normalize, filter, and broadcast low-latency multi-asset quotes while maintaining in-memory bar history.
* **Key Deliverables:**
* Contract specification registry (Forex, CFDs, Indices, Commodities, Crypto; tick size, contract size, volume step, quoting/trading session schedules).
* Per-group spread markup, decimal rounding, and synthetic formula pricing engine.
* Outlier spike filter (configurable point-jump and time-window thresholds) and Level II Depth of Market (DOM) book builder.
* In-memory 1-minute OHLCV bar aggregator with async flush to the History Server.


* **Acceptance Criteria:** Processes 50,000+ ticks/sec with sub-millisecond fan-out; bad ticks are quarantined before reaching the trigger watcher.

#### Epic 2: Order Management & Execution Engine

* **Goal:** Validate and execute market, pending, and protective orders deterministically across both Hedging and Netting accounting modes.
* **Key Deliverables:**
* Full order state machine: Market, Limit, Stop, Stop-Limit, plus server-side Stop Loss (SL) and Take Profit (TP).
* Execution modes (Instant with requote deviation, Request, Market, Exchange) and Fill policies (FOK, IOC, Return).
* Dual position accounting: Hedging (multi-ticket positions, partial close, Close-By reconciliation) and Netting (VWAP single position).
* Pre-trade validation pipeline (session hours, freeze/stop levels, min/max volume, duplicate order ID checks).


* **Acceptance Criteria:** 100% deterministic order state transitions with zero race conditions on simultaneous SL/TP and manual close requests.

#### Epic 3: Real-Time Risk, Margin & Accounting Engine

* **Goal:** Recalculate account equity and margin on every incoming tick and automatically liquidate under-margined accounts.
* **Key Deliverables:**
* Tick-driven valuation loop computing Balance, Credit, Floating P/L, Equity, Used Margin, Free Margin, and Margin Level (%).
* Live cross-currency conversion engine mapping symbol profit/margin currencies to account deposit currency.
* Margin models: Fixed Leverage, Dynamic Tiered Leverage (exposure brackets), Hedged Margin reduction, and Spread Margin.
* Automated Margin Call alerting, Stop-Out liquidation (closing largest losing position first), Negative Balance Protection reset, and commission calculator.


* **Acceptance Criteria:** Re-evaluates 10,000+ open positions per symbol tick within less than 500 microseconds and executes Stop-Outs atomically.

#### Epic 5: Account, Group & Security Management

* **Goal:** Govern user permissions, trading conditions, authentication, and core balance ledger operations.
* **Key Deliverables:**
* Hierarchical Client Groups controlling leverage, commissions, swap profiles, symbol visibility, and execution settings.
* Authentication service supporting Master (trade) vs. Investor (read-only) credentials, TOTP 2FA, TLS client certificates, and IP whitelists.
* Double-entry ledger operations for deposits, withdrawals, credit bonuses, adjustments, and multi-tier IB commission rebates.


* **Acceptance Criteria:** Group rule updates propagate live to active sessions without server restarts; all balance mutations are idempotent and audited.

---

### Phase 2: Liquidity, EOD & HA Production

#### Epic 4: Routing, Dealing Desk & Liquidity Management

* **Goal:** Route orders between internal B-Book execution and external Liquidity Providers (A-Book) with automated coverage hedging.
* **Key Deliverables:**
* FIX 4.4 / binary Liquidity Bridge adapter supporting multi-LP price aggregation and asynchronous order routing.
* Smart routing rule engine (route by client group, symbol, lot threshold, or client toxicity score).
* B-Book internal fill engine with configurable execution profiles and automated net-exposure coverage hedging to external LPs.


* **Acceptance Criteria:** Cleanly handles LP partial fills, rejections, and disconnect timeouts without stranding client orders in a pending state.

#### Epic 6: End-of-Day (EOD), Corporate Actions & Auditing

* **Goal:** Automate daily rollover accounting, corporate action adjustments, client statements, and immutable compliance logging.
* **Key Deliverables:**
* Scheduled midnight rollover job posting overnight swaps (points/percentage, triple-swap days, Islamic swap-free rules).
* Corporate action processor for cash dividend adjustments, stock splits, and futures contract expirations.
* Automated HTML/PDF daily and monthly statement generator with SMTP dispatch.
* Append-only, tamper-evident server journal recording every connection, order event, dealer action, and margin event.


* **Acceptance Criteria:** EOD batch completes across 100,000+ accounts without blocking live tick ingestion or Asian-session trading.

#### Epic 7: Core APIs & High-Availability Cluster Infrastructure

* **Goal:** Separate edge connectivity, historical storage, and warm failover nodes to eliminate single points of failure.
* **Key Deliverables:**
* Distributed cluster roles: Trade Server (primary), Backup Server (real-time replicated warm standby), History Server, and Watchdog orchestrator.
* In-process Plugin SDK (C++/Rust/Wasm) exposing `OnTick`, `OnTradeRequest`, and `OnPositionUpdate` hooks.
* Core REST/gRPC Admin & CRM integration endpoints for account provisioning and balance transfers.


* **Acceptance Criteria:** Automated failover from Primary to Backup Trade Server completes in under 5 seconds with zero lost committed trades.

#### Epic 15: Proprietary Wire Protocol & Edge Security Perimeter

* **Goal:** Minimize client bandwidth and protect the core Trade Server behind globally distributed edge proxies.
* **Key Deliverables:**
* Stateful binary wire protocol with delta-compressed tick streaming, session multiplexing, and end-to-end encryption.
* Stateless/stateful Access Server edge nodes handling TLS termination, historical bar caching, and DDoS rate limiting.
* Client auto-routing logic allowing terminals to fail over across Access Servers without dropping open sessions.


* **Acceptance Criteria:** Delivers full market watch + active chart ticks at under 15 KB/s per client while masking the core Trade Server IP.

---

### Phase 3: Dealing Desk, Compliance & APIs

#### Epic 8: Dealing Desk Intervention & Exposure Aggregation

* **Goal:** Give risk managers real-time visibility into aggregate broker exposure and manual override controls during extreme volatility.
* **Key Deliverables:**
* Live Net Exposure Matrix aggregating B-Book positions per symbol and converting risk into USD in real time.
* Manual Dealer Queue for reviewing, accepting, requoting, or rejecting flagged orders above volume thresholds.
* Emergency market circuit breakers: symbol quote freeze, manual tick injection, mass pending-order cancellation, and bulk liquidation.


* **Acceptance Criteria:** Exposure dashboard updates within 50 ms of any fill; emergency symbol freeze halts order matching globally in under 10 ms.

#### Epic 12: Full 5-API Suite & Live SQL Export

* **Goal:** Provide complete programmatic extensibility across server plugins, external gateways, admin terminals, web portals, and BI databases.
* **Key Deliverables:**
* **Server API** (in-process event hooks), **Gateway API** (custom exchange/LP adapters), and **Manager API** (streaming admin/dealing protocol).
* **Web API** (stateless HTTPS/JSON for CRMs and prop-firm dashboards) and **Report API** (custom server-side regulatory reports).
* Asynchronous **Export to SQL** pipeline streaming live accounts, orders, and deals into PostgreSQL, MS SQL, or MySQL.


* **Acceptance Criteria:** SQL replication lags live execution by less than 1 second without adding backpressure to the main Trade Server thread.

#### Epic 13: Regulatory Compliance, Microsecond Timestamps & Anti-Abuse

* **Goal:** Satisfy institutional regulatory reporting standards and defend the execution engine against latency arbitrage and API flooding.
* **Key Deliverables:**
* PTP/NTP-synchronized microsecond timestamping across order receipt, LP routing, and fill events (MiFID II / ASIC compliant).
* Per-session rate limiters (orders/sec, modifications/sec, subscription caps) and duplicate request deduplication.
* Toxicity detection heuristics flagging latency arbitrage, toxic news-straddling, and quote-stuffing patterns for auto-routing to A-Book.


* **Acceptance Criteria:** Every deal record carries monotonic microsecond timestamps; flood attacks are throttled at the Access Server layer.

---

### Phase 4: Multi-Tenant & Ecosystem Scale

#### Epic 9: White-Label & Multi-Brand Partitioning

* **Goal:** Enable a single Trade Server cluster to host multiple isolated brokerage brands with independent administration and reporting.
* **Key Deliverables:**
* Tenant isolation layer partitioning client groups, symbol namespaces/suffixes (`.pro`, `.raw`), and manager role scopes.
* Brand-specific daily/monthly statement templates, SMTP servers, and segregated exposure views.


* **Acceptance Criteria:** White-label managers cannot view or query accounts, journals, or exposure belonging to sibling tenants.

#### Epic 10: Native Copy-Trading (Signals) & MAM/PAMM Allocation

* **Goal:** Execute low-latency server-side trade copying and multi-account fund allocations without external client terminals.
* **Key Deliverables:**
* Native Signals copier replicating provider trades to subscribers with equity-pro-rata scaling, max drawdown stops, and symbol mapping.
* MAM/PAMM allocation engine supporting atomic lot, balance, equity, and P/L-pro-rata distribution across master/sub-accounts.


* **Acceptance Criteria:** Follower trades execute within 5 ms of master fill; partial master fills allocate proportionally without rounding drift.

#### Epic 11: In-Platform Payments & Subscriptions Engine

* **Goal:** Embed payment deposits/withdrawals and recurring market-data/service billing directly inside the trading platform.
* **Key Deliverables:**
* PSP webhook & cashier gateway allowing in-terminal deposits/withdrawals with automated FX conversion into account currency.
* Recurring Subscriptions engine billing client balances automatically for Level II exchange data, research feeds, or VIP tiers.


* **Acceptance Criteria:** Failed subscription renewals automatically revoke associated market-data permissions without disrupting open positions.

#### Epic 14: Integrated VPS & Distributed Compute Orchestration

* **Goal:** Provide co-located 24/7 algorithmic execution and distributed multi-node backtesting tied to exact broker specifications.
* **Key Deliverables:**
* One-click algo packaging and container provisioning to run user bots/EAs on co-located low-latency VPS nodes.
* Distributed Strategy Tester coordinator dispatching genetic parameter sweeps across remote worker agents using exact historical ticks and swap/margin rules.


* **Acceptance Criteria:** Algo state syncs seamlessly from desktop client to VPS; distributed backtests match single-node tick replay bit-for-bit.
