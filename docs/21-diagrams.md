# 21 — Diagrams

All diagrams are Mermaid (render in GitHub, GitLab, VS Code, or any Mermaid viewer).
ASCII fallbacks are unnecessary; keep this file as the canonical visual spec.

---

## 1. System context

```mermaid
flowchart LR
  subgraph Clients
    C1["Web trader"]
    C2["Desktop terminal"]
    C3["Algo / API client"]
  end

  subgraph Edge["Edge / Access Servers (Phase 2+)"]
    E1["TLS - auth - rate limit - bar cache"]
  end

  subgraph Core["Trade Engine Cluster"]
    G["API Gateway"]
    S1["Engine Shard 1"]
    S2["Engine Shard N"]
    MD["Market Data Hub"]
  end

  subgraph Control["Control Plane (stateless + Postgres)"]
    CRM["Admin / CRM"]
    RPT["Reporting / Export"]
    PAY["Payments"]
    CP[("PostgreSQL")]
  end

  FEED["LP / Exchange feeds"]
  OBJ[("Object storage")]
  WAL[("Raft WAL + snapshots")]
  AUD[("Audit journal - hash chained")]

  C1 --> E1
  C2 --> E1
  C3 --> E1
  E1 --> G
  G --> S1
  G --> S2
  FEED --> MD
  MD --> S1
  MD --> S2
  MD --> E1
  S1 --> WAL
  S2 --> WAL
  S1 --> AUD
  S2 --> AUD
  G --> CRM
  CRM --> CP
  RPT --> CP
  PAY --> CP
  S1 -. "events / projections" .-> RPT
  RPT --> OBJ
```

---

## 2. Engine node components (one shard)

```mermaid
flowchart TB
  subgraph Node["relia-node (one shard)"]
    API["relia-api - axum REST/WS"]

    subgraph Core["relia-core - deterministic, no IO"]
      MATCH["Matching / Orders"]
      RISK["Risk / Margin / Stop-out"]
      LEDGER["Double-entry Ledger"]
      PROP["Prop-firm Rules"]
      STATE["State fold + command loop"]
    end

    RAFT["openraft adapters"]
    STORE["relia-store - WAL + snapshots"]
    AUDIT["Audit journal writer"]
    MDH["Market Data Hub"]
    MET["Metrics / Tracing"]

    API --> STATE
    STATE --> MATCH
    STATE --> RISK
    STATE --> LEDGER
    STATE --> PROP
    STATE --> RAFT
    RAFT --> STORE
    STATE --> AUDIT
    MDH --> RISK
    MDH --> MATCH
    API --> MDH
    MET["Metrics / Tracing"]
  end
```

`relia-core` imports no clock, RNG, network, or disk (CI gate). All I/O is at the node edge.

---

## 3. Deployment — Phase 1 (MVP, single voter)

```mermaid
flowchart LR
  CL["Client / curl / tests"] -->|"HTTPS"| N1

  subgraph N1["Single node"]
    API["API"]
    ENG["Engine (1 Raft voter)"]
    MD["MD Hub"]
    API --> ENG
    MD --> ENG
  end

  N1 --> DISK[("Local WAL + snapshots")]
  N1 --> PG[("PostgreSQL - control plane")]
  FEED["One price feed"] --> MD
```

---

## 4. Deployment — Phase 2+ (3 voters, edges, history)

```mermaid
flowchart TB
  C["Clients"] --> E1["Edge 1"]
  C --> E2["Edge 2..N"]

  E1 --> GW["API Gateway"]
  E2 --> GW

  subgraph DC["Primary DC"]
    GW --> L["Engine Leader (voter)"]
    L <-->|"Raft sync"| F1["Follower (voter)"]
    L <-->|"Raft sync"| F2["Follower (voter)"]
    L --> LOG[("Replicated WAL")]
    F1 --> LOG
    F2 --> LOG
    L --> SNAP[("Snapshots")]
  end

  FEED["LP / Exchange feeds"] --> ING["Feed Ingest"]
  ING --> MDH["Market Data Hub"]
  MDH --> L
  MDH --> E1
  MDH --> E2

  L -. "events" .-> PROJ["Projections / SQL export"]
  PROJ --> PGA[("Postgres HA")]
  PROJ --> HIST[("History / object store")]
```

RPO = 0 for committed (majority persisted); RTO < 5 s (election + redirect).

---

## 5. Order placement — sequence

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant E as Edge/Gateway
  participant R as openraft leader
  participant SM as Core state machine
  participant A as Audit journal
  participant P as Projections

  C->>E: POST /v1/orders (Idempotency-Key)
  E->>E: auth, rate limit, validate schema
  E->>R: propose(command)
  R->>R: append(term,index)
  R-->>R: replicate to majority
  R->>SM: apply(committed command)
  SM->>SM: match + ledger + risk (deterministic)
  SM->>A: append events (hash chain)
  SM->>P: emit events
  SM-->>R: apply done
  R-->>E: commit ack
  E-->>C: 200 (order state + seq)
  Note over C,R: Matching decision is fast; the ack waits only for durable commit.
```

---

## 6. Raft commit + group commit

```mermaid
sequenceDiagram
  autonumber
  participant GW as Gateway
  participant L as Leader
  participant F as Followers (majority)
  participant W as WAL

  GW->>L: cmd A
  GW->>L: cmd B
  GW->>L: cmd C
  Note over L: batch window (max_batch / max_batch_delay)
  L->>W: append A,B,C as one fsync
  L->>F: AppendEntries(A,B,C)
  F->>F: append + fsync
  F-->>L: ack
  L->>L: commit index = C
  L->>L: apply A,B,C deterministically
  L-->>GW: ack A,B,C
```

---

## 7. Market data pipeline

```mermaid
flowchart LR
  LP["LP / Exchange"] --> AD["Adapter (FIX / binary / WS)"]
  AD --> NORM["Normalize to contract spec"]
  NORM --> SPIKE{"Spike filter"}
  SPIKE -->|accept| SEQ["Per-symbol sequencer + recorder"]
  SPIKE -->|hold/reject| Q["Quarantine + count"]
  SEQ --> RISK["Risk eval (shards)"]
  SEQ --> BAR["1m OHLCV aggregator"]
  SEQ --> FAN["Fan-out / edge cache"]
  BAR --> HIST[("History store")]
```

---

## 8. Spike-filter decision

```mermaid
flowchart TD
  T["Incoming quote"] --> J{"jump > max_jump_ticks<br/>within jump_window?"}
  J -->|no| ACC["Accept + publish"]
  J -->|yes| HOLD["Hold (do not publish)"]
  HOLD --> CONF{"min_confirm quotes<br/>confirm level?"}
  CONF -->|yes| ACC
  CONF -->|no| DROP["Discard + count"]
  DROP --> CNT{"consecutive rejects<br/>>= freeze_after?"}
  CNT -->|yes| STALE["Mark SymbolStale / pause orders"]
  CNT -->|no| T
```

Risk and pending-order triggers only ever consume **accepted** quotes.

---

## 9. Order lifecycle

```mermaid
stateDiagram-v2
  [*] --> Received
  Received --> Rejected: invalid
  Received --> Validated: checks pass
  Validated --> Accepted: margin ok
  Validated --> Rejected: reject reason
  Accepted --> PartiallyFilled: partial fill
  PartiallyFilled --> Filled: remainder filled
  PartiallyFilled --> Cancelled: cancel remainder
  PartiallyFilled --> Expired: expiry
  Accepted --> Filled: full fill
  Accepted --> Cancelled: cancel
  Accepted --> Expired: expiry
  Filled --> [*]
  Cancelled --> [*]
  Expired --> [*]
  Rejected --> [*]
```

Pending orders add `Pending -> Triggered -> Accepted`; protective orders add `Active -> Triggered`.

---

## 10. Netting position state

```mermaid
stateDiagram-v2
  [*] --> Flat
  Flat --> Long: buy fill
  Flat --> Short: sell fill
  Long --> Long: buy more, VWAP up
  Long --> Short: sell beyond qty, flip
  Long --> Flat: sell qty = qty
  Short --> Short: sell more, VWAP up
  Short --> Long: buy beyond qty, flip
  Short --> Flat: buy qty = qty
  Long --> Long: partial reduce
  Short --> Short: partial reduce
```

Invariant: one net position per (account, symbol); entry price is the qty-weighted average.

---

## 11. Pre-trade validation

```mermaid
flowchart TD
  O["Order command"] --> D{"Duplicate client order id?"}
  D -->|yes| R1["Reject DUPLICATE_ORDER_ID"]
  D -->|no| A{"Account active?"}
  A -->|no| R2["Reject ACCOUNT_INACTIVE"]
  A -->|yes| S{"Symbol known, session open,<br/>not stale/frozen?"}
  S -->|no| R3["Reject MARKET_CLOSED / SYMBOL_*"]
  S -->|yes| V{"Volume within min/max<br/>and on step?"}
  V -->|no| R4["Reject VOLUME_*"]
  V -->|yes| M{"Free margin sufficient?"}
  M -->|no| R5["Reject NO_MONEY"]
  M -->|yes| OK["Accept order"]
```

---

## 12. Incremental valuation flow

```mermaid
flowchart LR
  Q["Accepted quote for symbol S"] --> P["For each position in S"]
  P --> D["delta = (new - last) * qty * dir * contract_size"]
  D --> U["position.unrealized += delta<br/>position.last = new"]
  U --> AGG["account.floating_pnl += delta (O(1))"]
  AGG --> E["equity = balance + credit + floating_pnl"]
  E --> ML["margin_level = equity / used_margin"]
  ML --> CHK{"below stop-out?"}
  CHK -->|no| DONE["done"]
  CHK -->|yes| SO["atomic stop-out step"]
```

Never rescans all positions on every tick; a background check asserts incremental == full recompute.

---

## 13. Stop-out (atomic)

```mermaid
flowchart TD
  TR["margin_level <= stop_out threshold"] --> SEL["select positions by policy<br/>(netting: single position; else largest-loss/FIFO)"]
  SEL --> CL["close position(s) -> fills + ledger"]
  CL --> REC["recompute equity/margin (delta)"]
  REC --> OK{"margin_level >= target?"}
  OK -->|no| SEL
  OK -->|yes| NBP{"equity < 0?"}
  NBP -->|yes| WO["post NBPWriteOff (balanced)"]
  NBP -->|no| END["done"]
  WO --> END
  Note over TR,END: all inside one apply step; no intermediate state is observable; loop bounded by position count.
```

---

## 14. Ledger posting flow

```mermaid
sequenceDiagram
  autonumber
  participant CMD as Command
  participant LED as Ledger
  participant ID as Idempotency store
  participant EV as Event stream

  CMD->>ID: check (account, op, key)
  alt duplicate
    ID-->>CMD: return original result (no posting)
  else new
    ID->>LED: post transaction (>=2 legs, sum=0 per ccy)
    LED->>EV: LedgerPosted events
    EV-->>CMD: ok + balance
  end
```

---

## 15. Crash recovery / replay

```mermaid
flowchart TD
  START["Node start"] --> SNAP["load latest snapshot"]
  SNAP --> SCAN{"log after snapshot index"}
  SCAN -->|"valid frames"| APPLY["apply commands -> rebuild state"]
  SCAN -->|"torn tail"| TRUNC["discard partial frame + log TORN_TAIL"]
  SCAN -->|"CRC mismatch mid-log"| FAIL["hard fail CORRUPT_LOG<br/>restore from peer/snapshot"]
  TRUNC --> APPLY
  APPLY --> HASH{"state hash == snapshot/peer hash?"}
  HASH -->|yes| READY["ready"]
  HASH -->|no| FAIL2["P1: state divergence, do not serve"]
```

---

## 16. Leader failover

```mermaid
sequenceDiagram
  autonumber
  participant Old as Old Leader
  participant F1 as Follower 1
  participant F2 as Follower 2
  participant C as Client

  Old--xF1: crash / network loss
  F1->>F2: RequestVote(term+1)
  F2-->>F1: vote
  F1->>F1: become leader, commit no-op
  C->>F1: retry in-flight command (idempotency key)
  F1-->>C: ack after commit
  Note over Old,C: committed commands survive; uncommitted in-flight commands are retried idempotently. RTO target < 5 s.
```

---

## 17. Prop-firm rule evaluation

```mermaid
flowchart LR
  EV["Equity / trade events"] --> RE["Rule engine (prop layer)"]
  RE --> R1["profit target"]
  RE --> R2["max daily loss"]
  RE --> R3["max total drawdown"]
  RE --> R4["consistency ratio"]
  RE --> R5["min trading days / phase"]
  R1 --> DEC{"violation or pass?"}
  R2 --> DEC
  R3 --> DEC
  R4 --> DEC
  R5 --> DEC
  DEC -->|violation| CMD1["command: fail / close / block"]
  DEC -->|pass| CMD2["command: advance phase"]
  DEC -->|none| NOP["no action"]
  CMD1 --> LOG["audited event"]
  CMD2 --> LOG
```

Rules never mutate state directly; they emit commands through the same replicated path.

---

## 18. Tenant isolation on a request

```mermaid
sequenceDiagram
  autonumber
  participant M as Tenant Manager
  participant GW as Gateway
  participant ENG as Engine
  participant DB as Postgres

  M->>GW: request + token (tenant_id=T1)
  GW->>GW: enforce scope + tenant claim
  GW->>ENG: command with TenantId=T1
  ENG->>ENG: account key includes TenantId
  ENG-->>GW: result (T1 only)
  GW->>DB: query WHERE tenant_id = T1
  alt token is T2 or query crosses tenants
    GW-->>M: 403 + audit record
  end
```

---

## 19. Copy-trading fan-out (deferred design)

```mermaid
sequenceDiagram
  autonumber
  participant P as Provider account
  participant ENG as Engine
  participant AL as Allocator
  participant S1 as Subscriber A
  participant S2 as Subscriber B

  P->>ENG: fill event
  ENG->>AL: master fill + subscriber snapshot
  AL->>AL: scale by equity pro-rata (fixed point)
  AL->>ENG: child orders for A, B (deterministic order)
  ENG->>S1: fill A
  ENG->>S2: fill B
  Note over AL,ENG: partial master fills allocate proportionally; residual posted, never lost.
```

---

## 20. Multi-shard topology (Phase D)

```mermaid
flowchart TB
  GW["API Gateway / Router"] --> META["Meta Raft group<br/>shard map + tenant map"]
  GW --> SH1["Shard 1<br/>Raft group"]
  GW --> SH2["Shard 2<br/>Raft group"]
  GW --> SH3["Shard 3<br/>Raft group"]
  MD["Market Data Hub"] --> SH1
  MD --> SH2
  MD --> SH3
  SH1 --> W1[("WAL/Snap 1")]
  SH2 --> W2[("WAL/Snap 2")]
  SH3 --> W3[("WAL/Snap 3")]
```

---

## 21. Hot-path threading (performance)

```mermaid
flowchart LR
  subgraph NIC["NIC RSS queues"]
    Q0["queue 0"]
    Q1["queue 1"]
  end

  subgraph C0["Core 0 - isolated"]
    P0["Feed parse (zero-copy)"]
    SEQ["Sequencer + quote recorder"]
    AP["Shard apply (single writer)"]
  end

  subgraph C1["Core 1 - isolated"]
    WALF["WAL + group fsync"]
    AUD["Audit writer (batched)"]
  end

  subgraph C2["Core 2"]
    RK["Risk delta (per symbol)"]
    FAN["Fan-out / edge cache"]
  end

  subgraph C3["Core 3"]
    API["Tokio API / control plane"]
    MET["Metrics scrape"]
  end

  Q0 --> P0 --> SEQ
  Q1 --> RK
  SEQ --> AP
  SEQ --> RK
  AP --> WALF
  AP --> AUD
  AP -. "seqlock state view" .-> API
  SEQ --> FAN
  AP -. "lock-free counters" .-> MET
```

Apply never blocks on disk, network, DB, logging, or metrics; all I/O is handed to pinned
threads via bounded SPSC queues. Details: `23-performance-architecture.md`.
