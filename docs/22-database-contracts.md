# 22 — Database & Storage Contracts

Two stores, two contracts, one rule: **the engine never writes SQL**.

| Store | Role | Authority |
| --- | --- | --- |
| Raft WAL + snapshots | command log, engine state | validated snapshot + **committed** prefix; not the physical log tip |
| Audit journal | hash-chained event record | derived, tamper-evident |
| PostgreSQL | control plane + read projections | **derived / rebuildable** |

Postgres is **never** in the order path. Projections are rebuilt from events; the engine does not
block on the database. Any table marked `-- projection` may be truncated and rebuilt.

---

## 1. Encoding contract (all stores)

| Concept | Encoding | Rule |
| --- | --- | --- |
| Money / price / qty | `BIGINT` minor units | scale declared per symbol/currency; no floats anywhere |
| API JSON amounts | decimal **strings** (`"1.23456"`) | never JSON numbers for money |
| Currency | `CHAR(3)` ISO 4217 | uppercase |
| Time (SQL) | `TIMESTAMPTZ` | UTC |
| Time (engine) | `u64` microseconds from epoch | monotonic-backed |
| IDs (engine) | `BIGINT` per-shard counters | deterministic |
| IDs (control plane) | `UUID` | random allowed outside engine |
| Ordering | `seq BIGINT` | gap-free per shard; never use time to order |
| Booleans | `BOOLEAN` | no 0/1 magic |
| Enumerations | `TEXT` + `CHECK` | avoids painful PG enum migrations |

Scale metadata lives on `symbols` (`price_scale`, `qty_scale`) and per account currency
(`money_scale`, default 2 for USD).

---

## 2. PostgreSQL — control plane and projections

### 2.1 Tenancy and identity

```sql
CREATE TABLE tenants (
  id            UUID PRIMARY KEY,
  engine_tenant_id INTEGER NOT NULL UNIQUE,   -- compact id used by the engine
  code          TEXT NOT NULL UNIQUE,
  name          TEXT NOT NULL,
  status        TEXT NOT NULL DEFAULT 'active'
                CHECK (status IN ('active','suspended','archived')),
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE client_groups (
  id              UUID PRIMARY KEY,
  tenant_id       UUID NOT NULL REFERENCES tenants(id),
  name            TEXT NOT NULL,
  leverage        INTEGER NOT NULL CHECK (leverage > 0),
  margin_model    TEXT NOT NULL DEFAULT 'fixed'
                  CHECK (margin_model IN ('fixed','tiered','spread')),
  spread_markup_bps INTEGER NOT NULL DEFAULT 0 CHECK (spread_markup_bps >= 0),
  commission      JSONB NOT NULL DEFAULT '{}'::jsonb,
  swap_profile    JSONB NOT NULL DEFAULT '{}'::jsonb,
  execution_profile TEXT NOT NULL DEFAULT 'instant',
  enabled         BOOLEAN NOT NULL DEFAULT TRUE,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, name)
);

CREATE TABLE users (
  id            UUID PRIMARY KEY,
  tenant_id     UUID NOT NULL REFERENCES tenants(id),
  login         TEXT NOT NULL,
  password_hash TEXT NOT NULL,
  role          TEXT NOT NULL
                CHECK (role IN ('client','investor','dealer','manager','tenant_admin')),
  totp_secret   TEXT,
  status        TEXT NOT NULL DEFAULT 'active'
                CHECK (status IN ('active','locked','disabled')),
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, login)
);
```

### 2.2 Accounts and engine mapping

```sql
CREATE TABLE accounts (
  id             UUID PRIMARY KEY,
  tenant_id      UUID NOT NULL REFERENCES tenants(id),
  group_id       UUID NOT NULL REFERENCES client_groups(id),
  user_id        UUID REFERENCES users(id),
  currency       CHAR(3) NOT NULL,
  money_scale    SMALLINT NOT NULL DEFAULT 2 CHECK (money_scale BETWEEN 0 AND 8),
  leverage       INTEGER NOT NULL CHECK (leverage > 0),
  status         TEXT NOT NULL DEFAULT 'active'
                 CHECK (status IN ('active','margin_call','stop_out','suspended','closed')),
  -- cached projection of the engine ledger; authoritative value is in the engine
  balance_minor  BIGINT NOT NULL DEFAULT 0,
  credit_minor   BIGINT NOT NULL DEFAULT 0,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE account_engine_map (
  account_id        UUID PRIMARY KEY REFERENCES accounts(id),
  shard_id          INTEGER NOT NULL CHECK (shard_id >= 0),
  engine_account_id BIGINT NOT NULL,
  UNIQUE (shard_id, engine_account_id)
);
```

### 2.3 Symbols registry (projection of the versioned registry)

```sql
CREATE TABLE symbols (
  symbol_id      BIGINT PRIMARY KEY,
  asset_class    TEXT NOT NULL
                 CHECK (asset_class IN ('fx','index','commodity','crypto','future')),
  name           TEXT NOT NULL UNIQUE,
  price_scale    SMALLINT NOT NULL CHECK (price_scale BETWEEN 0 AND 8),
  qty_scale      SMALLINT NOT NULL CHECK (qty_scale BETWEEN 0 AND 8),
  tick_size_minor BIGINT NOT NULL CHECK (tick_size_minor > 0),
  contract_size  BIGINT NOT NULL CHECK (contract_size > 0),
  min_qty_minor  BIGINT NOT NULL,
  max_qty_minor  BIGINT NOT NULL,
  qty_step_minor BIGINT NOT NULL CHECK (qty_step_minor > 0),
  profit_ccy     CHAR(3) NOT NULL,
  margin_ccy     CHAR(3) NOT NULL,
  margin_model   TEXT NOT NULL DEFAULT 'fixed',
  sessions       JSONB NOT NULL DEFAULT '{}'::jsonb,
  version        INTEGER NOT NULL DEFAULT 1,
  effective_from TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (min_qty_minor <= max_qty_minor)
);

CREATE TABLE symbol_overrides (               -- per-tenant naming/spread
  tenant_id        UUID NOT NULL REFERENCES tenants(id),
  symbol_id        BIGINT NOT NULL REFERENCES symbols(symbol_id),
  display_name     TEXT NOT NULL,
  spread_markup_bps INTEGER NOT NULL DEFAULT 0 CHECK (spread_markup_bps >= 0),
  enabled          BOOLEAN NOT NULL DEFAULT TRUE,
  PRIMARY KEY (tenant_id, symbol_id)
);
```

### 2.4 Trading projections

```sql
CREATE TABLE orders (                         -- projection
  order_id             BIGINT PRIMARY KEY,
  tenant_id            UUID NOT NULL,
  account_id           UUID NOT NULL,
  symbol_id            BIGINT NOT NULL,
  client_order_id      TEXT NOT NULL,
  side                 TEXT NOT NULL CHECK (side IN ('buy','sell')),
  order_type           TEXT NOT NULL
                       CHECK (order_type IN ('market','limit','stop','stop_limit')),
  qty_minor            BIGINT NOT NULL CHECK (qty_minor > 0),
  limit_price_minor    BIGINT,
  state                TEXT NOT NULL
                       CHECK (state IN ('received','validated','accepted','partially_filled',
                                        'filled','cancelled','expired','rejected')),
  filled_qty_minor     BIGINT NOT NULL DEFAULT 0 CHECK (filled_qty_minor >= 0),
  avg_fill_price_minor BIGINT,
  reject_reason        TEXT,
  created_seq          BIGINT NOT NULL,
  updated_seq          BIGINT NOT NULL,
  created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (account_id, client_order_id),
  CHECK (filled_qty_minor <= qty_minor)
);

CREATE INDEX orders_by_account_state ON orders (tenant_id, account_id, state);
CREATE INDEX orders_by_symbol_seq    ON orders (symbol_id, created_seq);

CREATE TABLE deals (                          -- projection, append-only
  deal_id            BIGINT PRIMARY KEY,
  order_id           BIGINT NOT NULL,
  tenant_id          UUID NOT NULL,
  account_id         UUID NOT NULL,
  symbol_id          BIGINT NOT NULL,
  side               TEXT NOT NULL CHECK (side IN ('buy','sell')),
  qty_minor          BIGINT NOT NULL CHECK (qty_minor > 0),
  price_minor        BIGINT NOT NULL,
  commission_minor   BIGINT NOT NULL DEFAULT 0,
  realized_pnl_minor BIGINT NOT NULL DEFAULT 0,
  executed_seq       BIGINT NOT NULL,
  executed_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX deals_by_account_seq ON deals (tenant_id, account_id, executed_seq);

CREATE TABLE positions (                      -- projection, current netting state
  tenant_id            UUID NOT NULL,
  account_id           UUID NOT NULL,
  symbol_id            BIGINT NOT NULL,
  qty_minor            BIGINT NOT NULL,        -- signed: long > 0, short < 0
  entry_price_minor    BIGINT NOT NULL,
  unrealized_pnl_minor BIGINT NOT NULL DEFAULT 0,
  updated_seq          BIGINT NOT NULL,
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (account_id, symbol_id)
);
```

### 2.5 Ledger (append-only projection) and balances

```sql
CREATE TABLE ledger_entries (
  ledger_id       BIGINT PRIMARY KEY,
  txn_id          UUID NOT NULL,              -- UUIDv8 derived from (shard_id, seq)
  tenant_id       UUID NOT NULL,
  account_id      UUID NOT NULL,
  entry_type      TEXT NOT NULL
                  CHECK (entry_type IN ('deposit','withdrawal','adjustment','commission',
                                        'swap','realized_pnl','nbp_writeoff','ib_rebate',
                                        'chargeback','subscription')),
  currency        CHAR(3) NOT NULL,
  debit_minor     BIGINT NOT NULL DEFAULT 0 CHECK (debit_minor >= 0),
  credit_minor    BIGINT NOT NULL DEFAULT 0 CHECK (credit_minor >= 0),
  idempotency_key TEXT NOT NULL,
  engine_seq      BIGINT NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  -- exactly one side per leg
  CHECK ((debit_minor = 0) <> (credit_minor = 0)),
  UNIQUE (account_id, idempotency_key, entry_type)
);

CREATE INDEX ledger_by_account_seq ON ledger_entries (tenant_id, account_id, engine_seq);

CREATE TABLE balance_snapshots (              -- projection for fast reads
  account_id        UUID NOT NULL,
  as_of_seq         BIGINT NOT NULL,
  currency          CHAR(3) NOT NULL,
  balance_minor     BIGINT NOT NULL,
  credit_minor      BIGINT NOT NULL,
  equity_minor      BIGINT NOT NULL,
  used_margin_minor BIGINT NOT NULL,
  free_margin_minor BIGINT NOT NULL,
  margin_level_bps  INTEGER,                  -- NULL = infinite (no used margin)
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (account_id, as_of_seq)
);
```

Append-only enforcement (run once, outside migrations):

```sql
REVOKE UPDATE, DELETE ON ledger_entries, deals FROM PUBLIC;
```

### 2.6 Prop-firm challenges

```sql
CREATE TABLE challenges (
  id                    UUID PRIMARY KEY,
  tenant_id             UUID NOT NULL,
  account_id            UUID NOT NULL,
  phase                 SMALLINT NOT NULL DEFAULT 1 CHECK (phase BETWEEN 1 AND 3),
  status                TEXT NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active','passed','failed','reset')),
  initial_balance_minor BIGINT NOT NULL,
  profit_target_minor   BIGINT NOT NULL,
  max_daily_loss_minor  BIGINT NOT NULL,
  max_drawdown_minor    BIGINT NOT NULL,
  consistency_bps       INTEGER NOT NULL DEFAULT 0,
  started_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
  ended_at              TIMESTAMPTZ
);

CREATE TABLE challenge_rule_events (          -- append-only
  id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  challenge_id   UUID NOT NULL REFERENCES challenges(id),
  rule_code      TEXT NOT NULL
                 CHECK (rule_code IN ('profit_target','daily_loss','max_drawdown',
                                      'consistency','min_days','phase')),
  observed_minor BIGINT,
  limit_minor    BIGINT,
  violated       BOOLEAN NOT NULL,
  engine_seq     BIGINT NOT NULL,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX challenge_rules_by_challenge ON challenge_rule_events (challenge_id, created_at);
```

### 2.7 Payments and subscriptions

```sql
CREATE TABLE payment_intents (
  id              UUID PRIMARY KEY,
  tenant_id       UUID NOT NULL,
  account_id      UUID NOT NULL,
  direction       TEXT NOT NULL CHECK (direction IN ('deposit','withdrawal')),
  amount_minor    BIGINT NOT NULL CHECK (amount_minor > 0),
  currency        CHAR(3) NOT NULL,
  psp             TEXT NOT NULL,
  psp_ref         TEXT,
  status          TEXT NOT NULL DEFAULT 'requested'
                  CHECK (status IN ('requested','approved','paid','failed','cancelled','chargeback')),
  idempotency_key TEXT NOT NULL UNIQUE,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE psp_events (                     -- raw webhook log, idempotent
  id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  psp          TEXT NOT NULL,
  event_id     TEXT NOT NULL,
  payload      JSONB NOT NULL,
  received_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  processed_at TIMESTAMPTZ,
  UNIQUE (psp, event_id)
);

CREATE TABLE subscriptions (
  id             UUID PRIMARY KEY,
  tenant_id      UUID NOT NULL,
  account_id     UUID NOT NULL,
  plan_code      TEXT NOT NULL,
  status         TEXT NOT NULL DEFAULT 'active'
                 CHECK (status IN ('active','past_due','revoked','cancelled')),
  price_minor    BIGINT NOT NULL,
  currency       CHAR(3) NOT NULL,
  period         TEXT NOT NULL CHECK (period IN ('monthly','annual')),
  next_charge_at TIMESTAMPTZ,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE entitlements (
  tenant_id          UUID NOT NULL,
  account_id         UUID NOT NULL,
  entitlement_code   TEXT NOT NULL,            -- e.g. L2_exchange_data, research_feed, VIP
  source_subscription UUID REFERENCES subscriptions(id),
  granted_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  revoked_at         TIMESTAMPTZ,
  PRIMARY KEY (account_id, entitlement_code)
);
```

### 2.8 Audit index, outbox, idempotency, projection state

```sql
CREATE TABLE audit_index (                    -- pointers into the WORM journal
  shard_id   INTEGER NOT NULL,
  seq        BIGINT NOT NULL,
  event_type TEXT NOT NULL,
  hash       BYTEA NOT NULL,                  -- H(prev_hash || record)
  prev_hash  BYTEA,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (shard_id, seq)
);

CREATE TABLE outbox (                         -- transactional outbox for SQL/CDC export
  id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  aggregate_type TEXT NOT NULL,
  aggregate_id   TEXT NOT NULL,
  event_type     TEXT NOT NULL,
  payload        JSONB NOT NULL,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at   TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE idempotency_keys (               -- control-plane command dedup
  scope      TEXT NOT NULL,                   -- e.g. 'deposit:account:<uuid>'
  key        TEXT NOT NULL,
  result     JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (scope, key)
);

CREATE TABLE projection_state (               -- how far each read model has consumed
  projection   TEXT PRIMARY KEY,
  last_seq     BIGINT NOT NULL,
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### 2.9 ER diagram

```mermaid
erDiagram
  TENANTS ||--o{ CLIENT_GROUPS : has
  TENANTS ||--o{ USERS : has
  TENANTS ||--o{ ACCOUNTS : has
  CLIENT_GROUPS ||--o{ ACCOUNTS : groups
  USERS ||--o{ ACCOUNTS : owns
  ACCOUNTS ||--|| ACCOUNT_ENGINE_MAP : maps
  ACCOUNTS ||--o{ ORDERS : places
  ORDERS ||--o{ DEALS : fills
  ACCOUNTS ||--o{ POSITIONS : holds
  ACCOUNTS ||--o{ LEDGER_ENTRIES : posts
  ACCOUNTS ||--o{ BALANCE_SNAPSHOTS : snapshots
  ACCOUNTS ||--o{ CHALLENGES : runs
  CHALLENGES ||--o{ CHALLENGE_RULE_EVENTS : emits
  ACCOUNTS ||--o{ PAYMENT_INTENTS : pays
  ACCOUNTS ||--o{ SUBSCRIPTIONS : subscribes
  SUBSCRIPTIONS ||--o{ ENTITLEMENTS : grants
  SYMBOLS ||--o{ ORDERS : traded
  SYMBOLS ||--o{ DEALS : traded
  SYMBOLS ||--o{ POSITIONS : held
  TENANTS ||--o{ SYMBOL_OVERRIDES : names
  SYMBOLS ||--o{ SYMBOL_OVERRIDES : overrides
```

### 2.10 Tenant isolation (RLS, optional but recommended)

```sql
ALTER TABLE accounts ENABLE ROW LEVEL SECURITY;
CREATE POLICY accounts_tenant_isolation ON accounts
  USING (tenant_id = current_setting('relia.tenant_id')::uuid);
```

The gateway sets `relia.tenant_id` per transaction. Engine tables are shard-local, not RLS.

### 2.11 Projection rules

- Every `-- projection` table is rebuilt by replaying events from `seq 0` or from a snapshot.
- `projection_state.last_seq` must equal the engine's applied seq before serving reads
  (readiness gate). A lagging projection serves stale reads with an explicit `stale=true`.
- Projections never write back to the engine. Control-plane actions become **commands**, not SQL.

---

## 3. Engine storage contracts

### 3.1 WAL file and frame

`wal.log` and `wal.meta` below describe the shipped strict layout. The segmented candidate
in §3.1.3 is a separate format; it does not reinterpret these files.

File header (16 bytes), little-endian:

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 4 | magic `0x52454C31` (`REL1`) |
| 4 | 2 | format version |
| 6 | 2 | shard id |
| 8 | 4 | reserved (0) |
| 12 | 4 | header CRC32C |

Frame:

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 4 | payload length `u32` |
| 4 | 8 | `seq u64` |
| 12 | 8 | `term u64` |
| 20 | 2 | record type `u16` (1=command, 2=noop, 3=membership, 4=snapshot-marker) |
| 22 | N | payload (versioned postcard bytes) |
| 22+N | 4 | CRC32C over bytes `[4 .. 22+N]` |

Bit 15 of the record type marks a payload prefix containing the little-endian `u64` Raft leader
ID. The prefix counts toward payload length and CRC; the rest is the original payload. Old
unmarked frames imply leader node 1. Upgrade every voter before using multiple leader IDs.

Rules: append-only; fsync before ack (strict default); a torn tail (short frame or bad CRC at
EOF) is discarded and logged; a CRC mismatch **not** at the tail is `CORRUPT_LOG` (hard fail).

#### 3.1.1 Command log payload versions

Command frames (`RecordType::Command`) carry a versioned postcard payload. The first `u16`
selects the decoder:

- `v = 1` (`LogCommand`): `{v: 1, ts_micros, term, command}`. Kept unchanged for existing WAL
  frames and single-command Raft writes. Entry response is a postcard `CommandResponse`.
- `v = 2` (`LogBatch`): `{v: 2, items: [{ts_micros, command}, ...]}`. Applied in item order with
  the entry's term and each item's timestamp; idempotency, event sequence, and gap checks are
  identical to sequential commands. Entry response is a postcard `Vec<CommandResponse>`.
  Empty batches and unknown versions fail closed.

Group commit writes v1 for one drained command and v2 for multi-command batches.

#### 3.1.2 Metadata file `wal.meta` v2

Raft vote, purged, and committed pointers are stored in two fixed 512-byte slots written
alternately with `pwrite` and one `fsync` on an existing file. Creation and legacy conversion
use durable atomic replacement. An optional postcard suffix stores purged and committed leader
IDs; without it those IDs default to node 1. Each slot is:

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 4 | magic `RM2S` |
| 4 | 2 | format version 2 |
| 6 | 2 | reserved (0) |
| 8 | 8 | monotonically increasing slot sequence `u64` |
| 16 | 4 | payload length `u32` |
| 20 | N | postcard `PersistedMeta` |
| 508 | 4 | CRC32C over slot bytes `4..508` |

Writes reuse the slot that does not hold the newest valid sequence. The loader accepts legacy v1
`RMET` files, picks the valid v2 slot with the highest sequence, and fails closed if no slot is
valid. Field semantics (vote, purged, committed) are unchanged. In-process `MetaStore` caches the
next slot/sequence after the first read; `load()` refreshes the cache. Duplicate `save_vote`,
`save_committed`, and `purge` metadata values are skipped without another write.

WAL appends use `pwrite` at the tracked offset, reuse an encode scratch buffer, and best-effort
preallocate extents with Linux `fallocate(FALLOC_FL_KEEP_SIZE)`; every append still ends with
`sync_all`.

#### 3.1.3 Segmented WAL candidate

These are requirements, not a shipped file format or selector. Initialization requires an
explicit opt-in and an empty disposable Linux fixture. Reopen only a recognized candidate
store of the expected version and shard. Refuse legacy, mixed and unknown layouts without
writing. The layout must also prevent an unmodified legacy executable from creating a blank
`wal.log` over it. Test that fence with the actual control binary on a sacrificial copy.
Rollback means stop, preserve evidence, discard the fixture and recreate it in strict legacy
mode. Never point the old writer at candidate bytes. Command batches, upcasters and snapshot
schema stay unchanged.

**Segment chain.** Prepare 64 MiB files by writing zeros in 1 MiB chunks off the append path,
syncing the file and durably publishing its directory entry. Bound ready and in-progress
allocations; reserve space for active, ready and pinned files plus snapshots. Identify ready,
active and sealed generations by durable chain metadata, not filename order. Activation and
sealing require file and directory barriers; never overwrite an older generation. Each frame
has a 24-byte little-endian `RLWA` header with version, type, reserved field, epoch, length and
CRC32C over the header prefix and payload. Check sizes before allocating, rotating or encoding;
chunk a legal 64 MiB payload with an explicit end-of-record boundary. A partial record cannot
advance the log tip.

**Writer and commit hints.** One bounded writer owns appends and vote, conflict-truncation,
purge and hint updates in order. Reserve count and byte capacity before publishing readable
entries; persist a vote before a dependent entry becomes visible. Complete each append once,
in order, only after the required syncs, even across rotation. An empty append cannot pass
pending I/O. `LogFlushed` advances the durable tip, not the known committed prefix.

The segmented strict control must sync each changed commit marker. In the piggyback arm, only
Raft's known committed prefix can supply a hint. Validate the full `LogId` (term, leader node
ID, index) against the durable history; reject regression, conflicting identity at the same
index, or a hint beyond the durable prefix. Coalesce only compatible updates and preserve
their order across votes, truncation, membership and purge. `None` (no known commit) is an
explicit update to validate and test, distinct from no pending update; it cannot erase a proven
prefix. Sync the pending hint with the next eligible operation or flush it on an **absolute
25 ms deadline from the first dirty hint**. Later updates do not reset this deadline. Count
idle hint-only flushes separately. Neither the timer nor the persisted hint authorizes an ACK.

**Replay and reclamation.** A readable tip can lead a durable tip, which can include entries
Raft never committed. On reopen, use the validated snapshot and matching persisted hint as
local commit evidence, not the last decodable entry. Require a fresh quorum fence and local
apply before serving, as specified in [the restart procedure](07-persistence-replication.md#61-candidate-restart-prove-the-prefix-before-serving).
`WalLogStore::pin_snapshot_tail` must pin immutable ranges only through an already committed,
applied cut; force a hint sync for that cut if needed. `CoreStateMachine` reconstruction must
stream those ranges without observers. Durably publish the covering snapshot and purge boundary
before unlinking any redundant generation below the new base. Retain or checkpoint the last vote, membership
and log identity, commit hint and purge boundary before deleting their last records.

**Follower snapshot install (fixture identity v3).** The writer flushes any pending hint, then
syncs an install intent naming the old and new snapshots by full `LogId` and BLAKE3 digest of
the exact stored body. No other WAL update may pass the intent. The writer publishes the staged
snapshot, syncs its directory and installs the state, then syncs the resolution before reporting
success. It keeps a suffix only if the local entry at the installed cut has the same full ID.
The vote survives. This is a logical purge; physical epoch reclamation is the checkpointed
protocol below.

On reopen, the verified `snapshot.bin` resolves an unfinished intent. Exact new bytes finish
the install; exact old bytes (including absence if no old snapshot existed) abort it. Recovery
resyncs the chosen file, if any, and its directory before syncing the resolution. Neither a
temporary file nor a matching index alone suffices. Any other image fails closed. The stopped
verifier makes the same comparison in memory and never writes a resolution on the evidence copy.

**Checkpointed reclamation (fixture identity v3).** A purge persists its record and any changed
hint before reclamation starts. The writer then seals the active epoch, activates the next
prepared epoch, and atomically publishes `segments/checkpoint` containing the fixture identity,
new base epoch, chain seed, exact serialized logical state, and a BLAKE3 digest. That state
retains the latest vote, purge boundary, known committed prefix and persisted hint, installed
snapshot stamp, and every retained log entry. Only after the checkpoint file and directory are
synced does the writer unlink epochs below the new base. A nonzero temp checkpoint is ignored and
removed on writable recovery, never treated as published. A stale epoch below the base is
redundant and ignored by stopped inspection, then removed on writable recovery. Missing,
tampered, misaddressed or over-budget checkpoint data fails closed.

An immutable snapshot pin owns the checkpoint bytes selected at pin time plus open handles to
its contiguous epoch range. Reclamation may unlink epochs below a new base while pins exist:
unlinked open handles still serve validated pinned replay, old checkpoint bytes stay owned by the
pin, and named epoch files remain bounded. The checkpoint file is capped at 256 MiB of state; a
larger state leaves the log unreclaimed rather than failing the purge. Recovery with a checkpoint
initializes logical state from it before replaying records from the base epoch; the genesis file
remains for fixture identity and clean-marker binding.

**Refusal to recover.** Validate shard/version, epoch chain, frame length and CRC, complete
records, control ordering, full log identities, zero padding and snapshot coverage. A zero
magic word with later nonzero bytes is not EOF. Ignore only provably unused space or an
incomplete tail proven safe under the fault model. CRC failure in a sealed segment, a proven
durable prefix or an ambiguous active tail must fail closed: a torn unacknowledged append
and later damage to an acknowledged entry can look alike. Preserve the stopped copy and
restore from a trusted peer rather than trimming by hand. ENOSPC, write/sync/rotation error,
worker panic or channel loss must stop the **store/node**, revoke readiness, fail pending
completions and reject new work. Do not continue serving with a dead writer.

### 3.2 Command envelope (payload of a log frame)

```json
{
  "v": 1,
  "command_id": "0b6f5c1e-9f0a-4c2d-9b7a-2f1c3d4e5f60",
  "idempotency_key": "acct:42:order:0007",
  "tenant_id": 1,
  "shard_id": 0,
  "account_id": 42,
  "type": "PlaceOrder",
  "issued_at_micros": 0,
  "payload": {
    "client_order_id": "c-0007",
    "symbol_id": 1001,
    "side": "buy",
    "order_type": "market",
    "qty_minor": 100000000,
    "limit_price_minor": null
  }
}
```

`issued_at_micros` is informational only; ordering is `seq`. `idempotency_key` is required for
every mutating command.

### 3.3 Event envelope (audit journal record)

```json
{
  "v": 1,
  "seq": 9001,
  "shard_id": 0,
  "term": 7,
  "ts_micros": 1734268800123456,
  "type": "OrderFilled",
  "causation_id": "0b6f5c1e-9f0a-4c2d-9b7a-2f1c3d4e5f60",
  "payload": {
    "order_id": 10077,
    "account_id": 42,
    "symbol_id": 1001,
    "side": "buy",
    "qty_minor": 100000000,
    "price_minor": 110005000,
    "commission_minor": 0
  },
  "prev_hash": "blake3:...",
  "hash": "blake3:..."
}
```

`hash = BLAKE3(prev_hash || canonical_json(record_without_hash))`. The chain is per shard.

### 3.4 Snapshot manifest

```json
{
  "v": 1,
  "shard_id": 0,
  "schema_version": 7,
  "last_applied_seq": 9000,
  "last_log_index": 9123,
  "last_log_term": 7,
  "quote_seqs": { "1001": 884421, "1002": 55120 },
  "state_hash": "blake3:...",
  "created_at_micros": 1734268800000000,
  "compression": "zstd",
  "body_checksum": "crc32c:..."
}
```

`quote_seqs` pins the last consumed market-data sequence per symbol; replay continues from there
so tick-driven state (floating P/L, stop-outs) reproduces exactly.

### 3.5 State hash

- Canonical encoding: deterministic byte order, sorted map keys, integers only, no floats,
  no locale, no timestamps not in the event stream.
- Hash: BLAKE3 over the canonical bytes.
- Every snapshot records `state_hash`; nodes in the same term with the same applied seq must
  match. A mismatch is P1 (`engine_state_hash_mismatch_total`), never silently reconciled.

### 3.6 Market-data quote stream contract

Separate durable, per-symbol sequenced stream (not Raft):

| Field | Type |
| --- | --- |
| `symbol_id` | `u32` |
| `quote_seq` | `u64` per symbol |
| `bid_minor`, `ask_minor` | `i64` fixed point |
| `source_ts_micros` | `u64` |
| `accepted` | bool (post spike filter) |
| `crc32c` | `u32` |

Recorded once, consumed by live and replay identically. Rejected ticks are counted and emit
`TickRejected`; spike-held ticks may quarantine a symbol (`SymbolTradingHalted`) until confirming
prices recover it (`SymbolTradingResumed`). Accepted quotes deterministically aggregate into
one-minute OHLCV bars (`BarClosed`, volume = accepted tick count).

---

## 4. Migration and compatibility rules

Schema v7 adds dealing breakers, exposure limits, position modes, and hedge tickets. The node
can open v1 through v6 snapshots. It defaults the new fields when upcasting older data.

1. **Postgres:** versioned migrations (`migrations/NNNN_*.sql`), expand → backfill → contract.
   Never drop/rename a column in the same release that stops writing it.
2. **Events:** additive fields only within a version; a version bump requires an upcaster and a
   replay test. Historical event meaning is never rewritten.
3. **WAL:** format version in the file header; unknown major = refuse to open.
4. **Snapshots:** `schema_version` gating; a node refuses to load a snapshot it cannot upcast.
   Schema v4 added the deterministic `client_orders` duplicate-order index; schema v5 added the
   per-symbol `position_holders` index and replaced stored idempotency payloads with a 32-byte
   BLAKE3 fingerprint of the canonical postcard `Command`. Schema v6 adds conversion rates,
   broker/group/account override layers, market spike/bar state, closed bars, and FX conversion
   legs, and extends `SymbolSpec` with asset class, spread markup, rounding, execution profile,
   and spike-filter contract fields. v1-v5 snapshots upcast by rebuilding indexes from orders and
   accounts, computing idempotency fingerprints from legacy commands, and defaulting the new
   registry/market fields.
5. **openraft:** pinned minor; upgrade is an explicit bit with a cluster upgrade drill.
6. **Projections:** every schema change ships with a rebuild test from `seq 0`.

## 5. Contract tests (CI)

- Ledger projection balances to zero per `txn_id` and per currency.
- `projection_state.last_seq == engine applied seq` in e2e.
- Rebuild-from-zero equals incremental projection (hash compare).
- WAL frame round-trip + fuzz + torn-tail recovery.
- Command/event JSON validates against the versioned schema.
- Money columns: no `REAL`/`DOUBLE`/`NUMERIC` in money columns (lint query on catalog).

## 6. SQL projection delivery (Bit 22)

Apply `migrations/0001_trading_projection.sql` to a dedicated projection database. Provision the
tenant, account, and `account_engine_map` rows before importing batches. SQL-side identities map
to existing accounts, never guessed IDs.

Set `RELIA_SQL_EXPORT=1` on a standalone node to spool committed projections to
`$RELIA_DATA_DIR/export/spool`. The exporter publishes a durable SQL transaction before advancing
its local checkpoint. Use one publisher and one checkpoint per shard and destination. Apply each
shard's files in filename order with `psql -v ON_ERROR_STOP=1 -f <file>`, stopping on the first
failure. The database watermark makes retries safe and rejects gaps. Keep pending files until
database application succeeds. `export_lag_seq` measures spool lag, not database delivery lag.
To rebuild into a fresh database, start with a fresh export checkpoint and spool.
