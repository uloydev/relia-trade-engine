# 25 — Configuration Contract

Configuration is typed, versioned, validated at startup, and never carries secrets inline.

## 1. Sources and precedence

```
defaults  <  config file (TOML)  <  RELIA_* environment  <  CLI flags
```

- File: `--config /etc/relia/node.toml` (or `RELIA_CONFIG`).
- Env: `RELIA__ENGINE__SHARD_ID=0` (double underscore = nesting).
- Unknown keys are **rejected** (`deny_unknown_fields`). Typos must fail fast.
- Secrets only from env/secret manager: `RELIA_DB_PASSWORD`, `RELIA_TLS_KEY_PEM`, never in TOML.
- The effective config (secrets redacted) and its SHA-256 are logged at startup and included in
  the audit boot record.

## 2. Static vs. dynamic

- **Static (restart required):** shard id, WAL/snapshot paths, Raft node id, bind addresses,
  core pinning.
- **Dynamic (config events, audited):** risk thresholds, leverage caps, spread markup, symbol
  enable/disable, NBP, stop-out policy. These go through commands, not file reloads.

## 3. Keys

### server
| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `server.bind` | string | `"0.0.0.0:8080"` | API listen |
| `server.workers` | integer | `0` | 0 = runtime default |
| `server.request_timeout_ms` | integer | `5000` | API only |
| `server.max_body_bytes` | integer | `1048576` | |
| `server.tls_cert` | path? | null | required in prod |

### engine
| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `engine.shard_id` | integer | `0` | static |
| `engine.tenant_mode` | `"single"\|"multi"` | `"single"` | |
| `engine.max_open_orders` | integer | `1000000` | per shard |
| `engine.max_positions` | integer | `1000000` | per shard |
| `engine.idempotency_window` | integer | `100000` | keys per account |
| `engine.quote_stale_after_ms` | integer | `2000` | |

### raft
| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `raft.node_id` | integer | `1` | unique |
| `raft.voters` | array | `[]` | empty = single voter |
| `raft.election_timeout_ms` | integer | `1000` | |
| `raft.heartbeat_ms` | integer | `100` | |
| `raft.max_payload_entries` | integer | `256` | batching |
| `raft.snapshot_after_entries` | integer | `100000` | |
| `raft.snapshot_interval_s` | integer | `300` | |
| `raft.log_dir` | path | `"data/raft"` | dedicated NVMe |
| `raft.sync` | bool | `true` | majority fsync before commit |

### wal
| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `wal.dir` | path | `"data/wal"` | separate device in prod |
| `wal.fsync` | `"strict"\|"batch"` | `"strict"` | strict = before ack |
| `wal.batch_max_records` | integer | `128` | |
| `wal.batch_max_delay_us` | integer | `200` | |
| `wal.preallocate_bytes` | integer | `1073741824` | 1 GiB segments |
| `wal.o_direct` | bool | `false` | measure first |

### snapshot
| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `snapshot.dir` | path | `"data/snapshot"` | |
| `snapshot.compression` | `"zstd"\|"none"` | `"zstd"` | |
| `snapshot.level` | integer | `3` | zstd level |
| `snapshot.strategy` | `"stop_the_world"\|"double_buffer"` | `"stop_the_world"` | MVP |

### audit
| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `audit.dir` | path | `"data/audit"` | |
| `audit.mode` | `"async"\|"sync"` | `"async"` | bounded lag; sync for strict regimes |
| `audit.max_lag_ms` | integer | `100` | async only |
| `audit.retention_days` | integer | `1825` | 5 years |
| `audit.hash` | string | `"blake3"` | |

### market_data
| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `market_data.feed` | string | `"synthetic"` | adapter id |
| `market_data.feed_url` | string? | null | |
| `market_data.bar_interval_s` | integer | `60` | |
| `market_data.spike.max_jump_ticks` | integer | `50` | per-symbol override allowed |
| `market_data.spike.jump_window_ms` | integer | `1000` | |
| `market_data.spike.min_confirm` | integer | `2` | |
| `market_data.spike.freeze_after` | integer | `5` | |
| `market_data.fanout_buffer` | integer | `65536` | coalesce on overflow |

### risk
| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `risk.margin_call_level_pct` | integer | `100` | |
| `risk.stop_out_level_pct` | integer | `50` | |
| `risk.stop_out_policy` | `"largest_loss"\|"fifo"` | `"largest_loss"` | jurisdiction |
| `risk.nbp_enabled` | bool | `true` | |
| `risk.nbp_floor_minor` | integer | `0` | |
| `risk.max_exposure_per_account_minor` | integer? | null | |

### limits
| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `limits.orders_per_sec` | integer | `20` | per session |
| `limits.modifies_per_sec` | integer | `20` | |
| `limits.max_order_qty_minor` | integer | `10000000000` | |
| `limits.max_open_orders_per_account` | integer | `1000` | |

### api
| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `api.max_page_size` | integer | `500` | |
| `api.cors_origins` | array | `[]` | |
| `api.auth.token_ttl_s` | integer | `3600` | |
| `api.auth.refresh_ttl_s` | integer | `86400` | |

### perf
| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `perf.pin_cores` | bool | `false` | |
| `perf.apply_core` | integer? | null | |
| `perf.feed_core` | integer? | null | |
| `perf.mlock` | bool | `false` | |
| `perf.hugepages` | bool | `false` | |
| `perf.busy_poll_us` | integer | `0` | feed sockets |

### logging / metrics
| Key | Type | Default |
| --- | --- | --- |
| `logging.level` | string | `"info"` |
| `logging.format` | `"json"\|"pretty"` | `"json"` |
| `metrics.bind` | string | `"0.0.0.0:9090"` |
| `metrics.path` | string | `"/metrics"` |

## 4. Example (`config/dev.toml`)

```toml
[server]
bind = "127.0.0.1:8080"

[engine]
shard_id = 0
tenant_mode = "single"

[raft]
node_id = 1
voters = []                 # single voter MVP
sync = true

[wal]
fsync = "strict"
batch_max_records = 64

[audit]
mode = "async"
max_lag_ms = 100

[market_data]
feed = "synthetic"

[risk]
margin_call_level_pct = 100
stop_out_level_pct = 50
nbp_enabled = true

[logging]
level = "debug"
format = "pretty"
```

## 5. Validation rules

- Reject: zero/negative leverage, stop-out ≥ margin-call, stop-out outside 1..=100, empty feed
  id for non-synthetic, WAL dir == snapshot dir on the same device in prod (warn), Raft voter id
  collisions, unknown compression.
- Warn: `wal.fsync = "batch"` in prod, `audit.mode = "async"` with retention > 0, disabled NBP
  in a jurisdiction that requires it (policy check).
- Secrets are never echoed; redaction list is explicit and tested.

## 6. Profiles

| Profile | File | Purpose |
| --- | --- | --- |
| dev | `config/dev.toml` | local, synthetic feed, verbose |
| test | `config/test.toml` | CI, fake clock, temp dirs |
| staging | `config/staging.toml` | prod-like, real feed, chaos |
| prod | `/etc/relia/node.toml` | secrets from env/manager |
