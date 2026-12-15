# 20 — Glossary

| Term | Meaning |
| --- | --- |
| A-Book | Order routed to an external liquidity provider |
| B-Book | Order filled internally against the broker |
| Raft | Consensus protocol; replicated log + leader election |
| openraft | Rust Raft library used for replication (ADR-004) |
| Command | Client intent submitted to the replicated log |
| Event | Deterministic domain fact derived on apply |
| Seq | Gap-free per-shard ordering number; primary ordering key |
| WAL | Write-ahead log; durable append-only record store |
| Snapshot | Serialized engine state at a log index, for fast recovery |
| Torn tail | Partially written last record after a crash; discarded |
| CRC32C | Checksum on log records for corruption detection |
| Netting | One position per (account, symbol), VWAP entry |
| Hedging | Multiple independent position tickets per symbol |
| VWAP | Volume-weighted average price (netting entry) |
| Equity | Balance + credit + floating P/L |
| Used margin | Capital reserved for open positions |
| Free margin | Equity − used margin |
| Margin level | Equity / used margin × 100 |
| Stop-out | Forced liquidation at a margin-level threshold |
| Margin call | Warning threshold before stop-out |
| NBP | Negative Balance Protection; deficit written off |
| SL / TP | Stop Loss / Take Profit protective orders |
| FOK / IOC | Fill-or-kill / immediate-or-cancel fill policies |
| Requote | Dealer returns a new price instead of filling |
| DOM / L2 | Depth of Market / Level II order book |
| OHLCV | Open-High-Low-Close-Volume bar |
| Spread markup | Broker markup added to raw spread per group |
| Swap | Overnight financing charge/credit |
| EOD | End-of-day batch (swaps, statements rollover) |
| LP | Liquidity Provider |
| FIX | Financial Information eXchange protocol |
| Toxicity | Flow likely to be informed/latency-arbitrage |
| IB | Introducing Broker (commission rebates) |
| MAM | Multi-Account Manager (order allocation) |
| PAMM | Percent Allocation Money Management (pooled) |
| Prop firm | Proprietary trading firm (challenge/funded accounts) |
| Challenge | Prop-firm evaluation phase with rules |
| Drawdown | Peak-to-trough equity decline |
| Idempotency key | Client-supplied key preventing duplicate mutation |
| Audit journal | Append-only hash-chained record of everything |
| Linearizable read | Read reflecting all committed writes |
| ReadIndex / lease | Raft mechanisms for linearizable reads |
| RPO / RTO | Recovery point / time objective |
| WORM | Write Once Read Many storage (tamper-evident) |
| CDC | Change Data Capture (DB replication) |
| Outbox | Transactional outbox pattern for reliable export |
| SLA / SLO | Service level agreement / objective |
| Wasm | WebAssembly (plugin sandbox) |
