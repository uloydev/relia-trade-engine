# Benchmark Hardware Baseline

Every latency/throughput number in docs or releases must name the hardware below and the exact
build profile. Update this file when the benchmark host changes; keep history in git.

## Target host (to be provisioned)

| Item | Value |
| --- | --- |
| CPU | _fill: model, base/boost GHz, physical cores, SMT_ |
| Topology | _fill: NUMA nodes, L3 size_ |
| RAM | _fill: size, speed, channels_ |
| WAL disk | _fill: NVMe model, PCIe gen, measured fsync latency_ |
| Snapshot disk | _fill: device (separate from WAL)_ |
| NIC | _fill: model, queues, 10/25/100GbE_ |
| Kernel | _fill: uname -r, tuned profile_ |
| Isolation | `isolcpus`, `nohz_full`, IRQ affinity, governor=performance |
| Hugepages | _fill: 2MB count / THP setting_ |
| Rust | pinned by `rust-toolchain.toml` |
| Profile | `--release` (lto=fat, codegen-units=1) |

## Current dev host (not a release baseline)

Results from this host are labeled `"hardware": "dev"` and must not be stored as release
baselines or quoted as SLO evidence.

| Item | Value |
| --- | --- |
| Host id | `pt-sod-IdeaPad-Slim-3-14IAH8` |
| CPU | 12th Gen Intel(R) Core(TM) i5-12450H, 8 cores / 12 threads, 1 socket |
| Topology | 1 NUMA node, 12 MiB L3 |
| RAM | 15 GiB total, swap enabled |
| WAL disk | `/dev/nvme0n1p5`, ext4; dev sample fsync p50 ~1022 us, p99 ~1295 us |
| Snapshot disk | same root ext4 filesystem as WAL |
| NIC | dev laptop host, not pinned |
| Kernel | Linux 7.0.0-44-generic Ubuntu 24.04, PREEMPT_DYNAMIC |
| Isolation | none (no isolcpus, nohz_full, or IRQ affinity) |
| Hugepages | system default |
| Rust | rustc 1.100.1, pinned by `rust-toolchain.toml` |
| Profile | `--release` (lto=fat, codegen-units=1) |

## Rule

No benchmark result is accepted without: host id, git SHA, build profile, workload, percentiles
(p50/p99/p999/max), throughput, and duration. Coordinated-omission correction is mandatory for
latency harnesses.

## Suites

| Suite | Workload | Primary metric |
| --- | --- | --- |
| `orders_apply` | 1000 market orders applied in memory | apply p99 |
| `valuation` | 10k open positions, one symbol quote tick per sample | valuation tick p99 |
| `replay` | 10k recorded commands replayed | replay command p99 |
| `wal_append_fsync_batch` | 100 batches of 10 WAL records with strict fsync | batch fsync p99 |
| `raft_single_commit` | 100 single-voter openraft deposit commits | commit p99 |
| `ticks` | 50k–500k synthetic quotes/s, 100 symbols | ingest p99, drops |
| `orders` | burst 10k market orders | ack p99, apply p99 |
| `stopout` | mass margin breach | liquidation completion time |
| `raft-3` | 3 voters same DC | commit p99, failover RTO |
| `snapshot` | 1M accounts / 10M positions | snapshot duration, pause |
| `fanout` | 10k clients, market watch | bytes/s per client, CPU/client |

## Regression policy

- CI perf job on the pinned runner: fail if p99 regresses > 10% vs. the stored baseline.
- Public runners enforce only an absolute smoke ceiling (default 5 s p99) and valid JSON.
- Baselines are versioned files (`bench/baselines/<suite>.json`), updated only with a recorded,
  reviewed run on the target host.
