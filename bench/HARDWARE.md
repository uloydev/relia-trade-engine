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

## Rule

No benchmark result is accepted without: host id, git SHA, build profile, workload, percentiles
(p50/p99/p999/max), throughput, and duration. Coordinated-omission correction is mandatory for
latency harnesses.

## Suites (defined now, run from Bit 8)

| Suite | Workload | Primary metric |
| --- | --- | --- |
| `ticks` | 50k–500k synthetic quotes/s, 100 symbols | ingest p99, drops |
| `orders` | burst 10k market orders | ack p99, apply p99 |
| `valuation` | 10k open positions, 1 symbol tick stream | tick-to-equity p99 |
| `stopout` | mass margin breach | liquidation completion time |
| `raft-single` | single-voter commit stream | commit p99, fsync p99 |
| `raft-3` | 3 voters same DC | commit p99, failover RTO |
| `snapshot` | 1M accounts / 10M positions | snapshot duration, pause |
| `replay` | 10M commands | replay cmds/s, hash equality |
| `fanout` | 10k clients, market watch | bytes/s per client, CPU/client |

## Regression policy

- CI perf job on the pinned runner: fail if p99 regresses > 10% vs. the stored baseline.
- Baselines are versioned files (`bench/baselines/<suite>.json`), updated only with a recorded,
  reviewed run on the target host.
