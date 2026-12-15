# Benchmark Hardware Baseline

Every latency/throughput number in docs or releases must name the hardware below and the exact
build profile. Update this file when the benchmark host changes; keep history in git.

## Baseline host

| Item | Value |
| --- | --- |
| Hardware label | `i5-12450h-2c-4g` |
| Host id | `pt-sod-IdeaPad-Slim-3-14IAH8` |
| CPU | 12th Gen Intel(R) Core(TM) i5-12450H, 8 cores / 12 threads (4 P-cores with SMT, 4 E-cores), 1 socket, max 4400 MHz |
| Topology | 1 NUMA node, 12 MiB L3, 7 MiB L2 |
| RAM | 15.3 GiB total (`MemTotal: 16056840 kB`), swap enabled |
| Measured RAM cap | Docker cgroup v2 `--memory=4096m --memory-swap=4096m` (no swap, `PERF_MEM_MB=4096`) |
| WAL disk | `/dev/nvme0n1p5`, ext4 root filesystem; not a dedicated WAL device |
| Snapshot disk | same root ext4 filesystem as WAL |
| NIC | dev laptop host, not pinned |
| Kernel | Linux 7.0.0-44-generic Ubuntu 24.04, PREEMPT_DYNAMIC |
| Isolation | no isolcpus/nohz_full/IRQ affinity; governor `powersave`; measured process runs in Docker (`ubuntu:24.04`) with `--cpuset-cpus=0,2` (2 physical P-cores), `--memory=4096m --memory-swap=4096m`, `--network=none`, host user uid/gid, host temp dir bind-mounted at `/tmp`; shared laptop background load is not isolated |
| Hugepages | system default |
| Rust | rustc 1.100.1, pinned by `rust-toolchain.toml` |
| Profile | `--release` (lto=fat, codegen-units=1) |
| Container | Docker 29.10.1, cgroup v2, `ubuntu:24.04`, host binary mounted read-only |

This is a shared laptop baseline constrained to 2 physical cores and 4 GiB RAM, not a dedicated
isolated release node. Treat stored baselines as regression references for this exact label;
runs on other hardware labels skip the regression gate and only enforce the absolute smoke
ceiling.

## Rule

No benchmark result is accepted without: host id, git SHA, build profile, workload, percentiles
(p50/p99/p999/max), throughput, and duration. Coordinated-omission correction is mandatory for
latency harnesses.

## Suites

| Suite | Workload | Primary metric |
| --- | --- | --- |
| `orders_apply` | 1000 market orders applied in memory | apply p99 |
| `pending_trigger` | 4000 pending limit orders seeded; 200 quotes trigger subsets in FIFO order | quote apply p99 |
| `valuation` | 10k open positions, one symbol quote tick per sample | valuation tick p99 |
| `replay` | 10k recorded commands replayed | replay command p99 |
| `wal_append_fsync_batch` | 100 batches of 10 WAL records with strict fsync | batch fsync p99 |
| `raft_single_commit` | 100 single-voter openraft deposit commits | commit p99 |
| `ticks` | 50k–500k synthetic quotes/s, 100 symbols | ingest p99, drops |
| `orders` | burst 10k market orders | ack p99, apply p99 |
| `stopout` | mass margin breach | liquidation completion time |
| `raft-3` | 3 voters same DC | commit p99, failover RTO |
