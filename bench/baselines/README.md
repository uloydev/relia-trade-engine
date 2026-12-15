# Perf baselines

Release baselines are stored as `<suite>.json` only after a recorded run on pinned hardware
listed in `bench/HARDWARE.md`. The current host is marked `dev`, so no release baseline is
checked in yet. `scripts/perf-compare.py` skips regression checks for suites without a baseline
file and always enforces the absolute smoke ceiling.
