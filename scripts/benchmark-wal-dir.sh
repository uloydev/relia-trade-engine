#!/usr/bin/env bash
# Both the native perf_suite controls and Docker node bind mounts put their WAL under TMPDIR.
check_benchmark_wal_dir() {
  local fs
  fs="$(stat -f -c %T -- "$1")" || return 1
  case "$fs" in
    tmpfs|ramfs|rootfs)
      printf 'benchmark: %s is %s; set TMPDIR to a directory on the benchmark disk\n' "$1" "$fs" >&2
      return 1 ;;
  esac
}
