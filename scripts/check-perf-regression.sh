#!/usr/bin/env bash
# Fail when a weekly TPC metric degraded by more than THRESHOLD (default 10%).
# Usage: check-perf-regression.sh BASELINE.csv CURRENT.csv [threshold]
set -euo pipefail

BASE="${1:?baseline csv required}"
CURRENT="${2:?current csv required}"
THRESHOLD="${3:-0.10}"

if [ ! -f "$CURRENT" ]; then
  echo "ERROR: current metrics file not found: $CURRENT"
  exit 1
fi

awk -v threshold="$THRESHOLD" '
function cell(s) {
  gsub(/^"|"$/, "", s)
  gsub(/""/, "\"", s)
  return s
}
function load(file, into,   line, n, f, key) {
  if (file == "") return
  while ((getline line < file) > 0) {
    if (line ~ /^timestamp,/) continue
    n = split(line, f, ",")
    if (n < 9) continue
    key = cell(f[2]) "|" cell(f[3]) "|" cell(f[4]) "|" cell(f[7])
    into[key] = cell(f[5]) + 0
    units[key] = cell(f[6])
  }
  close(file)
}
BEGIN { load(ARGV[1], base) }
{
  if ($0 ~ /^timestamp,/) next
  n = split($0, f, ",")
  if (n < 9) next
  key = cell(f[2]) "|" cell(f[3]) "|" cell(f[4]) "|" cell(f[7])
  value = cell(f[5]) + 0
  if (!(key in base)) next
  baseline = base[key]
  if (baseline <= 0 || value <= 0) next
  unit = units[key]
  if (unit == "ms" && baseline < 2) next
  lower_better = (index(key, "tpmC") > 0 || index(key, "throughput") > 0 || index(key, "qps") > 0)
  degraded = lower_better ? (value < baseline * (1 - threshold)) : (value > baseline * (1 + threshold))
  if (degraded) {
    printf "REGRESSION %s baseline=%.3f current=%.3f unit=%s\n", key, baseline, value, unit
    count++
  }
}
END {
  printf "Checked weekly metrics: %d regressions (threshold %.0f%%)\n", count + 0, threshold * 100
  if (count > 0) exit 1
}
' "$BASE" "$CURRENT"
