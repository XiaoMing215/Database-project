#!/usr/bin/env bash
set -euo pipefail

usage() { echo "Usage: $0 --binary PATH --output DIR [--perf-record PATH]"; }
binary=""
output=""
perf_record="perf"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --binary) binary="$2"; shift 2 ;;
    --output) output="$2"; shift 2 ;;
    --perf-record) perf_record="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done
[[ -n "$binary" && -n "$output" ]] || { usage >&2; exit 2; }
[[ -x "$binary" ]] || { echo "benchmark binary is not executable: $binary" >&2; exit 2; }
mkdir -p "$output"

echo "This wrapper records a future bounded benchmark; it never selects the 1.2B course run."
echo "Use it only after the database multi-process protocol has been implemented and reviewed."
"$perf_record" record -F 99 -g --output "$output/perf.data" -- \
  "$binary" --root "$output/database" --mode mixed --writers 4 --readers 16 \
  --series 1000 --batch 1000 --batches 10 --queries 10 --query-series 100 \
  --repeats 1 | tee "$output/perf.stdout"

if command -v perf >/dev/null 2>&1 && command -v stackcollapse-perf.pl >/dev/null 2>&1; then
  perf script -i "$output/perf.data" > "$output/perf.script"
  stackcollapse-perf.pl "$output/perf.script" > "$output/perf.folded"
  if command -v flamegraph.pl >/dev/null 2>&1; then
    flamegraph.pl "$output/perf.folded" > "$output/flamegraph.svg"
  else
    echo "flamegraph.pl not found; folded stacks are in $output/perf.folded"
  fi
else
  echo "perf/FlameGraph helpers unavailable; perf.data is retained for later conversion."
fi
