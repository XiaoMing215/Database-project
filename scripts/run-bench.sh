#!/usr/bin/env bash
set -euo pipefail
usage() {
  cat <<'HELP'
Usage: scripts/run-bench.sh --binary build/release/tsdb_bench --output DIR [--smoke|--matrix|--soak]
Creates DIR and leaves each fresh database and results.jsonl there. Each case has
warmup and three repetitions. --matrix covers write, hot, invalid, flush,
query and short mixed baselines. --soak runs three 10-minute 4-writer/16-reader
mixed repetitions with periodic Flush/Compact. --smoke runs a small mixed case.
HELP
}
binary=""; output=""; mode=""
while (($#)); do
  case "$1" in
    --binary) binary="$2"; shift 2;;
    --output) output="$2"; shift 2;;
    --smoke) mode=smoke; shift;;
    --matrix) mode=matrix; shift;;
    --soak) mode=soak; shift;;
    --help) usage; exit 0;;
    *) usage >&2; exit 2;;
  esac
done
if [[ -z "$binary" || -z "$output" || -z "$mode" ]]; then usage >&2; exit 2; fi
binary="$(realpath "$binary")"
if [[ ! -x "$binary" || -e "$output" ]]; then
  echo "binary must exist and output must be a new directory" >&2; exit 2
fi
mkdir -p "$output"
output="$(realpath "$output")"
result="$output/results.jsonl"
index=0
run_case() {
  local label="$1"; shift
  index=$((index+1))
  echo "case $index: $label" >&2
  "$binary" --root "$output/db-$index" --seed 42 --repeats 3 --warmup 2 "$@" >> "$result"
}
if [[ "$mode" == soak ]]; then
  run_case mixed-10min --mode mixed --writers 4 --readers 16 --series 10000 \
    --batch 100 --batches 1 --queries 1 --query-series 10 --window-ms 100 \
    --duration-seconds 600
elif [[ "$mode" == smoke ]]; then
  run_case mixed-smoke --mode mixed --writers 4 --readers 16 --series 100 \
    --batch 100 --batches 2 --queries 2
else
  for writers in 1 2 4; do
    for batch in 1 100 1000 5000; do
      run_case "write-$writers-$batch" --mode write --writers "$writers" \
        --series 10000 --batch "$batch" --batches 3
    done
  done
  for distribution in hot1pct hot10pct hot1; do
    for writers in 1 4; do
      run_case "hot-$distribution-$writers" --mode write --distribution "$distribution" \
        --writers "$writers" --series 10000 --batch 1000 --batches 3
    done
  done
  run_case invalid --mode invalid --writers 1 --series 10000 --batch 1000 --batches 1
  run_case flush --mode flush --writers 4 --series 10000 --batch 1000 --batches 5
  for readers in 1 16; do
    for series in 1 10 100 1000; do
      for end in 3 7 9223372036854775807; do
        run_case "query-$readers-$series-$end" --mode query --writers 1 \
          --readers "$readers" --series 1000 --batch 1000 --batches 10 \
          --queries 5 --query-series "$series" --query-end "$end"
      done
    done
  done
  run_case mixed --mode mixed --writers 4 --readers 16 --series 10000 \
    --batch 1000 --batches 5 --queries 20 --query-series 10
  run_case recovery-small --mode recovery --writers 4 --series 10000 --batch 1000 --batches 5
fi
python3 - "$result" <<'PY'
import json, statistics, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding='utf-8')]
groups = {}
keys = ('mode','distribution','writers','readers','batch','query_series','query_end','duration_seconds')
for row in rows:
    groups.setdefault(tuple(row.get(k) for k in keys), []).append(row)
for case, values in groups.items():
    def summary(field):
        data = [r[field] for r in values]
        return f'{statistics.median(data):.2f} [{min(data):.2f},{max(data):.2f}]'
    print(f'{case}: points/s {summary("points_per_second")}, queries/s {summary("queries_per_second")}, '
          f'write p95 ms {summary("write_p95_ms")}, query p95 ms {summary("query_p95_ms")}, '
          f'recovery ms {summary("recovery_ms")}')
print(f'raw results: {sys.argv[1]} ({len(rows)} repetitions)')
PY
