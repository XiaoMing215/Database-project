#!/usr/bin/env bash
set -euo pipefail
usage() { echo 'Usage: scripts/run-fault-matrix.sh --binary build/debug/phase09_fault_matrix --output NEW_DIR'; }
binary=""; output=""
while (($#)); do
  case "$1" in
    --binary) binary="$2"; shift 2;;
    --output) output="$2"; shift 2;;
    --help) usage; exit 0;;
    *) usage >&2; exit 2;;
  esac
done
if [[ -z "$binary" || -z "$output" || ! -x "$binary" || -e "$output" ]]; then usage >&2; exit 2; fi
binary="$(realpath "$binary")"
mkdir -p "$output"
output="$(realpath "$output")"
"$binary" --root "$output/cases" > "$output/results.jsonl"
python3 - "$output/results.jsonl" <<'PY'
import json, statistics, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding='utf-8')]
assert len(rows) >= 50 and all(row['passed'] for row in rows)
assert len({(row['event'], row['seed']) for row in rows}) == len(rows)
times = [row['recovery_ms'] for row in rows]
print(f'{len(rows)} independent fault cases passed; recovery median '
      f'{statistics.median(times):.3f} ms, range {min(times):.3f}..{max(times):.3f} ms; '
      f'raw: {sys.argv[1]}')
PY
