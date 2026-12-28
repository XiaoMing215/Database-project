#!/usr/bin/env bash
# 4000 万点固定档。正式归档请用 python3 scripts/benchmark.py medium。
set -euo pipefail

BINARY="${1:?usage: run-short-bench.sh <binary> <output-dir> [repeats] [points]}"
OUT="${2:?output dir required}"
REPEATS="${3:-3}"
[[ $# -le 4 && "$REPEATS" =~ ^[1-9][0-9]*$ && "${4:-40000000}" == 40000000 ]] || exit 2
POINTS=40000000
mkdir -p "$OUT"
if compgen -G "$OUT/run-*.json" >/dev/null; then
  echo "output dir already has run-*.json; refusing to overwrite" >&2
  exit 2
fi

for i in $(seq 1 "$REPEATS"); do
  ROOT="$OUT/run-$i-db"
  JSON="$OUT/run-$i.json"
  for path in "$ROOT" "$JSON" "$OUT/run-$i.progress" "$ROOT.coordinator.lock"; do
    if [[ -e "$path" || -L "$path" ]]; then
      echo "refusing existing path: $path" >&2; exit 2
    fi
  done
  echo "== run $i/$REPEATS (points=$POINTS) =="
  taskset -c 0-3 "$BINARY" --root "$ROOT" --medium 2>"$OUT/run-$i.progress" >"$JSON"
  SEGS=$(find "$ROOT" -name '*.tsm' | wc -l)
  echo "run $i done: segments=$SEGS json=$JSON"
done

python3 - "$OUT" <<'PY'
import json, sys, glob, statistics
out = sys.argv[1]
rows = []
for f in sorted(glob.glob(out + "/run-*.json")):
    d = json.load(open(f))
    rows.append(d)
    print(f.split('/')[-1],
          "rss_kib=%d" % d["peak_rss_kib"],
          "pts_s=%.0f" % d["initial_points_per_second"],
          "reopen_ms=%.0f" % d["recovery_open_ms"],
          "flush_compact_s=%.2f" % d["initial_flush_compact_seconds"],
          "scan_p50_ms=%.3f" % d["query_p50_ms"],
          "scan_wall_ms=%.3f" % d["scan_wall_ms"],
          "disk_bytes=%d" % d["disk_bytes"])
def med(k):
    return statistics.median([r[k] for r in rows])
print("MEDIAN rss_kib=%d pts_s=%.0f reopen_ms=%.0f flush_compact_s=%.2f" % (
    med("peak_rss_kib"), med("initial_points_per_second"),
    med("recovery_open_ms"), med("initial_flush_compact_seconds")))
PY
