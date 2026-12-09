#!/usr/bin/env bash
# 轻量可复现 benchmark：用于敏捷开发中的前后对比。
# 同一 4 进程原子协议、稀疏 10000 序列负载，规模 40M 点（约 5-6 分钟/次），
# 足以触发多次刷盘与有界合并（每分片 window-0 约 80MB > 32MiB 合并上限），
# 同时让峰值 RSS / 吞吐 / 恢复耗时 / 写放大指标保持代表性。
#
# 用法: run-short-bench.sh <binary> <output-dir> [repeats] [points]
set -euo pipefail

BINARY="${1:?usage: run-short-bench.sh <binary> <output-dir> [repeats] [points]}"
OUT="${2:?output dir required}"
REPEATS="${3:-3}"
POINTS="${4:-40000000}"
SERIES=10000
BATCH=5000

mkdir -p "$OUT"
if compgen -G "$OUT/run-*.json" >/dev/null; then
  echo "output dir already has run-*.json; refusing to overwrite" >&2
  exit 2
fi

for i in $(seq 1 "$REPEATS"); do
  ROOT="$OUT/run-$i-db"
  JSON="$OUT/run-$i.json"
  [ -e "$ROOT" ] && rm -rf "$ROOT"
  echo "== run $i/$REPEATS (points=$POINTS) =="
  taskset -c 0-3 "$BINARY" --root "$ROOT" --series "$SERIES" --batch "$BATCH" \
    --initial-records "$POINTS" 2>"$OUT/run-$i.progress" >"$JSON"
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
          "disk_bytes=%d" % d["disk_bytes"])
def med(k):
    return statistics.median([r[k] for r in rows])
print("MEDIAN rss_kib=%d pts_s=%.0f reopen_ms=%.0f flush_compact_s=%.2f" % (
    med("peak_rss_kib"), med("initial_points_per_second"),
    med("recovery_open_ms"), med("initial_flush_compact_seconds")))
PY
