#!/usr/bin/env bash
set -euo pipefail
usage() {
  cat <<'HELP'
Usage: scripts/run-acceptance.sh --bench BIN --crash BIN --recovery BIN --fault BIN
       --output NEW_DIR [--smoke|--full] [--cpus 0-3]
--smoke runs 100,000 imported points and 5 seconds mixed load.
--full runs 100,000,000 imported points, 60 minutes 4-write/16-read mixed load,
50+ fault injections, crash recovery and correctness checks. Import time includes
final Flush/Compact. The script fails any unmet numeric goal; it retains raw JSON.
HELP
}
bench=""; crash=""; recovery=""; fault=""; output=""; mode=""; cpus="0-3"
while (($#)); do
  case "$1" in
    --bench) bench="$2"; shift 2;;
    --crash) crash="$2"; shift 2;;
    --recovery) recovery="$2"; shift 2;;
    --fault) fault="$2"; shift 2;;
    --output) output="$2"; shift 2;;
    --cpus) cpus="$2"; shift 2;;
    --smoke) mode=smoke; shift;;
    --full) mode=full; shift;;
    --help) usage; exit 0;;
    *) usage >&2; exit 2;;
  esac
done
if [[ -z "$bench" || -z "$crash" || -z "$recovery" || -z "$fault" || -z "$output" ||
      -z "$mode" || -e "$output" ]]; then usage >&2; exit 2; fi
bench="$(realpath "$bench")"; crash="$(realpath "$crash")"
recovery="$(realpath "$recovery")"; fault="$(realpath "$fault")"
for binary in "$bench" "$crash" "$recovery" "$fault"; do
  if [[ ! -x "$binary" ]]; then echo "binary missing: $binary" >&2; exit 2; fi
done
mkdir -p "$output"
output="$(realpath "$output")"
if [[ "$mode" == smoke ]]; then
  batches=25; import_batch=1000; series=1000; window=100; flush_every=10; mixed_seconds=5; expire_interval=2
else
  batches=5000; import_batch=5000; series=10000; window=1000; flush_every=200; mixed_seconds=3600; expire_interval=600
fi
extra=(--warmup 2)
if [[ "$mode" == full ]]; then extra=(--warmup 0 --scatter-import); fi
echo "import: $mode, cpus=$cpus" >&2
taskset -c "$cpus" "$bench" --root "$output/import" --mode write --writers 4 \
  --series "$series" --batch "$import_batch" --batches "$batches" "${extra[@]}" \
  --repeats 1 --flush-every-batches "$flush_every" --window-ms "$window" \
  > "$output/import.jsonl"
echo "mixed: 4 writers, 16 readers, ${mixed_seconds}s" >&2
taskset -c "$cpus" "$bench" --root "$output/import/rep-0" --existing --mode mixed \
  --writers 4 --readers 16 --series "$series" --batch 100 --batches 1 --queries 1 \
  --query-series 10 --warmup 2 --repeats 1 --window-ms "$window" \
  --duration-seconds "$mixed_seconds" --expire-interval-seconds "$expire_interval" \
  > "$output/mixed.jsonl"
echo 'crash and recovery' >&2
taskset -c "$cpus" "$crash" "$output/import/rep-0" "$window" > "$output/crash.jsonl"
expected="$(python3 - "$output/mixed.jsonl" <<'PY'
import json,sys
b=json.load(open(sys.argv[1]))
print(b['visible_points'])
PY
)"
taskset -c "$cpus" "$recovery" "$output/import/rep-0" "$window" "$expected" \
  > "$output/recovery.jsonl"
bash "$(dirname "$0")/run-fault-matrix.sh" --binary "$fault" --output "$output/faults"
python3 - "$mode" "$output" <<'PY'
import json, pathlib, sys
mode, output = sys.argv[1], pathlib.Path(sys.argv[2])
read = lambda name: json.load(open(output/name, encoding='utf-8'))
imported, mixed, crash, recovery = map(read,
    ('import.jsonl','mixed.jsonl','crash.jsonl','recovery.jsonl'))
faults=[json.loads(line) for line in open(output/'faults/results.jsonl',encoding='utf-8')]
checks={'import_correct':imported['correctness'], 'mixed_correct':mixed['correctness'],
        'recovery_correct':recovery['correctness'],
        'crash_commit_visible':crash['committed_after_crash'],
        'expire_during_mixed':mixed['expiration_count']>0,
        'faults_50_plus':len(faults)>=50 and all(x['passed'] for x in faults)}
if mode=='full':
    scan=imported['scatter']
    checks.update(import_points=imported['points']==100_000_000,
                  scatter_scan=scan['query_points']==10_000_000 and scan['query_ids']==100
                    and scan['points_per_id']==100_000 and len(scan['scan_samples_ms'])==3,
                  scatter_aggregates=len(scan['aggregates'])==5,
                  import_within_60min=imported['seconds']<=3600,
                  mixed_60min=mixed['seconds']>=3600,
                  flush_during_mixed=mixed['maintenance_flushes']>0,
                  compaction_during_mixed=mixed['maintenance_compactions']>0,
                  import_rss_512m=imported['peak_rss_kib']<=524288,
                  mixed_rss_512m=mixed['peak_rss_kib']<=524288,
                  crash_rss_512m=crash['peak_rss_kib']<=524288,
                  recovery_within_60s=crash['recovery_open_ms']<=60000)
summary={'mode':mode,'checks':checks,'import':imported,'mixed':mixed,
         'crash':crash,'recovery':recovery,'fault_cases':len(faults),
         'passed':all(checks.values())}
with open(output/'summary.json','w',encoding='utf-8') as file:
    json.dump(summary,file,ensure_ascii=False,indent=2)
print('acceptance:', 'PASS' if summary['passed'] else 'FAIL',
      '; details:',output/'summary.json')
for key,value in checks.items():print(key,value)
if not summary['passed']:sys.exit(1)
PY
