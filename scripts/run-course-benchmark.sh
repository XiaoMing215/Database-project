#!/usr/bin/env bash
set -euo pipefail

usage() { echo "Usage: $0 --binary PATH --output DIR [--plan-only] [--execute]"; }
binary=""
output=""
execute=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --binary) binary="$2"; shift 2 ;;
    --output) output="$2"; shift 2 ;;
    --plan-only) execute=0; shift ;;
    --execute) execute=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done
[[ -n "$binary" && -n "$output" ]] || { usage >&2; exit 2; }
[[ -x "$binary" ]] || { echo "benchmark binary is not executable: $binary" >&2; exit 2; }
[[ ! -e "$output" ]] || { echo "refusing existing output path: $output" >&2; exit 2; }
mkdir -p "$output"

plan="$output/course-plan.json"
"$binary" --root "$output/database" --course-plan >"$plan"
echo "Wrote safe course plan: $plan"

if [[ "$execute" -eq 1 ]]; then
  filesystem="$(df -PT "$output" | awk 'NR==2 {print $2}')"
  if [[ "$filesystem" == "tmpfs" ]]; then
    echo "Refusing course execution on tmpfs: $output" >&2
    exit 3
  fi
  echo "Starting four-process course benchmark; results are written only after correctness and recovery checks pass." >&2
  "$binary" --root "$output/database" --course \
    >"$output/results.json" 2>"$output/progress.log"
  echo "Course benchmark completed: $output/results.json"
  exit 0
fi
echo "Plan-only mode; no database was opened and no large workload was started."
