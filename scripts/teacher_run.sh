#!/usr/bin/env bash
set -euo pipefail
: "${B:?set B to teacher checkout}" "${W:?set W to worker}" "${OUT:?set OUT to results parent}"
profile=${1:?quick or standard}
suite=${2:-all}
[[ $profile == quick || $profile == standard ]] || exit 2
[[ -x "$W" && -f "$W" && -f "$B/run_benchmark.py" ]] || exit 2
[[ $(git -C "$B" rev-parse HEAD) == fa40f146d996ad614187947cd5ec76593ebd388a ]] || exit 2
[[ -z $(git -C "$B" status --porcelain) ]] || { echo "teacher checkout changed"; exit 2; }
mkdir -p "$OUT"
run=$(mktemp -d "$OUT/$profile.XXXXXXXX")
echo "$run"
args=()
if [[ $suite != all ]]; then args=(--suites "$suite"); fi
git -C "$B" rev-parse HEAD > "$run/teacher.rev"
if [[ -e .git ]]; then
  git rev-parse HEAD > "$run/engine.rev"
  git status --short > "$run/engine.status"
else
  cat SOURCE.sha256 > "$run/engine.status"
  sha256sum SOURCE.sha256 > "$run/engine.rev"
fi
sha256sum "$W" > "$run/worker.sha256"
rc=0
python3 -B "$B/run_benchmark.py" --worker "$W" --profile "$profile" "${args[@]}" \
  --cpu-limit-cores 4 --memory-limit-mib 512 --sandbox-mode auto --seed 20261210 \
  --work-dir "$run/work" --report-json "$run/report.json" --verbose > "$run/console.log" 2>&1 || rc=$?
echo "$rc" > "$run/exit.code"
tail -n 8 "$run/console.log"
if ((rc)); then exit "$rc"; fi
python3 "$(dirname "$0")/teacher_check.py" "$run/report.json" "$profile" "$suite"
