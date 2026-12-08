#!/usr/bin/env bash
set -euo pipefail
if [[ $# -ne 2 ]]; then echo "Usage: $0 PATH_TO_MP_WRITE_BENCH OUTPUT_DIR" >&2; exit 2; fi
binary="$1"; output="$2"
[[ -x "$binary" && ! -e "$output" ]] || { echo "binary must exist and output must be new" >&2; exit 2; }
"$binary" --root "$output" --series 100 --batch 10 --batches 5 | tee "$output.json"
