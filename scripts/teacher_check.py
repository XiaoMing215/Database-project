"""Check one unmodified teacher JSON against the pinned case inventory."""
import json
import sys
from pathlib import Path

CASES = {
    "S1": [
        "put_and_batch_monotonic_versions",
        "invalid_timestamp_and_atomic_rollback"
    ],
    "S10": [
        "extreme_ids_timestamps_and_empty_batch",
        "expire_clears_entire_series_and_retains_constraints"
    ],
    "S11": [
        "ten_thousand_series_uniform_and_hot"
    ],
    "S12": [
        "multi_flush_compaction_expire_and_reopen"
    ],
    "S13": [
        "fifty_rounds_crash_recovery"
    ],
    "S2": [
        "range_bounds_ordering_and_streaming",
        "scan_cursor_snapshot_isolation"
    ],
    "S3": [
        "all_five_ops_and_bucket_truncation",
        "aggregate_edge_cases_and_isolation"
    ],
    "S4": [
        "expire_visibility_idempotency_and_persistence",
        "expire_active_cursor_isolation"
    ],
    "S5": [
        "mixed_batches_and_one_percent_invalid"
    ],
    "S6": [
        "concurrent_4w_16r_no_expire",
        "concurrent_4w_16r_with_expire",
        "large_batch_uncommitted_invisibility"
    ],
    "S7": [
        "many_small_batches_graceful_reopen",
        "many_small_batches_sigkill_recovery"
    ],
    "S8": [
        "mid_large_batch_sigkill_rollback"
    ],
    "S9": [
        "oversized_batch_no_crash"
    ]
}

def check(report, profile, suites):
    expected = {(s, c) for s in suites for c in CASES[s]}
    rows = report["cases"]
    summary = report["summary"]
    actual = {(r["suite_id"], r["case_name"]) for r in rows}
    if not expected or expected != actual or len(rows) != len(expected):
        raise ValueError(f"missing={expected-actual}, extra={actual-expected}, rows={len(rows)}")
    for row in rows:
        if row["passed"] is not True:
            raise ValueError(f"{row['suite_id']} {row['case_name']} {row.get('error_message')}")
    for key, value in dict(profile=profile, seed=20261210, cpu_limit_cores=4,
                           memory_limit_mib=512, total_cases=len(rows),
                           passed_cases=len(rows), failed_cases=0, overall_passed=True).items():
        if summary[key] != value:
            raise ValueError(f"{key}={summary[key]!r}, expected {value!r}")
    print(profile, len(rows), "cases OK", summary["sandbox_mode"])

if __name__ == "__main__":
    path, profile, selected = sys.argv[1:]
    if profile not in ("quick", "standard"):
        raise SystemExit("invalid profile")
    check(json.loads(Path(path).read_text(encoding="utf-8")), profile,
          CASES if selected == "all" else selected.split(","))
