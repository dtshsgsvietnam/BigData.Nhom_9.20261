"""PB-209: Data quality and UTC coverage report for curated snapshots.

Distinguishes strictly between:
- 'complete': hourly dump present, verified, and has >= 1 valid in-scope record
- 'complete_zero_views': hourly dump present and verified, with 0 in-scope views (legitimate zero)
- 'missing': hourly dump absent from snapshot window (UNKNOWN, never zero-filled!)

Outputs coverage markers consumed by PB-401 attention baseline and PB-109 benchmark snapshot selection.
"""

import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys

import pyarrow.compute as pc

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from processing.batch_curated import read_curated_parquet
from processing.contracts import SCOPE, format_utc, utc
from storage.layout import read_json, require, write_json

QUALITY_REPORT_VERSION = "data-quality-report-v1"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def _hour_range(start_utc, end_utc_exclusive):
    cur = utc(start_utc)
    end = utc(end_utc_exclusive)
    require(cur < end, "Invalid UTC window for quality report")
    hours = []
    while cur < end:
        hours.append(format_utc(cur))
        cur += timedelta(hours=1)
    return hours


def build_quality_report(curated_dir, raw_manifest_path=None, window_start_utc=None,
                         window_end_utc_exclusive=None, min_benchmark_coverage_ratio=0.95):
    """Generate PB-209 quality & coverage report from a completed PB-206 curated run."""
    curated_dir = Path(curated_dir)
    require((curated_dir / "_SUCCESS").exists(), f"Missing _SUCCESS marker in {curated_dir}")
    out_manifest = read_json(curated_dir / "output_manifest.json")
    raw_path = Path(raw_manifest_path) if raw_manifest_path else Path(out_manifest["input_manifest"]["path"])
    raw_manifest = read_json(raw_path)

    quarantine_dir = curated_dir / "quarantine"
    rejected = read_json(quarantine_dir / "rejected.json") if (quarantine_dir / "rejected.json").exists() else []
    excluded_summary_path = quarantine_dir / "excluded_summary.json"
    if excluded_summary_path.exists():
        excluded_count_total = int(read_json(excluded_summary_path)["total_excluded_records"])
        excluded_by_reason = {"out_of_scope_project_access": excluded_count_total} if excluded_count_total else {}
    else:
        excluded = read_json(quarantine_dir / "excluded.json") if (quarantine_dir / "excluded.json").exists() else []
        excluded_count_total = len(excluded)
        excluded_by_reason = dict(sorted(Counter(item.get("reason", "unknown") for item in excluded).items()))
    file_reports = read_json(quarantine_dir / "file_reports.json") if (quarantine_dir / "file_reports.json").exists() else []

    table = read_curated_parquet(curated_dir, layout_name=out_manifest["layout"])
    n_rows = table.num_rows

    # Determine expected UTC window.
    if window_start_utc and window_end_utc_exclusive:
        start_u, end_u = window_start_utc, window_end_utc_exclusive
    elif "utc_window" in raw_manifest:
        start_u = raw_manifest["utc_window"]["start_utc"]
        end_u = raw_manifest["utc_window"]["end_utc_exclusive"]
    else:
        times = sorted(item["event_time"] for item in raw_manifest["files"])
        ends = sorted(item["event_end_time"] for item in raw_manifest["files"])
        start_u, end_u = times[0], ends[-1]

    expected_hours = _hour_range(start_u, end_u)
    present_file_hours = {item["event_time"] for item in raw_manifest["files"]}

    views_by_hour = Counter()
    records_by_hour = Counter()
    records_by_project_access = Counter()
    views_by_project_access = Counter()
    records_by_raw_project = Counter()
    views_by_raw_project = Counter()

    if n_rows > 0:
        by_h = table.group_by("event_time").aggregate([("views", "sum"), ("views", "count")])
        for h, v_sum, v_cnt in zip(by_h["event_time"].to_pylist(), by_h["views_sum"].to_pylist(), by_h["views_count"].to_pylist()):
            views_by_hour[h] = int(v_sum)
            records_by_hour[h] = int(v_cnt)

        by_pa = table.group_by(["project", "access"]).aggregate([("views", "sum"), ("views", "count")])
        for p, a, v_sum, v_cnt in zip(by_pa["project"].to_pylist(), by_pa["access"].to_pylist(),
                                      by_pa["views_sum"].to_pylist(), by_pa["views_count"].to_pylist()):
            pa_key = f"{p}:{a}"
            records_by_project_access[pa_key] = int(v_cnt)
            views_by_project_access[pa_key] = int(v_sum)

        by_rp = table.group_by("raw_project").aggregate([("views", "sum"), ("views", "count")])
        for rp, v_sum, v_cnt in zip(by_rp["raw_project"].to_pylist(), by_rp["views_sum"].to_pylist(), by_rp["views_count"].to_pylist()):
            records_by_raw_project[rp] = int(v_cnt)
            views_by_raw_project[rp] = int(v_sum)

        unique_event_ids = int(pc.count_distinct(table["event_id"]).as_py() or 0)
        bkey_groups = table.group_by(["event_time", "raw_project", "page_title"]).aggregate([])
        unique_business_keys = bkey_groups.num_rows
    else:
        unique_event_ids = 0
        unique_business_keys = 0

    coverage_markers = {}
    complete_hours = []
    complete_zero_view_hours = []
    missing_hours = []
    for h in expected_hours:
        if h not in present_file_hours:
            coverage_markers[h] = "missing"
            missing_hours.append(h)
        elif views_by_hour[h] == 0:
            coverage_markers[h] = "complete_zero_views"
            complete_zero_view_hours.append(h)
            complete_hours.append(h)
        else:
            coverage_markers[h] = "complete"
            complete_hours.append(h)

    duplicate_event_ids = n_rows - unique_event_ids
    duplicate_business_keys = n_rows - unique_business_keys

    rejected_by_reason = Counter(item.get("reason", "unknown") for item in rejected)
    total_raw_lines = (
        sum(f["total_lines"] for f in file_reports)
        if file_reports
        else n_rows + len(rejected) + excluded_count_total
    )
    coverage_ratio = round(len(complete_hours) / len(expected_hours), 6) if expected_hours else 0.0

    # Benchmark readiness criteria (used by PB-109).
    criteria = {
        "zero_duplicate_event_ids": duplicate_event_ids == 0,
        "zero_duplicate_business_keys": duplicate_business_keys == 0,
        "has_accepted_records": n_rows > 0,
        "meets_min_coverage_ratio": coverage_ratio >= min_benchmark_coverage_ratio,
        "attention_168h_history_available": len(complete_hours) >= SCOPE["attention_history_hours"],
        "is_real_wikimedia_data": not bool(raw_manifest.get("synthetic", False)),
    }
    benchmark_gate = {
        "min_coverage_ratio_threshold": min_benchmark_coverage_ratio,
        "criteria": criteria,
        "eligible_for_local_pipeline_validation": (
            criteria["zero_duplicate_event_ids"]
            and criteria["zero_duplicate_business_keys"]
            and criteria["has_accepted_records"]
        ),
        "eligible_for_production_benchmark_freeze": all(criteria.values()),
    }

    return {
        "report_version": QUALITY_REPORT_VERSION,
        "generated_at_utc": utc_now(),
        "status": "PASS" if duplicate_event_ids == 0 and duplicate_business_keys == 0 else "FAIL",
        "snapshot_id": out_manifest["snapshot_id"],
        "run_id": out_manifest["run_id"],
        "branch": out_manifest["branch"],
        "synthetic": bool(raw_manifest.get("synthetic", False)),
        "counts": {
            "total_raw_lines": total_raw_lines,
            "selected_accepted_records": n_rows,
            "rejected_records": len(rejected),
            "excluded_records": excluded_count_total,
            "total_views": sum(views_by_hour.values()),
            "rejected_by_reason": dict(sorted(rejected_by_reason.items())),
            "excluded_by_reason": excluded_by_reason,
        },
        "keys_and_uniqueness": {
            "unique_event_ids": unique_event_ids,
            "duplicate_event_ids": duplicate_event_ids,
            "unique_business_keys": unique_business_keys,
            "duplicate_business_keys": duplicate_business_keys,
        },
        "breakdowns": {
            "by_raw_project": {
                code: {
                    "records": records_by_raw_project[code],
                    "views": views_by_raw_project[code],
                }
                for code in SCOPE["project_access"]
            },
            "by_project_access": {
                k: {
                    "records": records_by_project_access[k],
                    "views": views_by_project_access[k],
                }
                for k in sorted(set(records_by_project_access) | {"en:desktop", "en:mobile-web", "vi:desktop", "vi:mobile-web"})
            },
        },
        "coverage": {
            "window_start_utc": start_u,
            "window_end_utc_exclusive": end_u,
            "expected_hours": len(expected_hours),
            "complete_hours_count": len(complete_hours),
            "complete_zero_view_hours_count": len(complete_zero_view_hours),
            "missing_hours_count": len(missing_hours),
            "coverage_ratio": coverage_ratio,
            "missing_hour_policy": SCOPE["missing_hour_policy"],
            "complete_hours": complete_hours,
            "complete_zero_view_hours": complete_zero_view_hours,
            "missing_hours": missing_hours,
            "coverage_markers": coverage_markers,
        },
        "benchmark_snapshot_gate": benchmark_gate,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curated-dir", type=Path, required=True)
    parser.add_argument("--raw-manifest", type=Path, default=None)
    parser.add_argument("--window-start-utc", default=None)
    parser.add_argument("--window-end-utc", default=None)
    parser.add_argument("--min-coverage", type=float, default=0.95)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        report = build_quality_report(
            curated_dir=args.curated_dir,
            raw_manifest_path=args.raw_manifest,
            window_start_utc=args.window_start_utc,
            window_end_utc_exclusive=args.window_end_utc,
            min_benchmark_coverage_ratio=args.min_coverage,
        )
        write_json(args.out, report)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
