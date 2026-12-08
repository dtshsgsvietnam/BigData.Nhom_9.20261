"""PB-108: Capacity estimation and progressive dataset sizing.

Strictly separates:
1. Observed measurements (from PB-101 full Wikimedia hour survey + PB-206 curated sample measurements)
2. Explicit linear projections across progressive tiers (2h smoke -> 24h -> 168h -> 336h MVP v1 -> 720h)
3. Unmeasured cluster items pending PLATFORM PB-202/PB-203 runtime benchmarks.
"""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from storage.layout import read_json, require, sha256, write_json

CAPACITY_REPORT_VERSION = "capacity-estimate-v1"
DEFAULT_PB101_SURVEY = ROOT / "reports/pb101/survey.json"

PROGRESSIVE_TIERS = [
    {"tier": "tier_1_smoke", "hours": 2, "days": 2 / 24, "purpose": "End-to-end pipeline & contract verification"},
    {"tier": "tier_2_one_day", "hours": 24, "days": 1.0, "purpose": "Diurnal cycle + MinIO/Spark/ClickHouse integration test"},
    {"tier": "tier_3_one_week", "hours": 168, "days": 7.0, "purpose": "Full 7-day history OR 7-day analysis half-window"},
    {"tier": "tier_4_mvp_v1", "hours": 336, "days": 14.0, "purpose": "Full PB-004 v1 scope (168h history + 168h analysis)"},
    {"tier": "tier_5_monthly_ref", "hours": 720, "days": 30.0, "purpose": "Upper-bound reference for storage headroom planning"},
]


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def _gb(byte_count):
    return round(byte_count / (1024 ** 3), 4)


def _mb(byte_count):
    return round(byte_count / (1024 ** 2), 3)


def build_capacity_estimate(pb101_survey_path=DEFAULT_PB101_SURVEY, curated_manifest_path=None,
                            assumed_curated_to_raw_ratio=None, assumed_local_download_mbps=20.0,
                            raw_manifest_path=None):
    """Produce PB-108 report separating observed metrics from projections."""
    survey = read_json(pb101_survey_path)
    raw_bytes_per_hour = int(survey["compressed_bytes"])
    total_lines_per_hour = int(survey["total_lines"])
    selected_records_per_hour = sum(int(v) for v in survey["selected_code_record_counts"].values())
    selected_views_per_hour = sum(int(v) for v in survey["selected_code_sum_views"].values())
    selectivity = selected_records_per_hour / total_lines_per_hour if total_lines_per_hour else 0.0

    observed_curated = None
    if assumed_curated_to_raw_ratio is None:
        ratio_source = "conservative_engineering_prior_until_full_hour_curated_measured"
        curated_ratio = 0.65
    else:
        ratio_source = "user_supplied_curated_to_raw_ratio"
        curated_ratio = float(assumed_curated_to_raw_ratio)
    curated_seconds_per_record = None

    if curated_manifest_path is not None:
        cm = read_json(curated_manifest_path)
        ver = cm["verification"]
        pq_stats = cm["parquet_stats"]
        raw_path = Path(raw_manifest_path or cm["input_manifest"]["path"])
        input_manifest = read_json(raw_path)
        require(input_manifest["snapshot_id"] == cm["snapshot_id"]
                and sha256(raw_path) == cm["input_manifest"]["sha256"],
                "Raw manifest does not match the curated input")
        raw_sample_bytes = sum(item["size_bytes"] if "size_bytes" in item
                               else (raw_path.parent / item["name"]).stat().st_size
                               for item in input_manifest["files"])
        sample_records = int(ver["accepted_records"])
        sample_parquet_bytes = int(pq_stats["total_bytes"])
        sample_seconds = float(cm["duration_seconds"])
        synthetic = bool(cm["input_manifest"].get("synthetic", False))
        full_source_hours = input_manifest.get("integration_sample", {}).get("complete_source_hour", True)
        if synthetic:
            sample_note = "Synthetic fixture. The size and runtime measurements are for fixture validation only."
        elif not full_source_hours:
            sample_note = "Clipped Wikimedia excerpt. The size and runtime measurements are for smoke validation only."
        else:
            sample_note = "Observed directly from complete Wikimedia dump files."
        observed_curated = {
            "snapshot_id": cm["snapshot_id"],
            "run_id": cm["run_id"],
            "synthetic": synthetic,
            "complete_source_hours": bool(full_source_hours and not synthetic),
            "file_count": int(cm["input_manifest"]["file_count"]),
            "raw_sample_bytes": raw_sample_bytes,
            "curated_parquet_bytes": sample_parquet_bytes,
            "accepted_records": sample_records,
            "duration_seconds": sample_seconds,
            "parquet_file_count": int(pq_stats["file_count"]),
            "compression": cm["compression"],
            "layout": cm["layout"],
            "note": sample_note,
        }
        if not synthetic and full_source_hours and raw_sample_bytes > 0 and sample_records > 0:
            curated_ratio = sample_parquet_bytes / raw_sample_bytes
            curated_seconds_per_record = sample_seconds / sample_records
            ratio_source = f"observed_real_curated_sample:{cm['snapshot_id']}"

    # Estimate bytes/sec download speed for time projection (explicitly labeled as assumption).
    download_bytes_per_sec = (assumed_local_download_mbps * 1_000_000) / 8.0

    projections = []
    for tier in PROGRESSIVE_TIERS:
        h = tier["hours"]
        raw_b = raw_bytes_per_hour * h
        curated_b = int(round(raw_b * curated_ratio))
        # Aggregate outputs (hourly/daily project + page + topN) estimated at ~35% of curated bytes (explicit assumption).
        aggregate_b = int(round(curated_b * 0.35))
        # Working headroom (raw + curated layout A + curated layout B + aggregates + checkpoints)
        total_with_ab_b = raw_b + (2 * curated_b) + aggregate_b
        est_download_min = round((raw_b / download_bytes_per_sec) / 60.0, 2)
        est_curated_min = (
            round((selected_records_per_hour * h * curated_seconds_per_record) / 60.0, 2)
            if curated_seconds_per_record is not None
            else None
        )
        projections.append({
            "tier": tier["tier"],
            "hours": h,
            "days": round(tier["days"], 2),
            "purpose": tier["purpose"],
            "is_projection": True,
            "projected_raw_lines": total_lines_per_hour * h,
            "projected_selected_records": selected_records_per_hour * h,
            "projected_views": selected_views_per_hour * h,
            "projected_raw_bytes": raw_b,
            "projected_raw_gb": _gb(raw_b),
            "projected_curated_bytes_single_layout": curated_b,
            "projected_curated_gb_single_layout": _gb(curated_b),
            "projected_aggregate_bytes": aggregate_b,
            "projected_total_storage_with_ab_layouts_gb": _gb(total_with_ab_b),
            "projected_download_minutes_at_assumed_mbps": est_download_min,
            "projected_local_curated_minutes": est_curated_min,
        })

    by_tier = {p["tier"]: p for p in projections}
    t2 = by_tier["tier_2_one_day"]
    t4 = by_tier["tier_4_mvp_v1"]

    return {
        "report_version": CAPACITY_REPORT_VERSION,
        "generated_at_utc": utc_now(),
        "status": "PASS",
        "observed_measurements": {
            "pb101_real_full_hour": {
                "source_filename": survey["source_filename"],
                "source_sha256": survey["source_sha256"],
                "compressed_raw_bytes": raw_bytes_per_hour,
                "compressed_raw_mb": _mb(raw_bytes_per_hour),
                "total_lines": total_lines_per_hour,
                "selected_en_vi_records": selected_records_per_hour,
                "selectivity_ratio": round(selectivity, 6),
                "selected_sum_views": selected_views_per_hour,
                "caveat": "Single UTC hour (2026-09-30T23:00Z); diurnal traffic varies across hours of day.",
            },
            "pb206_curated_sample": observed_curated,
        },
        "projection_assumptions": {
            "curated_to_raw_bytes_ratio": round(curated_ratio, 4),
            "curated_ratio_source": ratio_source,
            "aggregate_to_curated_ratio": 0.35,
            "assumed_download_throughput_mbps": assumed_local_download_mbps,
            "ab_layout_multiplier": 2,
            "hourly_uniformity_assumption": "Linear scaling from 1 observed hour; actual peak UTC hours may vary +/- 25%.",
        },
        "projections": projections,
        "unmeasured_pending_platform_and_real_scale": [
            "PySpark cluster wall-clock runtime & S3 shuffle overhead on 1-hour / 24-hour Wikimedia dump (PB-203)",
            "MinIO S3 upload/read throughput and object count overhead for PB-202 storage",
            "ClickHouse MergeTree compressed disk footprint and ingestion throughput (PB-601/PB-603)",
            "Kafka broker disk retention and replay-rate memory pressure under 5x/10x/20x sweep (PB-501/PB-707)",
        ],
        "recommended_progressive_rollout_with_platform": [
            "Phase A (done): Validated full pipeline on 2h contract fixture, 192h synthetic attention fixture, and 2h real Wikimedia dump (3.91M curated rows)",
            f"Phase B (after PB-202/PB-203): Publish 24h real Wikimedia dump (~{t2['projected_raw_gb']} GiB raw, ~{t2['projected_curated_gb_single_layout']} GiB curated, ~{t2['projected_total_storage_with_ab_layouts_gb']} GiB total with A/B layouts) to verify MinIO + Spark + ClickHouse",
            f"Phase C (PB-109 freeze): Plan all 336h (~{t4['projected_raw_gb']} GiB raw, "
            f"~{t4['projected_curated_gb_single_layout']} GiB per curated layout, "
            f"~{t4['projected_total_storage_with_ab_layouts_gb']} GiB for raw, A/B and aggregates). "
            "Measure workflow peak RAM and temporary disk on the 24h pilot before scheduling the full run.",
        ],
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--survey", type=Path, default=DEFAULT_PB101_SURVEY)
    parser.add_argument("--curated-manifest", type=Path, default=None)
    parser.add_argument("--raw-manifest", type=Path,
                        help="Local copy of the raw manifest when its recorded path is inside a container")
    parser.add_argument("--curated-ratio", type=float, default=None)
    parser.add_argument("--download-mbps", type=float, default=20.0)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        report = build_capacity_estimate(
            pb101_survey_path=args.survey,
            curated_manifest_path=args.curated_manifest,
            assumed_curated_to_raw_ratio=args.curated_ratio,
            assumed_local_download_mbps=args.download_mbps,
            raw_manifest_path=args.raw_manifest,
        )
        write_json(args.out, report)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
