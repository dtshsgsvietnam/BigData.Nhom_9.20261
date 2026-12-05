"""PB-109: Benchmark snapshot freeze utility and deterministic synthetic 192h attention dataset builder.

Separates strictly:
1. Synthetic local validation snapshot (192h = 168h history + 24h analysis) used to prove
   end-to-end PB-106 -> PB-206 -> PB-209 -> PB-301 -> PB-207 -> PB-304 -> PB-401/402/405 -> PB-702
   reproducibility offline.
2. Production benchmark snapshot freeze (real Wikimedia dumps, PB-209 production gate PASS,
   MinIO PB-202 + Spark PB-203 URIs) — refuses to label a synthetic snapshot as production-frozen!
"""

import argparse
from datetime import datetime, timedelta, timezone
import gzip
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ingestion.downloader import hour_filename
from ingestion.manifest import build_raw_manifest
from processing.contracts import SCOPE, format_utc, identifier, utc
from storage.layout import read_json, require, sha256, write_json

FROZEN_SNAPSHOT_VERSION = "frozen-snapshot-v1"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def generate_synthetic_attention_raw(out_dir, snapshot_id="wao-synth-192h-validation-v1",
                                     start_utc="2026-09-24T00:00:00Z", history_hours=168,
                                     analysis_hours=24, include_edge_cases=True):
    """Generate a deterministic 192h synthetic gzipped raw dataset exercising all Wave 1 & Wave 2 cases.

    Embedded deterministic scenarios in the 24h analysis window [2026-10-01T00:00Z, 2026-10-02T00:00Z):
    - 'Breaking_Short_Event' (en): short-lived 2h burst at analysis hours 4..5
    - 'Major_Sustained_Topic' (en): sustained 6h burst at analysis hours 8..13
    - 'Recurring_Match_Live' (vi): recurring burst in 2 separate episodes (hours 2..3 and hours 16..18)
    - 'Flat_Zero_Variance_Page' (en): constant 10 views/h for all 168h history (std == 0) -> spikes to 120 at hour 10
    - 'Steady_Main_Page' (en, vi): stable diurnal baseline, no burst
    - Edge case hours (if include_edge_cases=True):
      * analysis hour 20 is a complete zero-view hour (only out-of-scope fr/de lines -> 0 in-scope views)
      * analysis hour 22 is intentionally omitted (missing hour -> tests PB-209 & PB-401 unknown-not-zero!)
    """
    identifier(snapshot_id)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    start_dt = utc(start_utc)
    total_hours = history_hours + analysis_hours
    end_dt = start_dt + timedelta(hours=total_hours)

    missing_offset = history_hours + 22 if include_edge_cases and analysis_hours >= 24 else -1
    zero_view_offset = history_hours + 20 if include_edge_cases and analysis_hours >= 24 else -1

    written_names = []
    for offset in range(total_hours):
        if offset == missing_offset:
            continue
        h_dt = start_dt + timedelta(hours=offset)
        fname = hour_filename(h_dt)
        lines = []
        if offset == zero_view_offset:
            # Valid dump file with only out-of-scope projects -> complete_zero_views in PB-209.
            lines.append("fr Accueil 120 0\n")
            lines.append("de Hauptseite 95 0\n")
        else:
            hod = h_dt.hour
            # Diurnal wave: peaks around 14-18 UTC for en, 02-14 UTC for vi.
            en_wave = 10 + (hod % 6) * 2
            vi_wave = 6 + ((hod + 7) % 5) * 2

            # Stable pages
            lines.append(f"en Steady_Main_Page {400 + en_wave * 5} 0\n")
            lines.append(f"en.m Steady_Main_Page {520 + en_wave * 6} 0\n")
            lines.append(f"vi Trang_Chính {120 + vi_wave * 4} 0\n")
            lines.append(f"vi.m Trang_Chính {210 + vi_wave * 5} 0\n")
            lines.append(f"en LongTail_Article_{offset % 25:02d} {3 + (offset % 4)} 0\n")
            lines.append(f"vi Bài_Viết_Đuôi_Dài_{offset % 15:02d} {2 + (offset % 3)} 0\n")

            # Zero-variance page in history: exact constant 10 views/hour for every history hour.
            flat_views = 10
            short_views = 12 + (offset % 3)
            sustained_views = 25 + (offset % 5)
            recurring_views = 15 + (offset % 4)

            if offset >= history_hours:
                a_idx = offset - history_hours
                if a_idx in (4, 5):
                    short_views = 450
                if 8 <= a_idx <= 13:
                    sustained_views = 680 + (a_idx - 8) * 20
                if a_idx in (2, 3, 16, 17, 18):
                    recurring_views = 380
                if a_idx == 10:
                    flat_views = 120

            lines.append(f"en Flat_Zero_Variance_Page {flat_views} 0\n")
            lines.append(f"en Breaking_Short_Event {short_views} 0\n")
            lines.append(f"en.m Major_Sustained_Topic {sustained_views} 0\n")
            lines.append(f"vi.m Recurring_Match_Live {recurring_views} 0\n")
            # Excluded off-scope + 1 rejected line on hour 0 to prove quarantine tracking at scale.
            lines.append("fr Hors_Scope_Page 10 0\n")
            if offset == 0:
                lines.append("en - 5 0\n")

        # Deterministic gzip (mtime=0) so repeated runs produce bit-identical SHA-256!
        target = out_dir / fname
        payload = "".join(lines).encode("utf-8")
        with target.open("wb") as raw_out:
            with gzip.GzipFile(filename="", mode="wb", fileobj=raw_out, mtime=0) as gz:
                gz.write(payload)
        written_names.append(fname)

    manifest = build_raw_manifest(
        snapshot_id=snapshot_id,
        source_dir=out_dir,
        filenames=written_names,
        start_utc=start_utc,
        end_utc_exclusive=format_utc(end_dt),
        synthetic=True,
    )
    write_json(out_dir / "manifest.json", manifest)
    return manifest


def production_workload(raw_manifest, coverage, min_coverage):
    """Validate that the real snapshot can support the PB-004 analysis window."""
    start = utc(SCOPE["history_start_utc"])
    analysis = utc(SCOPE["analysis_start_utc"])
    end = utc(SCOPE["analysis_end_utc_exclusive"])
    history_hours = SCOPE["attention_history_hours"]
    window = raw_manifest["utc_window"]
    require(utc(window["start_utc"]) <= start and utc(window["end_utc_exclusive"]) >= end,
            "Production snapshot must cover the configured PB-004 history and analysis ranges")
    require(raw_manifest.get("integration_sample", {}).get("complete_source_hour", True),
            "A clipped integration dump cannot be frozen as production")
    present = {utc(file["event_time"]) for file in raw_manifest["files"] if file["status"] == "present"}
    observed = {utc(hour) for hour, status in coverage["coverage_markers"].items()
                if status in ("complete", "complete_zero_views")} & present
    planned_hours = int((end - analysis).total_seconds() // 3600)
    ready = 0
    analysis_present = 0
    for offset in range(planned_hours):
        hour = analysis + timedelta(hours=offset)
        if hour in observed:
            analysis_present += 1
            ready += all(hour - timedelta(hours=gap) in observed for gap in range(1, history_hours + 1))
    require(analysis_present / planned_hours >= min_coverage and ready > 0,
            "PB-004 analysis has insufficient coverage or no hour with a complete attention baseline")
    return {"analysis_start_utc": format_utc(analysis), "analysis_end_utc_exclusive": format_utc(end),
            "planned_analysis_hours": planned_hours, "observed_analysis_hours": analysis_present,
            "analysis_hours_with_full_baseline": ready}


def freeze_snapshot(raw_manifest_path, curated_manifest_path, quality_report_path, out_path,
                    capacity_report_path=None, selection_rationale=None, allow_synthetic_validation=False):
    """Create a PB-109 frozen benchmark snapshot manifest verified against PB-209 quality gate."""
    raw_manifest_path = Path(raw_manifest_path)
    curated_manifest_path = Path(curated_manifest_path)
    quality_report_path = Path(quality_report_path)

    raw_m = read_json(raw_manifest_path)
    cur_m = read_json(curated_manifest_path)
    qual = read_json(quality_report_path)

    snapshot_id = identifier(raw_m["snapshot_id"])
    require(cur_m["snapshot_id"] == snapshot_id and qual["snapshot_id"] == snapshot_id,
            "Snapshot ID mismatch across raw/curated/quality artifacts")
    raw_checksum = sha256(raw_manifest_path)
    require(cur_m["input_manifest"]["sha256"] == raw_checksum and qual["run_id"] == cur_m["run_id"],
            "Raw, curated and quality inputs do not describe the same run")
    require(qual["status"] == "PASS", "Quality report status is not PASS")

    gate = qual["benchmark_snapshot_gate"]
    is_synthetic = bool(raw_m.get("synthetic", False))
    workload = None
    if is_synthetic:
        require(allow_synthetic_validation,
                "Refusing to freeze synthetic snapshot as production benchmark without --allow-synthetic-validation")
        require(gate["eligible_for_local_pipeline_validation"], "Synthetic snapshot failed local validation gate")
        freeze_scope = "synthetic-local-validation-only"
    else:
        require(gate["eligible_for_production_benchmark_freeze"],
                f"Snapshot failed production benchmark gate: {gate['criteria']}")
        workload = production_workload(raw_m, qual["coverage"], gate["min_coverage_ratio_threshold"])
        freeze_scope = "production-benchmark-frozen"

    cap_ref = None
    if capacity_report_path is not None:
        cap_path = Path(capacity_report_path)
        cap_ref = {"path": str(cap_path), "sha256": sha256(cap_path)}

    frozen = {
        "manifest_version": FROZEN_SNAPSHOT_VERSION,
        "frozen_at_utc": utc_now(),
        "status": "FROZEN_SYNTHETIC_VALIDATION" if is_synthetic else "FROZEN_PRODUCTION",
        "freeze_scope": freeze_scope,
        "snapshot_id": snapshot_id,
        "synthetic": is_synthetic,
        "utc_window": qual["coverage"],
        "raw_snapshot": {
            "manifest_path": str(raw_manifest_path),
            "manifest_sha256": raw_checksum,
            "file_count": len(raw_m["files"]),
            "total_bytes": raw_m.get("total_bytes", sum(f.get("size_bytes", 0) for f in raw_m["files"])),
        },
        "curated_snapshot": {
            "run_id": cur_m["run_id"],
            "manifest_path": str(curated_manifest_path),
            "manifest_sha256": sha256(curated_manifest_path),
            "logical_uri": cur_m["storage"]["logical_uri"],
            "layout": cur_m["layout"],
            "compression": cur_m["compression"],
            "accepted_records": cur_m["verification"]["accepted_records"],
            "total_views": cur_m["verification"]["total_views"],
            "parquet_file_count": cur_m["parquet_stats"]["file_count"],
            "parquet_total_bytes": cur_m["parquet_stats"]["total_bytes"],
        },
        "quality_report": {
            "path": str(quality_report_path),
            "sha256": sha256(quality_report_path),
            "gate": gate,
        },
        "capacity_report": cap_ref,
        "selection_rationale": selection_rationale or (
            "Synthetic 192h (168h history + 24h analysis) validation snapshot exercising complete/zero/missing "
            "coverage, zero-variance baseline, short-lived/sustained/recurring bursts, and A/B Parquet layouts. "
            "Use the configured PB-004 ranges for the final Wikimedia benchmark."
            if is_synthetic
            else "Verified real Wikimedia snapshot meeting coverage, uniqueness, and PB-108 capacity targets."
        ),
        "handoff_consumers": {
            "PLATFORM": ["PB-701", "PB-703", "PB-903"],
            "STREAM": ["PB-507", "PB-707", "PB-802"],
            "DATA": ["PB-702"],
        },
    }
    if workload is not None:
        frozen["production_workload"] = workload
    write_json(out_path, frozen)
    return frozen


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    gen = sub.add_parser("generate-synthetic", help="Generate deterministic 192h synthetic validation raw snapshot")
    gen.add_argument("--out-dir", type=Path, required=True)
    gen.add_argument("--snapshot-id", default="wao-synth-192h-validation-v1")
    gen.add_argument("--start-utc", default="2026-09-24T00:00:00Z")
    gen.add_argument("--history-hours", type=int, default=168)
    gen.add_argument("--analysis-hours", type=int, default=24)

    frz = sub.add_parser("freeze", help="Freeze verified snapshot manifest for PB-109")
    frz.add_argument("--raw-manifest", type=Path, required=True)
    frz.add_argument("--curated-manifest", type=Path, required=True)
    frz.add_argument("--quality-report", type=Path, required=True)
    frz.add_argument("--capacity-report", type=Path, default=None)
    frz.add_argument("--out", type=Path, required=True)
    frz.add_argument("--rationale", default=None)
    frz.add_argument("--allow-synthetic-validation", action="store_true")

    args = parser.parse_args(argv)
    try:
        if args.cmd == "generate-synthetic":
            res = generate_synthetic_attention_raw(
                out_dir=args.out_dir,
                snapshot_id=args.snapshot_id,
                start_utc=args.start_utc,
                history_hours=args.history_hours,
                analysis_hours=args.analysis_hours,
            )
        else:
            res = freeze_snapshot(
                raw_manifest_path=args.raw_manifest,
                curated_manifest_path=args.curated_manifest,
                quality_report_path=args.quality_report,
                out_path=args.out,
                capacity_report_path=args.capacity_report,
                selection_rationale=args.rationale,
                allow_synthetic_validation=args.allow_synthetic_validation,
            )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
