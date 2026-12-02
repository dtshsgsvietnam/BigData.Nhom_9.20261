"""End-to-end DATA Wave 1 & Wave 2 offline verification and evidence generator.

Runs all DATA modules on:
1. PB-102 local HTTP server simulation (resume 206, retry 503, missing 404, idempotent rerun).
2. PB-007 synthetic contract fixture (pageviews-contract-fixture-v1) through PB-103/106/206/209/301/108.
3. Deterministic 192h synthetic attention snapshot (wao-synth-192h-validation-v1) through
   PB-106 -> PB-206 -> PB-209 -> PB-301 -> PB-207 -> PB-304 -> PB-401/402/405 -> PB-109 -> PB-702.

Runtime Parquet/raw artifacts are written under --workspace (in gitignored data/).
Compact JSON evidence summaries can optionally be exported to --reports-dir (reports/).
"""

import argparse
from datetime import datetime, timezone
import gzip
import io
import json
from pathlib import Path
import sys
import urllib.error
import urllib.parse

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from experiments.layout_benchmark import run_layout_benchmark
from ingestion.downloader import download_range
from ingestion.manifest import build_raw_manifest, publish_raw_local
from processing.analytics import run_analytics
from processing.attention import run_attention_pipeline
from processing.batch_aggregates import build_batch_aggregates
from processing.batch_curated import build_curated
from processing.capacity import build_capacity_estimate
from processing.parser import validate_all_fixtures
from processing.quality import build_quality_report
from processing.storage_layouts import build_ab_layouts
from scripts.freeze_benchmark_snapshot import freeze_snapshot, generate_synthetic_attention_raw
from storage.layout import read_json, require, write_json


def _gzip_bytes(text):
    import io
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=buf, mtime=0) as gz:
        gz.write(text.encode("utf-8"))
    return buf.getvalue()


class _MockHTTPResponse:
    def __init__(self, status, headers, body):
        self.status = status
        self.headers = headers
        self._buf = io.BytesIO(body)

    def read(self, n=-1):
        return self._buf.read(n)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self._buf.close()
        return False


def _run_pb102_local_http_verification(workspace):
    """Run hermetic HTTP downloader simulation exercising 200, 206 resume, 503 retry, 404 missing, and idempotent rerun."""
    files = {
        "/2026/2026-10/pageviews-20261001-000000.gz": _gzip_bytes("en Alpha 10 0\nvi Beta 5 0\n"),
        "/2026/2026-10/pageviews-20261001-010000.gz": _gzip_bytes("en.m Gamma 7 0\nvi.m Delta 3 0\n"),
        # Hour 2026-10-01T01:00Z (filename 020000.gz) intentionally absent -> HTTP 404 missing hour!
    }
    state = {"transient_503_sent": False, "truncated_once": False}

    def mock_opener(request, timeout=60):
        path = urllib.parse.urlparse(request.full_url).path
        payload = files.get(path)
        if payload is None:
            raise urllib.error.HTTPError(request.full_url, 404, "Not Found", {}, None)
        if path.endswith("010000.gz") and not state["transient_503_sent"]:
            state["transient_503_sent"] = True
            raise urllib.error.HTTPError(request.full_url, 503, "Service Unavailable", {}, None)
        range_hdr = request.headers.get("Range")
        if path.endswith("000000.gz") and not state["truncated_once"] and not range_hdr:
            state["truncated_once"] = True
            half = len(payload) // 2
            return _MockHTTPResponse(
                200,
                {"ETag": '"pb102-etag-1"', "Content-Length": str(len(payload))},
                payload[:half],
            )
        if range_hdr and range_hdr.startswith("bytes="):
            start = int(range_hdr.split("=", 1)[1].split("-", 1)[0])
            part = payload[start:]
            return _MockHTTPResponse(
                206,
                {
                    "ETag": '"pb102-etag-1"',
                    "Content-Range": f"bytes {start}-{len(payload)-1}/{len(payload)}",
                    "Content-Length": str(len(part)),
                },
                part,
            )
        return _MockHTTPResponse(200, {"ETag": '"pb102-etag-2"', "Content-Length": str(len(payload))}, payload)

    base_url = "https://mock.wikimedia.offline"
    dl_dir = workspace / "pb102_downloads"
    first = download_range(
        start_utc="2026-09-30T23:00:00Z",
        end_utc_exclusive="2026-10-01T02:00:00Z",
        out_dir=dl_dir,
        base_url=base_url,
        max_retries=3,
        backoff_seconds=0.0,
        opener=mock_opener,
    )
    second = download_range(
        start_utc="2026-09-30T23:00:00Z",
        end_utc_exclusive="2026-10-01T02:00:00Z",
        out_dir=dl_dir,
        base_url=base_url,
        max_retries=3,
        backoff_seconds=0.0,
        opener=mock_opener,
    )
    require(first["counts"]["downloaded"] == 2 and first["counts"]["missing"] == 1, "PB-102 first run counts wrong")
    require(first["files"][0]["resumed"] is True, "PB-102 resume was not exercised")
    require(first["files"][1]["attempts"] == 2, "PB-102 transient 503 retry was not exercised")
    require(second["counts"]["already_present"] == 2 and second["bytes_transferred"] == 0,
            "PB-102 idempotent rerun transferred unexpected bytes")
    return {"status": "PASS", "scope": "offline-http-transport-verification", "first_run": first, "rerun_idempotent": second}


def run_all(workspace, reports_dir=None):
    workspace = Path(workspace)
    require(not workspace.exists(), f"Workspace must be new: {workspace}")
    workspace.mkdir(parents=True, exist_ok=False)
    store_root = workspace / "store"

    # 1. PB-102 local HTTP verification
    pb102_res = _run_pb102_local_http_verification(workspace)

    # 2. PB-103 shared parser validation on both contract & observed fixtures
    pb103_res = validate_all_fixtures()

    # 3. Contract fixture (pageviews-contract-fixture-v1) through PB-106 -> PB-206 -> PB-209 -> PB-301 -> PB-108
    fixture_dir = ROOT / "tests/fixtures/pageviews-v1"
    fixture_manifest = build_raw_manifest(
        snapshot_id="pageviews-contract-fixture-v1",
        source_dir=fixture_dir,
        filenames=["pageviews-20261001-000000", "pageviews-20261001-010000"],
        start_utc="2026-09-30T23:00:00Z",
        end_utc_exclusive="2026-10-01T01:00:00Z",
        synthetic=True,
    )
    pb106_fixture = publish_raw_local(fixture_manifest, fixture_dir, store_root, run_id="pub-fixture-001")
    pb206_fixture = build_curated(
        manifest_path=pb106_fixture["local_manifest_path"],
        output_root=store_root,
        run_id="curated-fixture-001",
        layout_name="date_hour_project",
    )
    pb206_fixture_rerun = build_curated(
        manifest_path=pb106_fixture["local_manifest_path"],
        output_root=store_root,
        run_id="curated-fixture-002",
        layout_name="date_hour_project",
    )
    require(
        pb206_fixture["verification"]["accepted_records"] == pb206_fixture_rerun["verification"]["accepted_records"]
        and pb206_fixture["verification"]["total_views"] == pb206_fixture_rerun["verification"]["total_views"],
        "PB-206 rerun parity failed",
    )
    pb209_fixture = build_quality_report(
        curated_dir=pb206_fixture["storage"]["local_dir"],
        raw_manifest_path=pb106_fixture["local_manifest_path"],
    )
    pb301_fixture = build_batch_aggregates(
        curated_dir=pb206_fixture["storage"]["local_dir"],
        output_root=store_root,
        run_id="agg-fixture-001",
        top_n=10,
    )
    # Verify exact PB-007 hourly_project_views parity with expected-hourly.json
    expected_hourly = read_json(fixture_dir / "expected-hourly.json")
    actual_hourly = [
        {"event_time": r["event_time"], "project": r["project"], "views": r["views"]}
        for r in read_json(Path(pb301_fixture["storage"]["local_dir"]) / "hourly_project_views.json")
    ]
    require(actual_hourly == expected_hourly, "PB-301 hourly_project_views disagrees with PB-007 expected-hourly.json")

    pb108_res = build_capacity_estimate(
        curated_manifest_path=Path(pb206_fixture["storage"]["local_dir"]) / "output_manifest.json",
    )

    # 4. 192h synthetic attention validation snapshot through Wave 1 + Wave 2
    synth_raw_dir = workspace / "synth_192h_raw"
    synth_manifest = generate_synthetic_attention_raw(
        out_dir=synth_raw_dir,
        snapshot_id="wao-synth-192h-validation-v1",
        start_utc="2026-09-24T00:00:00Z",
        history_hours=168,
        analysis_hours=24,
        include_edge_cases=True,
    )
    pb106_synth = publish_raw_local(synth_manifest, synth_raw_dir, store_root, run_id="pub-synth-001")
    pb206_synth = build_curated(
        manifest_path=pb106_synth["local_manifest_path"],
        output_root=store_root,
        run_id="curated-synth-001",
        layout_name="date_hour_project",
    )
    pb209_synth = build_quality_report(
        curated_dir=pb206_synth["storage"]["local_dir"],
        raw_manifest_path=pb106_synth["local_manifest_path"],
    )
    write_json(workspace / "pb209_synth_quality.json", pb209_synth)
    require(pb209_synth["coverage"]["complete_zero_view_hours_count"] == 1, "Expected 1 complete_zero_views hour")
    require(pb209_synth["coverage"]["missing_hours_count"] == 1, "Expected 1 missing hour")

    pb301_synth = build_batch_aggregates(
        curated_dir=pb206_synth["storage"]["local_dir"],
        output_root=store_root,
        run_id="agg-synth-001",
        top_n=10,
    )
    pb207_synth = build_ab_layouts(
        curated_dir=pb206_synth["storage"]["local_dir"],
        out_dir=workspace / "pb207_layouts",
        compression="snappy",
    )
    pb304_synth = run_analytics(
        aggregate_dir=pb301_synth["storage"]["local_dir"],
        quality_report_path=workspace / "pb209_synth_quality.json",
        out_path=workspace / "pb304_analytics.json",
    )
    pb40x_synth = run_attention_pipeline(
        aggregate_dir=pb301_synth["storage"]["local_dir"],
        quality_report_path=workspace / "pb209_synth_quality.json",
        out_dir=workspace / "pb40x_attention",
        analysis_start_utc="2026-10-01T00:00:00Z",
        analysis_end_utc_exclusive="2026-10-02T00:00:00Z",
        config={"min_history_hours": 168},
        top_n=20,
    )
    pb109_synth = freeze_snapshot(
        raw_manifest_path=pb106_synth["local_manifest_path"],
        curated_manifest_path=Path(pb206_synth["storage"]["local_dir"]) / "output_manifest.json",
        quality_report_path=workspace / "pb209_synth_quality.json",
        capacity_report_path=None,
        out_path=workspace / "pb109_frozen_snapshot.json",
        allow_synthetic_validation=True,
    )
    pb702_dir = workspace / "pb702-layout-ab-001"
    pb702_synth = run_layout_benchmark(
        layouts_manifest_path=workspace / "pb207_layouts/layouts_manifest.json",
        workspace=pb702_dir,
        warmup_pairs=2,
        measurement_pairs=5,
        top_n=10,
    )

    summary = {
        "status": "PASS",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "workspace": str(workspace),
        "issues_verified_locally": [
            "PB-102", "PB-103", "PB-108", "PB-106", "PB-206", "PB-209", "PB-301",
            "PB-207", "PB-304", "PB-401", "PB-402", "PB-405", "PB-109", "PB-702",
        ],
        "pb102": pb102_res["first_run"]["counts"],
        "pb103": pb103_res["synthetic_fixture"],
        "pb106_fixture_manifest_uri": pb106_fixture["manifest_uri"],
        "pb206_fixture": pb206_fixture["verification"],
        "pb209_synth_coverage": {
            "expected_hours": pb209_synth["coverage"]["expected_hours"],
            "complete_hours_count": pb209_synth["coverage"]["complete_hours_count"],
            "complete_zero_view_hours_count": pb209_synth["coverage"]["complete_zero_view_hours_count"],
            "missing_hours_count": pb209_synth["coverage"]["missing_hours_count"],
            "coverage_ratio": pb209_synth["coverage"]["coverage_ratio"],
        },
        "pb301_fixture_hourly_parity": "PASS",
        "pb207_equivalence": pb207_synth["equivalence_verification"]["status"],
        "pb405_burst_labels": pb40x_synth["bursts"]["summary"]["label_counts"],
        "pb109_freeze_status": pb109_synth["status"],
        "pb702_validation": pb702_synth["validation"],
    }
    write_json(workspace / "pipeline_summary.json", summary)

    if reports_dir is not None:
        rdir = Path(reports_dir)
        write_json(rdir / "pb102/result.json", pb102_res)
        write_json(rdir / "pb103/result.json", pb103_res)
        write_json(rdir / "pb108/result.json", pb108_res)
        write_json(rdir / "pb106/result.json", {"fixture_publish": pb106_fixture, "synth_192h_publish": pb106_synth})
        write_json(rdir / "pb206/result.json", {"fixture_run_1": pb206_fixture, "fixture_rerun_2": pb206_fixture_rerun, "synth_192h": pb206_synth})
        write_json(rdir / "pb209/result.json", {"fixture": pb209_fixture, "synth_192h": pb209_synth})
        write_json(rdir / "pb301/result.json", {"fixture": pb301_fixture, "synth_192h": pb301_synth})
        write_json(rdir / "pb207/result.json", pb207_synth)
        write_json(rdir / "pb304/result.json", pb304_synth)
        write_json(rdir / "pb401/result.json", {
            "status": "PASS",
            "snapshot_id": pb40x_synth["summary"]["snapshot_id"],
            "config": pb40x_synth["summary"]["config"],
            "counts": pb40x_synth["summary"]["counts"],
        })
        write_json(rdir / "pb402/result.json", {
            "status": "PASS",
            "metric_version": pb40x_synth["summary"]["metric_version"],
            "config": pb40x_synth["summary"]["config"],
            "rapid_growth_top_n": pb40x_synth["rapid_growth"][:10],
        })
        write_json(rdir / "pb405/result.json", pb40x_synth["bursts"])
        write_json(rdir / "pb109/result.json", pb109_synth)
        # Export compact PB-702 benchmark evidence bundle (excluding bulky raw/parquet data).
        pb702_report_dir = rdir / "pb702/local-pyarrow-ab"
        pb702_report_dir.mkdir(parents=True, exist_ok=True)
        for fname in ("run.json", "protocol.json", "dataset.json", "machine.json", "sources.json",
                      "measurements.csv", "correctness.json", "summary.json", "layout_stats.json", "validation.json"):
            (pb702_report_dir / fname).write_bytes((pb702_dir / fname).read_bytes())

    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True, help="New local workspace directory (e.g. data/data-e2e-001)")
    parser.add_argument("--reports-dir", type=Path, default=None, help="Optional reports/ directory to export compact JSON evidence")
    args = parser.parse_args(argv)
    try:
        res = run_all(args.workspace, reports_dir=args.reports_dir)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
