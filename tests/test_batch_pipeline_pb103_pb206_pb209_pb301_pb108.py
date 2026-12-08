"""Unit tests for PB-103 (shared parser), PB-206 (curated Parquet), PB-209 (quality), PB-301 (aggregates), PB-108 (capacity)."""

import gzip
import io
from pathlib import Path
import tempfile
import unittest

from ingestion.manifest import build_raw_manifest, publish_raw_local
from processing.batch_aggregates import build_batch_aggregates, compute_aggregates_from_rows
from processing.batch_curated import CURATED_SCHEMA, build_curated, read_curated_parquet
from processing.capacity import build_capacity_estimate
from processing.parser import parse_partition_lines, validate_all_fixtures
from processing.quality import build_quality_report
from storage.layout import read_json, sha256, write_json

ROOT = Path(__file__).resolve().parents[1]


def _make_gz(text):
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=buf, mtime=0) as gz:
        gz.write(text.encode("utf-8"))
    return buf.getvalue()


class Wave1BatchPipelineTests(unittest.TestCase):
    def test_pb108_clipped_wikimedia_excerpt_does_not_drive_projections(self):
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp) / "manifest.json"
            curated = Path(tmp) / "output_manifest.json"
            write_json(raw, {
                "snapshot_id": "excerpt",
                "integration_sample": {"complete_source_hour": False},
                "files": [{"size_bytes": 268}],
            })
            write_json(curated, {
                "snapshot_id": "excerpt", "run_id": "curated", "duration_seconds": 17.5,
                "compression": "snappy", "layout": "date_hour_project",
                "input_manifest": {"path": str(raw), "sha256": sha256(raw), "file_count": 1, "synthetic": False},
                "verification": {"accepted_records": 12},
                "parquet_stats": {"total_bytes": 12548, "file_count": 2},
            })

            report = build_capacity_estimate(curated_manifest_path=curated, assumed_curated_to_raw_ratio=4.5)
            sample = report["observed_measurements"]["pb206_curated_sample"]
            self.assertFalse(sample["complete_source_hours"])
            self.assertEqual(sample["accepted_records"], 12)
            self.assertEqual(report["projection_assumptions"]["curated_to_raw_bytes_ratio"], 4.5)
            self.assertTrue(all(tier["projected_local_curated_minutes"] is None for tier in report["projections"]))

    def test_pb103_fixtures_and_partition_streaming_provenance(self):
        res = validate_all_fixtures()
        self.assertEqual(res["status"], "PASS")
        self.assertEqual(res["synthetic_fixture"]["accepted_records"], 14)
        self.assertEqual(res["synthetic_fixture"]["rejected_records"], 9)
        self.assertEqual(res["synthetic_fixture"]["excluded_records"], 4)
        self.assertEqual(res["synthetic_fixture"]["total_views"], 73)
        self.assertEqual(res["observed_excerpt"]["total_views"], 13)

        # Verify partition parser preserves 1-based physical line numbers across invalid/excluded lines
        checksum = "a" * 64
        lines = [
            (1, b"fr OutOfScope 10 0\n"),
            (2, b"\xff\xfe invalid utf8\n"),
            (3, b"en Valid_Page 12 0\n"),
            (4, b"en Valid_Page 99 0\n"),  # duplicate (hour, raw_project, title)
            (5, b"vi.m B\xc3\xa0i_Vi\xe1\xba\xbft 8 0\n"),
        ]
        parsed = list(parse_partition_lines(lines, "pageviews-20261001-000000.gz", checksum))
        statuses = [s for s, _ in parsed]
        self.assertEqual(statuses, ["excluded", "rejected", "accepted", "rejected", "accepted"])
        self.assertEqual(parsed[1][1]["reason"], "invalid_utf8")
        self.assertEqual(parsed[2][1]["source"]["line_number"], 3)
        self.assertEqual(parsed[3][1]["reason"], "duplicate_domain_title_hour")
        self.assertEqual(parsed[4][1]["source"]["line_number"], 5)

    def test_pb206_pb209_pb301_pb108_end_to_end_with_zero_view_and_missing_hours(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_src = tmp_path / "raw_src"
            raw_src.mkdir()
            # Hour 0 (23:00Z): normal EN/VI desktop+mobile + tie-break case (same views=15 for B_Title and A_Title)
            (raw_src / "pageviews-20261001-000000.gz").write_bytes(_make_gz(
                "en B_Title 15 0\n"
                "en A_Title 15 0\n"
                "en.m A_Title 5 0\n"
                "vi Trang_1 10 0\n"
                "vi.m Trang_2 10 0\n"
                "en - 5 0\n"
                "fr Ignored 20 0\n"
            ))
            # Hour 1 (00:00Z): COMPLETE hour with ZERO in-scope views (only out-of-scope lines)
            (raw_src / "pageviews-20261001-010000.gz").write_bytes(_make_gz("de Nur_Deutsch 50 0\n"))
            # Hour 2 (01:00Z): MISSING file intentionally!

            manifest = build_raw_manifest(
                snapshot_id="snap-wave1-edge",
                source_dir=raw_src,
                start_utc="2026-09-30T23:00:00Z",
                end_utc_exclusive="2026-10-01T02:00:00Z",
                synthetic=True,
            )
            store_root = tmp_path / "store"
            pub = publish_raw_local(manifest, raw_src, store_root, run_id="pub-001")

            # PB-206 curated Parquet
            cur1 = build_curated(pub["local_manifest_path"], store_root, run_id="run-001")
            cur_dir = Path(cur1["storage"]["local_dir"])
            self.assertTrue((cur_dir / "_SUCCESS").exists())
            self.assertEqual(cur1["verification"]["accepted_records"], 5)
            self.assertEqual(cur1["verification"]["total_views"], 55)
            table = read_curated_parquet(cur_dir)
            self.assertEqual(table.schema, CURATED_SCHEMA)

            # Rerun same run_id must fail (immutable run), fresh run_id matches logically
            with self.assertRaises(ValueError):
                build_curated(pub["local_manifest_path"], store_root, run_id="run-001")
            cur2 = build_curated(pub["local_manifest_path"], store_root, run_id="run-002")
            self.assertEqual(cur1["verification"]["total_views"], cur2["verification"]["total_views"])

            # PB-209 quality report: distinguishes complete vs complete_zero_views vs missing
            qrep = build_quality_report(cur_dir, raw_manifest_path=pub["local_manifest_path"])
            self.assertEqual(qrep["status"], "PASS")
            self.assertEqual(qrep["counts"]["rejected_records"], 1)
            self.assertEqual(qrep["counts"]["excluded_records"], 2)
            markers = qrep["coverage"]["coverage_markers"]
            self.assertEqual(markers["2026-09-30T23:00:00Z"], "complete")
            self.assertEqual(markers["2026-10-01T00:00:00Z"], "complete_zero_views")
            self.assertEqual(markers["2026-10-01T01:00:00Z"], "missing")
            self.assertFalse(qrep["benchmark_snapshot_gate"]["eligible_for_production_benchmark_freeze"])

            # PB-301 aggregates & deterministic tie-break
            agg = build_batch_aggregates(cur_dir, store_root, run_id="run-001", top_n=5)
            agg_dir = Path(agg["storage"]["local_dir"])
            self.assertTrue((agg_dir / "_SUCCESS").exists())
            # Check tie-break for vi (Trang_1=10 vs Trang_2=10 -> Trang_1 ranks 1st alphabetically!)
            aggs_mem = compute_aggregates_from_rows(table.to_pylist(), "snap-wave1-edge", "run-001", top_n=5)
            vi_top = [r for r in aggs_mem["hourly_top_pages"] if r["project"] == "vi"]
            self.assertEqual([(r["rank"], r["page_title"], r["views"]) for r in vi_top], [
                (1, "Trang_1", 10),
                (2, "Trang_2", 10),
            ])
            # Check en (A_Title desktop 15 + mobile 5 = 20 ranks #1, B_Title 15 ranks #2)
            en_top = [r for r in aggs_mem["hourly_top_pages"] if r["project"] == "en"]
            self.assertEqual([(r["rank"], r["page_title"], r["views"]) for r in en_top], [
                (1, "A_Title", 20),
                (2, "B_Title", 15),
            ])

            # PB-108 capacity report separates observed PB-101 vs projections
            cap = build_capacity_estimate(curated_manifest_path=cur_dir / "output_manifest.json")
            self.assertEqual(cap["observed_measurements"]["pb101_real_full_hour"]["total_lines"], 4237408)
            self.assertTrue(all(p["is_projection"] for p in cap["projections"]))
            mvp = [p for p in cap["projections"] if p["tier"] == "tier_4_mvp_v1"][0]
            self.assertEqual(mvp["hours"], 336)

    def test_pb301_matches_pb007_hand_calculated_fixture(self):
        with tempfile.TemporaryDirectory() as tmp:
            store_root = Path(tmp) / "store"
            fixture_dir = ROOT / "tests/fixtures/pageviews-v1"
            cur = build_curated(fixture_dir / "manifest.json", store_root, run_id="pb301-check")
            agg = build_batch_aggregates(cur["storage"]["local_dir"], store_root, run_id="pb301-check", top_n=10)
            hourly = read_json(Path(agg["storage"]["local_dir"]) / "hourly_project_views.json")
            simplified = [{"event_time": r["event_time"], "project": r["project"], "views": r["views"]} for r in hourly]
            self.assertEqual(simplified, read_json(fixture_dir / "expected-hourly.json"))


if __name__ == "__main__":
    unittest.main()
