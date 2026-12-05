"""Unit tests for Wave 2: PB-207, PB-304, PB-401, PB-402, PB-405, PB-109, PB-702."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest

from experiments.layout_benchmark import run_layout_benchmark, validate_layout_benchmark_run
from ingestion.manifest import publish_raw_local
from processing.analytics import compute_analytics
from processing.attention import classify_bursts, compute_attention_scores, rapid_growth_query
from processing.batch_aggregates import build_batch_aggregates
from processing.batch_curated import build_curated
from processing.contracts import SCOPE, format_utc, utc
from processing.quality import build_quality_report
from processing.storage_layouts import build_ab_layouts
from scripts.freeze_benchmark_snapshot import freeze_snapshot, generate_synthetic_attention_raw, production_workload


class Wave2AnalyticsAttentionAndBenchmarkTests(unittest.TestCase):
    def test_pb401_pb402_no_future_leakage_missing_cold_start_and_zero_variance(self):
        # 4h rolling history window for exact hand-calculation
        base = datetime(2026, 10, 1, 0, 0, tzinfo=timezone.utc)
        hours = [format_utc(base + timedelta(hours=i)) for i in range(8)]
        # Hours 0..3 = history; hours 4..7 = analysis
        coverage = {h: "complete" for h in hours}

        # Page 'Const': 10 views at hours 0,1,2,3 (mean=10, std=0 -> zero_variance=True), spikes to 60 at hour 4
        # Page 'Sparse': appears only at hour 0 with 40 views (complete hours 1,2,3 -> 0 views => [40,0,0,0], mean=10, std=sqrt(300))
        rows = [
            {"event_time": hours[0], "project": "en", "page_title": "Const", "views": 10},
            {"event_time": hours[1], "project": "en", "page_title": "Const", "views": 10},
            {"event_time": hours[2], "project": "en", "page_title": "Const", "views": 10},
            {"event_time": hours[3], "project": "en", "page_title": "Const", "views": 10},
            {"event_time": hours[4], "project": "en", "page_title": "Const", "views": 60},
            {"event_time": hours[5], "project": "en", "page_title": "Const", "views": 9999},  # huge future value
            {"event_time": hours[0], "project": "en", "page_title": "Sparse", "views": 40},
            {"event_time": hours[4], "project": "en", "page_title": "Sparse", "views": 100},
        ]
        cfg = {"history_hours": 4, "min_history_hours": 4, "epsilon": 2.0, "min_views": 50, "z_threshold": 3.0}
        res_a, _ = compute_attention_scores(rows, coverage, hours[4], hours[6], config=cfg)

        # Mutate future hour 5 from 9999 to 1 -> hour 4 baseline MUST be 100% identical (zero leakage!)
        rows_mut = [dict(r, views=1) if (r["event_time"] == hours[5] and r["page_title"] == "Const") else r for r in rows]
        res_b, _ = compute_attention_scores(rows_mut, coverage, hours[4], hours[6], config=cfg)

        const_h4_a = [r for r in res_a if r["event_time"] == hours[4] and r["page_title"] == "Const"][0]
        const_h4_b = [r for r in res_b if r["event_time"] == hours[4] and r["page_title"] == "Const"][0]
        self.assertEqual(const_h4_a, const_h4_b)
        self.assertEqual(const_h4_a["baseline_mean"], 10.0)
        self.assertEqual(const_h4_a["baseline_std"], 0.0)
        self.assertTrue(const_h4_a["zero_variance"])
        self.assertEqual(const_h4_a["effective_std"], 2.0)
        self.assertEqual(const_h4_a["z_score"], 25.0)  # (60 - 10) / 2.0
        self.assertTrue(const_h4_a["is_burst"])

        # Sparse at hour 4: history=[40, 0, 0, 0] -> mean=10, pop_std=sqrt((900+100+100+100)/4)=sqrt(300)=17.320508
        sparse_h4 = [r for r in res_a if r["event_time"] == hours[4] and r["page_title"] == "Sparse"][0]
        self.assertAlmostEqual(sparse_h4["baseline_mean"], 10.0, places=5)
        self.assertAlmostEqual(sparse_h4["baseline_std"], 17.320508, places=4)

        # Missing hour in history MUST trigger cold_start (never zero-fill missing hour!)
        cov_missing = dict(coverage)
        cov_missing[hours[2]] = "missing"
        res_cold, _ = compute_attention_scores(rows, cov_missing, hours[4], hours[5], config=cfg)
        for rec in res_cold:
            self.assertEqual(rec["baseline_status"], "cold_start")
            self.assertIsNone(rec["baseline_mean"])
            self.assertIsNone(rec["z_score"])
            self.assertFalse(rec["is_burst"])

        # Rapid growth tie-break: z_score DESC, views DESC, page_title ASC
        top = rapid_growth_query(res_a, top_n=5, event_time=hours[4])
        self.assertEqual([r["page_title"] for r in top], ["Const", "Sparse"])

    def test_pb405_burst_classification_and_censoring(self):
        base = datetime(2026, 10, 1, 0, 0, tzinfo=timezone.utc)
        hours = [format_utc(base + timedelta(hours=i)) for i in range(12)]
        cov = {h: "complete" for h in hours}

        def mk(h_idx, title, is_burst, z=10.0, v=200):
            return {
                "event_time": hours[h_idx], "project": "en", "page_title": title,
                "views": v, "baseline_mean": 10.0, "baseline_std": 2.0,
                "z_score": z if is_burst else 0.5, "is_burst": is_burst,
            }

        recs = [
            # Short-lived (2h, left-censored because starts at hour 0)
            mk(0, "Short_Left", True), mk(1, "Short_Left", True),
            # Sustained (5h continuous, right-censored at hour 11)
            mk(7, "Sustained_Right", True), mk(8, "Sustained_Right", True),
            mk(9, "Sustained_Right", True), mk(10, "Sustained_Right", True), mk(11, "Sustained_Right", True),
            # Recurring (hours 1..2 and hours 6..7, separated by 3h gap > max_gap_hours=1)
            mk(1, "Recurring_Item", True), mk(2, "Recurring_Item", True),
            mk(6, "Recurring_Item", True), mk(7, "Recurring_Item", True),
        ]
        end_excl = format_utc(base + timedelta(hours=12))
        rep = classify_bursts(recs, hours[0], end_excl, coverage_markers=cov,
                              config={"max_gap_hours": 1, "sustained_min_hours": 4})
        by_title = {c["page_title"]: c for c in rep["cases"]}
        self.assertEqual(by_title["Short_Left"]["label"], "short_lived")
        self.assertTrue(by_title["Short_Left"]["left_censored"])
        self.assertFalse(by_title["Short_Left"]["right_censored"])
        self.assertEqual(by_title["Sustained_Right"]["label"], "sustained")
        self.assertTrue(by_title["Sustained_Right"]["right_censored"])
        self.assertEqual(by_title["Recurring_Item"]["label"], "recurring")
        self.assertEqual(by_title["Recurring_Item"]["episode_count"], 2)

    def test_pb304_analytics_denominators_and_strict_interwiki_policy(self):
        rows = [
            {"event_time": "2026-10-01T00:00:00Z", "project": "en", "page_title": "Shared_Name",
             "desktop_views": 80, "mobile_views": 20, "views": 100, "source_event_count": 2},
            {"event_time": "2026-10-01T00:00:00Z", "project": "vi", "page_title": "Shared_Name",
             "desktop_views": 10, "mobile_views": 40, "views": 50, "source_event_count": 2},
        ]
        # Without explicit interwiki_map, even identical title string MUST NOT auto-link EN and VI!
        rep = compute_analytics(rows)
        self.assertEqual(rep["en_vs_vi_comparison"]["combined_views_denominator"], 150)
        self.assertEqual(rep["en_vs_vi_comparison"]["linked_topics"], [])
        self.assertFalse(rep["en_vs_vi_comparison"]["verified_interwiki_links_provided"])
        self.assertEqual(rep["en_vs_vi_comparison"]["vi"]["mobile_share"], 0.8)

    def test_pb304_counts_complete_zero_hours_and_requires_each_bucket(self):
        start = utc("2026-10-01T00:00:00Z")
        complete_hours = [format_utc(start + timedelta(days=day)) for day in range(25)]
        quality = {"coverage": {
            "window_start_utc": complete_hours[0],
            "window_end_utc_exclusive": format_utc(start + timedelta(days=24, hours=1)),
            "expected_hours": 577,
            "complete_hours_count": 25,
            "missing_hours_count": 552,
            "coverage_ratio": 25 / 577,
            "complete_hours": complete_hours,
        }}
        report = compute_analytics([], quality_report=quality)
        self.assertFalse(report["coverage_context"]["has_full_24h_diurnal_cycle"])
        self.assertEqual(report["diurnal_profile_utc"]["en"][0]["hours_observed"], 25)
        self.assertEqual(report["diurnal_profile_utc"]["en"][0]["mean_views_per_observed_hour"], 0)
        self.assertIsNone(report["diurnal_profile_utc"]["en"][1]["mean_views_per_observed_hour"])

    def test_pb109_production_needs_real_hours_and_full_attention_baseline(self):
        start = utc(SCOPE["history_start_utc"])
        end = utc(SCOPE["analysis_end_utc_exclusive"])
        analysis = utc(SCOPE["analysis_start_utc"])
        hours = [format_utc(start + timedelta(hours=offset))
                 for offset in range(int((end - start).total_seconds() // 3600))]
        manifest = {
            "utc_window": {"start_utc": hours[0], "end_utc_exclusive": format_utc(end)},
            "files": [{"event_time": hour, "status": "present"} for hour in hours],
        }
        coverage = {"coverage_markers": dict.fromkeys(hours, "complete_zero_views")}
        full = production_workload(manifest, coverage, 0.99)
        self.assertEqual(full["analysis_hours_with_full_baseline"], full["planned_analysis_hours"])

        clipped = dict(manifest, integration_sample={"complete_source_hour": False})
        with self.assertRaisesRegex(ValueError, "clipped"):
            production_workload(clipped, coverage, 0.99)
        short = dict(manifest, utc_window={"start_utc": format_utc(analysis), "end_utc_exclusive": format_utc(end)})
        with self.assertRaisesRegex(ValueError, "PB-004 history"):
            production_workload(short, coverage, 0.99)
        last_history = format_utc(analysis - timedelta(hours=1))
        manifest["files"] = [entry for entry in manifest["files"] if entry["event_time"] != last_history]
        with self.assertRaisesRegex(ValueError, "complete attention baseline"):
            production_workload(manifest, coverage, 0.99)

    def test_pb207_pb109_pb702_end_to_end_and_pruning_and_tamper_detection(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw"
            # Compact 48h synthetic dataset (2 full days) to test A/B layout pruning and PB-702 quickly
            manifest = generate_synthetic_attention_raw(
                raw_dir, snapshot_id="snap-layout-48h",
                start_utc="2026-10-01T00:00:00Z", history_hours=24, analysis_hours=24, include_edge_cases=False,
            )
            store_root = tmp_path / "store"
            pub = publish_raw_local(manifest, raw_dir, store_root, run_id="pub-48h")
            cur = build_curated(pub["local_manifest_path"], store_root, run_id="cur-48h")
            qrep = build_quality_report(cur["storage"]["local_dir"], pub["local_manifest_path"])
            qpath = tmp_path / "quality.json"
            from storage.layout import write_json
            write_json(qpath, qrep)

            # PB-109 refuses synthetic freeze without explicit validation flag
            with self.assertRaises(ValueError):
                freeze_snapshot(pub["local_manifest_path"], Path(cur["storage"]["local_dir"]) / "output_manifest.json",
                                qpath, tmp_path / "frozen.json", allow_synthetic_validation=False)
            frozen = freeze_snapshot(pub["local_manifest_path"], Path(cur["storage"]["local_dir"]) / "output_manifest.json",
                                     qpath, tmp_path / "frozen.json", allow_synthetic_validation=True)
            self.assertEqual(frozen["status"], "FROZEN_SYNTHETIC_VALIDATION")

            # PB-207 A/B layouts & strict equivalence
            layouts = build_ab_layouts(cur["storage"]["local_dir"], tmp_path / "ab_layouts")
            self.assertEqual(layouts["equivalence_verification"]["status"], "PASS")
            # 2 days * 2 projects = 4 files in Layout A vs 48 hours * 2 projects = 96 files in Layout B
            self.assertEqual(layouts["layouts"]["layout_a"]["stats"]["file_count"], 4)
            self.assertEqual(layouts["layouts"]["layout_b"]["stats"]["file_count"], 96)

            # PB-702 benchmark & independent validation
            bench_ws = tmp_path / "bench-ab-001"
            bench = run_layout_benchmark(tmp_path / "ab_layouts/layouts_manifest.json", bench_ws,
                                         warmup_pairs=2, measurement_pairs=5, top_n=5)
            self.assertEqual(bench["validation"]["status"], "PASS")
            # Q1 single-hour query scans 1/96 files on Layout B (98.96% pruned!) vs 1/4 files on Layout A
            q1_stats = bench["layout_stats"]["scan_stats_by_query"]["Q1_single_hour_project"]
            self.assertEqual(q1_stats["layout_b"]["files_scanned"], 1)
            self.assertGreater(q1_stats["layout_b"]["pruning_ratio"], q1_stats["layout_a"]["pruning_ratio"])
            # Q2 full-day query scans 1 file on Layout A vs 24 files on Layout B (shows over-partitioning trade-off!)
            q2_stats = bench["layout_stats"]["scan_stats_by_query"]["Q2_full_day_project_sum"]
            self.assertEqual(q2_stats["layout_a"]["files_scanned"], 1)
            self.assertEqual(q2_stats["layout_b"]["files_scanned"], 24)

            # Tampering measurements.csv must fail independent validation
            mfile = bench_ws / "measurements.csv"
            mfile.write_text(mfile.read_text(encoding="utf-8") + "\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                validate_layout_benchmark_run(bench_ws)


if __name__ == "__main__":
    unittest.main()
