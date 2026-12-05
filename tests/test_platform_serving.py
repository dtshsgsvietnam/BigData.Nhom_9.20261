"""Regression checks for the PB-301 loader's publish boundary."""

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from serving.load_history import DATA_FILE, KEYS, METRIC, VERSION, load, manifest_input
from serving.compare_hourly import compare
from serving.load_history_pages import KEYS as PAGE_KEYS, VERSIONS as PAGE_VERSIONS, load_pages
from serving.partitions import publish_partition
from dashboard.create_run_dashboard import layout


class ServingManifestTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.parquet = self.directory / DATA_FILE
        self.parquet.parent.mkdir()
        self.parquet.write_bytes(b"artifact")
        self.manifest = self.directory / "aggregate_manifest.json"
        self.dataset = {"schema_version": VERSION, "logical_keys": KEYS, "parquet_path": DATA_FILE,
                        "size_bytes": 8, "rows": 1, "total_views": 2,
                        "sha256": hashlib.sha256(b"artifact").hexdigest()}
        self.payload = {"manifest_version": "aggregate-manifest-v1", "status": "FINALIZED",
                        "snapshot_id": "sample", "run_id": "run-001", "branch": "history",
                        "storage": {"completion_marker": "_SUCCESS"},
                        "datasets": {METRIC: self.dataset}}
        self.manifest.write_text(json.dumps(self.payload), encoding="utf-8")
        (self.directory / "_SUCCESS").touch()

    def test_reject_changing_artifact_bytes_before_contacting_clickhouse(self):
        self.parquet.write_bytes(b"modified")
        with self.assertRaisesRegex(ValueError, "checksum"):
            load(lambda *a, **k: self.fail("loader contacted database"), self.manifest)

    def test_reject_missing_marker(self):
        (self.directory / "_SUCCESS").unlink()
        with self.assertRaisesRegex(ValueError, "completion marker"):
            manifest_input(self.manifest)

    def test_reject_replay_or_wrong_dataset_path(self):
        for override, error in (({"branch": "replay"}, "history manifest"),
                                ({"datasets": {METRIC: {**self.dataset, "parquet_path": "../wrong.parquet"}}}, "Incompatible")):
            self.manifest.write_text(json.dumps({**self.payload, **override}), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, error):
                manifest_input(self.manifest)

    def test_replay_manifest_is_accepted_only_by_replay_entry_point(self):
        def no_database(*args, **kwargs):
            self.fail("loader contacted database before checking the branch")

        with self.assertRaisesRegex(ValueError, "replay manifest"):
            load(no_database, self.manifest, branch="replay")
        self.manifest.write_text(json.dumps({**self.payload, "branch": "replay"}), encoding="utf-8")
        self.assertEqual(manifest_input(self.manifest, "replay")[:2], ("sample", "run-001"))
        with self.assertRaisesRegex(ValueError, "history manifest"):
            load(no_database, self.manifest)

    def test_compare_refuses_to_report_a_match_when_a_run_is_absent(self):
        def client(sql, params):
            self.assertNotIn("UNION ALL", sql)
            rows = 1 if params["run"] == "history-run" else 0
            return json.dumps({"rows": rows, "views": rows, "keys": rows, "hashes": []})

        with self.assertRaisesRegex(ValueError, "Both runs must be published"):
            compare(client, "sample", "history-run", "absent")

    def test_history_page_publish_verifies_both_checksums_before_contacting_database(self):
        datasets = {}
        for metric, version in PAGE_VERSIONS.items():
            relative = f"metric={metric}/part-00000.parquet"
            file = self.directory / relative
            file.parent.mkdir()
            file.write_bytes(b"artifact")
            datasets[metric] = {**self.dataset, "logical_keys": PAGE_KEYS[metric], "schema_version": version,
                                "parquet_path": relative}
        (self.directory / "metric=hourly_top_pages/part-00000.parquet").write_bytes(b"tampered")
        self.manifest.write_text(json.dumps({**self.payload, "datasets": datasets, "top_n": 20}), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "checksum"):
            load_pages(lambda *a, **kw: self.fail("loader contacted database"), self.manifest)

    def test_staging_failure_does_not_replace_partition(self):
        queries = []

        def inspect(table):
            return {"rows": 0} if table == "wao.test" else {"rows": 2}

        with self.assertRaisesRegex(ValueError, "Staging"):
            publish_partition(lambda query, **kw: queries.append(query), "wao.test", "'run'", {},
                              {"rows": 1}, inspect, lambda table: None)
        self.assertEqual(len(queries), 2)
        self.assertTrue(queries[0].startswith("CREATE TABLE"))
        self.assertTrue(queries[1].startswith("DROP TABLE"))

    def test_dashboard_layout_wraps_charts_after_two_columns(self):
        charts = [{"chart_id": index, "chart_title": str(index)} for index in range(5)]
        positions = layout(charts)
        grid_rows = positions["GRID_ID"]["children"]
        self.assertEqual([len(positions[row]["children"]) for row in grid_rows], [2, 2, 1])
