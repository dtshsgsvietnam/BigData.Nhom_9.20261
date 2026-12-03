"""Regression checks for the PB-301 loader's publish boundary."""

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from serving.load_history import DATA_FILE, KEYS, METRIC, VERSION, load, manifest_input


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
