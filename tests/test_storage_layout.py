"""Verify isolation and immutable raw publication in the PB-105 reference."""

import copy
from pathlib import Path
import tempfile
import unittest

from storage.layout import (DEFAULT_LAYOUT, LocalStore, ROOT, policy_bundle,
                            publish_fixture, read_json, render, validate_layout)
from scripts.verify_storage import verify


class StorageLayoutTests(unittest.TestCase):
    def setUp(self):
        self.config = read_json(DEFAULT_LAYOUT)
        self.architecture = read_json(ROOT / "config/architecture.json")

    def test_layout_matches_architecture_and_full_proof_passes(self):
        validate_layout(self.config, self.architecture)
        with tempfile.TemporaryDirectory() as directory:
            result = verify(Path(directory) / "storage-run")
            self.assertEqual(result["status"], "PASS")
            self.assertEqual(result["policies_generated"], 7)
            self.assertEqual(len(result["denied_operations"]), 8)

    def test_reject_overlap(self):
        self.config["namespaces"]["curated_replay"] = self.config["namespaces"]["curated_history"]
        with self.assertRaisesRegex(ValueError, "overlap"):
            render(self.config, "snapshot", "run")

    def test_reject_path_and_policy_wildcard_injection(self):
        for identity in ("../other", "run/*", "run%2Fother", "..", "run\\other"):
            with self.subTest(identity=identity), self.assertRaisesRegex(ValueError, "identifier"):
                render(self.config, "snapshot", identity)

    def test_reject_runtime_raw_write_permission(self):
        self.config["principals"]["history-processor"]["write"].append("raw")
        with self.assertRaisesRegex(ValueError, "mutate raw"):
            validate_layout(self.config, self.architecture)

    def test_reject_missing_run_identity(self):
        self.config["namespaces"]["curated_history"] = "curated/history/{snapshot_id}/"
        with self.assertRaisesRegex(ValueError, "Missing run"):
            validate_layout(self.config, self.architecture)

    def test_raw_create_only_before_publish_and_frozen_after(self):
        with tempfile.TemporaryDirectory() as directory:
            store = LocalStore(directory, self.config, "snapshot", "run")
            store.put("raw-publisher", "raw", "source", b"original")
            with self.assertRaises(FileExistsError):
                store.put("raw-publisher", "raw", "source", b"replacement")
            store.put("raw-publisher", "raw", "manifest.json", b"{}")
            with self.assertRaisesRegex(ValueError, "immutable"):
                store.put("raw-publisher", "raw", "new-source", b"new")
            self.assertEqual(store.get("history-processor", "raw", "source"), b"original")

    def test_run_isolation_and_traversal(self):
        with tempfile.TemporaryDirectory() as directory:
            first = LocalStore(directory, self.config, "snapshot", "first")
            second = LocalStore(directory, self.config, "snapshot", "second")
            first.put("history-processor", "aggregate_history", "result.json", b"first")
            with self.assertRaises(FileNotFoundError):
                second.get("history-loader", "aggregate_history", "result.json")
            with self.assertRaisesRegex(ValueError, "object name"):
                first.get("history-loader", "aggregate_history", "../replay/result.json")
            with self.assertRaisesRegex(ValueError, "object name"):
                first.get("history-loader", "aggregate_history", first.path("raw", "manifest.json").as_posix())

    def test_policy_has_conditional_raw_put_and_no_cross_branch_writes(self):
        policies = policy_bundle(self.config, "snapshot", "run")
        raw_put = [s for s in policies["raw-publisher"]["Statement"]
                   if s["Effect"] == "Allow" and "s3:PutObject" in s["Action"]]
        self.assertEqual(raw_put[0]["Condition"], {"StringEquals": {"s3:if-none-match": "*"}})
        for branch in ("history", "replay"):
            for statement in policies[f"{branch}-processor"]["Statement"]:
                if statement["Effect"] == "Allow" and "s3:PutObject" in statement["Action"]:
                    self.assertTrue(all(f"/{branch}/snapshot/run/" in r for r in statement["Resource"]))
            loader = policies[f"{branch}-loader"]["Statement"]
            self.assertFalse(any(s["Effect"] == "Allow" and "s3:PutObject" in s["Action"] for s in loader))

    def test_changed_fixture_rejected_before_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            fixture = directory / "fixture"
            fixture.mkdir()
            config = copy.deepcopy(self.config)
            manifest = read_json(ROOT / self.architecture["fixture_dir"] / "manifest.json")
            from storage.layout import write_json
            write_json(fixture / "manifest.json", manifest)
            for item in manifest["files"]:
                (fixture / item["name"]).write_bytes(b"changed")
            store = LocalStore(directory / "store", config, manifest["snapshot_id"], "run")
            with self.assertRaisesRegex(ValueError, "checksum"):
                publish_fixture(store, fixture)
            self.assertFalse((directory / "store").exists())
