"""Check evidence integrity, endpoint semantics and failure recording."""

from pathlib import Path
import tempfile
import unittest

from experiments.protocol import summary_for, validate_config, validate_run
from scripts.benchmark import DEFAULT_CONFIG, run_benchmark
from storage.layout import read_json, write_json


class BenchmarkTests(unittest.TestCase):
    def test_warmup_excluded_and_run_is_revalidatable(self):
        with tempfile.TemporaryDirectory() as directory:
            run_dir = Path(directory) / "baseline"
            result = run_benchmark(run_dir)
            self.assertEqual(result["status"], "PASS")
            self.assertEqual(result["warmup_samples"], 4)
            self.assertEqual(result["measured_samples"], 10)
            self.assertEqual(validate_run(run_dir), result)
            self.assertEqual(read_json(run_dir / "summary.json")["raw"]["n"], 5)

    def test_refuse_faulty_baseline_and_insufficient_repeats(self):
        for key, value in (("fault_injection", True), ("warmup_pairs", 0), ("measurement_pairs", 4)):
            config = read_json(DEFAULT_CONFIG)
            config[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate_config(config)

    def test_refuse_false_latency_endpoints(self):
        config = read_json(DEFAULT_CONFIG)
        config["latency"]["end"] = "before-fetchall"
        with self.assertRaisesRegex(ValueError, "endpoints"):
            validate_config(config)

    def test_summary_discards_warmup(self):
        rows = [{"variant": variant, "phase": "measured", "duration_ns": sample}
                for variant in ("raw", "aggregate") for sample in (10, 20, 30, 40, 50)]
        rows.append({"variant": "raw", "phase": "warmup", "duration_ns": 999999})
        summary = summary_for(rows)["raw"]
        self.assertEqual(summary["median_ns"], 30)
        self.assertEqual(summary["p95_nearest_rank_ns"], 50)

    def test_tampered_measurement_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            run_dir = Path(directory) / "baseline"
            run_benchmark(run_dir)
            with (run_dir / "measurements.csv").open("a", encoding="utf-8") as stream:
                stream.write("fake\n")
            with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                validate_run(run_dir)

    def test_incomplete_run_and_reused_directory_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            run_dir = Path(directory) / "baseline"
            run_benchmark(run_dir)
            run = read_json(run_dir / "run.json")
            run["status"] = "RUNNING"
            write_json(run_dir / "run.json", run)
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                validate_run(run_dir)
            with self.assertRaises(FileExistsError):
                run_benchmark(run_dir)

    def test_incorrect_baseline_records_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            config = read_json(DEFAULT_CONFIG)
            expected = directory / "incorrect.json"
            write_json(expected, [])
            config["expected_file"] = str(expected)
            custom = directory / "config.json"
            write_json(custom, config)
            with self.assertRaisesRegex(ValueError, "hand-calculated"):
                run_benchmark(directory / "failed-run", custom)
            self.assertEqual(read_json(directory / "failed-run/run.json")["status"], "FAIL")
            self.assertTrue((directory / "failed-run/measurements.csv").exists())
