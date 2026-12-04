"""Run/validate PB-006 local protocol smoke, not a distributed performance claim."""

import argparse
from contextlib import closing
import csv
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from experiments.protocol import machine_manifest, summary_for, validate_config, validate_run
from scripts.verify_pb005 import source_events
from storage.layout import read_json, require, safe_id, sha256, write_json

DEFAULT_CONFIG = ROOT / "config/benchmark.json"
QUERIES = {
    "raw": "SELECT event_time, project, SUM(views) FROM pageviews WHERE snapshot_id=? AND run_id=? GROUP BY event_time, project ORDER BY event_time, project",
    "aggregate": "SELECT event_time, project, views FROM hourly WHERE snapshot_id=? AND run_id=? ORDER BY event_time, project",
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def git_state():
    def command(*args):
        done = subprocess.run(["git", "-C", str(ROOT), *args], capture_output=True, encoding="utf-8", errors="replace")
        require(done.returncode == 0, "Cannot capture git provenance")
        return done.stdout.strip()
    return {"commit": command("rev-parse", "HEAD"), "working_tree_dirty": bool(command("status", "--porcelain"))}


def run_benchmark(workspace, config_path=DEFAULT_CONFIG):
    workspace, config_path = Path(workspace), Path(config_path)
    config = read_json(config_path)
    validate_config(config)
    run_id = safe_id(workspace.name)
    fixture_dir = (ROOT / config["fixture_dir"]).resolve()
    fixture = read_json(fixture_dir / "manifest.json")
    architecture = read_json(ROOT / "config/architecture.json")
    require(fixture["snapshot_id"] == architecture["snapshot_id"], "Fixture differs from configured snapshot")
    expected_path = ROOT / config["expected_file"]
    expected = read_json(expected_path)
    events = source_events(fixture, fixture_dir, architecture, run_id)
    require(events and fixture.get("synthetic") is True, "Local runner only accepts synthetic fixture")
    workspace.mkdir(parents=True, exist_ok=False)
    run = {"format_version": "1", "status": "RUNNING", "scope": "local-protocol-smoke",
           "workload_id": config["workload_id"], "run_id": run_id, "baseline_run_id": run_id,
           "snapshot_id": fixture["snapshot_id"], "schema_version": architecture["contract_version"],
           "contract_status": architecture["contract_status"], "fault_injection": False,
           "started_at_utc": utc_now(), "command": getattr(sys, "orig_argv", [sys.executable, *sys.argv]), "git": git_state(),
           "config_sha256": sha256(config_path), "queries": QUERIES}
    write_json(workspace / "run.json", run)
    try:
        write_json(workspace / "protocol.json", config)
        write_json(workspace / "machine.json", machine_manifest())
        write_json(workspace / "dataset.json", {
            "snapshot_id": fixture["snapshot_id"], "synthetic": True, "records": len(events),
            "raw_bytes": sum((fixture_dir / f["name"]).stat().st_size for f in fixture["files"]),
            "manifest_sha256": sha256(fixture_dir / "manifest.json"), "files": fixture["files"],
            "expected_results_sha256": sha256(expected_path), "expected_results": expected})
        sources = ["scripts/benchmark.py", "experiments/protocol.py", "scripts/verify_pb005.py",
                   "storage/layout.py", "config/architecture.json", "processing/contracts.py",
                   "config/data-contract.json", "config/data-scope.json"]
        write_json(workspace / "sources.json", {name: sha256(ROOT / name) for name in sources})
        samples, observed = [], {}
        with closing(sqlite3.connect(":memory:")) as connection:
            connection.execute("CREATE TABLE pageviews (snapshot_id TEXT, run_id TEXT, event_time TEXT, project TEXT, views INTEGER)")
            connection.executemany("INSERT INTO pageviews VALUES (?, ?, ?, ?, ?)", [
                (e["snapshot_id"], e["run_id"], e["event_time"], e["project"], e["views"]) for e in events])
            connection.execute("CREATE TABLE hourly AS SELECT snapshot_id, run_id, event_time, project, SUM(views) AS views FROM pageviews GROUP BY snapshot_id, run_id, event_time, project")
            connection.commit()
            for phase, pairs in (("warmup", config["warmup_pairs"]), ("measured", config["measurement_pairs"])):
                for pair in range(pairs):
                    for variant in (("raw", "aggregate") if pair % 2 == 0 else ("aggregate", "raw")):
                        start = time.perf_counter_ns()
                        values = connection.execute(QUERIES[variant], (fixture["snapshot_id"], run_id)).fetchall()
                        end = time.perf_counter_ns()
                        rows = [{"event_time": t, "project": p, "views": v} for t, p, v in values]
                        observed[variant] = rows
                        samples.append({"run_id": run_id, "phase": phase, "pair": pair, "variant": variant,
                                        "start_monotonic_ns": start, "end_monotonic_ns": end,
                                        "duration_ns": end - start, "result_rows": len(rows),
                                        "total_views": sum(row["views"] for row in rows),
                                        "correctness": "PASS" if rows == expected else "FAIL"})
            with (workspace / "measurements.csv").open("w", encoding="utf-8", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=list(samples[0]), lineterminator="\n")
                writer.writeheader()
                writer.writerows(samples)
        passed = all(sample["correctness"] == "PASS" for sample in samples)
        write_json(workspace / "correctness.json", {"status": "PASS" if passed else "FAIL",
                   "expected": expected, "raw": observed["raw"], "aggregate": observed["aggregate"]})
        require(passed, "Baseline differs from hand-calculated fixture; timings are invalid")
        write_json(workspace / "summary.json", summary_for(samples))
        artifacts = ("protocol.json", "dataset.json", "machine.json", "measurements.csv", "correctness.json", "summary.json", "sources.json")
        run.update({"status": "COMPLETE", "finished_at_utc": utc_now(),
                    "artifacts": {name: sha256(workspace / name) for name in artifacts}})
        write_json(workspace / "run.json", run)
        result = validate_run(workspace)
        write_json(workspace / "validation.json", result)
        return result
    except Exception as error:
        run.update({"status": "FAIL", "finished_at_utc": utc_now(), "error": str(error)})
        write_json(workspace / "run.json", run)
        raise


if __name__ == "__main__":
    import json
    parser = argparse.ArgumentParser(description=__doc__)
    operation = parser.add_mutually_exclusive_group(required=True)
    operation.add_argument("--workspace", type=Path, help="New local run directory")
    operation.add_argument("--validate", type=Path, help="Validate an existing run without measuring again")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    args = parser.parse_args()
    try:
        result = validate_run(args.validate) if args.validate else run_benchmark(args.workspace, args.config)
        print(json.dumps(result, indent=2))
    except (ValueError, OSError, KeyError, sqlite3.Error) as error:
        parser.exit(1, f"FAIL: {error}\n")
