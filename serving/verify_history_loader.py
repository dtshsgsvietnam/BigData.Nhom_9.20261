"""Inject a pre-publish failure and verify recovery with a fresh history run."""

import argparse
import hashlib
import json
from pathlib import Path
from uuid import uuid4

from serving.load_history import (
    DATA_FILE, FIELDS, KEYS, METRIC, TABLES, VERSION, ClickHouse, env_file, identity, load, manifest_input, require, stats,
)

ROOT = Path(__file__).resolve().parents[1]


def check(client, directory, run_id):
    manifest = fixture_artifact(client, directory, run_id)
    return {"source": "reports/pb007/hourly.json", "scope": "synthetic serving fixture",
            **check_artifact(client, manifest)}


def fixture_artifact(client, directory, run_id, branch="history"):
    require(branch in TABLES, "Expected history or replay")
    run_id = identity(run_id)
    records = json.loads((ROOT / "reports/pb007/hourly.json").read_text(encoding="utf-8"))
    snapshot = records[0]["snapshot_id"]
    records = [{**row, "run_id": run_id, "branch": branch} for row in records]
    rows = ("\n".join(json.dumps(row) for row in records) + "\n").encode("utf-8")
    directory.mkdir(parents=True, exist_ok=False)
    source = "wao.smoke_input_" + uuid4().hex
    client(f"CREATE TABLE {source} ({FIELDS}) ENGINE = Memory")
    try:
        client(f"INSERT INTO {source} FORMAT JSONEachRow", body=rows)
        parquet = client(f"SELECT * FROM {source} ORDER BY event_time, project FORMAT Parquet")
    finally:
        client(f"DROP TABLE IF EXISTS {source}")
    require(parquet[:4] == b"PAR1", "Expected a Parquet artifact")
    file = directory / DATA_FILE
    file.parent.mkdir()
    file.write_bytes(parquet)
    manifest = directory / "aggregate_manifest.json"
    manifest.write_text(json.dumps({
        "manifest_version": "aggregate-manifest-v1", "status": "FINALIZED", "branch": branch,
        "snapshot_id": snapshot, "run_id": run_id,
        "storage": {"completion_marker": "_SUCCESS"},
        "datasets": {METRIC: {"schema_version": VERSION, "logical_keys": KEYS, "parquet_path": DATA_FILE,
                              "size_bytes": len(parquet), "rows": len(records), "total_views": sum(r["views"] for r in records),
                              "sha256": hashlib.sha256(parquet).hexdigest()}},
    }, indent=2), encoding="utf-8")

    (directory / "_SUCCESS").touch()
    return manifest


def check_artifact(client, manifest, branch="history"):
    snapshot, run_id, _, _ = manifest_input(manifest, branch)
    table = TABLES[branch]
    require(stats(client, table, snapshot, run_id)["rows"] == 0, "Select a fresh snapshot/run")

    class SimulatedInterruption(Exception):
        pass

    def fail_before_publish():
        raise SimulatedInterruption()

    try:
        load(client, manifest, before_commit=fail_before_publish, branch=branch)
    except SimulatedInterruption:
        after_failure = stats(client, table, snapshot, run_id)
        require(after_failure["rows"] == 0, "Partial rows became visible")
    else:
        raise ValueError("Expected interruption before publish")
    published = load(client, manifest, branch=branch)
    retried = load(client, manifest, branch=branch)
    require(published["status"] == "PUBLISHED" and retried["status"] == "ALREADY_PUBLISHED",
            "Retry did not preserve the published run")
    return {"status": "PASS", "failure_before_publish": "no partial rows visible",
            "after_failure": after_failure, "publish": published, "retry": retried}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--workspace", type=Path)
    inputs.add_argument("--manifest", type=Path)
    parser.add_argument("--run-id")
    parser.add_argument("--env-file", type=Path, default=ROOT / "data/platform-lab/.env")
    parser.add_argument("--endpoint", default="http://127.0.0.1:18123")
    args = parser.parse_args()
    clickhouse = ClickHouse(args.endpoint, "wao_admin", env_file(args.env_file)["WAO_CLICKHOUSE_PASSWORD"])
    if args.manifest:
        report = check_artifact(clickhouse, args.manifest)
    else:
        if not args.run_id:
            parser.error("--workspace requires --run-id")
        report = check(clickhouse, args.workspace, args.run_id)
        (args.workspace / "result.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
