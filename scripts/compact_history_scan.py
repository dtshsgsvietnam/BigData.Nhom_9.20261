"""Build one compact page/hour Parquet file per raw hour using ClickHouse Local.

The bounded-memory history path keeps all page metrics, omits event detail, and
can restart from the completed hours of the same input manifest and SQL.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ingestion.manifest import validate_raw_manifest

IMAGE = "clickhouse/clickhouse-server:25.8.1.5101"
SQL = Path(__file__).with_name("compact_history_hour.sql")


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def mount(path, target):
    return f"type=bind,source={path.resolve()},target={target},readonly"


def scan_hour(container, source, hours, entry):
    source_file = source / entry["name"]
    result = hours / (entry["name"] + ".parquet")
    if result.exists():
        return result.name, "reused"
    if source_file.stat().st_size != entry["size_bytes"] or sha256(source_file) != entry["sha256"]:
        raise ValueError(f"Raw file differs from the published manifest: {source_file.name}")

    temporary = result.with_suffix(".part")
    with temporary.open("wb") as stream:
        subprocess.run(
            ["docker", "exec", container, "clickhouse", "local",
             "--background_schedule_pool_size=4", "--queries-file", "/hour.sql",
             f"--param_source=/snapshot/{source_file.name}"],
            stdout=stream, check=True,
        )
    temporary.replace(result)
    return result.name, "written"


def scan(manifest_path, output, workers):
    manifest_path = manifest_path.resolve()
    manifest = json.loads(manifest_path.read_bytes())
    validate_raw_manifest(manifest)
    window = manifest["utc_window"]
    if window["missing_hours"] or len(manifest["files"]) != window["expected_hours"]:
        raise ValueError("A complete manifest is required for the hourly dashboard")
    if not manifest.get("integration_sample", {}).get("complete_source_hour", True):
        raise ValueError("Use complete hourly dumps for this rollup")
    if any(Path(entry["name"]).name != entry["name"] for entry in manifest["files"]):
        raise ValueError("Expected filenames relative to the raw manifest directory")

    hours = output / "hours"
    hours.mkdir(parents=True, exist_ok=True)
    plan = {
        "snapshot_id": manifest["snapshot_id"], "window": window,
        "manifest_sha256": sha256(manifest_path), "sql_sha256": sha256(SQL), "image": IMAGE,
    }
    plan_path = output / "scan-plan.json"
    if plan_path.exists():
        if json.loads(plan_path.read_bytes()) != plan:
            raise ValueError("Use a new output directory for changed data or SQL")
    else:
        plan_path.write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")

    container = f"wao-compact-scan-{uuid.uuid4().hex[:10]}"
    subprocess.run(
        ["docker", "run", "--rm", "-d", "--name", container, "--memory=3g", f"--cpus={workers}",
         "--mount", mount(manifest_path.parent, "/snapshot"), "--mount", mount(SQL, "/hour.sql"),
         "--entrypoint", "/bin/sh", IMAGE, "-c", "exec sleep infinity"],
        stdout=subprocess.DEVNULL, check=True,
    )
    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            pending = [
                pool.submit(scan_hour, container, manifest_path.parent, hours, entry)
                for entry in manifest["files"]
            ]
            try:
                for index, task in enumerate(as_completed(pending), 1):
                    name, status = task.result()
                    print(f"{index}/{len(pending)} {status} {name}", flush=True)
            except BaseException:
                for task in pending:
                    task.cancel()
                raise
    finally:
        subprocess.run(["docker", "stop", container], stdout=subprocess.DEVNULL)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--workers", default=3, type=int, choices=(1, 2, 3))
    args = parser.parse_args()
    scan(args.manifest, args.output, args.workers)


if __name__ == "__main__":
    main()
