"""Measure the same UTC hourly project query on ClickHouse detail and aggregate."""

import argparse
from datetime import datetime
import json
from pathlib import Path
import statistics
import subprocess
import time
from uuid import uuid4

from experiments.protocol import machine_manifest
from serving.load_history import METRIC, TABLE, VERSION, ClickHouse, env_file, identity, load, require
from storage.layout import sha256

THREADS = 2
DETAIL_FIELDS = ("schema_version String, snapshot_id String, run_id String, branch String, "
                 "event_time String, event_id String, views UInt64")
RANGE = ("event_time >= {start:DateTime('UTC')} AND event_time < {end:DateTime('UTC')}")


def stage_detail(client, table, manifest_path, manifest):
    data = (manifest_path.parent / "data").resolve()
    files = manifest["parquet_stats"]["files"]
    require(files, "Curated manifest has no parquet files")
    seen = set()
    for entry in files:
        file = (data / entry["path"]).resolve()
        project = entry["partition"]["project"]
        require(file.is_relative_to(data) and file not in seen and project in ("en", "vi")
                and f"project={project}" in file.relative_to(data).parts,
                "Invalid or duplicate curated partition path")
        require(file.stat().st_size == entry["size_bytes"] and sha256(file) == entry["sha256"],
                f"Curated parquet differs from manifest: {file.name}")
        seen.add(file)
        client(f"""INSERT INTO {table}
            SELECT snapshot_id, run_id, branch, parseDateTimeBestEffort(event_time, 'UTC'),
                {{project:String}}, event_id, views
            FROM input('{DETAIL_FIELDS}')
            WHERE schema_version = 'pageviews-event-v1' AND snapshot_id = {{snapshot:String}}
                AND run_id = {{run:String}} AND branch = 'history'
            FORMAT Parquet""", path=file, params={"project": project, "snapshot": manifest["snapshot_id"],
                                                  "run": manifest["run_id"]})
    raw_totals = json.loads(client(f"""SELECT count() AS rows, sum(toUInt128(views)) AS views,
          uniqExact(event_id) AS unique_ids FROM {table} FORMAT JSONEachRow"""))
    expected = manifest["verification"]
    require(int(raw_totals["rows"]) == int(raw_totals["unique_ids"]) == expected["accepted_records"]
            and int(raw_totals["views"]) == expected["total_views"], "Detail stage differs from curated verification")
    return {key: int(value) for key, value in raw_totals.items()}


def utc_hour(value):
    parsed = datetime.strptime(value, "%Y-%m-%dT%H:00:00Z")
    return parsed.strftime("%Y-%m-%d %H:00:00")


def paired_queries(client, queries, parameters, warmup, repeats):
    timings = {"detail": [], "aggregate": []}
    results = None
    for index in range(warmup + repeats):
        observed = {}
        for source in (("detail", "aggregate") if index % 2 == 0 else ("aggregate", "detail")):
            begin = time.perf_counter_ns()
            body, summary = client(queries[source], params=parameters[source], with_summary=True)
            duration = time.perf_counter_ns() - begin
            observed[source] = [json.loads(row) for row in body.splitlines()]
            scan = {key: int(summary[key]) for key in ("read_rows", "read_bytes") if key in summary}
            timings[source].append({"phase": "warmup" if index < warmup else "measured",
                                    "pair": index + 1, "duration_ns": duration, **scan})
        require(observed["detail"] and observed["detail"] == observed["aggregate"],
                "Hourly results are empty or differ between detail and aggregate")
        require(results is None or observed["detail"] == results, "Hourly results changed between measured pairs")
        results = observed["detail"]
    medians = {source: statistics.median(row["duration_ns"] for row in rows if row["phase"] == "measured")
               for source, rows in timings.items()}
    return results, timings, medians


def benchmark(client, args):
    curated_path, aggregate_path = args.curated_manifest, args.aggregate_manifest
    curated = json.loads(curated_path.read_text(encoding="utf-8"))
    aggregate = json.loads(aggregate_path.read_text(encoding="utf-8"))
    snapshot = identity(curated["snapshot_id"])
    detail_run, aggregate_run = identity(curated["run_id"]), identity(aggregate["run_id"])
    require(curated["status"] == "COMPLETE" and curated["schema_version"] == "pageviews-event-v1"
            and curated["branch"] == "history" and (curated_path.parent / "_SUCCESS").is_file(),
            "Expected finalized DATA curated output")
    curated_hash = sha256(curated_path)
    require(aggregate["snapshot_id"] == snapshot and aggregate["input_curated_manifest"]["sha256"] == curated_hash,
            "The aggregate was not built from this curated artifact")
    start, end = utc_hour(args.start), utc_hour(args.end)
    require(start < end and args.warmup >= 1 and args.repeats >= 5, "Invalid bounds or insufficient measurement pairs")
    aggregate_load = load(client, aggregate_path)
    table = f"wao.pb701_detail_{uuid4().hex}"
    client(f"""CREATE TABLE {table}
        (snapshot_id String, run_id String, branch LowCardinality(String), event_time DateTime('UTC'),
         project LowCardinality(String), event_id String, views UInt64)
        ENGINE=MergeTree ORDER BY (snapshot_id, run_id, event_time, project, event_id)""")
    try:
        begin = time.perf_counter_ns()
        detail = stage_detail(client, table, curated_path, curated)
        detail_stage = (time.perf_counter_ns() - begin) / 1e9
        query = f"""SELECT event_time, project, sum(toUInt128(views)) AS views
            FROM {{table}} WHERE snapshot_id = {{snapshot:String}} AND run_id = {{run:String}}
            AND branch = 'history' AND {RANGE} {{extra}}
            GROUP BY event_time, project ORDER BY event_time, project
            SETTINGS max_threads = {THREADS}, use_query_cache = 0 FORMAT JSONEachRow"""
        # Substitute only the two fixed SQL fragments and retain ClickHouse parameters.
        detail_query = query.replace("{table}", table).replace("{extra}", "")
        aggregate_query = query.replace("{table}", TABLE).replace("{extra}",
            f"AND metric = '{METRIC}' AND access = 'all' AND status = 'finalized' AND schema_version = '{VERSION}'")
        params = {"snapshot": snapshot, "start": start, "end": end}
        rows, timings, medians = paired_queries(client, {"detail": detail_query, "aggregate": aggregate_query},
            {"detail": {**params, "run": detail_run}, "aggregate": {**params, "run": aggregate_run}},
            args.warmup, args.repeats)
    finally:
        client(f"DROP TABLE IF EXISTS {table}")
    machine = machine_manifest()
    return {
        "status": "PASS", "scope": "ClickHouse lab comparison", "snapshot_id": snapshot, "utc_bounds": [args.start, args.end],
        "dataset": {"detail_run": detail_run, "aggregate_run": aggregate_run, "detail": detail,
                    "raw_manifest_sha256": curated["input_manifest"]["sha256"], "curated_manifest_sha256": curated_hash,
                    "aggregate_manifest_sha256": sha256(aggregate_path), "aggregate": aggregate_load},
        "engine": client("SELECT version()").decode().strip(),
        "machine": {key: machine[key] for key in ("os", "architecture", "logical_cpu_count", "total_ram_bytes", "clock")},
        "config": {"threads": THREADS, "query_cache": False, "warmup_pairs": args.warmup, "measured_pairs": args.repeats},
        "correctness": rows, "measurements": timings, "median_ns": medians,
        "preparation": {"aggregate_compute_seconds": aggregate["duration_seconds"], "detail_stage_seconds": detail_stage},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curated-manifest", type=Path, required=True)
    parser.add_argument("--aggregate-manifest", type=Path, required=True)
    parser.add_argument("--start", required=True, help="UTC hour, YYYY-MM-DDTHH:00:00Z")
    parser.add_argument("--end", required=True, help="Exclusive UTC hour")
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--endpoint", default="http://127.0.0.1:18123")
    parser.add_argument("--env-file", type=Path, default=Path("data/platform-lab/.env"))
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    run_id = identity(args.report.stem)
    require(not args.report.exists(), "Select a new evidence path")
    client = ClickHouse(args.endpoint, "wao_admin", env_file(args.env_file)["WAO_CLICKHOUSE_PASSWORD"])
    root = Path(__file__).resolve().parents[1]
    commit = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()
    dirty = bool(subprocess.check_output(["git", "-C", str(root), "status", "--porcelain"], text=True))
    report = {"run_id": run_id, "git": {"commit": commit, "working_tree_dirty": dirty}, **benchmark(client, args)}
    with args.report.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")
    print(json.dumps({"status": report["status"], "median_ns": report["median_ns"], "report": str(args.report)}))
