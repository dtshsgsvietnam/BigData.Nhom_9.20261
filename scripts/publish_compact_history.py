"""Publish a compact history rollup through the regular serving loaders and dashboard."""

import argparse
from collections import defaultdict
from datetime import timedelta
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pyarrow as pa

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dashboard.create_history_dashboard import run as create_dashboard
from processing.attention import DEFAULT_ATTENTION_CONFIG, run_attention_pipeline
from processing.batch_aggregates import HOURLY_PAGE_SCHEMA, HOURLY_PROJECT_SCHEMA, TOPN_SCHEMA, _write_arrow_parquet
from processing.contracts import utc
from serving.load_attention import load_attention
from serving.load_history import ClickHouse, KEYS as HOURLY_KEYS, METRIC, VERSION, env_file, identity, load
from serving.load_history_pages import DAILY_TOP, KEYS, PAGES, TOP, VERSIONS, load_pages
from storage.layout import require, sha256, write_json


def read_json(path):
    return json.loads(path.read_bytes())


def json_lines(path):
    return [json.loads(line) for line in path.read_bytes().splitlines() if line]


def top_rows(common, result, metric, period, grain):
    for rank, (_, title, views, desktop, mobile) in enumerate(result["top"], 1):
        yield {
            **common, "schema_version": VERSIONS[metric], "metric": metric,
            "period": period, "grain": grain, "project": result["project"], "rank": rank,
            "page_title": title, "views": views, "desktop_views": desktop, "mobile_views": mobile,
        }


def metrics(source, manifest, snapshot, run_id):
    by_file = {item["name"] + ".parquet": item for item in manifest["files"]}
    common = {"snapshot_id": snapshot, "run_id": run_id,
              "branch": "history", "access": "all", "status": "finalized"}
    grouped = defaultdict(list)
    for day in sorted({item["event_time"][:10] for item in by_file.values()}):
        report = read_json(source / "days" / (day + ".json"))
        for row in report["hourly"]:
            file = by_file[row["file"]]
            grouped[METRIC].append({
                **common, "schema_version": VERSION, "metric": METRIC,
                "project": row["project"], "event_time": file["event_time"],
                "event_end_time": file["event_end_time"], "views": row["total_views"],
                "source_event_count": row["events"],
            })
            grouped[TOP].extend(top_rows(common, row, TOP, file["event_time"], "hourly"))
        for row in report["daily"]:
            grouped[DAILY_TOP].extend(top_rows(common, row, DAILY_TOP, day, "daily"))

    selected = {(row["project"], row["page_title"]) for row in json_lines(source / "selected-pages.jsonl")}
    observed = {(row["event_time"], row["project"]) for row in grouped[METRIC]}
    expected = {(entry["event_time"], project) for entry in by_file.values() for project in ("en", "vi")}
    require(observed == expected and len(grouped[METRIC]) == len(expected), "Incomplete hourly aggregates")
    page_series = json_lines(source / "page-series.jsonl")
    page_series.sort(key=lambda row: (row["file"], row["project"], row["page_title"]))
    for row in page_series:
        file = by_file[row.pop("file")]
        require((row["project"], row["page_title"]) in selected, "Unexpected page in the retained cohort")
        start = file["event_time"]
        grouped[PAGES].append({
            **common, **row, "schema_version": VERSIONS[PAGES], "metric": PAGES,
            "event_time": start, "event_end_time": file["event_end_time"], "event_date": start[:10],
        })
    return grouped, len(selected)


def write_aggregates(target, grouped, snapshot, run_id, raw_sha):
    specs = {
        METRIC: (HOURLY_PROJECT_SCHEMA, VERSION, HOURLY_KEYS),
        PAGES: (HOURLY_PAGE_SCHEMA, VERSIONS[PAGES], KEYS[PAGES]),
        TOP: (TOPN_SCHEMA, VERSIONS[TOP], KEYS[TOP]),
        DAILY_TOP: (TOPN_SCHEMA, VERSIONS[DAILY_TOP], KEYS[DAILY_TOP]),
    }
    datasets = {}
    for name, (schema, version, keys) in specs.items():
        if not grouped[name] and name == DAILY_TOP:
            continue
        path = target / f"metric={name}" / "part-00000.parquet"
        table = pa.Table.from_pylist(grouped[name], schema=schema)
        artifact = _write_arrow_parquet(table, schema, path)
        datasets[name] = {
            **artifact, "schema_version": version, "logical_keys": keys,
            "parquet_path": path.relative_to(target).as_posix(),
        }
    manifest_path = target / "aggregate_manifest.json"
    write_json(manifest_path, {
        "manifest_version": "aggregate-manifest-v1", "status": "FINALIZED", "branch": "history",
        "snapshot_id": snapshot, "run_id": run_id, "top_n": 20,
        "processing_engine": "clickhouse-local, one raw file per task",
        "input_raw_manifest_sha256": raw_sha, "storage": {"completion_marker": "_SUCCESS"},
        "page_detail_scope": "daily Top 20 pages and the initial dashboard pages",
        "datasets": datasets,
    })
    (target / "_SUCCESS").touch()
    return manifest_path


def publish(args):
    plan = read_json(args.work / "scan-plan.json")
    raw_sha = sha256(args.manifest)
    require(raw_sha == plan["manifest_sha256"], "Rollup belongs to a different raw manifest")
    manifest = read_json(args.manifest)
    snapshot = identity(manifest["snapshot_id"])
    run_id = identity(args.run_id)
    start, end = (manifest["utc_window"][field] for field in ("start_utc", "end_utc_exclusive"))
    grouped, selected_count = metrics(args.work, manifest, snapshot, run_id)
    target = args.work / run_id
    aggregate = write_aggregates(target, grouped, snapshot, run_id, raw_sha)
    coverage = {row["event_time"]: "complete" for row in grouped[METRIC]}
    hours = manifest["utc_window"]["expected_hours"]
    project_totals = {
        project: {
            "views": sum(row["views"] for row in grouped[METRIC] if row["project"] == project),
            "records": sum(row["source_event_count"] for row in grouped[METRIC] if row["project"] == project),
        }
        for project in ("en", "vi")
    }
    quality = {
        "status": "PASS", "snapshot_id": snapshot, "run_id": run_id, "raw_manifest_sha256": raw_sha,
        "coverage": {"coverage_markers": coverage, "expected_hours": hours, "covered_hours": len(coverage)},
        "projects": project_totals, "tracked_pages": selected_count,
    }
    quality_path = target / "coverage.json"
    write_json(quality_path, quality)
    user = env_file(args.env_file)
    client = ClickHouse(args.clickhouse, "wao_admin", user["WAO_CLICKHOUSE_PASSWORD"])
    write_json(target / "load_history.json", load(client, aggregate))
    write_json(target / "load_history_pages.json", load_pages(client, aggregate))
    print(f"Loaded {hours} hours and page aggregates into ClickHouse", flush=True)

    include_attention = args.analysis_from is not None
    if include_attention:
        baseline = int(DEFAULT_ATTENTION_CONFIG["history_hours"])
        require(utc(start) + timedelta(hours=baseline) <= utc(args.analysis_from) < utc(end),
                "The analysis start requires a complete preceding attention baseline")
        attention = target / "attention"
        run_attention_pipeline(target, quality_path, attention, args.analysis_from, end)
        write_json(target / "load_attention.json", load_attention(client, attention / "attention_summary.json"))
        print(f"Loaded Attention for {selected_count} tracked pages", flush=True)

    # Four ranks per hour keep all ten days visible within the standard table's 2,000-row limit.
    chart = create_dashboard(SimpleNamespace(
        snapshot=snapshot, run_id=run_id, start=start, end=end, project="en", page=None,
        top_n=4, include_attention=include_attention, env_file=args.env_file,
        clickhouse=args.clickhouse, superset=args.superset,
    ))
    chart["coverage"] = quality
    write_json(target / "dashboard.json", chart)
    print(json.dumps({"dashboard_id": chart["dashboard_id"], "range": [start, end],
                      "projects": project_totals, "hours": len(coverage), "tracked_pages": selected_count},
                     ensure_ascii=False, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--analysis-from")
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--clickhouse", required=True)
    parser.add_argument("--superset", required=True)
    publish(parser.parse_args())


if __name__ == "__main__":
    main()
