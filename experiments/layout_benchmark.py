"""PB-702: Parquet storage layout A/B benchmark following PB-006 protocol.

Compares Layout A (date_project) vs Layout B (date_hour_project) on the exact same
snapshot, logical rows, schema, compression codec, and queries:
- Q1_single_hour_project: point filter (event_date, event_hour, project) -> tests hour-level pruning
- Q2_full_day_project_sum: full-day project aggregation -> tests file-open overhead vs pruning
- Q3_multi_day_topn: full-snapshot scan with deterministic Top-N (views DESC, page_title ASC)

Records PB-006 artifacts: run.json, protocol.json, dataset.json, machine.json, sources.json,
measurements.csv, correctness.json, summary.json, layout_stats.json, validation.json.
"""

import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import statistics
import subprocess
import sys
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from experiments.protocol import machine_manifest
from processing.batch_curated import curated_partition_schema
from storage.layout import read_json, require, safe_id, sha256, write_json

LAYOUT_BENCHMARK_WORKLOAD_ID = "local-parquet-layout-ab-v1"
DEFAULT_WARMUP_PAIRS = 2
DEFAULT_MEASUREMENT_PAIRS = 5


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def _git_state():
    def cmd(*args):
        done = subprocess.run(["git", "-C", str(ROOT), *args], capture_output=True, encoding="utf-8", errors="replace")
        if done.returncode != 0:
            return "unknown"
        return done.stdout.strip()
    return {"commit": cmd("rev-parse", "HEAD"), "working_tree_dirty": bool(cmd("status", "--porcelain"))}


def _open_dataset(variant_dir, layout_name):
    data_dir = Path(variant_dir) / "data"
    part_schema = curated_partition_schema(layout_name)
    return ds.dataset(data_dir, format="parquet", partitioning=ds.HivePartitioning(part_schema))


def _scan_stats(dataset, filter_expr=None):
    """Count exactly which physical Parquet fragments survive partition pruning and their byte sizes."""
    all_fragments = list(dataset.get_fragments())
    matched_fragments = list(dataset.get_fragments(filter=filter_expr)) if filter_expr is not None else all_fragments
    total_files = len(all_fragments)
    matched_files = len(matched_fragments)
    total_bytes = sum(Path(f.path).stat().st_size for f in all_fragments)
    scanned_bytes = sum(Path(f.path).stat().st_size for f in matched_fragments)
    return {
        "total_files": total_files,
        "files_scanned": matched_files,
        "files_pruned": total_files - matched_files,
        "pruning_ratio": round((total_files - matched_files) / total_files, 6) if total_files else 0.0,
        "total_bytes": total_bytes,
        "bytes_scanned": scanned_bytes,
    }


def _execute_query(dataset, query_spec):
    qname = query_spec["name"]
    if qname == "Q1_single_hour_project":
        filt = (
            (ds.field("event_date") == query_spec["event_date"])
            & (ds.field("event_hour") == query_spec["event_hour"])
            & (ds.field("project") == query_spec["project"])
        )
        table = dataset.to_table(columns=["event_time", "project", "views"], filter=filt)
        total = int(pc.sum(table["views"]).as_py() or 0) if table.num_rows > 0 else 0
        rows = [{"event_time": query_spec["event_time"], "project": query_spec["project"],
                 "rows": table.num_rows, "views": total}]
        return rows, filt
    if qname == "Q2_full_day_project_sum":
        filt = (ds.field("event_date") == query_spec["event_date"]) & (ds.field("project") == query_spec["project"])
        table = dataset.to_table(columns=["event_time", "project", "views"], filter=filt)
        if table.num_rows == 0:
            return [], filt
        grouped = table.group_by("event_time").aggregate([("views", "sum")]).sort_by([("event_time", "ascending")])
        rows = [
            {"event_time": t, "project": query_spec["project"], "views": int(v)}
            for t, v in zip(grouped["event_time"].to_pylist(), grouped["views_sum"].to_pylist())
        ]
        return rows, filt
    if qname == "Q3_multi_day_topn":
        filt = ds.field("project") == query_spec["project"]
        table = dataset.to_table(columns=["page_title", "views"], filter=filt)
        if table.num_rows == 0:
            return [], filt
        grouped = table.group_by("page_title").aggregate([("views", "sum")]).sort_by(
            [("views_sum", "descending"), ("page_title", "ascending")]
        ).slice(0, query_spec["top_n"])
        rows = [
            {"rank": idx, "page_title": t, "views": int(v)}
            for idx, (t, v) in enumerate(zip(grouped["page_title"].to_pylist(), grouped["views_sum"].to_pylist()), 1)
        ]
        return rows, filt
    raise ValueError(f"Unknown query: {qname}")


def _summary_by_query_variant(rows):
    result = {}
    queries = sorted({r["query"] for r in rows})
    for q in queries:
        result[q] = {}
        for variant in ("layout_a", "layout_b"):
            samples = [int(r["duration_ns"]) for r in rows
                       if r["phase"] == "measured" and r["query"] == q and r["variant"] == variant]
            require(len(samples) >= 5 and all(x >= 0 for x in samples), f"Invalid measured samples for {q}/{variant}")
            ordered = sorted(samples)
            result[q][variant] = {
                "n": len(samples),
                "min_ns": min(samples),
                "median_ns": statistics.median(samples),
                "p95_nearest_rank_ns": ordered[math.ceil(0.95 * len(samples)) - 1],
                "max_ns": max(samples),
                "mean_ns": round(statistics.mean(samples), 2),
                "sample_stdev_ns": round(statistics.stdev(samples), 2),
            }
        med_a = result[q]["layout_a"]["median_ns"]
        med_b = result[q]["layout_b"]["median_ns"]
        result[q]["median_ratio_b_over_a"] = round(med_b / med_a, 4) if med_a > 0 else None
    return result


def validate_layout_benchmark_run(directory):
    """Independent PB-006-style validator for PB-702 layout benchmark evidence directory."""
    directory = Path(directory)
    run = read_json(directory / "run.json")
    require(run["format_version"] == "1" and run["status"] == "COMPLETE", "Incomplete benchmark run")
    require(run["fault_injection"] is False and run["baseline_run_id"] == run["run_id"], "Invalid baseline run")
    required = {"protocol.json", "dataset.json", "machine.json", "sources.json",
                "measurements.csv", "correctness.json", "summary.json", "layout_stats.json"}
    require(set(run["artifacts"]) == required, "Missing required PB-702 artifacts")
    for name, expected_hash in run["artifacts"].items():
        require(sha256(directory / name) == expected_hash, f"Artifact checksum mismatch: {name}")

    protocol = read_json(directory / "protocol.json")
    require(protocol["warmup_pairs"] >= 1 and protocol["measurement_pairs"] >= 5, "Insufficient warmup/measurement pairs")
    require(protocol["order"] == "alternating-pairs", "Must use alternating-pairs counterbalance")

    correctness = read_json(directory / "correctness.json")
    require(correctness["status"] == "PASS", "Correctness parity failed")
    for qname, qres in correctness["queries"].items():
        require(qres["layout_a"] == qres["layout_b"] and qres["match"] is True, f"Parity mismatch on {qname}")

    with (directory / "measurements.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    n_queries = len(correctness["queries"])
    expected_rows = n_queries * 2 * (protocol["warmup_pairs"] + protocol["measurement_pairs"])
    require(len(rows) == expected_rows, f"Measurement row count mismatch: {len(rows)} != {expected_rows}")
    for row in rows:
        require(row["correctness"] == "PASS", "Failed correctness row")
        require(int(row["duration_ns"]) == int(row["end_monotonic_ns"]) - int(row["start_monotonic_ns"]) >= 0,
                "Invalid monotonic latency endpoints")
    require(_summary_by_query_variant(rows) == read_json(directory / "summary.json"), "Summary mismatch")
    return {
        "status": "PASS",
        "scope": run["scope"],
        "run_id": run["run_id"],
        "snapshot_id": run["snapshot_id"],
        "artifact_checksums_verified": len(required),
        "queries_verified": n_queries,
        "total_samples": len(rows),
        "correctness": "PASS",
    }


def run_layout_benchmark(layouts_manifest_path, workspace, warmup_pairs=DEFAULT_WARMUP_PAIRS,
                         measurement_pairs=DEFAULT_MEASUREMENT_PAIRS, top_n=10):
    """Run PB-702 A/B Parquet layout benchmark from a verified PB-207 layouts_manifest.json."""
    layouts_manifest_path = Path(layouts_manifest_path)
    layouts_manifest = read_json(layouts_manifest_path)
    require(layouts_manifest["equivalence_verification"]["status"] == "PASS",
            "Refusing to benchmark layouts that failed PB-207 equivalence verification")
    require(warmup_pairs >= 1 and measurement_pairs >= 5, "PB-006 requires warmup_pairs >= 1 and measurement_pairs >= 5")

    workspace = Path(workspace)
    run_id = safe_id(workspace.name)
    require(not workspace.exists(), f"Benchmark workspace already exists: {workspace}")
    workspace.mkdir(parents=True, exist_ok=False)

    layout_a_meta = layouts_manifest["layouts"]["layout_a"]
    layout_b_meta = layouts_manifest["layouts"]["layout_b"]
    ds_a = _open_dataset(layout_a_meta["dir"], layout_a_meta["layout"])
    ds_b = _open_dataset(layout_b_meta["dir"], layout_b_meta["layout"])

    # Pick concrete deterministic query predicates directly from the dataset so every query has data.
    sample_table = ds_a.to_table(columns=["event_time", "event_date", "event_hour", "project"])
    require(sample_table.num_rows > 0, "Empty dataset cannot be benchmarked")
    times = sorted(set(sample_table["event_time"].to_pylist()))
    projects = sorted(set(sample_table["project"].to_pylist()))
    target_time = times[len(times) // 2]
    target_project = "en" if "en" in projects else projects[0]

    query_specs = [
        {
            "name": "Q1_single_hour_project",
            "description": "Single-hour point filter on (event_date, event_hour, project)",
            "event_time": target_time,
            "event_date": target_time[:10],
            "event_hour": target_time[11:13],
            "project": target_project,
        },
        {
            "name": "Q2_full_day_project_sum",
            "description": "Full-day hourly rollup for one project (event_date, project)",
            "event_date": target_time[:10],
            "project": target_project,
        },
        {
            "name": "Q3_multi_day_topn",
            "description": f"Full-snapshot Top-{top_n} pages for one project (views DESC, page_title ASC)",
            "project": target_project,
            "top_n": top_n,
        },
    ]

    protocol = {
        "protocol_version": "1",
        "workload_id": LAYOUT_BENCHMARK_WORKLOAD_ID,
        "purpose": "local-parquet-layout-ab-evaluation",
        "scope_note": "Local PyArrow Parquet engine benchmark; cluster Spark/MinIO PB-702 run remains required after PB-202/PB-203.",
        "warmup_pairs": warmup_pairs,
        "measurement_pairs": measurement_pairs,
        "fault_injection": False,
        "order": "alternating-pairs",
        "cache_mode": "warm-local-os-page-cache-uncontrolled",
        "compression": layouts_manifest["compression"],
        "layout_a": layout_a_meta["layout"],
        "layout_b": layout_b_meta["layout"],
        "latency": {
            "clock": "perf_counter_ns",
            "start": "immediately-before-dataset-to_table",
            "end": "after-aggregation-materialized",
            "unit": "ns",
            "excludes": ["process-start", "dataset-discovery", "parquet-write"],
        },
    }

    run = {
        "format_version": "1",
        "status": "RUNNING",
        "scope": "local-pyarrow-layout-ab",
        "workload_id": LAYOUT_BENCHMARK_WORKLOAD_ID,
        "run_id": run_id,
        "baseline_run_id": run_id,
        "snapshot_id": layouts_manifest["snapshot_id"],
        "compression": layouts_manifest["compression"],
        "fault_injection": False,
        "started_at_utc": utc_now(),
        "command": getattr(sys, "orig_argv", [sys.executable, *sys.argv]),
        "git": _git_state(),
        "queries": query_specs,
    }
    write_json(workspace / "run.json", run)

    try:
        write_json(workspace / "protocol.json", protocol)
        machine = machine_manifest()
        machine["engine"] = f"pyarrow-dataset-{pa.__version__}"
        write_json(workspace / "machine.json", machine)
        write_json(workspace / "dataset.json", {
            "snapshot_id": layouts_manifest["snapshot_id"],
            "layouts_manifest_path": str(layouts_manifest_path),
            "layouts_manifest_sha256": sha256(layouts_manifest_path),
            "equivalence_verification": layouts_manifest["equivalence_verification"],
        })
        sources = [
            "experiments/layout_benchmark.py",
            "experiments/protocol.py",
            "processing/storage_layouts.py",
            "processing/batch_curated.py",
        ]
        write_json(workspace / "sources.json", {name: sha256(ROOT / name) for name in sources})

        datasets = {"layout_a": ds_a, "layout_b": ds_b}
        samples = []
        observed_results = {q["name"]: {} for q in query_specs}
        scan_stats_by_query = {q["name"]: {} for q in query_specs}

        for qspec in query_specs:
            qname = qspec["name"]
            for phase, pairs in (("warmup", warmup_pairs), ("measured", measurement_pairs)):
                for pair in range(pairs):
                    order = ("layout_a", "layout_b") if pair % 2 == 0 else ("layout_b", "layout_a")
                    for variant in order:
                        t_start = time.perf_counter_ns()
                        rows, filt = _execute_query(datasets[variant], qspec)
                        t_end = time.perf_counter_ns()
                        observed_results[qname][variant] = rows
                        if variant not in scan_stats_by_query[qname]:
                            scan_stats_by_query[qname][variant] = _scan_stats(datasets[variant], filt)
                        samples.append({
                            "run_id": run_id,
                            "query": qname,
                            "phase": phase,
                            "pair": pair,
                            "variant": variant,
                            "start_monotonic_ns": t_start,
                            "end_monotonic_ns": t_end,
                            "duration_ns": t_end - t_start,
                            "result_rows": len(rows),
                            "total_views": sum(int(r["views"]) for r in rows),
                            "files_scanned": scan_stats_by_query[qname][variant]["files_scanned"],
                            "bytes_scanned": scan_stats_by_query[qname][variant]["bytes_scanned"],
                            "correctness": "PENDING",
                        })

        # Verify strict A == B result equality on every query.
        correctness_queries = {}
        all_pass = True
        for qspec in query_specs:
            qname = qspec["name"]
            res_a = observed_results[qname]["layout_a"]
            res_b = observed_results[qname]["layout_b"]
            match = res_a == res_b
            all_pass = all_pass and match
            correctness_queries[qname] = {"match": match, "layout_a": res_a, "layout_b": res_b}
            for s in samples:
                if s["query"] == qname:
                    s["correctness"] = "PASS" if match else "FAIL"

        with (workspace / "measurements.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(samples[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(samples)

        write_json(workspace / "correctness.json", {
            "status": "PASS" if all_pass else "FAIL",
            "queries": correctness_queries,
        })
        require(all_pass, "Layout A and Layout B returned different query results")

        summary = _summary_by_query_variant(samples)
        write_json(workspace / "summary.json", summary)

        layout_stats = {
            "layout_a": {"name": layout_a_meta["layout"], "stats": layout_a_meta["stats"]},
            "layout_b": {"name": layout_b_meta["layout"], "stats": layout_b_meta["stats"]},
            "scan_stats_by_query": scan_stats_by_query,
            "interpretation": {
                "pruning_tradeoff": (
                    "Layout B (date/hour/project) achieves higher partition pruning on Q1 single-hour queries "
                    "by skipping 23/24 hourly partitions per day, at the cost of up to 24x more Parquet files "
                    "and metadata/file-open overhead on full-day (Q2) and multi-day (Q3) scans (over-partitioning risk)."
                ),
                "cluster_caveat": (
                    "Local OS filesystem overhead differs from S3/MinIO object-listing & HTTP GET latency; "
                    "re-run on Spark + MinIO (PB-202/PB-203) before finalizing PB-903 cluster comparison."
                ),
            },
        }
        write_json(workspace / "layout_stats.json", layout_stats)

        artifacts = ("protocol.json", "dataset.json", "machine.json", "sources.json",
                     "measurements.csv", "correctness.json", "summary.json", "layout_stats.json")
        run.update({
            "status": "COMPLETE",
            "finished_at_utc": utc_now(),
            "artifacts": {name: sha256(workspace / name) for name in artifacts},
        })
        write_json(workspace / "run.json", run)
        validation = validate_layout_benchmark_run(workspace)
        write_json(workspace / "validation.json", validation)
        return {"validation": validation, "summary": summary, "layout_stats": layout_stats}
    except Exception as error:
        run.update({"status": "FAIL", "finished_at_utc": utc_now(), "error": str(error)})
        write_json(workspace / "run.json", run)
        raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--layouts-manifest", type=Path, help="PB-207 layouts_manifest.json")
    mode.add_argument("--validate", type=Path, help="Validate an existing PB-702 run directory")
    parser.add_argument("--workspace", type=Path, default=None, help="New output run directory")
    parser.add_argument("--warmup-pairs", type=int, default=DEFAULT_WARMUP_PAIRS)
    parser.add_argument("--measurement-pairs", type=int, default=DEFAULT_MEASUREMENT_PAIRS)
    parser.add_argument("--top-n", type=int, default=10)
    args = parser.parse_args(argv)
    try:
        if args.validate:
            result = validate_layout_benchmark_run(args.validate)
        else:
            require(args.workspace is not None, "--workspace is required when running benchmark")
            result = run_layout_benchmark(
                layouts_manifest_path=args.layouts_manifest,
                workspace=args.workspace,
                warmup_pairs=args.warmup_pairs,
                measurement_pairs=args.measurement_pairs,
                top_n=args.top_n,
            )
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
