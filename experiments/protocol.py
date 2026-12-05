"""PB-006 manifest and statistics validation for the local SQLite workload."""

import csv
from datetime import datetime
import math
import os
from pathlib import Path
import platform
import sqlite3
import statistics
import subprocess
import sys
import time

from storage.layout import read_json, require, sha256


def source_revision(repo, recorded_revision=None):
    if recorded_revision:
        return {"commit": recorded_revision, "working_tree_dirty": None, "source": "declared image revision"}
    try:
        def git(*args):
            return subprocess.check_output(["git", "-C", str(repo), *args], text=True, stderr=subprocess.DEVNULL).strip()
        return {"commit": git("rev-parse", "HEAD"), "working_tree_dirty": bool(git("status", "--porcelain"))}
    except (OSError, subprocess.CalledProcessError):
        return {"commit": "unknown", "working_tree_dirty": None}


def validate_config(config):
    require(config["protocol_version"] == "1", "Unknown benchmark protocol")
    require(config["workload_id"] == "local-sql-raw-vs-aggregate-v1", "Workload not implemented by local runner")
    require(config["purpose"] == "protocol-smoke-only", "Local fixture cannot be a cluster benchmark")
    require(type(config["warmup_pairs"]) is int and config["warmup_pairs"] >= 1, "At least one warm-up pair required")
    require(type(config["measurement_pairs"]) is int and config["measurement_pairs"] >= 5, "At least five measured pairs required")
    require(config["fault_injection"] is False, "Baseline must run without fault injection")
    require(config["order"] == "alternating-pairs", "Expected balanced alternating query order")
    require(config["cache_mode"] == "warm-in-memory-sqlite", "Local runner supports warm in-memory SQL only")
    require(config["latency"] == {
        "clock": "perf_counter_ns", "start": "immediately-before-connection-execute",
        "end": "after-fetchall-materialized", "unit": "ns",
        "excludes": ["fixture-parse", "table-build", "process-start", "network", "dashboard"]},
        "Latency endpoints differ from implementation")


def machine_manifest():
    ram = None
    if os.name == "nt":
        import ctypes
        class MemoryStatus(ctypes.Structure):
            _fields_ = [("length", ctypes.c_ulong), ("load", ctypes.c_ulong)] + [
                (name, ctypes.c_ulonglong) for name in (
                    "total_physical", "available_physical", "total_pagefile", "available_pagefile",
                    "total_virtual", "available_virtual", "available_extended_virtual")]
        status = MemoryStatus()
        status.length = ctypes.sizeof(status)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            ram = status.total_physical
    elif hasattr(os, "sysconf"):
        try:
            ram = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
        except (ValueError, OSError):
            pass
    clock = time.get_clock_info("perf_counter")
    return {"machine_id": platform.node(), "os": platform.platform(), "architecture": platform.machine(),
            "processor": platform.processor(), "logical_cpu_count": os.cpu_count(),
            "total_ram_bytes": ram, "python": sys.version, "sqlite": sqlite3.sqlite_version,
            "engine": "sqlite-in-memory", "workers": 1, "pid": os.getpid(),
            "clock": {"name": "perf_counter_ns", "monotonic": clock.monotonic,
                      "resolution_seconds": clock.resolution, "implementation": clock.implementation}}


def summary_for(rows):
    result = {}
    for variant in ("raw", "aggregate"):
        samples = [int(row["duration_ns"]) for row in rows if row["phase"] == "measured" and row["variant"] == variant]
        require(len(samples) >= 5 and all(x >= 0 for x in samples), "Insufficient/invalid measured samples")
        ordered = sorted(samples)
        result[variant] = {"n": len(samples), "min_ns": min(samples), "median_ns": statistics.median(samples),
                           "p95_nearest_rank_ns": ordered[math.ceil(0.95 * len(samples)) - 1],
                           "max_ns": max(samples), "mean_ns": statistics.mean(samples),
                           "sample_stdev_ns": statistics.stdev(samples)}
    return result


def validate_run(directory):
    directory = Path(directory)
    run = read_json(directory / "run.json")
    require(run["format_version"] == "1" and run["status"] == "COMPLETE", "Incomplete/unknown evidence")
    require(run["scope"] == "local-protocol-smoke", "Unexpected benchmark scope")
    require(run["fault_injection"] is False and run["baseline_run_id"] == run["run_id"], "Invalid no-fault baseline")
    required = {"protocol.json", "dataset.json", "machine.json", "measurements.csv", "summary.json", "correctness.json", "sources.json"}
    require(set(run["artifacts"]) == required, "Missing/unknown evidence artifacts")
    for name, checksum in run["artifacts"].items():
        require(sha256(directory / name) == checksum, f"Evidence checksum mismatch: {name}")
    config = read_json(directory / "protocol.json")
    validate_config(config)
    require(run["workload_id"] == config["workload_id"], "Workload identity mismatch")
    start, end = (datetime.fromisoformat(run[key]) for key in ("started_at_utc", "finished_at_utc"))
    require(start.utcoffset() is not None and end.utcoffset() is not None and end >= start, "Invalid UTC run interval")
    dataset, machine = read_json(directory / "dataset.json"), read_json(directory / "machine.json")
    require(dataset["snapshot_id"] == run["snapshot_id"] and dataset["synthetic"] is True, "Dataset identity/scope mismatch")
    require(dataset["records"] > 0 and dataset["raw_bytes"] > 0 and dataset["files"], "Incomplete dataset manifest")
    require(machine["engine"] == "sqlite-in-memory" and machine["clock"]["monotonic"], "Invalid machine clock/engine")
    require(machine["logical_cpu_count"] and machine["total_ram_bytes"], "Incomplete CPU/RAM inventory")
    with (directory / "measurements.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    expected_count = 2 * (config["warmup_pairs"] + config["measurement_pairs"])
    require(len(rows) == expected_count, "Missing/duplicate measurement rows")
    require(len({(r["phase"], r["pair"], r["variant"]) for r in rows}) == expected_count, "Repeated measurement identity")
    for row in rows:
        require(row["run_id"] == run["run_id"] and row["correctness"] == "PASS", "Wrong run or failed query")
        require(row["phase"] in ("warmup", "measured") and row["variant"] in ("raw", "aggregate"), "Unexpected sample")
        require(int(row["duration_ns"]) == int(row["end_monotonic_ns"]) - int(row["start_monotonic_ns"])
                and int(row["duration_ns"]) >= 0, "Invalid latency endpoints")
    for phase, pairs in (("warmup", config["warmup_pairs"]), ("measured", config["measurement_pairs"])):
        for pair in range(pairs):
            observed = [r["variant"] for r in rows if r["phase"] == phase and int(r["pair"]) == pair]
            require(observed == (["raw", "aggregate"] if pair % 2 == 0 else ["aggregate", "raw"]), "Wrong query order")
    correctness = read_json(directory / "correctness.json")
    require(correctness["status"] == "PASS" and correctness["expected"] == correctness["raw"] == correctness["aggregate"], "Incorrect baseline")
    require(correctness["expected"] == dataset["expected_results"], "Expected fixture differs from dataset manifest")
    expected_views = sum(r["views"] for r in correctness["expected"])
    require(all(int(r["result_rows"]) == len(correctness["expected"]) and int(r["total_views"]) == expected_views for r in rows), "Query count/sum mismatch")
    require(summary_for(rows) == read_json(directory / "summary.json"), "Summary differs from measured samples")
    return {"status": "PASS", "scope": run["scope"], "run_id": run["run_id"],
            "snapshot_id": run["snapshot_id"], "artifact_checksums_verified": len(required),
            "warmup_samples": 2 * config["warmup_pairs"], "measured_samples": 2 * config["measurement_pairs"],
            "correctness": "PASS", "fault_injection": False}
