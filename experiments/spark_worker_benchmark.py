"""Run PB-703 over a read-only curated snapshot in a dedicated Compose project."""

import argparse
import json
import os
from pathlib import Path
import re
from statistics import median
import subprocess

from storage.layout import require, sha256, write_json

ROOT = Path(__file__).resolve().parents[1]
WARMUP = 2
REPEATS = 5
SPARK_CONFIG = (
    "spark.driver.host=scale-driver", "spark.driver.bindAddress=0.0.0.0", "spark.ui.port=4040",
    "spark.executor.cores=1", "spark.executor.memory=768m",
    "spark.sql.files.maxPartitionBytes=16777216", "spark.sql.shuffle.partitions=16",
    "spark.sql.adaptive.enabled=false",
)


def verified_input(path):
    manifest = json.loads(path.read_text(encoding="utf-8"))
    require(manifest["manifest_version"] == "curated-manifest-v1" and manifest["status"] == "COMPLETE"
            and manifest["branch"] == "history" and manifest["schema_version"] == "pageviews-event-v1"
            and (path.parent / "_SUCCESS").is_file(), "Expected finalized DATA curated snapshot")
    root = (path.parent / "data").resolve()
    listed = set()
    for item in manifest["parquet_stats"]["files"]:
        file = (root / item["path"]).resolve()
        require(file.is_relative_to(root) and file not in listed and file.stat().st_size == item["size_bytes"]
                and sha256(file) == item["sha256"], "Curated input does not match manifest")
        listed.add(file)
    require(listed and listed == set(root.rglob("*.parquet")), "Unexpected parquet files in benchmark input")
    return root, manifest


def benchmark(args):
    require(re.fullmatch(r"[a-z0-9][a-z0-9-]{0,30}", args.workspace.name), "Use a short lowercase local run ID")
    require(args.workers == sorted(set(args.workers)) and args.workers[0] == 1,
            "Worker counts must be unique, ascending, and start at one")
    root, manifest = verified_input(args.manifest)
    project = f"wao-scale-{args.workspace.name}"
    command = ["docker", "compose", "-p", project, "-f", str(ROOT / "infra/platform/spark-scale.compose.yaml")]
    env = {**os.environ, "WAO_SCALE_INPUT": str(root)}
    existing = subprocess.check_output([*command, "ps", "-aq"], cwd=ROOT, env=env, text=True)
    require(not existing.strip(), "A Compose project already uses this benchmark run ID")
    args.workspace.mkdir(parents=True)
    runs = []
    try:
        for count in args.workers:
            subprocess.run([*command, "up", "-d", "--scale", f"scale-worker={count}", "scale-master", "scale-worker"],
                           cwd=ROOT, env=env, check=True)
            flags = [item for setting in (*SPARK_CONFIG, f"spark.cores.max={count}") for item in ("--conf", setting)]
            log = args.workspace / f"workers-{count}.log"
            with log.open("w", encoding="utf-8") as output:
                subprocess.run([*command, "run", "--no-deps", "--rm", "-T", "--use-aliases", "scale-driver",
                                "--master", "spark://scale-master:7077", *flags,
                                "/platform/scale_probe.py", "--workers", str(count), "--warmup", str(WARMUP),
                                "--repeats", str(REPEATS)], cwd=ROOT, env=env, stdout=output,
                               stderr=subprocess.STDOUT, check=True, timeout=args.timeout)
            marker = next(line.removeprefix("WAO_SCALE ") for line in log.read_text(encoding="utf-8").splitlines()
                          if line.startswith("WAO_SCALE "))
            run = json.loads(marker)
            results = run["results"]
            verification = manifest["verification"]
            require(sum(row["rows"] for row in results) == verification["accepted_records"]
                    and sum(row["views"] for row in results) == verification["total_views"]
                    and (not runs or results == runs[0]["results"]),
                    "Spark output differs from the manifest or from the one-worker baseline")
            ns = median(row["duration_ns"] for row in run["timings"] if row["phase"] == "measured")
            runs.append({**run, "median_ns": ns, "log": log.name, "speedup": (runs[0]["median_ns"] / ns if runs else 1.0)})
    finally:
        subprocess.run([*command, "down"], cwd=ROOT, env=env, check=True)
    cpus, ram, engine = subprocess.check_output(
        ["docker", "info", "--format", "{{.NCPU}} {{.MemTotal}} {{.ServerVersion}}"], text=True).split()
    return {"status": "PASS", "scope": "single Docker host, one Spark executor per worker container",
            "run_id": args.workspace.name, "snapshot_id": manifest["snapshot_id"], "curated_run": manifest["run_id"],
            "curated_manifest_sha256": sha256(args.manifest), "raw_manifest_sha256": manifest["input_manifest"]["sha256"],
            "curated_bytes": manifest["parquet_stats"]["total_bytes"], "worker_counts": args.workers,
            "git": {"commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                    "working_tree_dirty": bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True))},
            "machine": {"docker_logical_cpus": int(cpus), "docker_memory_bytes": int(ram), "docker_engine": engine},
            "config": {"warmup": WARMUP, "repeats": REPEATS, "spark": list(SPARK_CONFIG)},
            "workload": "Parquet input, count and SUM(views) by project", "runs": runs}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--workers", type=int, nargs="+", choices=(1, 2, 4), default=[1, 2])
    parser.add_argument("--timeout", type=int, default=300, help="Spark app timeout in seconds per worker count")
    args = parser.parse_args()
    print(json.dumps(bench := benchmark(args), indent=2))
    write_json(args.workspace / "result.json", bench)
