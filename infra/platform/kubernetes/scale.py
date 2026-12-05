"""Run one workload repeatedly at several Spark worker counts on Kubernetes."""

import argparse
import json
from pathlib import Path
from statistics import median
import subprocess


def run(args):
    def kube(*command, **kwargs):
        return subprocess.run(["kubectl", "-n", args.namespace, *command], check=True, **kwargs)

    def scale(count):
        kube("scale", "deployment/spark-worker", f"--replicas={count}")
        kube("rollout", "status", "deployment/spark-worker", "--timeout=180s")

    original_count = int(kube("get", "deployment/spark-worker", "-o", "jsonpath={.spec.replicas}",
                              capture_output=True, text=True).stdout)
    manifest_bytes = kube("exec", "deployment/wao-runner", "--", "cat", args.manifest, capture_output=True).stdout
    manifest = json.loads(manifest_bytes)
    from hashlib import sha256
    source = sha256(manifest_bytes).hexdigest()
    args.out.mkdir(parents=True, exist_ok=False)
    result = {"status": "PASS", "snapshot_id": manifest["snapshot_id"], "curated_run": manifest["run_id"],
              "curated_manifest_sha256": source, "input": args.input, "image": kube(
                  "get", "deployment/spark-worker", "-o", "jsonpath={.spec.template.spec.containers[0].image}",
                  capture_output=True, text=True).stdout,
              "source_commit": args.commit, "runs": [], "warmup": args.warmup, "repeats": args.repeats}
    try:
        for count in args.workers:
            scale(count)
            placement = kube("get", "pods", "-l", "app.kubernetes.io/name=spark-worker", "-o", "wide",
                             capture_output=True, text=True).stdout
            (args.out / f"placement-{count}.txt").write_text(placement, encoding="utf-8")
            conf = ["spark.driver.host=wao-runner", "spark.driver.bindAddress=0.0.0.0", "spark.driver.port=7078",
                    "spark.blockManager.port=7079", "spark.sql.files.maxPartitionBytes=16777216",
                    "spark.sql.sources.partitionColumnTypeInference.enabled=false", "spark.sql.adaptive.enabled=false",
                    "spark.sql.shuffle.partitions=16", "spark.hadoop.fs.s3a.endpoint=http://minio:9000",
                    "spark.hadoop.fs.s3a.path.style.access=true", "spark.hadoop.fs.s3a.connection.ssl.enabled=false",
                    "spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.EnvironmentVariableCredentialsProvider"]
            flags = [part for value in conf for part in ("--conf", value)]
            log = args.out / f"workers-{count}.log"
            with log.open("wb") as output:
                kube("exec", "deployment/wao-runner", "--", "/opt/spark/bin/spark-submit",
                     "--master", "spark://spark-master:7077", "--total-executor-cores", str(count),
                     "--executor-cores", "1", "--executor-memory", "768m", *flags,
                     "infra/platform/spark/scale_probe.py", "--workers", str(count), "--input", args.input,
                     "--warmup", str(args.warmup), "--repeats", str(args.repeats),
                     stdout=output, stderr=subprocess.STDOUT)
            line = next(line for line in log.read_text(encoding="utf-8").splitlines() if line.startswith("WAO_SCALE "))
            measured = json.loads(line.removeprefix("WAO_SCALE "))
            expected = manifest["verification"]
            rows = measured["results"]
            if (sum(row["rows"] for row in rows), sum(row["views"] for row in rows)) != (
                    expected["accepted_records"], expected["total_views"]) or (
                        result["runs"] and rows != result["runs"][0]["results"]):
                raise ValueError("Output differs from the curated verification or the baseline")
            elapsed = median(item["duration_ns"] for item in measured["timings"] if item["phase"] == "measured")
            baseline = result["runs"][0]["median_ns"] if result["runs"] else elapsed
            result["runs"].append({**measured, "median_ns": elapsed, "speedup": baseline / elapsed,
                                   "log": log.name, "spark_conf": conf})
    finally:
        scale(original_count)
    (args.out / "result.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", default="wao")
    parser.add_argument("--input", required=True, help="Curated benchmark Parquet URI in MinIO")
    parser.add_argument("--manifest", required=True, help="Absolute curated manifest path in wao-runner")
    parser.add_argument("--commit", required=True, help="Source revision used to build the deployment image")
    parser.add_argument("--workers", type=int, nargs="+", choices=(1, 2, 4), default=[1, 2])
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.workers != sorted(set(args.workers)) or args.workers[0] != 1 or args.warmup < 0 or args.repeats < 1:
        parser.error("Use increasing worker counts starting from 1 and a positive repeat count")
    run(args)
