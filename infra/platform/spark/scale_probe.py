"""Measure a fixed Parquet aggregation when the requested executors are present."""

import argparse
import json
import time
from urllib.error import URLError
from urllib.request import urlopen

from pyspark.sql import SparkSession, functions


def executors(app_id):
    with urlopen(f"http://127.0.0.1:4040/api/v1/applications/{app_id}/executors", timeout=3) as response:
        return [node for node in json.load(response) if node["id"] != "driver" and node["isActive"]]


def wait_for_executors(app_id, count):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        try:
            observed = executors(app_id)
            if len(observed) == count:
                return
        except URLError:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"Spark did not register {count} executors")


def run(spark, worker_count, warmup, repeats, input_path="/input"):
    app_id = spark.sparkContext.applicationId
    wait_for_executors(app_id, worker_count)
    expected = None
    timings = []
    for index in range(warmup + repeats):
        started = time.perf_counter_ns()
        frame = spark.read.parquet(input_path)
        rows = (frame.groupBy("project").agg(functions.count("*").alias("rows"), functions.sum("views").alias("views"))
                .orderBy("project").collect())
        duration = time.perf_counter_ns() - started
        result = [row.asDict() for row in rows]
        if not result or (expected is not None and expected != result):
            raise RuntimeError("Aggregation changed across repetitions")
        expected = result
        timings.append({"phase": "warmup" if index < warmup else "measured", "duration_ns": duration})
    placements = [{"id": e["id"], "host_port": e["hostPort"], "cores": e["totalCores"],
                   "completed_tasks": e["completedTasks"]} for e in executors(app_id)]
    if len(placements) != worker_count or any(node["completed_tasks"] == 0 for node in placements):
        raise RuntimeError("The requested executors did not all execute the workload")
    return {"worker_count": worker_count, "app_id": app_id, "spark_version": spark.version,
            "placement": placements, "results": expected, "timings": timings}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, required=True)
    parser.add_argument("--warmup", type=int, required=True)
    parser.add_argument("--repeats", type=int, required=True)
    parser.add_argument("--input", default="/input", help="Parquet directory accessible to every executor")
    args = parser.parse_args()
    spark = SparkSession.builder.appName(f"wao-scale-{args.workers}").getOrCreate()
    try:
        print("WAO_SCALE " + json.dumps(run(spark, args.workers, args.warmup, args.repeats, args.input)), flush=True)
    finally:
        spark.stop()
