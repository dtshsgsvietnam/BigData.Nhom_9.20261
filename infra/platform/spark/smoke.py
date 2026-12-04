"""Spark worker placement and S3A round-trip for the PLATFORM lab."""

import argparse
import json
import socket
import time

from pyspark.sql import SparkSession


def worker(index):
    time.sleep(2)
    return index, socket.gethostname()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("wao-platform-s3a-smoke").getOrCreate()
    try:
        context = spark.sparkContext
        placements = context.parallelize(range(8), 8).map(worker).collect()
        hosts = sorted({host for _, host in placements})
        rows = spark.read.text(args.input).count()
        spark.range(8).repartition(2).write.mode("errorifexists").parquet(args.output)
        readback = spark.read.parquet(args.output).count()
        result = {"app_id": context.applicationId, "master": context.master, "spark": spark.version,
                  "workers": hosts, "input_rows": rows, "output_rows": readback,
                  "input": args.input, "output": args.output}
        print("WAO_SPARK_SMOKE " + json.dumps(result), flush=True)
        if len(hosts) < 2 or rows < 1 or readback != 8:
            raise RuntimeError("Expected two workers, nonempty input and eight output rows")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
