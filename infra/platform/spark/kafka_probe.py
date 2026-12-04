"""Check that Spark Structured Streaming can consume the isolated lab topic."""

import argparse
import json
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("topic")
    args = parser.parse_args()
    if not args.topic.startswith("wao-platform-smoke-"):
        parser.error("Select a generated platform smoke topic")
    spark = SparkSession.builder.appName("wao-platform-kafka").getOrCreate()
    try:
        records = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:29092")
            .option("subscribe", args.topic)
            .option("startingOffsets", "earliest")
            .load()
            .selectExpr("CAST(value AS STRING) AS value", "partition", "offset")
        )
        with TemporaryDirectory(prefix="wao-kafka-") as checkpoint:
            query = (records.writeStream.format("memory").queryName("wao_probe")
                     .option("checkpointLocation", checkpoint).trigger(availableNow=True).start())
            try:
                if not query.awaitTermination(60):
                    raise TimeoutError("Kafka smoke stream did not terminate")
                rows = [row.asDict() for row in spark.table("wao_probe").collect()]
                if rows != [{"value": "wao-kafka-probe", "partition": 0, "offset": 0}]:
                    raise RuntimeError(f"Unexpected smoke records: {rows}")
                print("WAO_KAFKA_CHECK " + json.dumps({
                    "topic": args.topic, "spark_app_id": spark.sparkContext.applicationId, **rows[0],
                }))
            finally:
                query.stop()
    finally:
        spark.stop()
