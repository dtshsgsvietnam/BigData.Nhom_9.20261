"""Compare history's TopN to the exact finalized Kafka interval for a replay run."""

import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from processing.replay_common import require, sha, validate_wire, write_local
from serving.load_history import finalized_manifest, parquet_artifact
from serving.load_history_pages import KEYS, TOP, VERSIONS


def compare_topn(history_manifest, receipt_path, replay_dir, bootstrap):
    import pyarrow.parquet as pq
    from pyspark.sql import SparkSession, Window, functions as F, types as T

    snapshot, history_run, manifest = finalized_manifest(history_manifest, "history")
    top_limit = manifest["top_n"]
    require(type(top_limit) is int and top_limit > 0, "Invalid history TopN limit")
    history_top = parquet_artifact(history_manifest, manifest["datasets"][TOP], VERSIONS[TOP], KEYS[TOP],
                                   f"metric={TOP}/part-00000.parquet")
    raw_receipt = receipt_path.read_bytes()
    receipt = json.loads(raw_receipt)
    require((replay_dir / "_SUCCESS").is_file(), "Replay must be finalized and exported")
    final = json.loads((replay_dir / "stream_receipt.json").read_bytes())
    run_id, topic = receipt["run_id"], receipt["topic"]
    require(final["producer_receipt_sha256"] == sha(raw_receipt) and
            (final["snapshot_id"], final["run_id"], final["topic"], final["end_offsets"]) ==
            (snapshot, run_id, topic, receipt["end_offsets"]), "Finalized replay and producer receipts disagree")

    spark = SparkSession.builder.appName(f"wao-topn-{run_id}").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    try:
        schema = T.StructType([T.StructField(name, dtype, False) for name, dtype in (
            ("event_id", T.StringType()), ("event_time", T.StringType()), ("event_end_time", T.StringType()),
            ("project", T.StringType()), ("views", T.LongType()), ("sent_ns", T.LongType()),
            ("page_title", T.StringType()), ("access", T.StringType()),
        )])
        parse = F.udf(lambda value, key: validate_wire(value, key, snapshot, run_id, include_page=True), schema)
        ends = receipt["end_offsets"]
        raw = (spark.read.format("kafka").option("kafka.bootstrap.servers", bootstrap)
               .option("assign", json.dumps({topic: [int(part) for part in ends]}))
               .option("startingOffsets", json.dumps({topic: dict.fromkeys(ends, 0)}))
               .option("endingOffsets", json.dumps({topic: ends})).option("failOnDataLoss", "true").load())
        page_totals = (raw.select(parse("value", "key").alias("row")).select("row.*").dropDuplicates(["event_id"])
                       .groupBy("event_time", "project", "page_title").agg(
                           F.sum(F.col("views").cast("decimal(38,0)")).alias("views"), F.count("*").alias("events"),
                           F.sum(F.when(F.col("access") == "desktop", F.col("views")).otherwise(0)
                                 .cast("decimal(38,0)")).alias("desktop_views"))).cache()
        totals = page_totals.agg(F.sum("views").alias("views"), F.sum("events").alias("events")).first()
        rank = Window.partitionBy("event_time", "project").orderBy(F.desc("views"), F.asc("page_title"))
        observed = page_totals.withColumn("rank", F.row_number().over(rank)).where(F.col("rank") <= top_limit).collect()
        app_id = spark.sparkContext.applicationId
    finally:
        spark.stop()

    def row_value(page, views, desktop_views, mobile_views):
        return {"page_title": page, "views": int(views), "desktop_views": int(desktop_views),
                "mobile_views": int(mobile_views)}

    expected = {(row["period"], row["project"], row["rank"]): row_value(
        row["page_title"], row["views"], row["desktop_views"], row["mobile_views"])
        for row in pq.ParquetFile(history_top).read().to_pylist()}
    actual = {(row.event_time, row.project, row.rank): row_value(
        row.page_title, row.views, row.desktop_views, row.views - row.desktop_views) for row in observed}
    missing, extra = sorted(expected.keys() - actual.keys()), sorted(actual.keys() - expected.keys())
    changed = [{"key": key, "history": expected[key], "replay": actual[key]}
               for key in sorted(expected.keys() & actual.keys()) if expected[key] != actual[key]]
    duplicates = manifest["datasets"][TOP]["rows"] - len(expected)
    totals_match = (totals.views, totals.events) == (final["views"], final["source_event_count"])
    return {"status": "MATCH" if expected and totals_match and not (missing or extra or changed or duplicates) else "MISMATCH",
            "snapshot_id": snapshot, "history_run": history_run, "replay_run": run_id, "topic": topic,
            "top_n": top_limit, "spark_application_id": app_id, "history_rows": len(expected), "replay_rows": len(actual),
            "end_offsets": ends, "final_totals_match": totals_match, "duplicate_history_keys": duplicates,
            "missing": missing, "extra": extra, "changed": changed}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--history", type=Path, required=True)
    parser.add_argument("--producer-receipt", type=Path, required=True)
    parser.add_argument("--replay-dir", type=Path, required=True)
    parser.add_argument("--bootstrap", default="kafka:29092")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    report = compare_topn(args.history, args.producer_receipt, args.replay_dir, args.bootstrap)
    output = json.dumps(report, ensure_ascii=False, indent=2).encode("utf-8") + b"\n"
    write_local(args.out, output)
    print(output.decode("utf-8"), end="")
    sys.exit(0 if report["status"] == "MATCH" else 1)
