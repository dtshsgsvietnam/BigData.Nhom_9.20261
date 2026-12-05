"""Load the history attention projection from DATA attention_summary.json."""

import argparse
import json
from pathlib import Path

from serving.load_history import ClickHouse, env_file, identity, require
from serving.partitions import publish_partition
from storage.layout import sha256

TABLE = "wao.attention_scores"
SCHEMA = Path(__file__).with_name("sql") / "003_attention_ingest.sql"
SCHEMA_VERSION = "pageviews-attention-v1"
METRIC_VERSION = "attention-zscore-v1"
FIELDS = ("schema_version String, metric_version String, snapshot_id String, run_id String, "
          "event_time String, project String, page_title String, views UInt64, baseline_status String, "
          "baseline_mean Nullable(Float64), baseline_std Nullable(Float64), z_score Nullable(Float64), is_burst Bool")
SCOPE = "snapshot_id = {snapshot:String} AND run_id = {run:String} AND branch = 'history'"


def load_attention(client, summary_path):
    summary_path = Path(summary_path)
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    require(summary["status"] == "PASS" and summary["schema_version"] == SCHEMA_VERSION
            and summary["metric_version"] == METRIC_VERSION, "Incompatible DATA attention artifact")
    snapshot, run = identity(summary["snapshot_id"]), identity(summary["run_id"])
    artifact = summary["attention_parquet"]
    path = (summary_path.parent / "attention_scores.parquet").resolve()
    require(path.is_relative_to(summary_path.parent.resolve()), "Attention parquet escaped its directory")
    require(path.stat().st_size == artifact["size_bytes"] and sha256(path) == artifact["sha256"],
            "Attention parquet differs from its summary")
    counts = summary["counts"]
    rows = counts["total_evaluated_rows"]
    require(type(rows) is int and rows > 0, "Attention artifact has no evaluated rows")
    expected = {"rows": rows, "keys": rows, "ready": counts["ready_rows"],
                "cold_start": counts["cold_start_rows"], "bursts": counts["burst_rows"],
                "invalid": 0, "hashes": [artifact["sha256"]]}
    params = {"snapshot": snapshot, "run": run, "digest": artifact["sha256"]}
    client(SCHEMA.read_text(encoding="utf-8").strip().rstrip(";"))

    def inspect(table):
        scope_filter = f"WHERE {SCOPE}" if table == TABLE else ""
        result = json.loads(client(f"""
            SELECT count() AS rows, uniqExact(tuple(event_time, project, page_title)) AS keys,
                countIf(baseline_status = 'ready') AS ready, countIf(baseline_status = 'cold_start') AS cold_start,
                countIf(is_burst) AS bursts, groupUniqArray(2)(artifact_sha256) AS hashes,
                countIf(NOT ({SCOPE}) OR schema_version != '{SCHEMA_VERSION}' OR metric_version != '{METRIC_VERSION}'
                    OR event_time != toStartOfHour(event_time) OR project NOT IN ('en', 'vi') OR empty(page_title)
                    OR baseline_status NOT IN ('ready', 'cold_start')
                    OR (baseline_status = 'ready' AND (isNull(score) OR NOT isFinite(score)
                         OR isNull(baseline_mean) OR isNull(baseline_std) OR baseline_std < 0))
                    OR (baseline_status = 'cold_start' AND (isNotNull(score) OR is_burst))) AS invalid
            FROM {table} {scope_filter} FORMAT JSONEachRow
        """, params=params))
        return {key: (value if key == "hashes" else int(value)) for key, value in result.items()}

    def insert(stage):
        client(f"""INSERT INTO {stage}
            (snapshot_id, run_id, branch, schema_version, metric_version, event_time, project, page_title,
             views, baseline_mean, baseline_std, score, baseline_status, is_burst, artifact_sha256)
            SELECT snapshot_id, run_id, 'history', schema_version, metric_version,
                parseDateTimeBestEffort(event_time, 'UTC'), project, page_title, views,
                baseline_mean, baseline_std, z_score, baseline_status, is_burst, {{digest:String}}
            FROM input('{FIELDS}') FORMAT Parquet""", path=path, params=params)

    status = publish_partition(client, TABLE, "{snapshot:String}, {run:String}, 'history'", params,
                               expected, inspect, insert)
    return {**expected, "status": status, "snapshot_id": snapshot, "run_id": run,
            "schema_version": SCHEMA_VERSION, "metric_version": METRIC_VERSION}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--summary", type=Path, required=True)
    parser.add_argument("--endpoint", default="http://127.0.0.1:18123")
    parser.add_argument("--env-file", type=Path, default=Path("data/platform-lab/.env"))
    args = parser.parse_args()
    client = ClickHouse(args.endpoint, "wao_admin", env_file(args.env_file)["WAO_CLICKHOUSE_PASSWORD"])
    print(json.dumps(load_attention(client, args.summary), indent=2))
