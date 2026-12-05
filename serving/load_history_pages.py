"""Load finalized hourly page totals and hourly/daily TopN into ClickHouse."""

import argparse
import json
from pathlib import Path

from serving.load_history import ClickHouse, env_file, finalized_manifest, parquet_artifact, require
from serving.partitions import publish_partition

TABLE = "wao.history_page_metrics"
SCHEMA = Path(__file__).with_name("sql") / "002_history_pages.sql"
PAGES = "hourly_page_views"
TOP = "hourly_top_pages"
DAILY_TOP = "daily_top_pages"
VERSIONS = {PAGES: "pageviews-hourly-page-v1", TOP: "pageviews-topn-v1", DAILY_TOP: "pageviews-topn-v1"}
KEYS = {
    PAGES: ["snapshot_id", "run_id", "branch", "event_time", "project", "page_title", "metric", "access"],
    TOP: ["snapshot_id", "run_id", "branch", "grain", "period", "project", "rank"],
    DAILY_TOP: ["snapshot_id", "run_id", "branch", "grain", "period", "project", "rank"],
}
COMMON = ("schema_version String, metric String, snapshot_id String, run_id String, branch String, "
          "project String, access String, page_title String, views UInt64, "
          "desktop_views UInt64, mobile_views UInt64, status String")
SCOPE = "snapshot_id = {snapshot:String} AND run_id = {run:String} AND metric = {metric:String}"


def read_stats(client, table, params, *, staging=False):
    top = params["metric"] in (TOP, DAILY_TOP)
    start = "toStartOfDay" if params["metric"] == DAILY_TOP else "toStartOfHour"
    interval = "DAY" if params["metric"] == DAILY_TOP else "HOUR"
    dimensions = "snapshot_id, run_id, metric, event_time, project, page_title"
    invalid_metric = ("isNull(rank) OR rank = 0 OR rank > {limit:UInt32} OR isNotNull(source_event_count)" if top
                      else "isNotNull(rank) OR isNull(source_event_count) OR source_event_count = 0")
    scope_filter = "" if staging else f"WHERE {SCOPE}"
    query = f"""
        SELECT count() AS rows, sum(toUInt128(views)) AS total_views,
            groupUniqArray(2)(artifact_sha256) AS hashes,
            countIf(NOT ({SCOPE}) OR branch != 'history' OR status != 'finalized'
                OR access != 'all' OR project NOT IN ('en','vi')
                OR schema_version != {{version:String}} OR empty(page_title)
                OR event_time != {start}(event_time) OR event_end_time != event_time + INTERVAL 1 {interval}
                OR toUInt128(desktop_views) + mobile_views != views OR {invalid_metric}) AS invalid
        FROM {table} {scope_filter} FORMAT JSONEachRow
    """
    result = json.loads(client(query, params=params))
    result["keys"] = int(client(f"""SELECT count() FROM
        (SELECT {dimensions} FROM {table} {scope_filter} GROUP BY {dimensions})
        SETTINGS optimize_aggregation_in_order = 1, max_threads = 2, max_bytes_before_external_group_by = 67108864""",
        params=params))
    result["views"] = result.pop("total_views")
    for key in ("rows", "views", "invalid"):
        result[key] = int(result[key])
    return result


def load_pages(client, manifest_path):
    manifest_path = Path(manifest_path)
    snapshot, run, manifest = finalized_manifest(manifest_path, "history")
    top_n = manifest["top_n"]
    require(type(top_n) is int and 0 < top_n <= 2**32 - 1, "Invalid TopN limit")
    # Verify both artifacts before making either partition visible.
    inputs = {}
    for metric, version in VERSIONS.items():
        if metric == DAILY_TOP and metric not in manifest["datasets"]:
            continue  # Existing history manifests may only contain hourly tables.
        dataset = manifest["datasets"][metric]
        path = parquet_artifact(manifest_path, dataset, version, KEYS[metric],
                                f"metric={metric}/part-00000.parquet")
        inputs[metric] = (path, dataset)
    client(SCHEMA.read_text(encoding="utf-8").strip().rstrip(";"))
    results = {}
    for metric, (path, dataset) in inputs.items():
        results[metric] = publish_metric(client, snapshot, run, metric, top_n, path, dataset)
    return {"status": "PASS", "snapshot_id": snapshot, "run_id": run, "branch": "history", "datasets": results}


def publish_metric(client, snapshot, run, metric, top_n, path, dataset):
    params = {"snapshot": snapshot, "run": run, "metric": metric,
              "version": VERSIONS[metric], "limit": top_n, "digest": dataset["sha256"]}
    expected = {"rows": dataset["rows"], "views": dataset["total_views"], "keys": dataset["rows"],
                "invalid": 0, "hashes": [dataset["sha256"]]}

    def insert(stage):
        if metric in (TOP, DAILY_TOP):
            grain, interval = ("daily", "DAY") if metric == DAILY_TOP else ("hourly", "HOUR")
            fields = f"{COMMON}, period String, grain String, rank UInt32"
            time = "parseDateTimeBestEffort(period, 'UTC')"
            end = time + f" + INTERVAL 1 {interval}"
            measures = "NULL, rank"
            status = f"if(grain = '{grain}', status, 'invalid_grain')"
        else:
            fields = f"{COMMON}, event_time String, event_end_time String, source_event_count UInt64"
            time = "parseDateTimeBestEffort(event_time, 'UTC')"
            end = "parseDateTimeBestEffort(event_end_time, 'UTC')"
            measures = "source_event_count, NULL"
            status = "status"
        client(f"""INSERT INTO {stage}
            SELECT snapshot_id, run_id, branch, metric, schema_version, {time}, {end}, project,
                   page_title, access, views, desktop_views, mobile_views, {measures}, {status}, {{digest:String}}
            FROM input('{fields}') FORMAT Parquet""", path=path, params=params)
        if metric in (TOP, DAILY_TOP):
            incorrect = client(f"""SELECT countIf(rank != expected) FROM
                (SELECT rank, row_number() OVER
                    (PARTITION BY event_time, project ORDER BY views DESC, page_title ASC) AS expected
                 FROM {stage})""")
            require(int(incorrect) == 0, "TopN rank differs from views DESC, page_title ASC")

    status = publish_partition(client, TABLE, "{snapshot:String}, {run:String}, {metric:String}", params,
                               expected, lambda table: read_stats(client, table, params, staging=table != TABLE), insert)
    return {**expected, "status": status, "schema_version": VERSIONS[metric]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--endpoint", default="http://127.0.0.1:18123")
    parser.add_argument("--env-file", type=Path, default=Path("data/platform-lab/.env"))
    args = parser.parse_args()
    client = ClickHouse(args.endpoint, "wao_admin", env_file(args.env_file)["WAO_CLICKHOUSE_PASSWORD"])
    print(json.dumps(load_pages(client, args.manifest), indent=2))
