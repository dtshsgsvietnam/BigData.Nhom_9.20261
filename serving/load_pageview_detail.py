"""Load a finalized DATA curated manifest into the history event-detail table."""

import argparse
import json
from pathlib import Path

from serving.load_history import ClickHouse, env_file, identity, require
from serving.partitions import publish_partition
from storage.layout import sha256

TABLE = "wao.pageview_detail"
SCHEMA = Path(__file__).with_name("sql") / "004_detail_ingest.sql"
FIELDS = ("snapshot_id String, run_id String, branch String, schema_version String, event_id String, "
          "event_time String, event_end_time String, raw_project String, access String, page_title String, "
          "views UInt64, content_size UInt64, source_filename String, source_sha256 String, source_line_number UInt64")
SCOPE = "snapshot_id = {snapshot:String} AND run_id = {run:String} AND branch = 'history'"


def partition_project(relative, partition):
    projects = [part.removeprefix("project=") for part in relative.parts[:-1] if part.startswith("project=")]
    require(len(projects) == 1 and projects[0] in ("en", "vi"), "Invalid curated partition")
    project = projects[0]
    require(partition is None or partition.get("project") == project, "Project differs from manifest")
    return project


def load_detail(client, manifest_path):
    manifest_path = Path(manifest_path)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    require(manifest["manifest_version"] == "curated-manifest-v1" and manifest["status"] == "COMPLETE"
            and manifest["schema_version"] == "pageviews-event-v1" and manifest["branch"] == "history"
            and (manifest_path.parent / "_SUCCESS").is_file(), "Expected finalized history curated manifest")
    snapshot, run = identity(manifest["snapshot_id"]), identity(manifest["run_id"])
    root = (manifest_path.parent / "data").resolve()
    files = {}
    for entry in manifest["parquet_stats"]["files"]:
        file = (root / entry["path"]).resolve()
        require(file.is_relative_to(root) and file not in files, "Invalid curated file path")
        project = partition_project(file.relative_to(root), entry.get("partition"))
        require(file.stat().st_size == entry["size_bytes"] and sha256(file) == entry["sha256"],
                f"Curated parquet differs from manifest: {file.name}")
        files[file] = project
    require(files, "Detail manifest contains no parquet files")
    verified = manifest["verification"]
    rows = verified["accepted_records"]
    require(type(rows) is int and rows > 0 and verified["unique_event_ids"] == rows, "Invalid detail expected keys")
    digest = sha256(manifest_path)
    expected = {"rows": rows, "keys": rows, "views": verified["total_views"], "invalid": 0, "hashes": [digest]}
    params = {"snapshot": snapshot, "run": run, "digest": digest}
    client(SCHEMA.read_text(encoding="utf-8").strip().rstrip(";"))

    def inspect(table):
        scope_filter = f"WHERE {SCOPE}" if table == TABLE else ""
        result = json.loads(client(f"""
            SELECT count() AS rows, sum(toUInt128(views)) AS total_views,
                groupUniqArray(2)(artifact_sha256) AS hashes,
                countIf(NOT ({SCOPE}) OR schema_version != 'pageviews-event-v1'
                    OR event_time != toStartOfHour(event_time) OR event_end_time != event_time + INTERVAL 1 HOUR
                    OR project NOT IN ('en', 'vi') OR empty(page_title)
                    OR NOT ((raw_project = project AND access = 'desktop')
                         OR (raw_project = concat(project, '.m') AND access = 'mobile-web'))
                    OR NOT match(event_id, '^[0-9a-f]{{64}}$') OR NOT match(source_sha256, '^[0-9a-f]{{64}}$')
                    OR empty(source_filename) OR source_line_number = 0) AS invalid
            FROM {table} {scope_filter} SETTINGS max_threads = 2 FORMAT JSONEachRow
        """, params=params))
        result["keys"] = int(client(f"""SELECT count() FROM
            (SELECT event_id FROM {table} {scope_filter} GROUP BY event_id)
            SETTINGS max_threads = 2, max_bytes_before_external_group_by = 67108864""", params=params))
        result["views"] = result.pop("total_views")
        return {key: (value if key == "hashes" else int(value)) for key, value in result.items()}

    def insert(stage):
        for file, project in files.items():
            client(f"""INSERT INTO {stage}
                SELECT snapshot_id, run_id, branch, schema_version, event_id,
                    parseDateTimeBestEffort(event_time, 'UTC'), parseDateTimeBestEffort(event_end_time, 'UTC'),
                    {{project:String}}, raw_project, access, page_title, views, content_size,
                    source_filename, source_sha256, source_line_number, {{digest:String}}
                FROM input('{FIELDS}')
                SETTINGS max_threads = 2, max_insert_threads = 1, input_format_parallel_parsing = 0,
                         input_format_parquet_max_block_size = 16384,
                         min_insert_block_size_rows = 32768, min_insert_block_size_bytes = 16777216
                FORMAT Parquet""", path=file, params={**params, "project": project})

    status = publish_partition(client, TABLE, "{snapshot:String}, {run:String}, 'history'", params,
                               expected, inspect, insert)
    return {**expected, "status": status, "snapshot_id": snapshot, "run_id": run}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--endpoint", default="http://127.0.0.1:18123")
    parser.add_argument("--env-file", type=Path, default=Path("data/platform-lab/.env"))
    args = parser.parse_args()
    client = ClickHouse(args.endpoint, "wao_admin", env_file(args.env_file)["WAO_CLICKHOUSE_PASSWORD"])
    print(json.dumps(load_detail(client, args.manifest), indent=2))
