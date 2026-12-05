"""Load finalized hourly project output into ClickHouse."""

import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
from urllib.parse import urlencode, urlsplit
from uuid import uuid4

TABLE = "wao.history_hourly"
TABLES = {"history": TABLE, "replay": "wao.replay_hourly"}
METRIC = "hourly_project_views"
VERSION = "pageviews-hourly-v1"
DATA_FILE = f"metric={METRIC}/part-00000.parquet"
KEYS = ["snapshot_id", "run_id", "branch", "event_time", "project", "metric", "access"]
FIELDS = (
    "schema_version String, metric String, snapshot_id String, run_id String, branch String, "
    "event_time String, event_end_time String, project String, access String, views UInt64, "
    "source_event_count UInt64, status String"
)
SELECT = (
    "schema_version, metric, snapshot_id, run_id, branch, "
    "parseDateTimeBestEffort(event_time, 'UTC'), parseDateTimeBestEffort(event_end_time, 'UTC'), "
    "project, access, views, source_event_count, status"
)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def identity(value):
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value), "Invalid snapshot/run ID")
    return value


def env_file(path):
    return dict(line.strip().split("=", 1) for line in Path(path).read_text(encoding="ascii").splitlines()
                if line.strip() and not line.lstrip().startswith("#"))


class ClickHouse:
    def __init__(self, endpoint, username, password):
        self.endpoint = urlsplit(endpoint)
        require(self.endpoint.scheme in ("http", "https") and self.endpoint.hostname and
                not self.endpoint.username and not self.endpoint.query and self.endpoint.path in ("", "/"),
                "Expected ClickHouse HTTP(S) endpoint without credentials or path")
        self.headers = {"X-ClickHouse-User": username, "X-ClickHouse-Key": password}

    def __call__(self, sql, path=None, body=None, params=None, *, with_summary=False):
        cls = http.client.HTTPSConnection if self.endpoint.scheme == "https" else http.client.HTTPConnection
        conn = cls(self.endpoint.hostname, self.endpoint.port, timeout=180)
        query = {"query": sql, "wait_end_of_query": 1}
        for name, value in (params or {}).items():
            query["param_" + name] = value
        resource = "/?" + urlencode(query)
        try:
            if path is None:
                conn.request("POST", resource, body=body or b"", headers=self.headers)
                return self.response(conn, with_summary)
            with path.open("rb") as content:
                conn.request("POST", resource, body=content,
                             headers={**self.headers, "Content-Length": str(os.fstat(content.fileno()).st_size)})
                return self.response(conn, with_summary)
        finally:
            conn.close()

    @staticmethod
    def response(conn, with_summary=False):
        response = conn.getresponse()
        content = response.read()
        if response.status != 200 or response.getheader("X-ClickHouse-Exception-Code"):
            raise RuntimeError(f"ClickHouse HTTP {response.status}: {content.decode('utf-8', errors='replace')[:1000]}")
        if with_summary:
            return content, json.loads(response.getheader("X-ClickHouse-Summary") or "{}")
        return content


def finalized_manifest(path, branch):
    require(branch in TABLES, "Expected history or replay")
    path = Path(path)
    payload = json.loads(path.read_text(encoding="utf-8"))
    require(payload["manifest_version"] == "aggregate-manifest-v1" and payload["status"] == "FINALIZED"
            and payload["branch"] == branch, f"Expected finalized {branch} manifest")
    storage = payload["storage"]
    require(storage["completion_marker"] == "_SUCCESS" and (path.parent / "_SUCCESS").is_file(),
            "Missing _SUCCESS completion marker")
    return identity(payload["snapshot_id"]), identity(payload["run_id"]), payload


def parquet_artifact(path, dataset, version, keys, relative_path):
    require(dataset["schema_version"] == version and dataset["logical_keys"] == keys
            and dataset["parquet_path"] == relative_path, "Incompatible hourly dataset")
    file = (path.parent / relative_path).resolve()
    require(file.is_relative_to(path.parent.resolve()), "Dataset escaped the manifest directory")
    require(type(dataset["rows"]) is int and dataset["rows"] > 0 and type(dataset["total_views"]) is int
            and dataset["total_views"] >= 0, "Invalid manifest counts")
    require(type(dataset["size_bytes"]) is int and dataset["size_bytes"] == file.stat().st_size, "Parquet size mismatch")
    checksum = hashlib.sha256()
    with file.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(block)
    require(checksum.hexdigest() == dataset["sha256"], "Parquet checksum mismatch")
    return file


def manifest_input(path, branch="history"):
    path = Path(path)
    snapshot, run, payload = finalized_manifest(path, branch)
    dataset = payload["datasets"][METRIC]
    file = parquet_artifact(path, dataset, VERSION, KEYS, DATA_FILE)
    return snapshot, run, file, dataset


def stats(client, table, snapshot, run):
    query = f"""
        SELECT count() AS rows, sum(toUInt128(views)) AS views,
          uniqExact(tuple(snapshot_id, run_id, branch, event_time, project, metric, access)) AS keys,
          groupUniqArray(2)(artifact_sha256) AS hashes
        FROM {table}
        WHERE snapshot_id = {{snapshot:String}} AND run_id = {{run:String}}
        FORMAT JSONEachRow
    """
    raw = json.loads(client(query, params={"snapshot": snapshot, "run": run}))
    return {**raw, "rows": int(raw["rows"]), "views": int(raw["views"]), "keys": int(raw["keys"])}


def load(client, path, before_commit=None, *, branch="history"):
    snapshot, run, parquet, dataset = manifest_input(path, branch)
    table = TABLES[branch]
    digest = dataset["sha256"]
    expected = {"rows": dataset["rows"], "views": dataset["total_views"], "keys": dataset["rows"], "hashes": [digest]}
    current = stats(client, table, snapshot, run)
    if current["rows"]:
        require(current == expected, "Existing run differs from finalized artifact")
        return {**current, "status": "ALREADY_PUBLISHED", "snapshot_id": snapshot, "run_id": run}
    stage = f"wao.{branch}_stage_{uuid4().hex}"
    client(f"CREATE TABLE {stage} AS {table}")
    params = {"snapshot": snapshot, "run": run, "digest": digest, "branch": branch}
    try:
        client(f"INSERT INTO {stage} SELECT {SELECT}, {{digest:String}} FROM input('{FIELDS}') FORMAT Parquet",
               path=parquet, params=params)
        invalid = client(f"""SELECT countIf(snapshot_id != {{snapshot:String}} OR run_id != {{run:String}}
            OR branch != {{branch:String}} OR schema_version != '{VERSION}' OR metric != '{METRIC}'
            OR access != 'all' OR status != 'finalized' OR project NOT IN ('en', 'vi')
            OR event_time != toStartOfHour(event_time)
            OR event_end_time != event_time + INTERVAL 1 HOUR OR source_event_count = 0) FROM {stage}""",
            params=params)
        require(int(invalid) == 0 and stats(client, stage, snapshot, run) == expected,
                "Staged output does not match manifest, finalized contract or keys")
        if before_commit is not None:
            before_commit()
        # Both tables have the same partition and sorting keys. Publish as one
        # atomic partition operation rather than making partially inserted rows visible.
        client(f"ALTER TABLE {table} REPLACE PARTITION tuple({{snapshot:String}}, {{run:String}}) FROM {stage}",
               params=params)
        published = stats(client, table, snapshot, run)
        require(published == expected, "Published rows differ from verified stage")
        return {**published, "status": "PUBLISHED", "snapshot_id": snapshot, "run_id": run}
    finally:
        client(f"DROP TABLE IF EXISTS {stage}")


def main(branch="history"):
    parser = argparse.ArgumentParser(description=f"Load finalized {branch} hourly output.")
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--endpoint", default="http://127.0.0.1:18123")
    parser.add_argument("--env-file", type=Path)
    args = parser.parse_args()
    password = env_file(args.env_file)["WAO_CLICKHOUSE_PASSWORD"] if args.env_file else os.environ["WAO_CLICKHOUSE_PASSWORD"]
    print(json.dumps(load(ClickHouse(args.endpoint, "wao_admin", password), args.manifest, branch=branch), indent=2))


if __name__ == "__main__":
    main()
