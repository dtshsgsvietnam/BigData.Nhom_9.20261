"""Register a Superset chart over exactly one already published history run."""

import argparse
from datetime import datetime
import hashlib
from http.cookiejar import CookieJar
import json
from pathlib import Path
from urllib.parse import quote
from urllib.request import HTTPCookieProcessor, Request, build_opener

from serving.load_history import METRIC, TABLES, VERSION, ClickHouse, env_file, identity, require, stats


class Superset:
    def __init__(self, url, password):
        self.url = url.rstrip("/")
        self.http = build_opener(HTTPCookieProcessor(CookieJar()))
        self.headers = {"Content-Type": "application/json", "Referer": self.url + "/"}
        login = self.call("/api/v1/security/login", {"username": "admin", "password": password, "provider": "db"})
        self.headers["Authorization"] = "Bearer " + login["access_token"]
        self.headers["X-CSRFToken"] = self.call("/api/v1/security/csrf_token/")["result"]

    def call(self, path, body=None, *, method=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        with self.http.open(Request(self.url + path, data=data, headers=self.headers, method=method),
                            timeout=60) as response:
            return json.load(response)

    def upsert(self, kind, name_field, payload):
        # Superset accepts JSON as a subset of Rison for its q argument.
        query = quote(json.dumps({"filters": [{"col": name_field, "opr": "eq", "value": payload[name_field]}]}))
        path = f"/api/v1/{kind}/"
        existing = self.call(path + "?q=" + query)["result"]
        require(len(existing) <= 1, f"Multiple {kind} objects use the lab name")
        return existing[0]["id"] if existing else self.call(path, payload)["id"]


def connect(args, branches, *, extra_tables=()):
    credentials = env_file(args.env_file)
    admin = ClickHouse(args.clickhouse, "wao_admin", credentials["WAO_CLICKHOUSE_PASSWORD"])
    password = credentials["WAO_SUPERSET_READER_PASSWORD"]
    require(len(password) == 48 and all(c in "0123456789abcdef" for c in password), "Expected generated reader password")
    admin("CREATE USER IF NOT EXISTS wao_dashboard IDENTIFIED WITH sha256_password BY {password:String}",
          params={"password": password})
    tables = dict.fromkeys([TABLES[branch] for branch in branches] + list(extra_tables))
    for table in tables:
        admin(f"GRANT SELECT ON {table} TO wao_dashboard")
    connection_uri = f"clickhousedb://wao_dashboard:{quote(password, safe='')}@clickhouse:8123/wao"
    client = Superset(args.superset, credentials["WAO_SUPERSET_ADMIN_PASSWORD"])
    client.call("/api/v1/database/test_connection/", {"database_name": "WAO lab", "sqlalchemy_uri": connection_uri})
    database = client.upsert("database", "database_name", {
        "database_name": "WAO lab", "sqlalchemy_uri": connection_uri, "expose_in_sqllab": True,
    })
    return admin, client, database


def register_chart(admin, client, database, snapshot, run_id, branch, window=None):
    snapshot, run_id = identity(snapshot), identity(run_id)
    table = TABLES[branch]
    result = stats(admin, table, snapshot, run_id)
    require(result["rows"] > 0 and result["rows"] == result["keys"], "Run is absent or has duplicate keys")
    label = "Batch" if branch == "history" else "Replay"
    chart_title = f"Hourly {label.lower()} views · {snapshot} · {run_id}"
    dataset_name = f"{label} {snapshot} {run_id}"
    sql = (f"SELECT event_time, project, views FROM {table} WHERE snapshot_id = '{snapshot}' "
           f"AND run_id = '{run_id}' AND branch = '{branch}' AND status = 'finalized' "
           f"AND schema_version = '{VERSION}' AND metric = '{METRIC}' AND access = 'all'")
    if window:
        start, end = (datetime.strptime(value, "%Y-%m-%dT%H:00:00Z").isoformat(sep=" ") for value in window)
        require(start < end, "Invalid UTC range")
        sql += f" AND event_time >= toDateTime('{start}', 'UTC') AND event_time < toDateTime('{end}', 'UTC')"
        range_label = f"{window[0]} to {window[1]}"
        chart_title = f"Hourly {label.lower()} views · {snapshot[:60]} · {run_id[:60]} · {range_label}"
        if len(snapshot) > 60 or len(run_id) > 60:
            chart_title += " · " + hashlib.sha256(json.dumps([snapshot, run_id]).encode()).hexdigest()[:12]
        dataset_name = chart_title
        result = json.loads(admin(f"SELECT count() AS rows, sum(toUInt128(views)) AS views FROM ({sql}) FORMAT JSONEachRow"))
        result = {key: int(value) for key, value in result.items()}
        require(result["rows"] > 0, "No hourly rows in the selected range")
    dataset = client.upsert("dataset", "table_name", {
        "database": database, "schema": "wao", "table_name": dataset_name, "sql": sql,
    })
    metric = {"expressionType": "SIMPLE", "column": {"column_name": "views"}, "aggregate": "SUM",
              "hasCustomLabel": True, "label": "Views", "optionName": "batch_views"}
    viz_type = "echarts_timeseries_bar" if window else "echarts_timeseries_line"
    query_context = {
        "datasource": {"id": dataset, "type": "table"},
        "queries": [{"columns": ["event_time", "project"], "metrics": [metric], "filters": [],
                     "row_limit": 10000, "orderby": [["event_time", True]]}],
        "result_format": "json", "result_type": "full",
    }
    chart = client.upsert("chart", "slice_name", {
        "slice_name": chart_title, "viz_type": viz_type,
        "datasource_id": dataset, "datasource_type": "table",
        "params": json.dumps({"viz_type": viz_type, "datasource": f"{dataset}__table", "x_axis": "event_time",
                              "granularity_sqla": "event_time", "time_grain_sqla": "PT1H",
                              "time_range": "No filter", "metrics": [metric], "groupby": ["project"],
                              "adhoc_filters": [], "row_limit": 10000}),
        "query_context": json.dumps(query_context),
    })
    observed = client.call("/api/v1/chart/data", query_context)["result"][0]["data"]
    require(len(observed) == result["rows"] and sum(row["Views"] for row in observed) == result["views"],
            "Superset chart data differs from the ClickHouse run")
    views_by_project = {}
    for row in observed:
        project = row["project"]
        views_by_project[project] = views_by_project.get(project, 0) + row["Views"]
    project_query = f"SELECT project, sum(toUInt128(views)) AS views FROM ({sql}) GROUP BY project FORMAT JSONEachRow"
    expected = {row["project"]: int(row["views"]) for row in map(json.loads, admin(project_query).splitlines())}
    require(views_by_project == expected, "Superset views by project differ from ClickHouse")
    return {"snapshot_id": snapshot, "run_id": run_id, "count": result["rows"], "sum_views": result["views"],
            "views_by_project": views_by_project, "branch": branch, "chart_title": chart_title,
            "chart_id": chart, "chart_url": f"{client.url}/explore/?slice_id={chart}",
            "sql": sql, "chart_data_check": "PASS"}


def run(args):
    admin, client, database = connect(args, ("history",))
    return register_chart(admin, client, database, args.snapshot, args.run_id, "history")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--env-file", type=Path, default=Path("data/platform-lab/.env"))
    parser.add_argument("--clickhouse", default="http://127.0.0.1:18123")
    parser.add_argument("--superset", default="http://127.0.0.1:18088")
    print(json.dumps(run(parser.parse_args()), ensure_ascii=False, indent=2))
