"""Register a Superset chart over exactly one already published history run."""

import argparse
from http.cookiejar import CookieJar
import json
from pathlib import Path
from urllib.parse import quote
from urllib.request import HTTPCookieProcessor, Request, build_opener

from serving.load_history import ClickHouse, TABLE, env_file, identity, require, stats


class Superset:
    def __init__(self, url, password):
        self.url = url.rstrip("/")
        self.http = build_opener(HTTPCookieProcessor(CookieJar()))
        self.headers = {"Content-Type": "application/json", "Referer": self.url + "/"}
        login = self.call("/api/v1/security/login", {"username": "admin", "password": password, "provider": "db"})
        self.headers["Authorization"] = "Bearer " + login["access_token"]
        self.headers["X-CSRFToken"] = self.call("/api/v1/security/csrf_token/")["result"]

    def call(self, path, body=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        with self.http.open(Request(self.url + path, data=data, headers=self.headers), timeout=60) as response:
            return json.load(response)

    def upsert(self, kind, name_field, payload):
        # Superset accepts JSON as a subset of Rison for its q argument.
        query = quote(json.dumps({"filters": [{"col": name_field, "opr": "eq", "value": payload[name_field]}]}))
        path = f"/api/v1/{kind}/"
        existing = self.call(path + "?q=" + query)["result"]
        require(len(existing) <= 1, f"Multiple {kind} objects use the lab name")
        return existing[0]["id"] if existing else self.call(path, payload)["id"]


def run(args):
    credentials = env_file(args.env_file)
    snapshot, run_id = identity(args.snapshot), identity(args.run_id)
    admin = ClickHouse(args.clickhouse, "wao_admin", credentials["WAO_CLICKHOUSE_PASSWORD"])
    result = stats(admin, TABLE, snapshot, run_id)
    require(result["rows"] > 0 and result["rows"] == result["keys"], "Run is absent or has duplicate keys")
    password = credentials["WAO_SUPERSET_READER_PASSWORD"]
    require(len(password) == 48 and all(c in "0123456789abcdef" for c in password), "Expected generated reader password")
    admin("CREATE USER IF NOT EXISTS wao_dashboard IDENTIFIED WITH sha256_password BY {password:String}",
          params={"password": password})
    admin(f"GRANT SELECT ON {TABLE} TO wao_dashboard")
    connection_uri = f"clickhousedb://wao_dashboard:{quote(password, safe='')}@clickhouse:8123/wao"
    client = Superset(args.superset, credentials["WAO_SUPERSET_ADMIN_PASSWORD"])
    client.call("/api/v1/database/test_connection/", {"database_name": "WAO lab", "sqlalchemy_uri": connection_uri})
    database = client.upsert("database", "database_name", {
        "database_name": "WAO lab", "sqlalchemy_uri": connection_uri, "expose_in_sqllab": True,
    })
    sql = (f"SELECT event_time, project, views FROM {TABLE} WHERE snapshot_id = '{snapshot}' "
           f"AND run_id = '{run_id}' AND branch = 'history' AND status = 'finalized'")
    dataset = client.upsert("dataset", "table_name", {
        "database": database, "schema": "wao", "table_name": f"Batch {snapshot} {run_id}", "sql": sql,
    })
    metric = {"expressionType": "SIMPLE", "column": {"column_name": "views"}, "aggregate": "SUM",
              "hasCustomLabel": True, "label": "Views", "optionName": "batch_views"}
    viz_type = "echarts_timeseries_line"
    query_context = {
        "datasource": {"id": dataset, "type": "table"},
        "queries": [{"columns": ["event_time", "project"], "metrics": [metric], "filters": [],
                     "row_limit": 10000, "orderby": [["event_time", True]]}],
        "result_format": "json", "result_type": "full",
    }
    chart = client.upsert("chart", "slice_name", {
        "slice_name": f"Hourly batch views · {snapshot} · {run_id}", "viz_type": viz_type,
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
    return {"snapshot_id": snapshot, "run_id": run_id, "count": result["rows"], "sum_views": result["views"],
            "views_by_project": views_by_project,
            "chart_id": chart, "chart_url": f"{args.superset.rstrip('/')}/explore/?slice_id={chart}",
            "sql": sql, "chart_data_check": "PASS"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--env-file", type=Path, default=Path("data/platform-lab/.env"))
    parser.add_argument("--clickhouse", default="http://127.0.0.1:18123")
    parser.add_argument("--superset", default="http://127.0.0.1:18088")
    print(json.dumps(run(parser.parse_args()), ensure_ascii=False, indent=2))
