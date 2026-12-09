"""Build history-only Superset views for one published snapshot, run and UTC range."""

import argparse
from datetime import datetime
from decimal import Decimal
import hashlib
import json
from pathlib import Path

from dashboard.create_batch_chart import connect, register_chart
from dashboard.create_run_dashboard import attach_dashboard
from serving.load_attention import METRIC_VERSION as ATTENTION_VERSION, TABLE as ATTENTION_TABLE
from serving.load_history import METRIC, TABLE, VERSION, identity, require
from serving.load_history_pages import DAILY_TOP, PAGES, TOP, TABLE as PAGE_TABLE, VERSIONS

NUMBERS = {"views", "desktop_views", "mobile_views", "rank", "share_pct", "score", "baseline_mean", "hours_with_rows"}
HOUR = "formatDateTime(event_time, '%Y-%m-%d %H:%i', 'UTC') AS hour_utc"


def register_table(admin, client, database, title, query, columns, order, limit):
    ordering = ", ".join(column + (" ASC" if asc else " DESC") for column, asc in order)
    expected = [json.loads(row) for row in
                admin(f"SELECT * FROM ({query}) ORDER BY {ordering} LIMIT {limit} FORMAT JSONEachRow").splitlines()]
    require(expected, f"Published data is missing for {title}")
    dataset = client.upsert("dataset", "table_name", {
        "database": database, "schema": "wao", "table_name": title, "sql": query,
    })
    context = {"datasource": {"id": dataset, "type": "table"},
               "queries": [{"columns": columns, "metrics": [], "filters": [], "orderby": order,
                            "row_limit": limit}], "result_format": "json", "result_type": "full"}
    chart = client.upsert("chart", "slice_name", {
        "slice_name": title, "viz_type": "table", "datasource_id": dataset, "datasource_type": "table",
        "params": json.dumps({"viz_type": "table", "datasource": f"{dataset}__table", "query_mode": "raw",
                              "all_columns": columns, "time_range": "No filter", "row_limit": limit,
                              "order_by_cols": [json.dumps(item) for item in order], "show_search": True}),
        "query_context": json.dumps(context),
    })
    observed = client.call("/api/v1/chart/data", context)["result"][0]["data"]

    def normalized(rows):
        return [
            tuple(Decimal(str(row[key])) if key in NUMBERS and row[key] is not None else row[key] for key in columns)
            for row in rows
        ]

    require(normalized(observed) == normalized(expected), f"Superset and ClickHouse returned different rows for {title}")
    return {"chart_id": chart, "chart_title": title, "row_count": len(observed), "sample": observed[:4],
            "limit": limit, "sql": query, "chart_data_check": "PASS"}


def run(args):
    snapshot, run_id = identity(args.snapshot), identity(args.run_id)
    start_utc, end_utc = (datetime.strptime(value, "%Y-%m-%dT%H:00:00Z")
                          for value in (args.start, args.end))
    require(start_utc < end_utc and 1 <= args.top_n <= 100, "Invalid UTC range or TopN")
    start, end = start_utc.isoformat(sep=" "), end_utc.isoformat(sep=" ")
    hours = int((end_utc - start_utc).total_seconds() // 3600)
    scope = (f"snapshot_id = '{snapshot}' AND run_id = '{run_id}' AND branch = 'history' "
             f"AND event_time >= toDateTime('{start}', 'UTC') AND event_time < toDateTime('{end}', 'UTC')")
    hourly = (f"FROM {TABLE} WHERE {scope} AND schema_version = '{VERSION}' AND metric = '{METRIC}' "
              "AND status = 'finalized' AND access = 'all'")
    page_data = f"FROM {PAGE_TABLE} WHERE {scope} AND status = 'finalized' AND access = 'all'"
    top = f"{page_data} AND metric = '{TOP}' AND schema_version = '{VERSIONS[TOP]}' AND rank <= {args.top_n}"
    extra_tables = (PAGE_TABLE, ATTENTION_TABLE) if args.include_attention else (PAGE_TABLE,)
    admin, client, database = connect(args, ("history",), extra_tables=extra_tables)
    page = args.page
    if not page:
        result = admin(f"""SELECT page_title {top} AND project = '{args.project}'
            ORDER BY event_time, rank LIMIT 1 FORMAT JSONEachRow""").splitlines()
        require(result, "No ranked page for the selected project and range")
        page = json.loads(result[0])["page_title"]
    page_literal = f"unhex('{page.encode('utf-8').hex()}')"
    key_parts = ["history-views-v1", snapshot, run_id, start, end, args.project, page, args.top_n, args.include_attention]
    key = hashlib.sha256(json.dumps(key_parts).encode()).hexdigest()[:16]
    label = f"{snapshot[:70]} · {run_id[:70]}"
    # The two project rows per hour must fit across the entire dashboard window.
    overview_limit = min(10000, max(2000, hours * 2))
    ranked_limit = min(10000, max(2000, hours * 2 * args.top_n))
    overview = (f"SELECT {HOUR}, project, views {hourly}",
                ["hour_utc", "project", "views"], [("hour_utc", True), ("project", True)], overview_limit)
    top_pages = (f"SELECT {HOUR}, project, rank, page_title, views {top}",
                 ["hour_utc", "project", "rank", "page_title", "views"],
                 [("hour_utc", True), ("project", True), ("rank", True)], ranked_limit)
    page_detail = (f"""SELECT {HOUR}, project, page_title, views, desktop_views, mobile_views {page_data}
        AND metric = '{PAGES}' AND schema_version = '{VERSIONS[PAGES]}'
        AND project = '{args.project}' AND page_title = {page_literal}""",
        ["hour_utc", "project", "page_title", "views", "desktop_views", "mobile_views"], [("hour_utc", True)], 2000)
    language = (f"""SELECT project, total AS views,
        round(100.0 * total / nullIf(sum(total) OVER (), 0), 2) AS share_pct
        FROM (SELECT project, sum(views) AS total {hourly} GROUP BY project)""",
        ["project", "views", "share_pct"], [("project", True)], 10)
    definitions = {"Hourly overview (UTC)": overview, f"Hourly Top {args.top_n}": top_pages,
                   f"Page detail ({args.project})": page_detail, "Language share": language}
    # Expose measured coverage alongside traffic, including partial days at the range edges.
    for label_name, day_sql, column in (("Daily traffic (UTC)", "toDate(event_time, 'UTC')", "day_utc"),
                                       ("Weekly traffic (UTC)", "toMonday(toDate(event_time, 'UTC'))", "week_utc")):
        bucket = f"toString({day_sql})"
        definitions[label_name] = (
            f"SELECT {bucket} AS {column}, project, sum(views) AS views, count() AS hours_with_rows "
            f"{hourly} GROUP BY {column}, project",
            [column, "project", "views", "hours_with_rows"], [(column, True), ("project", True)], 2000,
        )
    daily = (f"FROM {PAGE_TABLE} WHERE snapshot_id = '{snapshot}' AND run_id = '{run_id}' "
             f"AND branch = 'history' AND metric = '{DAILY_TOP}' AND status = 'finalized' "
             f"AND event_time >= toDateTime('{start}', 'UTC') AND event_end_time <= toDateTime('{end}', 'UTC') "
             f"AND rank <= {args.top_n}")
    if int(admin(f"SELECT count() {daily}")):
        definitions[f"Daily Top {args.top_n} (UTC)"] = (
            f"SELECT toString(toDate(event_time, 'UTC')) AS day_utc, project, rank, page_title, views {daily}",
            ["day_utc", "project", "rank", "page_title", "views"],
            [("day_utc", True), ("project", True), ("rank", True)], 2000,
        )
    if args.include_attention:
        definitions["Attention ranked by score"] = (
            f"""SELECT {HOUR}, project, page_title, views, baseline_mean, score, is_burst
                FROM {ATTENTION_TABLE} WHERE {scope} AND metric_version = '{ATTENTION_VERSION}'
                    AND baseline_status = 'ready'""",
            ["hour_utc", "project", "page_title", "views", "baseline_mean", "score", "is_burst"],
            [("score", False), ("views", False), ("page_title", True), ("hour_utc", True), ("project", True)], 20)
    charts = [register_chart(admin, client, database, snapshot, run_id, "history", window=(args.start, args.end))]
    charts.extend(register_table(admin, client, database, f"{name} · {label} · {key}", *definition)
                  for name, definition in definitions.items())
    dashboard = attach_dashboard(client, f"wao-history-{key}",
                                 f"History · {label} · {args.start} to {args.end}", charts)
    return {**dashboard, "snapshot_id": snapshot, "run_id": run_id, "branch": "history",
            "range_utc": [args.start, args.end], "page_detail": {"project": args.project, "title": page}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--start", required=True, help="Inclusive UTC hour, YYYY-MM-DDTHH:00:00Z")
    parser.add_argument("--end", required=True, help="Exclusive UTC hour, YYYY-MM-DDTHH:00:00Z")
    parser.add_argument("--project", choices=("en", "vi"), default="en")
    parser.add_argument("--page", help="Page title token; default is the first ranked page for the selected project")
    parser.add_argument("--top-n", type=int, default=20)
    parser.add_argument("--include-attention", action="store_true")
    parser.add_argument("--env-file", type=Path, default=Path("data/platform-lab/.env"))
    parser.add_argument("--clickhouse", default="http://127.0.0.1:18123")
    parser.add_argument("--superset", default="http://127.0.0.1:18088")
    print(json.dumps(run(parser.parse_args()), ensure_ascii=False, indent=2))
