"""Create a Superset dashboard with separate history and replay charts."""

import argparse
import hashlib
import json
from pathlib import Path

from dashboard.create_batch_chart import connect, register_chart
from serving.compare_hourly import compare
from serving.load_history import identity, require


def layout(charts):
    positions = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {"id": "GRID_ID", "type": "GRID", "parents": ["ROOT_ID"], "children": []},
    }
    for index in range(0, len(charts), 2):
        row = f"ROW-RUNS-{index}"
        positions["GRID_ID"]["children"].append(row)
        positions[row] = {"id": row, "type": "ROW", "parents": ["ROOT_ID", "GRID_ID"], "children": [],
                          "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for chart in charts[index:index + 2]:
            key = f"CHART-{chart['chart_id']}"
            positions[row]["children"].append(key)
            positions[key] = {"id": key, "type": "CHART", "parents": ["ROOT_ID", "GRID_ID", row], "children": [],
                              "meta": {"chartId": chart["chart_id"], "sliceName": chart["chart_title"],
                                       "width": 6, "height": 50}}
    return positions


def attach_dashboard(client, slug, title, charts):
    dashboard = client.upsert("dashboard", "slug", {
        "dashboard_title": title, "slug": slug, "published": True,
        "position_json": json.dumps(layout(charts)),
    })
    for chart in charts:
        path = f"/api/v1/chart/{chart['chart_id']}"
        current = client.call(path)["result"]
        dashboards = [item["id"] for item in current["dashboards"]]
        if dashboard not in dashboards:
            client.call(path, {"dashboards": [*dashboards, dashboard]}, method="PUT")
    registered = client.call(f"/api/v1/dashboard/{dashboard}/charts")["result"]
    require({entry["id"] for entry in registered} == {chart["chart_id"] for chart in charts},
            "Dashboard must contain exactly the selected charts")
    return {"dashboard_id": dashboard, "dashboard_url": f"{client.url}/superset/dashboard/{dashboard}/",
            "charts": charts}


def run(args):
    snapshot, history_run, replay_run = map(identity, (args.snapshot, args.history_run, args.replay_run))
    admin, client, database = connect(args, ("history", "replay"))
    comparison = compare(admin, snapshot, history_run, replay_run)
    charts = [register_chart(admin, client, database, snapshot, run_id, branch)
              for branch, run_id in (("history", history_run), ("replay", replay_run))]
    key = hashlib.sha256(json.dumps([snapshot, history_run, replay_run]).encode()).hexdigest()[:20]
    title = f"History and replay · {snapshot} · {history_run} / {replay_run}"
    return {**attach_dashboard(client, f"wao-runs-{key}", title, charts), "comparison_status": comparison["status"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--history-run", required=True)
    parser.add_argument("--replay-run", required=True)
    parser.add_argument("--env-file", type=Path, default=Path("data/platform-lab/.env"))
    parser.add_argument("--clickhouse", default="http://127.0.0.1:18123")
    parser.add_argument("--superset", default="http://127.0.0.1:18088")
    print(json.dumps(run(parser.parse_args()), ensure_ascii=False, indent=2))
