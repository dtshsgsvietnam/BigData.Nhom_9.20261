"""Compare two published hourly runs over the same snapshot."""

import argparse
import json
from pathlib import Path

from serving.load_history import TABLES, ClickHouse, env_file, identity, require, stats

QUERY = Path(__file__).with_name("sql") / "compare_hourly.sql"


def compare(client, snapshot, history_run, replay_run):
    snapshot, history_run, replay_run = map(identity, (snapshot, history_run, replay_run))
    history = stats(client, TABLES["history"], snapshot, history_run)
    replay = stats(client, TABLES["replay"], snapshot, replay_run)
    require(history["rows"] > 0 and replay["rows"] > 0, "Both runs must be published before comparison")
    params = {"snapshot": snapshot, "history_run": history_run, "replay_run": replay_run}
    query = QUERY.read_text(encoding="utf-8").strip().rstrip(";") + " FORMAT JSONEachRow"
    differences = [json.loads(line) for line in client(query, params=params).splitlines()]
    return {**params, "status": "DIFFERENT" if differences else "MATCH",
            "history": history, "replay": replay, "differences": differences}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--history-run", required=True)
    parser.add_argument("--replay-run", required=True)
    parser.add_argument("--endpoint", default="http://127.0.0.1:18123")
    parser.add_argument("--env-file", type=Path, default=Path("data/platform-lab/.env"))
    args = parser.parse_args()
    client = ClickHouse(args.endpoint, "wao_admin", env_file(args.env_file)["WAO_CLICKHOUSE_PASSWORD"])
    result = compare(client, args.snapshot, args.history_run, args.replay_run)
    print(json.dumps(result, indent=2))
    raise SystemExit(0 if result["status"] == "MATCH" else 1)
