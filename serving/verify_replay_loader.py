"""Verify fixture handoff, retry, and run isolation on an existing ClickHouse lab."""

import argparse
import json
from pathlib import Path

from serving.compare_hourly import compare
from serving.load_history import TABLES, ClickHouse, env_file, identity, load, require, stats
from serving.verify_history_loader import check_artifact, fixture_artifact


def check(client, workspace, run_id):
    run_id = identity(run_id)
    other_run = identity(run_id + "-second")
    workspace.mkdir(parents=True)
    history = fixture_artifact(client, workspace / "history", run_id)
    replay = fixture_artifact(client, workspace / "replay", run_id, "replay")
    other_replay = fixture_artifact(client, workspace / "replay-second", other_run, "replay")

    base = load(client, history)
    snapshot = base["snapshot_id"]
    replay_result = check_artifact(client, replay, "replay")
    repeat = load(client, other_replay, branch="replay")
    require(repeat["status"] == "PUBLISHED", "Use a fresh second replay run")
    for branch, result in (("history", base), ("replay", replay_result["publish"])):
        current = stats(client, TABLES[branch], snapshot, run_id)
        require(all(current[field] == result[field] for field in ("rows", "keys", "views", "hashes")),
                f"Publishing a second replay run altered the first {branch} partition")
    require(stats(client, TABLES["history"], snapshot, other_run)["rows"] == 0, "Replay leaked into history")

    comparison = compare(client, snapshot, run_id, other_run)
    require(comparison["status"] == "MATCH", "Fixture raw totals or keys differ")
    return {"status": "PASS", "source": "reports/pb007/hourly.json", "scope": "synthetic serving fixture",
            "history": base, "replay": replay_result, "second_replay": repeat, "comparison": comparison}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--endpoint", default="http://127.0.0.1:18123")
    parser.add_argument("--env-file", type=Path, default=Path("data/platform-lab/.env"))
    args = parser.parse_args()
    client = ClickHouse(args.endpoint, "wao_admin", env_file(args.env_file)["WAO_CLICKHOUSE_PASSWORD"])
    result = check(client, args.workspace, args.run_id)
    (args.workspace / "result.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
