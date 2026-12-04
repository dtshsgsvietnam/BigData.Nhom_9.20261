"""PB-004/PB-101/PB-007 fixture, time boundary and shared contract verification."""

import argparse
from collections import Counter
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from processing.contracts import (CONTRACT, SCOPE, envelope, hourly_output, kafka_key,
                                  snapshot_records, validate_envelope, validate_scope)
from storage.layout import read_json, require, sha256, write_json
from scripts.survey_pageviews import verify_excerpt


def verify(workspace):
    workspace = Path(workspace)
    architecture = read_json(ROOT / "config/architecture.json")
    fixture = ROOT / architecture["fixture_dir"]
    manifest = read_json(fixture / "manifest.json")
    expected = read_json(fixture / "expected.json")
    parsed = snapshot_records(manifest, fixture, workspace.name)
    records = parsed["records"]
    require(len(records) == expected["accepted_records"] and sum(r["views"] for r in records) == expected["total_views"], "Fixture SUM/count differs from manual expectation")
    by_project = Counter()
    for record in records:
        by_project[record["raw_project"]] += record["views"]
    require(dict(by_project) == expected["by_raw_project"], "Desktop/mobile view totals differ")
    for group in ("rejected", "excluded"):
        require(len(parsed[group]) == expected[group + "_records"], f"Wrong {group} count")
        actual = {item["name"]: [r["line_number"] for r in parsed[group] if r["filename"] == item["name"]] for item in manifest["files"]}
        require(actual == expected[group + "_lines"], f"Wrong {group} physical lines")
    events = [{k: v for k, v in r.items() if k not in ("run_id", "snapshot_id")} for r in records]
    history = [envelope(e, manifest["snapshot_id"], workspace.name, "history") for e in events]
    replay = [envelope(e, "another-snapshot", "another-run", "replay", 1) for e in events]
    require([v["event"]["event_id"] for v in history] == [v["event"]["event_id"] for v in replay], "Identity depends on run/snapshot/branch")
    for value in history + replay:
        require(validate_envelope(json.loads(json.dumps(value, ensure_ascii=False))) == value, "Envelope round-trip changed event")
    hourly = hourly_output(records, "history")
    simplified = [{k: row[k] for k in ("event_time", "project", "views")} for row in hourly]
    require(simplified == read_json(fixture / "expected-hourly.json"), "Hourly output differs from manual expectation")
    workspace.mkdir(parents=True, exist_ok=False)
    write_json(workspace / "events.json", events)
    write_json(workspace / "envelopes.json", {"history": history, "replay": replay})
    write_json(workspace / "hourly.json", hourly)
    write_json(workspace / "quarantine.json", {k: parsed[k] for k in ("rejected", "excluded")})
    result = {"status": "PASS", "scope": "synthetic contract fixture; live dump survey recorded separately",
              "contract_status": CONTRACT["status"], "scope_status": SCOPE["status"],
              "snapshot_id": manifest["snapshot_id"], "run_id": workspace.name,
              "accepted": len(records), "rejected": len(parsed["rejected"]), "excluded": len(parsed["excluded"]),
              "total_views": sum(r["views"] for r in records), "by_raw_project": dict(by_project),
              "hourly_rows": len(hourly), "utc_scope": validate_scope(), "sample_kafka_key": kafka_key(events[0]),
              "observed_excerpt": verify_excerpt(ROOT / "tests/fixtures/wikimedia-observed"),
              "config_sha256": {name: sha256(ROOT / name) for name in (
                  "config/data-scope.json", "config/data-contract.json", "config/schemas/pageviews-v1.schema.json")},
              "fixture_manifest_sha256": sha256(fixture / "manifest.json"),
              "reviews": {"DATA": "pending", "STREAM": "pending", "PLATFORM": "pending"}}
    write_json(workspace / "result.json", result)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(verify(args.workspace), ensure_ascii=False, indent=2))
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")
