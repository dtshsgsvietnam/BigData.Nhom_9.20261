"""Extract observed replay throughput and fault/recovery endpoints from saved logs."""

import argparse
import json
from pathlib import Path


def log_events(path, tag):
    prefix = tag + " "
    return [json.loads(line[len(prefix):]) for line in path.read_text(encoding="utf-8-sig").splitlines()
            if line.startswith(prefix)]


def summarize(root):
    receipt = json.loads((root / "producer.json").read_bytes())
    first, resumed = root / "stream.log", root / "drain.log"
    initial = log_events(first, "WAO_QUERY_START")
    restarted = log_events(resumed, "WAO_QUERY_START")
    faults = log_events(first, "WAO_INJECT_FAILURE")
    commits = log_events(first, "WAO_PROGRESS")
    progress = log_events(resumed, "WAO_PROGRESS")
    finals = log_events(resumed, "WAO_FINALIZED")
    if len(finals) != 1:
        raise ValueError("Expected one finalized replay, with timestamps")
    final = finals[0]
    if (final["snapshot_id"], final["run_id"], final["topic"]) != (receipt["snapshot_id"], receipt["run_id"], receipt["topic"]):
        raise ValueError("Producer receipt and drain logs refer to different runs")
    recovery = None
    if faults:
        fault = faults[0]
        if len(initial) != 1 or len(restarted) != 1 or initial[0]["id"] != restarted[0]["id"]:
            raise ValueError("Expected a stable query ID across restart from checkpoint")
        observed = next((event for event in progress if event["numInputRows"] > 0 and "observed_utc_ns" in event), None)
        recovery = {
            "fault_utc_ns": fault["utc_ns"], "restart_query_utc_ns": restarted[0]["utc_ns"],
            "first_observed_commit_utc_ns": observed["observed_utc_ns"] if observed else None,
            "fault_batch": fault["batch_id"], "first_observed_committed_batch": observed["batchId"] if observed else None,
            "last_observed_commit_before_fault": max((event["batchId"] for event in commits), default=None),
            "seconds_to_first_observed_commit": (observed["observed_utc_ns"] - fault["utc_ns"]) / 1e9 if observed else None,
            "seconds_to_finalization": (final["observed_utc_ns"] - fault["utc_ns"]) / 1e9,
            "checkpoint_query_id": restarted[0]["id"], "committed_end_offsets": final["end_offsets"],
        }
    batches = log_events(first, "WAO_BATCH") + log_events(resumed, "WAO_BATCH")
    queue = [batch["max_group_p95_queue_age_ms"] for batch in batches if batch["max_group_p95_queue_age_ms"] is not None]
    return {"snapshot_id": final["snapshot_id"], "run_id": final["run_id"], "topic": final["topic"],
            "finalized_utc_ns": final["observed_utc_ns"], "source_events": final["source_event_count"],
            "views": final["views"], "rows": final["rows"], "duplicate_output_keys": final["duplicate_output_keys"],
            "missing_expected_windows": final["missing_expected_windows"], "recovery": recovery,
            "worst_batch_group_p95_send_to_batch_start_ms": max(queue, default=None),
            "rate": json.loads((root / "rate.json").read_bytes())}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workspace", type=Path)
    print(json.dumps(summarize(parser.parse_args().workspace), indent=2))
