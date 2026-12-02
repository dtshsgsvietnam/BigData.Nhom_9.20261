"""PB-103: Shared deterministic parser and normalization API for Batch (DATA) and Replay/Streaming (STREAM).

Wraps processing.contracts (PB-007) without duplicating contract semantics:
- Preserves 1-based physical line numbers and source SHA-256 before and after filtering.
- Separates accepted events, excluded (off-scope valid project codes), and rejected (malformed/duplicate).
- Supports streaming file iteration and partition-level parsing for Spark mapPartitions and Kafka replay.
"""

import argparse
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from processing.contracts import (
    CONTRACT,
    ENVELOPE_VERSION,
    EVENT_VERSION,
    OUTPUT_VERSION,
    SCOPE,
    RejectedLine,
    envelope,
    event_id,
    interval,
    kafka_key,
    parse_line,
    validate_envelope,
    validate_event,
)
from scripts.survey_pageviews import verify_excerpt
from storage.layout import read_json, require, write_json

PARSER_VERSION = "shared-parser-v1"


def parse_raw_line(raw, filename, checksum, line_number):
    """Parse one physical line into a tagged status tuple: ('accepted'|'excluded'|'rejected', payload)."""
    try:
        event = parse_line(raw, filename, checksum, line_number)
    except RejectedLine as error:
        return "rejected", {"filename": filename, "line_number": line_number, "reason": str(error)}
    if event is None:
        return "excluded", {"filename": filename, "line_number": line_number, "reason": "out_of_scope_project_access"}
    validate_event(event)
    return "accepted", event


def parse_partition_lines(numbered_lines, filename, checksum, snapshot_id=None, run_id=None,
                          branch=None, deduplicate=True):
    """Parse an iterator of (1-based line_number, raw_bytes_or_str) for Spark/STREAM partitions."""
    interval(filename)
    seen_keys = set()
    for line_number, raw in numbered_lines:
        status, payload = parse_raw_line(raw, filename, checksum, line_number)
        if status == "accepted":
            if deduplicate:
                bkey = (payload["event_time"], payload["raw_project"], payload["page_title"])
                if bkey in seen_keys:
                    yield "rejected", {"filename": filename, "line_number": line_number, "reason": "duplicate_domain_title_hour"}
                    continue
                seen_keys.add(bkey)
            if snapshot_id is not None:
                payload = {**payload, "snapshot_id": snapshot_id}
            if run_id is not None:
                payload = {**payload, "run_id": run_id}
            if branch is not None:
                payload = {**payload, "branch": branch}
        yield status, payload


def file_sha256(path):
    hasher = hashlib.sha256()
    with Path(path).open("rb") as stream:
        while True:
            chunk = stream.read(1024 * 256)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def iter_parsed_file(path, filename=None, expected_sha256=None, snapshot_id=None,
                     run_id=None, branch=None, deduplicate=True, stats_out=None):
    """Stream-parse a single raw .gz or plain hourly file with O(1) line I/O and provenance checks."""
    path = Path(path)
    name = filename or path.name
    start, end = interval(name)
    checksum = file_sha256(path)
    if expected_sha256 is not None:
        require(checksum == expected_sha256, f"Raw checksum mismatch: {name}")

    counts = Counter()
    rejected_reasons = Counter()
    views_by_raw_project = Counter()
    records_by_raw_project = Counter()

    opener = gzip.open if name.endswith(".gz") else open
    with opener(path, "rb") as stream:
        numbered = enumerate(stream, 1)
        for status, payload in parse_partition_lines(
            numbered, name, checksum, snapshot_id=snapshot_id, run_id=run_id,
            branch=branch, deduplicate=deduplicate
        ):
            counts["total_lines"] += 1
            counts[status] += 1
            if status == "accepted":
                rp = payload["raw_project"]
                views_by_raw_project[rp] += payload["views"]
                records_by_raw_project[rp] += 1
            elif status == "rejected":
                rejected_reasons[payload["reason"]] += 1
            yield status, payload

    if stats_out is not None:
        stats_out.update({
            "filename": name,
            "sha256": checksum,
            "size_bytes": path.stat().st_size,
            "event_time": start,
            "event_end_time": end,
            "total_lines": counts["total_lines"],
            "accepted": counts["accepted"],
            "rejected": counts["rejected"],
            "excluded": counts["excluded"],
            "rejected_by_reason": dict(sorted(rejected_reasons.items())),
            "records_by_raw_project": {k: records_by_raw_project[k] for k in SCOPE["project_access"]},
            "views_by_raw_project": {k: views_by_raw_project[k] for k in SCOPE["project_access"]},
            "total_views": sum(views_by_raw_project.values()),
        })


def parse_snapshot(manifest, input_dir, run_id, branch="history"):
    """Parse all files in a raw snapshot manifest with cross-file duplicate detection and provenance stats."""
    input_dir = Path(input_dir)
    snapshot_id = manifest["snapshot_id"]
    require(manifest.get("files"), "Empty snapshot manifest")
    records, rejected, excluded, file_reports = [], [], [], []
    seen_files = set()
    seen_global_keys = set()

    for item in manifest["files"]:
        name = item["name"]
        start, end = interval(name)
        require(name not in seen_files, f"Duplicate file in manifest: {name}")
        seen_files.add(name)
        require(item.get("event_time", start) == start and item.get("event_end_time", end) == end,
                f"Manifest interval disagrees with filename: {name}")
        fstats = {}
        file_path = input_dir / name
        cross_file_dups = []
        for status, payload in iter_parsed_file(
            file_path,
            filename=name,
            expected_sha256=item["sha256"],
            snapshot_id=snapshot_id,
            run_id=run_id,
            branch=branch,
            deduplicate=False,
            stats_out=fstats,
        ):
            if status == "accepted":
                bkey = (payload["event_time"], payload["raw_project"], payload["page_title"])
                if bkey in seen_global_keys:
                    rejected.append({
                        "filename": name,
                        "line_number": payload["source"]["line_number"],
                        "reason": "duplicate_domain_title_hour",
                    })
                    cross_file_dups.append(payload)
                    continue
                seen_global_keys.add(bkey)
                records.append(payload)
            elif status == "rejected":
                rejected.append(payload)
            else:
                excluded.append(payload)
        for dup in cross_file_dups:
            fstats["accepted"] -= 1
            fstats["rejected"] += 1
            fstats["rejected_by_reason"]["duplicate_domain_title_hour"] = (
                fstats["rejected_by_reason"].get("duplicate_domain_title_hour", 0) + 1
            )
            fstats["records_by_raw_project"][dup["raw_project"]] -= 1
            fstats["views_by_raw_project"][dup["raw_project"]] -= dup["views"]
            fstats["total_views"] -= dup["views"]
        file_reports.append(fstats)

    by_raw_project = Counter()
    for rec in records:
        by_raw_project[rec["raw_project"]] += rec["views"]

    return {
        "parser_version": PARSER_VERSION,
        "schema_version": EVENT_VERSION,
        "snapshot_id": snapshot_id,
        "run_id": run_id,
        "branch": branch,
        "records": records,
        "rejected": rejected,
        "excluded": excluded,
        "file_reports": file_reports,
        "summary": {
            "files_parsed": len(file_reports),
            "total_raw_lines": sum(f["total_lines"] for f in file_reports),
            "accepted_records": len(records),
            "rejected_records": len(rejected),
            "excluded_records": len(excluded),
            "total_views": sum(rec["views"] for rec in records),
            "by_raw_project": {k: by_raw_project[k] for k in SCOPE["project_access"]},
        },
    }


def validate_all_fixtures():
    """Validate both synthetic contract fixture (PB-007) and observed Wikimedia excerpt (PB-101)."""
    synth_dir = ROOT / "tests/fixtures/pageviews-v1"
    manifest = read_json(synth_dir / "manifest.json")
    expected = read_json(synth_dir / "expected.json")
    parsed = parse_snapshot(manifest, synth_dir, run_id="pb103-fixture-check", branch="history")
    summary = parsed["summary"]
    require(summary["accepted_records"] == expected["accepted_records"], "Synthetic accepted count mismatch")
    require(summary["rejected_records"] == expected["rejected_records"], "Synthetic rejected count mismatch")
    require(summary["excluded_records"] == expected["excluded_records"], "Synthetic excluded count mismatch")
    require(summary["total_views"] == expected["total_views"], "Synthetic total_views mismatch")
    require(summary["by_raw_project"] == expected["by_raw_project"], "Synthetic by_raw_project mismatch")

    # Verify STREAM envelope & Kafka key interoperability on parsed events.
    sample_event = {k: v for k, v in parsed["records"][0].items() if k not in ("snapshot_id", "run_id", "branch")}
    sample_env = envelope(sample_event, manifest["snapshot_id"], "pb103-stream-check", "replay", 123456789)
    validate_envelope(sample_env)
    sample_key = kafka_key(sample_event)

    observed = verify_excerpt(ROOT / "tests/fixtures/wikimedia-observed")
    return {
        "status": "PASS",
        "parser_version": PARSER_VERSION,
        "event_version": EVENT_VERSION,
        "envelope_version": ENVELOPE_VERSION,
        "output_version": OUTPUT_VERSION,
        "contract_status": CONTRACT["status"],
        "synthetic_fixture": summary,
        "observed_excerpt": observed,
        "stream_handoff_check": {
            "sample_kafka_key": sample_key,
            "sample_event_id": sample_event["event_id"],
            "envelope_validated": True,
        },
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--validate-fixtures", action="store_true", help="Validate synthetic and observed fixtures")
    mode.add_argument("--manifest", type=Path, help="Path to raw snapshot manifest.json")
    parser.add_argument("--input-dir", type=Path, default=None, help="Directory containing raw snapshot files")
    parser.add_argument("--run-id", default="parse-run-001")
    parser.add_argument("--branch", choices=("history", "replay"), default="history")
    parser.add_argument("--out", type=Path, default=None, help="Optional JSON summary output path")
    args = parser.parse_args(argv)
    try:
        if args.validate_fixtures:
            result = validate_all_fixtures()
        else:
            manifest = read_json(args.manifest)
            input_dir = args.input_dir or args.manifest.parent
            parsed = parse_snapshot(manifest, input_dir, run_id=args.run_id, branch=args.branch)
            result = {
                "status": "PASS",
                "parser_version": parsed["parser_version"],
                "schema_version": parsed["schema_version"],
                "snapshot_id": parsed["snapshot_id"],
                "run_id": parsed["run_id"],
                "branch": parsed["branch"],
                "summary": parsed["summary"],
                "file_reports": parsed["file_reports"],
            }
        if args.out is not None:
            write_json(args.out, result)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
