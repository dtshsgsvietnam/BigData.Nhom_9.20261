"""PB-007: deterministic raw parser, event/envelope/output validation.

All timestamps are UTC hour boundaries. Filename time is the END of the hour.
Rejected/off-scope lines are counted separately; raw source files stay intact.
"""

from collections import defaultdict
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = json.loads((ROOT / "config/data-contract.json").read_text(encoding="utf-8"))
SCOPE = json.loads((ROOT / CONTRACT["scope_file"]).read_text(encoding="utf-8"))
EVENT_VERSION = CONTRACT["event_version"]
ENVELOPE_VERSION = CONTRACT["envelope_version"]
OUTPUT_VERSION = CONTRACT["output_version"]
MAX_INT = 2**63 - 1


def require(condition, message):
    if not condition:
        raise ValueError(message)


def identifier(value):
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value)
            and value not in (".", ".."), "Invalid identity")
    return value


def utc(value):
    require(isinstance(value, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:00:00Z", value), "Expected UTC hour")
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def format_utc(value):
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def interval(filename):
    match = re.fullmatch(r"pageviews-(\d{8})-(\d{2})0000(?:\.gz)?", filename)
    require(match is not None, "Invalid hourly source filename")
    end = datetime.strptime("".join(match.groups()), "%Y%m%d%H").replace(tzinfo=timezone.utc)
    return format_utc(end - timedelta(hours=1)), format_utc(end)


def event_id(filename, checksum, line_number):
    interval(filename)
    require(isinstance(checksum, str) and re.fullmatch(r"[0-9a-f]{64}", checksum) is not None, "Invalid source checksum")
    require(type(line_number) is int and line_number > 0, "Invalid physical line number")
    payload = json.dumps([filename, checksum, line_number], ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class RejectedLine(ValueError):
    pass


def parse_line(raw, filename, checksum, line_number):
    try:
        text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
    except UnicodeDecodeError as error:
        raise RejectedLine("invalid_utf8") from error
    parts = text.rstrip("\r\n").split(" ")
    if len(parts) != 4 or any(not p for p in parts):
        raise RejectedLine("field_count_or_separator")
    raw_project, title, views, size = parts
    if title == "-" or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in title):
        raise RejectedLine("invalid_title")
    if not all(len(n) <= 19 and re.fullmatch(r"[0-9]+", n) and int(n) <= MAX_INT for n in (views, size)):
        raise RejectedLine("invalid_nonnegative_int64")
    policy = SCOPE["project_access"].get(raw_project)
    if policy is None:
        return None
    start, end = interval(filename)
    return {"schema_version": EVENT_VERSION, "event_id": event_id(filename, checksum, line_number),
            "event_time": start, "event_end_time": end, "project": policy["project"],
            "raw_project": raw_project, "access": policy["access"], "page_title": title,
            "views": int(views), "content_size": int(size),
            "source": {"filename": filename, "sha256": checksum, "line_number": line_number}}


def validate_event(event):
    fields = {"schema_version", "event_id", "event_time", "event_end_time", "project", "raw_project",
              "access", "page_title", "views", "content_size", "source"}
    require(isinstance(event, dict) and set(event) == fields and event["schema_version"] == EVENT_VERSION, "Unknown/malformed event schema")
    source = event["source"]
    require(isinstance(source, dict) and set(source) == {"filename", "sha256", "line_number"}, "Invalid event source")
    require(event["event_id"] == event_id(source["filename"], source["sha256"], source["line_number"]), "Event identity mismatch")
    require((event["event_time"], event["event_end_time"]) == interval(source["filename"]), "Event interval differs from source filename")
    require(SCOPE["project_access"].get(event["raw_project"]) == {"project": event["project"], "access": event["access"]}, "Project/access mismatch")
    require(isinstance(event["page_title"], str) and event["page_title"] and event["page_title"] != "-"
            and not any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in event["page_title"]), "Invalid title")
    require(all(type(event[k]) is int and 0 <= event[k] <= MAX_INT for k in ("views", "content_size")), "Invalid numeric field")
    return event


def envelope(event, snapshot_id, run_id, branch, producer_sent_at_utc_ns=None):
    value = {"envelope_version": ENVELOPE_VERSION, "snapshot_id": snapshot_id, "run_id": run_id,
             "branch": branch, "producer_sent_at_utc_ns": producer_sent_at_utc_ns, "event": event}
    return validate_envelope(value)


def validate_envelope(value):
    require(isinstance(value, dict) and set(value) == {"envelope_version", "snapshot_id", "run_id", "branch", "producer_sent_at_utc_ns", "event"}
            and value["envelope_version"] == ENVELOPE_VERSION, "Unknown/malformed envelope version")
    identifier(value["snapshot_id"])
    identifier(value["run_id"])
    require(value["branch"] in ("history", "replay"), "Invalid envelope branch")
    sent = value["producer_sent_at_utc_ns"]
    require(sent is None or type(sent) is int and 0 <= sent <= MAX_INT, "Invalid producer timestamp")
    validate_event(value["event"])
    return value


def kafka_key(event):
    validate_event(event)
    return json.dumps([event["project"], event["page_title"]], ensure_ascii=False, separators=(",", ":"))


def snapshot_records(manifest, fixture_dir, run_id):
    identifier(manifest["snapshot_id"])
    identifier(run_id)
    require(manifest["files"], "Empty snapshot")
    records, rejected, excluded, seen_files, seen_keys = [], [], [], set(), set()
    for item in manifest["files"]:
        name = item["name"]
        start, end = interval(name)
        require(name not in seen_files, "Duplicate manifest file")
        seen_files.add(name)
        require(item.get("event_time", start) == start and item.get("event_end_time", end) == end,
                "Manifest interval disagrees with filename")
        path = Path(fixture_dir) / name
        checksum = hashlib.sha256(path.read_bytes()).hexdigest()
        require(checksum == item["sha256"], f"Raw checksum mismatch: {name}")
        opener = gzip.open if name.endswith(".gz") else open
        with opener(path, "rb") as stream:
            for number, raw in enumerate(stream, 1):
                ref = {"filename": name, "line_number": number}
                try:
                    event = parse_line(raw, name, checksum, number)
                    if event is None:
                        excluded.append({**ref, "reason": "out_of_scope_project_access"})
                        continue
                    key = (event["event_time"], event["raw_project"], event["page_title"])
                    if key in seen_keys:
                        raise RejectedLine("duplicate_domain_title_hour")
                    seen_keys.add(key)
                    validate_event(event)
                    records.append({**event, "snapshot_id": manifest["snapshot_id"], "run_id": run_id})
                except RejectedLine as error:
                    rejected.append({**ref, "reason": str(error)})
    return {"records": records, "rejected": rejected, "excluded": excluded}


def validate_record(record):
    require(set(record) == {"schema_version", "event_id", "event_time", "event_end_time", "project", "raw_project", "access", "page_title", "views", "content_size", "source", "snapshot_id", "run_id", "branch"}, "Invalid output record")
    envelope({k: v for k, v in record.items() if k not in ("snapshot_id", "run_id", "branch")},
             record["snapshot_id"], record["run_id"], record["branch"])


def hourly_output(records, branch):
    require(branch in ("history", "replay"), "Invalid output branch")
    groups = defaultdict(list)
    for record in records:
        event = {k: v for k, v in record.items() if k not in ("snapshot_id", "run_id", "branch")}
        validate_event(event)
        groups[(record["snapshot_id"], record["run_id"], record["event_time"], record["project"])].append(record)
    result = []
    for (snapshot_id, run_id, timestamp, project), members in sorted(groups.items()):
        require(len({r["event_id"] for r in members}) == len(members), "Duplicate source event in aggregate")
        result.append({"schema_version": OUTPUT_VERSION, "metric": "hourly_project_views",
                       "snapshot_id": snapshot_id, "run_id": run_id, "branch": branch,
                       "event_time": timestamp, "event_end_time": members[0]["event_end_time"],
                       "project": project, "access": "all", "views": sum(r["views"] for r in members),
                       "source_event_count": len(members), "status": "finalized"})
    for value in result:
        validate_hourly(value)
    return result


def validate_hourly(value):
    require(set(value) == {"schema_version", "metric", "snapshot_id", "run_id", "branch", "event_time",
            "event_end_time", "project", "access", "views", "source_event_count", "status"}, "Invalid hourly output schema")
    require(value["schema_version"] == OUTPUT_VERSION and value["metric"] == "hourly_project_views", "Unknown hourly version/metric")
    identifier(value["snapshot_id"])
    identifier(value["run_id"])
    require(value["branch"] in ("history", "replay") and value["project"] in ("en", "vi"), "Invalid output dimensions")
    require(utc(value["event_end_time"]) - utc(value["event_time"]) == timedelta(hours=1), "Invalid output window")
    require(value["access"] == "all" and value["status"] == "finalized", "Output must be finalized all-access")
    require(type(value["views"]) is int and 0 <= value["views"] <= MAX_INT and type(value["source_event_count"]) is int
            and value["source_event_count"] > 0, "Invalid output counts")
    return value


def validate_scope(scope=SCOPE):
    start, analysis, end = (utc(scope[k]) for k in ("history_start_utc", "analysis_start_utc", "analysis_end_utc_exclusive"))
    require(start < analysis < end, "Invalid half-open UTC ranges")
    require((analysis - start).total_seconds() >= scope["attention_history_hours"] * 3600, "Insufficient attention history")
    require(scope["attention_history_hours"] == 168 and scope["missing_hour_policy"] == "unknown-not-zero", "Invalid history policy")
    require(scope["filename_timestamp"] == "interval-end-exclusive", "Wrong filename time convention")
    require(scope["project_access"] == {"en": {"project": "en", "access": "desktop"},
            "en.m": {"project": "en", "access": "mobile-web"}, "vi": {"project": "vi", "access": "desktop"},
            "vi.m": {"project": "vi", "access": "mobile-web"}}, "Project/access policy differs from v1")
    return {"status": "PASS", "history_hours": int((analysis-start).total_seconds()/3600),
            "analysis_hours": int((end-analysis).total_seconds()/3600), "expected_source_files": int((end-start).total_seconds()/3600),
            "first_source_file": "pageviews-" + (start+timedelta(hours=1)).strftime("%Y%m%d-%H0000") + ".gz",
            "last_source_file": "pageviews-" + end.strftime("%Y%m%d-%H0000") + ".gz"}


def attention_history_status(timestamp, complete_hour_starts):
    target = utc(timestamp)
    required = {format_utc(target-timedelta(hours=h)) for h in range(1, SCOPE["attention_history_hours"]+1)}
    complete = set(complete_hour_starts)
    for hour in complete:
        utc(hour)
    missing = sorted(required-complete)
    return {"ready": not missing, "required_hours": len(required), "missing_hours": missing}
