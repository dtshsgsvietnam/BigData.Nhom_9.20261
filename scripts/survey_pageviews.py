"""Survey a complete locally downloaded Wikimedia gzip; retain selected source lines.

The original compressed dump stays in data/. The excerpt is a derived sample,
not a complete hour. Network download is explicit and uses system TLS tools.
"""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from processing.contracts import SCOPE, interval, parse_line, validate_event
from storage.layout import read_json, require, sha256, write_json


def survey(source, out):
    source, out = Path(source), Path(out)
    require(source.name == SCOPE["sample_source_url"].rsplit("/", 1)[-1], "Source filename differs from configured survey URL")
    start, end = interval(source.name)
    counts, views, widths = Counter(), Counter(), Counter()
    selected = defaultdict(list)
    total_lines, malformed = 0, 0
    with gzip.open(source, "rb") as stream:
        for number, raw in enumerate(stream, 1):
            total_lines += 1
            parts = raw.decode("utf-8").rstrip("\r\n").split(" ")
            widths[len(parts)] += 1
            if len(parts) != 4 or not parts[2].isdigit() or not parts[3].isdigit():
                malformed += 1
                continue
            code = parts[0]
            if code in SCOPE["project_access"]:
                counts[code] += 1
                views[code] += int(parts[2])
                if len(selected[code]) < 3 and parts[1] != "-":
                    selected[code].append({"source_line_number": number, "line": raw.decode("utf-8").rstrip("\r\n")})
    # Successful EOF validates the gzip trailer CRC; no partial file accepted.
    require(total_lines > 0 and counts["en"] and counts["vi"], "No en/vi records in source")
    out.mkdir(parents=True, exist_ok=False)
    rows = [item for code in SCOPE["project_access"] for item in selected[code]]
    with (out / "excerpt.txt").open("w", encoding="utf-8", newline="\n") as stream:
        stream.write("\n".join(row["line"] for row in rows) + "\n")
    # Independent manual arithmetic for this <=12-line excerpt, not a full-hour total.
    excerpt_total = sum(int(row["line"].split(" ")[2]) for row in rows)
    report = {"status": "PASS", "source_url": SCOPE["sample_source_url"], "source_filename": source.name,
              "retrieved_at_utc": datetime.now(timezone.utc).isoformat(),
              "compressed_bytes": source.stat().st_size, "source_sha256": sha256(source),
              "gzip_complete_crc_verified": True, "event_time": start, "event_end_time": end,
              "total_lines": total_lines, "field_counts": dict(widths), "malformed_lines": malformed,
              "selected_code_record_counts": {code: counts[code] for code in SCOPE["project_access"]},
              "selected_code_sum_views": {code: views[code] for code in SCOPE["project_access"]},
              "excerpt": rows, "excerpt_sha256": sha256(out / "excerpt.txt"), "excerpt_sum_views": excerpt_total,
              "source_checksum_origin": "locally computed SHA-256; no upstream signature verified",
              "scope": "one complete hour surveyed; excerpt is derived and not a complete hour"}
    write_json(out / "survey.json", report)
    return report


def verify_excerpt(directory):
    directory = Path(directory)
    provenance, expected = read_json(directory / "provenance.json"), read_json(directory / "expected.json")
    require(sha256(directory / "excerpt.txt") == provenance["excerpt_sha256"], "Observed excerpt checksum mismatch")
    lines = (directory / "excerpt.txt").read_text(encoding="utf-8").splitlines()
    require(lines == [item["line"] for item in provenance["excerpt"]], "Excerpt differs from original source mapping")
    totals = Counter()
    for item in provenance["excerpt"]:
        event = parse_line(item["line"], provenance["source_filename"], provenance["source_sha256"], item["source_line_number"])
        validate_event(event)
        totals[event["raw_project"]] += event["views"]
    require(len(lines) == expected["records"] and sum(totals.values()) == expected["total_views"]
            and dict(totals) == expected["by_raw_project"], "Observed fixture differs from hand calculation")
    return {"status": "PASS", "records": len(lines), "total_views": sum(totals.values()),
            "by_raw_project": dict(totals), "source_sha256": provenance["source_sha256"],
            "scope": "offline excerpt/provenance validation; not a new full dump download"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--validate-excerpt", type=Path)
    args = parser.parse_args()
    try:
        if args.validate_excerpt:
            require(args.source is None and args.out is None, "Choose survey or excerpt validation")
            result = verify_excerpt(args.validate_excerpt)
        else:
            require(args.source is not None and args.out is not None, "Survey needs --source and --out")
            result = survey(args.source, args.out)
            result = {k: result[k] for k in ("status", "total_lines", "selected_code_record_counts", "excerpt_sum_views", "source_sha256")}
        print(json.dumps(result, indent=2))
    except (ValueError, OSError, EOFError) as error:
        parser.exit(1, f"FAIL: {error}\n")
