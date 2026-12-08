"""Roll up all complete hours for History and retain daily leaders for Attention."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
import subprocess
import time
import uuid

from compact_history_scan import IMAGE, mount, sha256

SETTINGS = """
SETTINGS max_threads=2, max_memory_usage=1073741824,
    max_bytes_before_external_group_by=268435456, output_format_json_quote_64bit_integers=0
FORMAT JSONEachRow
"""
HOURLY = """
SELECT _file AS file, project, sum(views) AS total_views, sum(source_event_count) AS events,
    groupArraySorted(20)((-toInt64(views), page_title, views, desktop_views, mobile_views)) AS top
FROM file({files:String}, Parquet)
GROUP BY file, project
ORDER BY file, project
""" + SETTINGS
DAILY = """
SELECT project, groupArraySorted(20)((-toInt64(totals), page_title, totals, desktops, mobiles)) AS top
FROM
(
    SELECT project, page_title, sum(views) AS totals, sum(desktop_views) AS desktops,
           sum(mobile_views) AS mobiles
    FROM file({files:String}, Parquet)
    GROUP BY project, page_title
)
GROUP BY project
ORDER BY project
""" + SETTINGS
SELECTED = """
SELECT _file AS file, project, page_title, views, desktop_views, mobile_views, source_event_count
FROM file({files:String}, Parquet)
WHERE (project, page_title) IN
    (SELECT project, page_title FROM file('/work/selected-pages.jsonl', JSONEachRow,
        'project String, page_title String'))
""" + SETTINGS


def write_json(path, value):
    temporary = path.with_suffix(".part")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def query(container, sql, files, *, output=None):
    pattern = "/work/hours/" + (files[0] if len(files) == 1 else "{" + ",".join(files) + "}")
    command = ["docker", "exec", container, "clickhouse", "local",
               "--background_schedule_pool_size=4", "--query", sql, f"--param_files={pattern}"]
    if output is None:
        result = subprocess.check_output(command)
        return [json.loads(line) for line in result.splitlines()]
    with output.open("ab") as stream:
        subprocess.run(command, stdout=stream, check=True)
    return None


def rollup(manifest_path, output, wait_seconds):
    plan = json.loads((output / "scan-plan.json").read_bytes())
    if plan["manifest_sha256"] != sha256(manifest_path):
        raise ValueError("Scan output belongs to a different raw manifest")
    manifest = json.loads(manifest_path.read_bytes())
    days = defaultdict(list)
    by_file = {}
    for item in manifest["files"]:
        file = item["name"] + ".parquet"
        days[item["event_time"][:10]].append(file)
        by_file[file] = item["event_time"]

    daily_dir = output / "days"
    daily_dir.mkdir(exist_ok=True)
    container = f"wao-compact-rollup-{uuid.uuid4().hex[:10]}"
    subprocess.run(
        ["docker", "run", "--rm", "-d", "--name", container, "--memory=1550m", "--cpus=2",
         "--mount", mount(output, "/work"), "--entrypoint", "/bin/sh", IMAGE, "-c", "exec sleep infinity"],
        stdout=subprocess.DEVNULL, check=True,
    )
    try:
        deadline = time.monotonic() + wait_seconds
        for day, files in sorted(days.items()):
            while not all((output / "hours" / name).exists() for name in files):
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Waiting for the page/hour files of {day}")
                time.sleep(5)
            target = daily_dir / (day + ".json")
            if not target.exists():
                daily = query(container, DAILY, files) if len(files) == 24 else []
                hourly = query(container, HOURLY, files)
                expected = {(file, project) for file in files for project in ("en", "vi")}
                if len(hourly) != len(expected) or {(row["file"], row["project"]) for row in hourly} != expected:
                    raise ValueError(f"Expected EN and VI results for every hour of {day}")
                write_json(target, {"hourly": hourly, "daily": daily})
                print(f"Rollup {day}: {len(files)} hours", flush=True)

        saved_days = [(day, json.loads((daily_dir / (day + ".json")).read_bytes())) for day in sorted(days)]
        selected = {
            (row["project"], item[1])
            for _, result in saved_days for row in result["daily"] for item in row["top"]
        }
        # Guarantee that the default detail page of both languages is included.
        for row in saved_days[0][1]["hourly"]:
            if by_file[row["file"]] == manifest["utc_window"]["start_utc"]:
                selected.add((row["project"], row["top"][0][1]))
        selected_path = output / "selected-pages.jsonl"
        selected_path.write_text("".join(
            json.dumps({"project": project, "page_title": title}, ensure_ascii=False) + "\n"
            for project, title in sorted(selected)
        ), encoding="utf-8")

        series = output / "page-series.jsonl"
        temporary = series.with_suffix(".part")
        temporary.write_bytes(b"")
        for files in days.values():
            query(container, SELECTED, files, output=temporary)
        temporary.replace(series)
        print(f"Page detail and Attention input: {len(selected)} daily leaders and chart pages", flush=True)
    finally:
        subprocess.run(["docker", "stop", container], stdout=subprocess.DEVNULL)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--wait-seconds", type=int, default=3600)
    args = parser.parse_args()
    rollup(args.manifest, args.output, args.wait_seconds)


if __name__ == "__main__":
    main()
