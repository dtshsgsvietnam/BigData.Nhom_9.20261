"""Audit/sync existing PB issues; preview by default, preserve existing values.

Uses GitHub CLI authentication. Never creates issues, closes/reopens issues,
replaces assignees, or rewrites populated Project fields.
"""

import argparse
from collections import Counter
from datetime import datetime, timezone
import csv
import io
import json
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
ROLES = {"PLATFORM", "DATA", "STREAM"}


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def gh(*args):
    result = subprocess.run(["gh", *map(str, args)], capture_output=True,
                            encoding="utf-8", errors="replace")
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip())
    return json.loads(result.stdout) if result.stdout.strip() else None


def fetch_issues(repo):
    # REST pagination avoids silently truncating an expanding backlog.
    pages = gh("api", "--paginate", "--slurp", f"repos/{repo}/issues?state=all&per_page=100")
    return [{"number": r["number"], "title": r["title"], "body": r.get("body") or "",
             "state": r["state"].upper(), "assignees": r["assignees"],
             "labels": r["labels"], "url": r["html_url"], "updatedAt": r["updated_at"]}
            for page in pages for r in page if "pull_request" not in r]


def metadata(issue, repo):
    match = re.match(r"^\[(PB-(?:\d+|S\d+))\]\s*(.+)$", issue["title"])
    if not match:
        return None
    body = issue["body"]
    def field(name):
        found = re.search(rf"^- {name}:\s*(.+)$", body, re.M)
        return found.group(1).strip().replace("**", "") if found else ""
    deps_section = re.search(r"^## (?:Phu thuoc|Phụ thuộc)\s*\n(.*?)(?=^## |\Z)", body, re.M | re.S)
    deps = re.findall(rf"https://github\.com/{re.escape(repo)}/issues/(\d+)",
                      deps_section.group(1) if deps_section else "")
    return {"id": match.group(1), "title": match.group(2), "number": issue["number"],
            "role": field("Role"), "epic": field("Epic"), "week": field("Week"),
            "dependencies": sorted(set(map(int, deps))), "url": issue["url"],
            "state": issue["state"], "assignees": [a["login"] for a in issue["assignees"]],
            "labels": [label["name"] for label in issue["labels"]],
            "updated_at": issue.get("updatedAt"),
            "dependency_section_present": deps_section is not None}


def collect(issues, config):
    rows = [row for issue in issues if (row := metadata(issue, config["repository"]))]
    rows.sort(key=lambda r: r["number"])
    errors = []
    counts = Counter(r["id"] for r in rows)
    errors.extend(f"Duplicate PB-ID: {key}" for key, count in counts.items() if count > 1)
    numbers = {row["number"] for row in rows}
    for row in rows:
        prefix = row["id"]
        if row["role"] not in ROLES:
            errors.append(f"{prefix}: missing/invalid role")
        roles = [label[5:] for label in row["labels"] if label.startswith("role:")]
        if roles != [row["role"]]:
            errors.append(f"{prefix}: role label disagrees with body")
        if not row["epic"] or not row["week"] or not row["dependency_section_present"]:
            errors.append(f"{prefix}: missing Epic/Week/dependency section")
        if len(row["assignees"]) > 1:
            errors.append(f"{prefix}: multiple primary assignees; manual resolution needed")
        if any(n not in numbers for n in row["dependencies"]):
            errors.append(f"{prefix}: dependency outside this PB snapshot")
    graph = {r["number"]: r["dependencies"] for r in rows}
    visiting, visited = set(), set()
    def visit(node):
        if node in visiting:
            raise ValueError("Dependency cycle in snapshot")
        if node in visited:
            return
        visiting.add(node)
        for child in graph.get(node, []):
            visit(child)
        visiting.remove(node)
        visited.add(node)
    try:
        for node in graph:
            visit(node)
    except ValueError as error:
        errors.append(str(error))
    if not rows:
        errors.append("No PB issues found")
    return rows, errors


def fetch_project(config):
    project = config["project"]
    owner, number = project["owner"], project["number"]
    if number is None:
        data = gh("project", "list", "--owner", owner, "--format", "json", "--limit", "100")
        matches = [p for p in data["projects"] if p["title"] == project["title"]]
        if len(matches) != 1:
            raise RuntimeError("Set project.number explicitly: expected one matching project")
        number = matches[0]["number"]
    detail = gh("project", "view", number, "--owner", owner, "--format", "json")
    fields = gh("project", "field-list", number, "--owner", owner, "--format", "json", "--limit", "100")
    items = gh("project", "item-list", number, "--owner", owner, "--format", "json", "--limit", "1000")
    if items.get("totalCount", len(items["items"])) > len(items["items"]):
        raise RuntimeError("Project item snapshot truncated; refuse incomplete plan")
    return {"number": number, "owner": owner, "id": detail["id"],
            "fields": fields["fields"], "items": items["items"]}


def project_plan(rows, project, workflow):
    actions, blockers = [], []
    fields = {f["name"]: f for f in project["fields"]}
    for name in ("Role", "Epic", "Week", "Status"):
        if name not in fields:
            if name == "Status":
                blockers.append("Project has no Status field; configure workflow manually")
            else:
                actions.append({"kind": "create_field", "field": name, "data_type": "TEXT"})
        elif fields[name].get("type") not in ("ProjectV2Field", "ProjectV2SingleSelectField"):
            blockers.append(f"Unsupported field type: {name}")
    items = {item.get("content", {}).get("url"): item for item in project["items"]}
    for row in rows:
        item = items.get(row["url"])
        if item is None:
            actions.append({"kind": "add_item", "issue": row["number"], "url": row["url"]})
            item = {}
        desired = {"Role": row["role"], "Epic": row["epic"], "Week": row["week"],
                   "Status": "Done" if row["state"] == "CLOSED" else workflow[0]}
        for name, value in desired.items():
            # gh JSON uses lower camel case for custom field names.
            current = item.get(name[0].lower() + name[1:]) or item.get(name)
            if current:
                if name != "Status" and current != value:
                    blockers.append(f"#{row['number']}: keep existing {name} '{current}'; expected '{value}', resolve manually")
                continue
            field = fields.get(name, {})
            if field.get("type") == "ProjectV2SingleSelectField":
                options = {option["name"] for option in field.get("options", [])}
                if value not in options:
                    blockers.append(f"Add option '{value}' to Project field '{name}'")
                    continue
            actions.append({"kind": "fill_field", "issue": row["number"], "url": row["url"],
                            "field": name, "value": value})
    return actions, sorted(set(blockers))


def check_preserved(before_issues, after_issues, before_project, after_project):
    """Detect issue state/owner or populated Project field changes after apply."""
    after_by_number = {r["number"]: r for r in after_issues}
    for old in before_issues:
        new = after_by_number.get(old["number"])
        if new is None or old["state"] != new["state"]:
            raise ValueError(f"Issue #{old['number']} state changed during apply")
        old_owners = sorted(a["login"] for a in old["assignees"])
        new_owners = sorted(a["login"] for a in new["assignees"])
        if old_owners and old_owners != new_owners:
            raise ValueError(f"Issue #{old['number']} existing assignee changed during apply")
    after_items = {i["id"]: i for i in after_project["items"]}
    for item in before_project["items"]:
        latest = after_items.get(item["id"], {})
        for name in ("status", "epic", "week", "role", "Status", "Epic", "Week", "Role"):
            if item.get(name) and latest.get(name) != item[name]:
                raise ValueError(f"Project {name} changed for existing item {item['id']}")


def plan(issues, config, project=None, project_error=None):
    rows, blockers = collect(issues, config)
    actions, warnings = [], []
    for role in sorted(ROLES):
        login = config["owners"].get(role)
        if not login:
            blockers.append(f"Missing confirmed GitHub owner for {role}")
        elif not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})", login):
            blockers.append(f"Invalid owner login for {role}")
    for row in rows:
        owner = config["owners"].get(row["role"])
        if not row["assignees"] and owner:
            actions.append({"kind": "assign", "issue": row["number"], "owner": owner})
        elif row["assignees"] and owner and row["assignees"] != [owner]:
            warnings.append(f"{row['id']}: keep existing owner {row['assignees'][0]}; differs from role default")
    if project is None:
        blockers.append(project_error or "Project not audited; live Project access required")
    else:
        more, errors = project_plan(rows, project, config["workflow"])
        actions.extend(more)
        blockers.extend(errors)
    return {"mode": "preview", "captured_at": datetime.now(timezone.utc).isoformat(),
            "repository": config["repository"], "summary": {
                "issues": len(rows), "states": dict(Counter(r["state"] for r in rows)),
                "roles": dict(Counter(r["role"] for r in rows)),
                "without_assignee": sum(not r["assignees"] for r in rows)},
            "blockers": blockers, "warnings": warnings, "actions": actions,
            "native_dependencies": "not audited; dependency links are preserved in issue bodies",
            "issues": rows}


def render_backlog(report, root=ROOT):
    rows = report["issues"]
    header = """# Product Backlog — Wikipedia Attention Observatory

Snapshot đọc từ GitHub; không phải nguồn để ghi đè trạng thái board.
Ba role: **PLATFORM / DATA / STREAM**. Mỗi issue cần một assignee chính.
Workflow đề xuất: `Todo → In Progress → In Review → Done`; giữ nguyên workflow
và giá trị hiện có khi đồng bộ. Xem [quy trình](docs/workflow.md).

Nguồn: [GitHub Issues](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues).
Snapshot và kiểm tra: [PB-003](reports/pb003/evidence.md).
Role không thay thế assignee; trạng thái Open/Closed không phải Project Status.

| PB-ID | Issue | Role | Epic | Week | Issue state | Assignee | Phụ thuộc |
|---|---|---|---|---|---|---|---|
"""
    lines = []
    by_number = {r["number"]: r["id"] for r in rows}
    def cell(value):
        return str(value).replace("|", "\\|").replace("\n", " ")
    for row in rows:
        dependencies = ", ".join(f"[{by_number.get(n, '#' + str(n))}](https://github.com/{report['repository']}/issues/{n})"
                                 for n in row["dependencies"]) or "—"
        values = [row["id"], f"[{cell(row['title'])}]({row['url']})", row["role"],
                  row["epic"], row["week"], row["state"], ", ".join(row["assignees"]) or "Chưa gán", dependencies]
        lines.append("| " + " | ".join(cell(v) if i != 1 else v for i, v in enumerate(values)) + " |")
    (root / "PRODUCT_BACKLOG.md").write_text(header + "\n".join(lines) + "\n", encoding="utf-8")
    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(["ID", "Epic", "Title", "OwnerRole", "Week", "IssueNumber", "IssueState", "Assignee", "Dependencies"])
    for row in rows:
        writer.writerow([row["id"], row["epic"], row["title"], row["role"], row["week"],
                         row["number"], row["state"], ";".join(row["assignees"]), ";".join(map(str, row["dependencies"]))])
    (root / "BACKLOG_ISSUES_NO_PRIORITY.csv").write_text(output.getvalue(), encoding="utf-8")


def apply(report, config, before, project, audit_path=None):
    if report["blockers"]:
        raise ValueError("Resolve preview blockers before applying")
    # Reject a stale plan before the first mutation; do not apply offline snapshots.
    fresh = fetch_issues(config["repository"])
    if fresh != before:
        raise ValueError("Issues changed after preview; generate a new plan")
    if fetch_project(config) != project:
        raise ValueError("Project changed after preview; generate a new plan")
    done = []
    if audit_path:
        save(audit_path, done)
    for action in report["actions"]:
        kind = action["kind"]
        if kind == "assign":
            current = gh("issue", "view", action["issue"], "--repo", config["repository"], "--json", "assignees")
            if current["assignees"]:
                continue
            # REST issue edit returns JSON and leaves all unspecified fields intact.
            gh("api", "--method", "POST", f"repos/{config['repository']}/issues/{action['issue']}/assignees",
               "-f", f"assignees[]={action['owner']}")
        elif kind == "create_field":
            latest = fetch_project(config)
            if any(f["name"] == action["field"] for f in latest["fields"]):
                continue
            gh("project", "field-create", project["number"], "--owner", project["owner"],
               "--name", action["field"], "--data-type", "TEXT", "--format", "json")
        elif kind == "add_item":
            gh("project", "item-add", project["number"], "--owner", project["owner"],
               "--url", action["url"], "--format", "json")
        elif kind == "fill_field":
            latest = fetch_project(config)
            item = next(i for i in latest["items"] if i.get("content", {}).get("url") == action["url"])
            name = action["field"]
            if item.get(name[0].lower() + name[1:]) or item.get(name):
                continue
            field = next(f for f in latest["fields"] if f["name"] == name)
            args = ["project", "item-edit", "--project-id", project["id"],
                    "--id", item["id"], "--field-id", field["id"], "--format", "json"]
            if field["type"] == "ProjectV2SingleSelectField":
                option = next(o for o in field["options"] if o["name"] == action["value"])
                args += ["--single-select-option-id", option["id"]]
            else:
                args += ["--text", action["value"]]
            gh(*args)
        done.append(action)
        if audit_path:
            save(audit_path, done)
    return done


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--snapshot", type=Path, help="Offline issue JSON, preview only")
    source.add_argument("--live", action="store_true", help="Read current issues and Project")
    parser.add_argument("--config", type=Path, default=ROOT / "config/owners.json")
    parser.add_argument("--out", type=Path, required=True, help="New evidence directory")
    parser.add_argument("--render-backlog", action="store_true", help="Update local MD/CSV from snapshot")
    parser.add_argument("--apply", action="store_true", help="Apply missing values only; requires --live")
    args = parser.parse_args()
    if args.apply and not args.live:
        parser.error("--apply requires --live")
    config = read_json(args.config)
    issues = fetch_issues(config["repository"]) if args.live else read_json(args.snapshot)
    project, error = None, None
    if args.live:
        try:
            project = fetch_project(config)
        except RuntimeError as caught:
            error = str(caught)
    report = plan(issues, config, project, error)
    args.out.mkdir(parents=True, exist_ok=False)
    save(args.out / "issues-before.json", issues)
    save(args.out / "project-before.json", project)
    save(args.out / "plan.json", report)
    if args.render_backlog:
        _, invalid = collect(issues, config)
        if invalid:
            raise ValueError("Cannot render invalid metadata: " + "; ".join(invalid))
        render_backlog(report)
    if args.apply:
        save(args.out / "applied.json", apply(report, config, issues, project, args.out / "applied.json"))
        after = fetch_issues(config["repository"])
        save(args.out / "issues-after.json", after)
        after_project = fetch_project(config)
        save(args.out / "project-after.json", after_project)
        check_preserved(issues, after, project, after_project)
        remaining = plan(after, config, after_project)
        remaining["mode"] = "applied"
        save(args.out / "result.json", remaining)
        report = remaining
    print(json.dumps({k: report[k] for k in ("mode", "summary", "blockers", "warnings")}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, RuntimeError, OSError, KeyError) as error:
        sys.exit(f"FAIL: {error}")
