"""Test remote-write guardrails and repeatable plans without network access."""

import copy
import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("backlog", ROOT / "scripts/sync_backlog.py")
sync = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sync)


class BacklogTests(unittest.TestCase):
    def setUp(self):
        self.config = sync.read_json(ROOT / "config/owners.json")
        self.config["owners"] = {"PLATFORM": "platform-owner", "DATA": "data-owner", "STREAM": "stream-owner"}
        self.issues = sync.read_json(ROOT / "reports/pb003/issues-before.json")
        self.rows, self.errors = sync.collect(self.issues, self.config)
        self.project = {"number": 1, "owner": "dtshsgsvietnam", "id": "PVT_test",
            "fields": [{"name": n, "id": n, "type": "ProjectV2Field"} for n in ("Role", "Epic", "Week")] + [
                {"name": "Status", "id": "status", "type": "ProjectV2SingleSelectField", "options": [
                    {"name": n, "id": n} for n in self.config["workflow"]]}], "items": []}

    def test_current_snapshot_metadata_is_consistent(self):
        self.assertEqual(self.errors, [])
        self.assertEqual(len(self.rows), 59)
        self.assertEqual(sum(r["state"] == "CLOSED" for r in self.rows), 2)
        self.assertEqual({r["role"] for r in self.rows}, sync.ROLES)

    def test_existing_assignees_are_never_replaced(self):
        report = sync.plan(self.issues, self.config, self.project)
        assignments = {a["issue"] for a in report["actions"] if a["kind"] == "assign"}
        self.assertNotIn(82, assignments)
        self.assertNotIn(86, assignments)
        self.assertIn(87, assignments)
        self.assertTrue(report["warnings"])

    def test_populated_project_status_and_fields_are_preserved(self):
        row = next(r for r in self.rows if r["number"] == 87)
        self.project["items"] = [{"id": "item87", "content": {"url": row["url"]},
                                   "status": "In Review", "epic": "Existing epic", "role": "PLATFORM", "week": "W5"}]
        actions, blockers = sync.project_plan([row], self.project, self.config["workflow"])
        self.assertEqual(actions, [])
        self.assertTrue(any("Existing epic" in blocker for blocker in blockers))

    def test_closed_issue_missing_status_gets_done(self):
        rows = [r for r in self.rows if r["number"] == 86]
        actions, blockers = sync.project_plan(rows, self.project, self.config["workflow"])
        self.assertFalse(blockers)
        self.assertEqual(next(a["value"] for a in actions if a.get("field") == "Status"), "Done")

    def test_missing_project_does_not_mean_empty_project(self):
        report = sync.plan(self.issues, self.config, project_error="Missing read:project scope")
        self.assertIn("Missing read:project scope", report["blockers"])
        self.assertFalse(any(a["kind"] in ("add_item", "create_field", "fill_field") for a in report["actions"]))

    def test_missing_owner_blocks_apply_before_network(self):
        self.config["owners"]["DATA"] = None
        report = sync.plan(self.issues, self.config, self.project)
        with patch.object(sync, "gh") as gh:
            with self.assertRaisesRegex(ValueError, "blockers"):
                sync.apply(report, self.config, self.issues, self.project)
        gh.assert_not_called()

    def test_stale_issue_snapshot_blocks_mutation(self):
        report = sync.plan(self.issues, self.config, self.project)
        changed = copy.deepcopy(self.issues)
        changed[0]["updatedAt"] = "changed"
        with patch.object(sync, "fetch_issues", return_value=changed), patch.object(sync, "gh") as gh:
            with self.assertRaisesRegex(ValueError, "Issues changed"):
                sync.apply(report, self.config, self.issues, self.project)
        gh.assert_not_called()

    def test_stale_project_blocks_mutation(self):
        report = sync.plan(self.issues, self.config, self.project)
        with patch.object(sync, "fetch_issues", return_value=self.issues), \
             patch.object(sync, "fetch_project", return_value={}), patch.object(sync, "gh") as gh:
            with self.assertRaisesRegex(ValueError, "Project changed"):
                sync.apply(report, self.config, self.issues, self.project)
        gh.assert_not_called()

    def test_duplicate_id_and_role_conflict_are_rejected(self):
        issues = copy.deepcopy(self.issues)
        issues.append(copy.deepcopy(issues[0]))
        issues[0]["body"] = issues[0]["body"].replace("**STREAM**", "**DATA**")
        _, errors = sync.collect(issues, self.config)
        self.assertTrue(any("Duplicate" in e for e in errors))
        self.assertTrue(any("label disagrees" in e for e in errors))

    def test_single_select_missing_option_blocks(self):
        field = next(f for f in self.project["fields"] if f["name"] == "Status")
        field["options"] = [{"name": "In Progress", "id": "progress"}]
        _, blockers = sync.project_plan(self.rows, self.project, self.config["workflow"])
        self.assertTrue(any("Todo" in b for b in blockers))
        self.assertTrue(any("Done" in b for b in blockers))

    def test_repeat_plan_after_completed_sync_has_no_actions(self):
        issues = copy.deepcopy(self.issues)
        for issue in issues:
            row = sync.metadata(issue, self.config["repository"])
            if not issue["assignees"]:
                issue["assignees"] = [{"login": self.config["owners"][row["role"]]}]
        self.project["items"] = [{"id": str(r["number"]), "content": {"url": r["url"]},
            "role": r["role"], "epic": r["epic"], "week": r["week"],
            "status": "Done" if r["state"] == "CLOSED" else "In Progress"} for r in self.rows]
        report = sync.plan(issues, self.config, self.project)
        self.assertEqual(report["actions"], [])
        self.assertEqual(report["blockers"], [])

    def test_detect_unexpected_board_status_change(self):
        before = {"items": [{"id": "item87", "status": "In Review"}]}
        after = {"items": [{"id": "item87", "status": "Todo"}]}
        with self.assertRaisesRegex(ValueError, "status changed"):
            sync.check_preserved(self.issues, self.issues, before, after)

    def test_apply_rechecks_assignee_before_assigning(self):
        report = {"blockers": [], "actions": [{"kind": "assign", "issue": 87, "owner": "platform-owner"}]}
        with patch.object(sync, "fetch_issues", return_value=self.issues), \
             patch.object(sync, "fetch_project", return_value=self.project), \
             patch.object(sync, "gh", return_value={"assignees": [{"login": "someone-else"}]}) as gh:
            self.assertEqual(sync.apply(report, self.config, self.issues, self.project), [])
        self.assertEqual(gh.call_count, 1)
        self.assertEqual(gh.call_args.args[:2], ("issue", "view"))

    def test_apply_does_not_overwrite_newly_populated_status(self):
        row = next(r for r in self.rows if r["number"] == 87)
        latest = copy.deepcopy(self.project)
        latest["items"] = [{"id": "item87", "content": {"url": row["url"]}, "status": "In Progress"}]
        report = {"blockers": [], "actions": [{"kind": "fill_field", "issue": 87,
                    "url": row["url"], "field": "Status", "value": "Todo"}]}
        with patch.object(sync, "fetch_issues", return_value=self.issues), \
             patch.object(sync, "fetch_project", side_effect=[self.project, latest]), \
             patch.object(sync, "gh") as gh:
            self.assertEqual(sync.apply(report, self.config, self.issues, self.project), [])
        gh.assert_not_called()


if __name__ == "__main__":
    unittest.main()
