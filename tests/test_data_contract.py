"""Cross-role contract invariants, manually calculated fixture and time boundaries."""

import copy
import gzip
from datetime import timedelta
import json
from pathlib import Path
import tempfile
import unittest

from processing.contracts import (CONTRACT, ROOT, RejectedLine, attention_history_status,
    envelope, event_id, format_utc, hourly_output, interval, kafka_key, parse_line,
    snapshot_records, utc, validate_envelope, validate_event, validate_hourly, validate_scope)
from scripts.verify_data_contract import verify
from storage.layout import read_json
from scripts.survey_pageviews import survey, verify_excerpt


class DataContractTests(unittest.TestCase):
    def setUp(self):
        self.fixture = ROOT / "tests/fixtures/pageviews-v1"
        self.manifest = read_json(self.fixture / "manifest.json")
        self.parsed = snapshot_records(self.manifest, self.fixture, "run-a")
        self.event = {k:v for k,v in self.parsed["records"][0].items() if k not in ("snapshot_id", "run_id")}

    def test_hand_calculated_fixture_and_complete_verification(self):
        with tempfile.TemporaryDirectory() as directory:
            result = verify(Path(directory) / "contract-run")
            self.assertEqual((result["accepted"], result["rejected"], result["excluded"], result["total_views"]), (14,9,4,73))
            self.assertEqual(result["utc_scope"]["expected_source_files"],336)

    def test_midnight_month_year_and_leap_day_boundaries(self):
        self.assertEqual(interval("pageviews-20261001-000000.gz"), ("2026-09-30T23:00:00Z","2026-10-01T00:00:00Z"))
        self.assertEqual(interval("pageviews-20260101-000000")[0],"2025-12-31T23:00:00Z")
        self.assertEqual(interval("pageviews-20240301-000000")[0],"2024-02-29T23:00:00Z")

    def test_identity_is_independent_of_run_snapshot_and_branch(self):
        a=envelope(self.event,"snapshot-a","run-a","history")
        b=envelope(self.event,"snapshot-b","run-b","replay",1)
        self.assertEqual(a["event"],b["event"])
        source=self.event["source"]
        self.assertNotEqual(self.event["event_id"],event_id(source["filename"],"0"*64,source["line_number"]))

    def test_wrong_event_identity_version_or_interval_is_rejected(self):
        for key,value in (("event_id","0"*64),("schema_version","future-v2"),("event_time","2026-10-01T00:00:00Z")):
            event=copy.deepcopy(self.event);event[key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):validate_event(event)

    def test_project_access_and_title_preservation(self):
        rows=self.parsed["records"]
        self.assertEqual({r["raw_project"] for r in rows},{"en","en.m","vi","vi.m"})
        self.assertIn("C%2B%2B",{r["page_title"] for r in rows})
        self.assertIn("Encoded%20Name",{r["page_title"] for r in rows})
        self.assertIn("Café",{r["page_title"] for r in rows})
        en=[r for r in rows if r["project"]=="en" and r["page_title"]=="Main_Page"]
        self.assertEqual(len({kafka_key({k:v for k,v in r.items() if k not in ("snapshot_id","run_id")}) for r in en}),1)

    def test_invalid_utf8_numeric_and_tab_separators(self):
        source=self.event["source"]
        for raw in (b'vi \xff 1 0',b'en\tPage\t1\t0',b'en Page -1 0',b'en Page 1.5 0',b'en Page 9223372036854775808 0', b'en Page '+b'9'*5000+b' 0'):
            with self.subTest(raw=raw[:30]),self.assertRaises(RejectedLine):
                parse_line(raw,source["filename"],source["sha256"],1)

    def test_out_of_scope_mobile_like_code_not_counted(self):
        source=self.event["source"]
        for code in ("en.mw","commons.m","en.d","vi.zero","EN"):
            self.assertIsNone(parse_line(f"{code} Page 1 0",source["filename"],source["sha256"],1))

    def test_boolean_views_and_extra_fields_rejected(self):
        event=copy.deepcopy(self.event);event["views"]=True
        with self.assertRaises(ValueError):validate_event(event)
        event=copy.deepcopy(self.event);event["extra"]=1
        with self.assertRaises(ValueError):validate_event(event)

    def test_envelope_requires_known_version_and_preserves_event_time(self):
        value=envelope(self.event,"snapshot","run","replay",123)
        self.assertEqual(validate_envelope(json.loads(json.dumps(value))),value)
        self.assertEqual(value["event"]["event_time"],"2026-09-30T23:00:00Z")
        value["envelope_version"]="future"
        with self.assertRaises(ValueError):validate_envelope(value)

    def test_hourly_contract_and_duplicate_prevention(self):
        records=self.parsed["records"]
        hourly=hourly_output(records,"history")
        self.assertEqual(sum(r["views"] for r in hourly),73)
        self.assertEqual(sum(r["source_event_count"] for r in hourly),14)
        with self.assertRaisesRegex(ValueError,"Duplicate"):
            hourly_output(records+[records[0]],"history")
        hourly[0]["status"]="partial"
        with self.assertRaises(ValueError):validate_hourly(hourly[0])

    def test_manifest_duplicate_and_wrong_time_rejected(self):
        changed=copy.deepcopy(self.manifest)
        changed["files"].append(changed["files"][0])
        with self.assertRaisesRegex(ValueError,"Duplicate manifest"):
            snapshot_records(changed,self.fixture,"run")
        changed=copy.deepcopy(self.manifest)
        changed["files"][0]["event_time"]="2026-10-01T00:00:00Z"
        with self.assertRaisesRegex(ValueError,"interval"):
            snapshot_records(changed,self.fixture,"run")

    def test_scope_and_no_future_leakage_or_missing_zero_fill(self):
        summary=validate_scope()
        self.assertEqual(summary["first_source_file"],"pageviews-20260924-010000.gz")
        target=utc("2026-10-01T00:00:00Z")
        hours=[format_utc(target-timedelta(hours=h)) for h in range(1,169)]
        self.assertTrue(attention_history_status(format_utc(target),hours)["ready"])
        hours.pop();hours.append(format_utc(target+timedelta(hours=1)))
        result=attention_history_status(format_utc(target),hours)
        self.assertFalse(result["ready"])
        self.assertEqual(len(result["missing_hours"]),1)

    def test_json_schema_fields_agree_with_concrete_event(self):
        schema=read_json(ROOT/CONTRACT["schema_file"])
        self.assertEqual(set(schema["$defs"]["event"]["required"]),set(self.event))
        self.assertFalse(schema["$defs"]["event"]["additionalProperties"])

    def test_observed_excerpt_keeps_original_provenance_and_manual_sum(self):
        result=verify_excerpt(ROOT / "tests/fixtures/wikimedia-observed")
        self.assertEqual((result["records"],result["total_views"]),(12,13))

    def test_full_survey_rejects_truncated_gzip(self):
        with tempfile.TemporaryDirectory() as directory:
            source=Path(directory)/"pageviews-20261001-000000.gz"
            source.write_bytes(gzip.compress(b'en Page 1 0\nvi Page 2 0\n')[:-8])
            with self.assertRaises((EOFError,OSError)):
                survey(source,Path(directory)/"out")
            self.assertFalse((Path(directory)/"out").exists())

    def test_full_survey_reads_crc_before_publishing_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            source=Path(directory)/"pageviews-20261001-000000.gz"
            source.write_bytes(gzip.compress(b'en Page 1 0\nvi Page 2 0\n'))
            result=survey(source,Path(directory)/"out")
            self.assertTrue(result["gzip_complete_crc_verified"])
            self.assertEqual(result["excerpt_sum_views"],3)


if __name__=="__main__":unittest.main()
