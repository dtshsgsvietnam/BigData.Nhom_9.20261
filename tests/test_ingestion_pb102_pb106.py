"""Unit tests for PB-102 (hourly downloader) and PB-106 (manifest & create-only publisher)."""

import gzip
import io
from pathlib import Path
import tempfile
import unittest
import urllib.error
import urllib.parse

from ingestion.downloader import download_range, expected_hourly_specs, hour_url, verify_gzip_and_sha256
from ingestion.manifest import build_raw_manifest, publish_raw_local, validate_raw_manifest
from processing.contracts import utc


def _make_gz(text):
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=buf, mtime=0) as gz:
        gz.write(text.encode("utf-8"))
    return buf.getvalue()


class _FakeHTTPResponse:
    def __init__(self, status, headers, body):
        self.status = status
        self.headers = headers
        self._buf = io.BytesIO(body)

    def read(self, n=-1):
        return self._buf.read(n)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self._buf.close()
        return False


class DownloaderAndManifestTests(unittest.TestCase):
    def test_utc_mapping_across_midnight_month_year_and_leap_day(self):
        # Hour [2026-09-30T23:00Z, 2026-10-01T00:00Z) -> 2026/2026-10/pageviews-20261001-000000.gz
        specs = expected_hourly_specs("2026-09-30T23:00:00Z", "2026-10-01T01:00:00Z")
        self.assertEqual([s["name"] for s in specs], [
            "pageviews-20261001-000000.gz",
            "pageviews-20261001-010000.gz",
        ])
        self.assertTrue(specs[0]["source_url"].endswith("/2026/2026-10/pageviews-20261001-000000.gz"))

        # Year rollover
        year_url = hour_url(utc("2026-12-31T23:00:00Z"))
        self.assertTrue(year_url.endswith("/2027/2027-01/pageviews-20270101-000000.gz"))

        # Leap day rollover
        leap_url = hour_url(utc("2028-02-28T23:00:00Z"))
        self.assertTrue(leap_url.endswith("/2028/2028-02/pageviews-20280229-000000.gz"))

    def test_downloader_resume_retry_missing_corrupt_and_idempotent_rerun(self):
        good_a = _make_gz("en Alpha 10 0\n")
        good_b = _make_gz("vi Beta 4 0\n")
        corrupt_c = good_a[: len(good_a) // 2]  # truncated invalid gzip

        files = {
            "/2026/2026-10/pageviews-20261001-000000.gz": good_a,
            "/2026/2026-10/pageviews-20261001-010000.gz": good_b,
            "/2026/2026-10/pageviews-20261001-030000.gz": corrupt_c,
        }
        state = {"truncated_a": False, "err_503_b": False}

        def fake_opener(request, timeout=60):
            path = urllib.parse.urlparse(request.full_url).path
            payload = files.get(path)
            if payload is None:
                raise urllib.error.HTTPError(request.full_url, 404, "Not Found", {}, None)
            if path.endswith("010000.gz") and not state["err_503_b"]:
                state["err_503_b"] = True
                raise urllib.error.HTTPError(request.full_url, 503, "Service Unavailable", {}, None)
            rng = request.headers.get("Range")
            if path.endswith("000000.gz") and not state["truncated_a"] and not rng:
                state["truncated_a"] = True
                return _FakeHTTPResponse(
                    200,
                    {"ETag": '"v1"', "Content-Length": str(len(payload))},
                    payload[:10],  # intentional short read -> triggers resume!
                )
            if rng and rng.startswith("bytes="):
                start = int(rng.split("=", 1)[1].split("-", 1)[0])
                part = payload[start:]
                return _FakeHTTPResponse(
                    206,
                    {
                        "ETag": '"v1"',
                        "Content-Range": f"bytes {start}-{len(payload)-1}/{len(payload)}",
                        "Content-Length": str(len(part)),
                    },
                    part,
                )
            return _FakeHTTPResponse(200, {"Content-Length": str(len(payload))}, payload)

        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "raw"
            rep1 = download_range(
                "2026-09-30T23:00:00Z", "2026-10-01T03:00:00Z",
                out_dir=out_dir, base_url="https://mock.wikimedia.test",
                max_retries=2, backoff_seconds=0.0, opener=fake_opener,
            )
            self.assertEqual(rep1["counts"]["downloaded"], 2)
            self.assertEqual(rep1["counts"]["missing"], 1)  # 020000.gz -> 404
            self.assertEqual(rep1["counts"]["failed"], 1)   # 030000.gz -> corrupt gzip never published
            self.assertTrue(rep1["files"][0]["resumed"])
            self.assertEqual(rep1["files"][1]["attempts"], 2)
            self.assertFalse((out_dir / "pageviews-20261001-030000.gz").exists())
            self.assertEqual(rep1["missing_hours"], ["2026-10-01T01:00:00Z"])

            # Rerun valid 2h window -> zero re-download, no duplicates
            rep2 = download_range(
                "2026-09-30T23:00:00Z", "2026-10-01T01:00:00Z",
                out_dir=out_dir, base_url="https://mock.wikimedia.test",
                max_retries=1, backoff_seconds=0.0, opener=fake_opener,
            )
            self.assertEqual(rep2["counts"]["already_present"], 2)
            self.assertEqual(rep2["bytes_transferred"], 0)

    def test_manifest_and_create_only_publish_resume_and_immutability(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            src = tmp_path / "src"
            src.mkdir()
            (src / "pageviews-20261001-000000.gz").write_bytes(_make_gz("en Page_A 10 0\n"))
            (src / "pageviews-20261001-010000.gz").write_bytes(_make_gz("vi Page_B 5 0\n"))

            # Include 1 missing hour in declared 3-hour window
            manifest = build_raw_manifest(
                snapshot_id="snap-pb106-test",
                source_dir=src,
                start_utc="2026-09-30T23:00:00Z",
                end_utc_exclusive="2026-10-01T02:00:00Z",
                synthetic=True,
            )
            validate_raw_manifest(manifest)
            self.assertEqual(manifest["status"], "PARTIAL")
            self.assertEqual(manifest["utc_window"]["missing_hours"], ["2026-10-01T01:00:00Z"])

            # Simulate interrupted publish where file 1 already landed without manifest.json
            store_root = tmp_path / "store"
            raw_prefix = store_root / "wao/raw/snapshots/snap-pb106-test"
            raw_prefix.mkdir(parents=True)
            (raw_prefix / "pageviews-20261001-000000.gz").write_bytes((src / "pageviews-20261001-000000.gz").read_bytes())

            # Without allow_resume, create-only refuses existing file
            with self.assertRaises(FileExistsError):
                publish_raw_local(manifest, src, store_root, allow_resume=False)

            # With allow_resume and matching SHA-256, publish completes and commits manifest last
            res = publish_raw_local(manifest, src, store_root, allow_resume=True)
            self.assertEqual(res["resumed_verified_files"], ["pageviews-20261001-000000.gz"])
            self.assertEqual(res["uploaded_files"], ["pageviews-20261001-010000.gz"])
            self.assertTrue((raw_prefix / "manifest.json").exists())

            # After manifest is committed, re-publishing must fail (immutable snapshot)
            with self.assertRaises(ValueError):
                publish_raw_local(manifest, src, store_root, allow_resume=True)

            # Interrupted publish with tampered existing file must fail even with allow_resume=True
            store_root2 = tmp_path / "store2"
            raw_prefix2 = store_root2 / "wao/raw/snapshots/snap-pb106-test"
            raw_prefix2.mkdir(parents=True)
            (raw_prefix2 / "pageviews-20261001-000000.gz").write_bytes(b"corrupted-bytes")
            with self.assertRaises(ValueError):
                publish_raw_local(manifest, src, store_root2, allow_resume=True)

            # Verify gzip CRC helper rejects non-gzip
            bad = tmp_path / "bad.gz"
            bad.write_bytes(b"not-a-gzip")
            with self.assertRaises(OSError):
                verify_gzip_and_sha256(bad)


if __name__ == "__main__":
    unittest.main()
