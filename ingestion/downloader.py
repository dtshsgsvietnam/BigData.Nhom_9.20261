"""PB-102: Hourly Wikimedia pageviews downloader with bounded retry, safe resume, and gzip CRC verification.

Conventions (aligned with PB-004 / PB-007 / PB-101):
- Input UTC range is half-open: [start_utc, end_utc_exclusive).
- Wikimedia filename timestamp is the END of the hour:
  hour [2026-09-30T23:00:00Z, 2026-10-01T00:00:00Z) maps to
  2026/2026-10/pageviews-20261001-000000.gz.
- Partial downloads stay in *.part with sidecar metadata and are only resumed when
  URL/validators match and the server confirms HTTP 206 Partial Content with the
  exact requested byte offset.
- Full gzip CRC/EOF verification and SHA-256 calculation complete BEFORE atomic
  publication to the final local filename.
"""

import argparse
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from processing.contracts import format_utc, interval, require, utc
from storage.layout import write_json

DEFAULT_BASE_URL = "https://dumps.wikimedia.org/other/pageviews"
DEFAULT_USER_AGENT = "WikipediaAttentionObservatory-Nhom9/1.0 (academic-project)"
CHUNK_SIZE = 1024 * 256


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def hour_filename(hour_start):
    """Map UTC hour start to Wikimedia interval-end-exclusive gzip filename."""
    end_dt = hour_start + timedelta(hours=1)
    return f"pageviews-{end_dt.strftime('%Y%m%d-%H')}0000.gz"


def hour_url(hour_start, base_url=DEFAULT_BASE_URL):
    """Map UTC hour start to Wikimedia archive URL (year/month come from filename end timestamp)."""
    end_dt = hour_start + timedelta(hours=1)
    filename = hour_filename(hour_start)
    base = base_url.rstrip("/")
    return f"{base}/{end_dt.strftime('%Y')}/{end_dt.strftime('%Y-%m')}/{filename}"


def expected_hourly_specs(start_utc, end_utc_exclusive, base_url=DEFAULT_BASE_URL):
    """Build ordered hourly download specifications for [start_utc, end_utc_exclusive)."""
    start_dt = utc(start_utc)
    end_dt = utc(end_utc_exclusive)
    require(start_dt < end_dt, "start_utc must be strictly before end_utc_exclusive")
    specs = []
    current = start_dt
    while current < end_dt:
        nxt = current + timedelta(hours=1)
        fname = hour_filename(current)
        parsed_start, parsed_end = interval(fname)
        require(parsed_start == format_utc(current) and parsed_end == format_utc(nxt),
                f"Filename interval mismatch for {fname}")
        specs.append({
            "name": fname,
            "event_time": parsed_start,
            "event_end_time": parsed_end,
            "source_url": hour_url(current, base_url=base_url),
        })
        current = nxt
    return specs


def verify_gzip_and_sha256(path):
    """Verify full gzip stream to EOF (checking CRC32/ISIZE) and compute compressed SHA-256."""
    path = Path(path)
    hasher = hashlib.sha256()
    compressed_bytes = 0
    with path.open("rb") as raw_stream:
        while True:
            chunk = raw_stream.read(CHUNK_SIZE)
            if not chunk:
                break
            hasher.update(chunk)
            compressed_bytes += len(chunk)
    require(compressed_bytes > 0, f"Empty gzip file: {path.name}")

    decompressed_bytes = 0
    with gzip.open(path, "rb") as gz_stream:
        while True:
            chunk = gz_stream.read(CHUNK_SIZE)
            if not chunk:
                break
            decompressed_bytes += len(chunk)
    return {
        "sha256": hasher.hexdigest(),
        "size_bytes": compressed_bytes,
        "decompressed_bytes": decompressed_bytes,
        "gzip_crc_verified": True,
    }


def _read_part_meta(meta_path):
    if not meta_path.exists():
        return None
    try:
        return json.loads(meta_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def _write_part_meta(meta_path, payload):
    write_json(meta_path, payload)


def _parse_content_range_start(header_value):
    """Parse 'bytes START-END/TOTAL' and return (start, end, total_or_none)."""
    if not header_value or not header_value.lower().startswith("bytes "):
        return None
    spec = header_value[6:].strip()
    if "/" not in spec:
        return None
    range_part, total_part = spec.split("/", 1)
    if "-" not in range_part:
        return None
    start_s, end_s = range_part.split("-", 1)
    if not (start_s.isdigit() and end_s.isdigit()):
        return None
    total = int(total_part) if total_part.isdigit() else None
    return int(start_s), int(end_s), total


def download_single_hour(spec, out_dir, max_retries=3, timeout=60, backoff_seconds=1.0,
                         user_agent=DEFAULT_USER_AGENT, expected_sha256=None, opener=None):
    """Download one hourly dump with bounded retry, verified resume, and atomic local publish."""
    open_url = opener or urllib.request.urlopen
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    final_path = out_dir / spec["name"]
    part_path = out_dir / f"{spec['name']}.part"
    meta_path = out_dir / f"{spec['name']}.part.meta.json"
    started = time.perf_counter()

    if final_path.exists():
        verified = verify_gzip_and_sha256(final_path)
        if expected_sha256 is not None and verified["sha256"] != expected_sha256:
            raise ValueError(f"Existing file checksum mismatch for {spec['name']}")
        return {
            **spec,
            "status": "already_present",
            "local_path": str(final_path),
            "attempts": 0,
            "resumed": False,
            "bytes_transferred": 0,
            "duration_seconds": round(time.perf_counter() - started, 6),
            **verified,
        }

    attempts = 0
    bytes_transferred = 0
    resumed_any = False
    last_error = None

    while attempts <= max_retries:
        attempts += 1
        existing_size = part_path.stat().st_size if part_path.exists() else 0
        part_meta = _read_part_meta(meta_path)
        can_resume = (
            existing_size > 0
            and part_meta is not None
            and part_meta.get("source_url") == spec["source_url"]
        )
        headers = {"User-Agent": user_agent}
        if can_resume:
            headers["Range"] = f"bytes={existing_size}-"
            validator = part_meta.get("etag") or part_meta.get("last_modified")
            if validator:
                headers["If-Range"] = validator
        elif part_path.exists():
            part_path.unlink()
            existing_size = 0

        request = urllib.request.Request(spec["source_url"], headers=headers)
        try:
            with open_url(request, timeout=timeout) as response:
                status_code = getattr(response, "status", 200)
                etag = response.headers.get("ETag")
                last_modified = response.headers.get("Last-Modified")
                content_range = response.headers.get("Content-Range")
                content_length = response.headers.get("Content-Length")

                mode = "wb"
                if can_resume and status_code == 206:
                    parsed_range = _parse_content_range_start(content_range)
                    if parsed_range is not None and parsed_range[0] == existing_size:
                        mode = "ab"
                        resumed_any = True
                    else:
                        existing_size = 0
                        mode = "wb"
                else:
                    existing_size = 0
                    mode = "wb"

                expected_total = None
                if mode == "ab":
                    parsed_range = _parse_content_range_start(content_range)
                    expected_total = parsed_range[2] if parsed_range else None
                elif content_length and content_length.isdigit():
                    expected_total = int(content_length)

                _write_part_meta(meta_path, {
                    "source_url": spec["source_url"],
                    "etag": etag,
                    "last_modified": last_modified,
                    "expected_total_bytes": expected_total,
                    "updated_at_utc": utc_now(),
                })

                with part_path.open(mode) as stream:
                    while True:
                        chunk = response.read(CHUNK_SIZE)
                        if not chunk:
                            break
                        stream.write(chunk)
                        bytes_transferred += len(chunk)

                if expected_total is not None and part_path.stat().st_size != expected_total:
                    raise EOFError(
                        f"Short read for {spec['name']}: got {part_path.stat().st_size}, expected {expected_total}"
                    )

            verified = verify_gzip_and_sha256(part_path)
            if expected_sha256 is not None and verified["sha256"] != expected_sha256:
                part_path.unlink(missing_ok=True)
                meta_path.unlink(missing_ok=True)
                raise ValueError(f"Downloaded checksum mismatch for {spec['name']}")

            os.replace(part_path, final_path)
            meta_path.unlink(missing_ok=True)
            return {
                **spec,
                "status": "downloaded",
                "local_path": str(final_path),
                "attempts": attempts,
                "resumed": resumed_any,
                "bytes_transferred": bytes_transferred,
                "duration_seconds": round(time.perf_counter() - started, 6),
                **verified,
            }
        except urllib.error.HTTPError as error:
            if error.code == 404:
                part_path.unlink(missing_ok=True)
                meta_path.unlink(missing_ok=True)
                return {
                    **spec,
                    "status": "missing",
                    "http_status": 404,
                    "error": f"HTTP 404 Not Found: {spec['source_url']}",
                    "attempts": attempts,
                    "resumed": resumed_any,
                    "bytes_transferred": bytes_transferred,
                    "duration_seconds": round(time.perf_counter() - started, 6),
                    "gzip_crc_verified": False,
                }
            if error.code == 416:
                part_path.unlink(missing_ok=True)
                meta_path.unlink(missing_ok=True)
                last_error = f"HTTP 416 Range Not Satisfiable (resetting partial file)"
            elif error.code in (429, 500, 502, 503, 504):
                last_error = f"HTTP {error.code}: {error.reason}"
            else:
                part_path.unlink(missing_ok=True)
                meta_path.unlink(missing_ok=True)
                return {
                    **spec,
                    "status": "failed",
                    "http_status": error.code,
                    "error": f"HTTP {error.code}: {error.reason}",
                    "attempts": attempts,
                    "resumed": resumed_any,
                    "bytes_transferred": bytes_transferred,
                    "duration_seconds": round(time.perf_counter() - started, 6),
                    "gzip_crc_verified": False,
                }
        except (urllib.error.URLError, TimeoutError, OSError, EOFError, gzip.BadGzipFile, ValueError) as error:
            last_error = f"{type(error).__name__}: {error}"
            if isinstance(error, (gzip.BadGzipFile, ValueError)):
                part_path.unlink(missing_ok=True)
                meta_path.unlink(missing_ok=True)

        if attempts <= max_retries and backoff_seconds > 0:
            time.sleep(backoff_seconds * (2 ** (attempts - 1)))

    return {
        **spec,
        "status": "failed",
        "error": last_error or "Download failed after bounded retries",
        "attempts": attempts,
        "resumed": resumed_any,
        "bytes_transferred": bytes_transferred,
        "duration_seconds": round(time.perf_counter() - started, 6),
        "gzip_crc_verified": False,
    }


def download_range(start_utc, end_utc_exclusive, out_dir, base_url=DEFAULT_BASE_URL,
                   max_retries=3, timeout=60, backoff_seconds=1.0, report_path=None, opener=None):
    """Download all hourly files in [start_utc, end_utc_exclusive) and emit a structured report."""
    specs = expected_hourly_specs(start_utc, end_utc_exclusive, base_url=base_url)
    started_at = utc_now()
    t0 = time.perf_counter()
    results = []
    for spec in specs:
        results.append(download_single_hour(
            spec,
            out_dir=out_dir,
            max_retries=max_retries,
            timeout=timeout,
            backoff_seconds=backoff_seconds,
            opener=opener,
        ))
    elapsed = round(time.perf_counter() - t0, 6)
    downloaded = [r for r in results if r["status"] == "downloaded"]
    already_present = [r for r in results if r["status"] == "already_present"]
    missing = [r for r in results if r["status"] == "missing"]
    failed = [r for r in results if r["status"] == "failed"]

    report = {
        "schema_version": "downloader-report-v1",
        "started_at_utc": started_at,
        "finished_at_utc": utc_now(),
        "duration_seconds": elapsed,
        "base_url": base_url.rstrip("/"),
        "out_dir": str(Path(out_dir)),
        "utc_window": {
            "start_utc": start_utc,
            "end_utc_exclusive": end_utc_exclusive,
            "expected_hours": len(specs),
        },
        "max_retries": max_retries,
        "counts": {
            "expected": len(specs),
            "downloaded": len(downloaded),
            "already_present": len(already_present),
            "available_total": len(downloaded) + len(already_present),
            "missing": len(missing),
            "failed": len(failed),
        },
        "bytes_transferred": sum(r["bytes_transferred"] for r in results),
        "total_local_bytes": sum(r.get("size_bytes", 0) for r in results if r["status"] in ("downloaded", "already_present")),
        "missing_hours": [r["event_time"] for r in missing],
        "failed_hours": [{"event_time": r["event_time"], "name": r["name"], "error": r.get("error")} for r in failed],
        "status": "COMPLETE" if not missing and not failed else ("PARTIAL_MISSING" if not failed else "FAILED"),
        "files": results,
    }
    if report_path is not None:
        write_json(report_path, report)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-utc", required=True, help="Inclusive UTC hour start, e.g. 2026-09-30T23:00:00Z")
    parser.add_argument("--end-utc", required=True, help="Exclusive UTC hour end, e.g. 2026-10-01T01:00:00Z")
    parser.add_argument("--out-dir", type=Path, required=True, help="Target local directory for downloaded .gz files")
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=60)
    parser.add_argument("--backoff-seconds", type=float, default=1.0)
    parser.add_argument("--report", type=Path, default=None, help="Optional JSON report path")
    args = parser.parse_args(argv)
    try:
        report = download_range(
            start_utc=args.start_utc,
            end_utc_exclusive=args.end_utc,
            out_dir=args.out_dir,
            base_url=args.base_url,
            max_retries=args.max_retries,
            timeout=args.timeout,
            backoff_seconds=args.backoff_seconds,
            report_path=args.report,
        )
        print(json.dumps(report, ensure_ascii=False, indent=2))
        if report["counts"]["failed"] > 0:
            return 2
        return 0
    except (ValueError, OSError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
