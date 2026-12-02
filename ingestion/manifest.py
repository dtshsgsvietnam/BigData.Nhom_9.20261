"""PB-106: Raw snapshot manifest creation and create-only immutable publisher.

Compatible with:
- processing.contracts.snapshot_records (uses manifest['snapshot_id'] and manifest['files'])
- storage.layout.LocalStore / PB-105 prefixes (raw/snapshots/{snapshot_id}/)
- S3/MinIO conditional PUT (IfNoneMatch='*') when deployed by PLATFORM PB-202.
"""

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ingestion.downloader import DEFAULT_BASE_URL, expected_hourly_specs, hour_url, verify_gzip_and_sha256
from processing.contracts import format_utc, identifier, interval, utc
from storage.layout import DEFAULT_LAYOUT, LocalStore, read_json, require, sha256, write_json

RAW_MANIFEST_VERSION = "raw-manifest-v1"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def build_raw_manifest(snapshot_id, source_dir, filenames=None, start_utc=None,
                       end_utc_exclusive=None, synthetic=False, base_url=DEFAULT_BASE_URL,
                       source_urls=None):
    """Build and validate a canonical raw snapshot manifest from local verified files."""
    identifier(snapshot_id)
    source_dir = Path(source_dir)
    require(source_dir.is_dir(), f"Source directory not found: {source_dir}")
    source_urls = source_urls or {}

    if filenames is None:
        discovered = sorted(
            p.name for p in source_dir.iterdir()
            if p.is_file() and p.name.startswith("pageviews-") and not p.name.endswith(".part")
            and not p.name.endswith(".json")
        )
    else:
        discovered = list(filenames)

    require(discovered, "No hourly pageviews files found for manifest")

    files_entries = []
    seen_names = set()
    seen_hours = set()
    for name in discovered:
        require(Path(name).name == name and "\\" not in name and "/" not in name, f"Unsafe filename: {name}")
        require(name not in seen_names, f"Duplicate filename in manifest: {name}")
        seen_names.add(name)
        start, end = interval(name)
        require(start not in seen_hours, f"Duplicate UTC hour in snapshot: {start}")
        seen_hours.add(start)

        path = source_dir / name
        require(path.is_file(), f"Missing file in source_dir: {name}")
        if name.endswith(".gz"):
            info = verify_gzip_and_sha256(path)
            checksum = info["sha256"]
            size_bytes = info["size_bytes"]
            gzip_verified = True
        else:
            checksum = sha256(path)
            size_bytes = path.stat().st_size
            gzip_verified = False

        hour_dt = utc(start)
        default_url = None if synthetic else hour_url(hour_dt, base_url=base_url)
        files_entries.append({
            "name": name,
            "source_url": source_urls.get(name, default_url),
            "sha256": checksum,
            "size_bytes": size_bytes,
            "event_time": start,
            "event_end_time": end,
            "gzip_crc_verified": gzip_verified,
            "status": "present",
        })

    files_entries.sort(key=lambda item: item["event_time"])
    inferred_start = files_entries[0]["event_time"]
    inferred_end = files_entries[-1]["event_end_time"]
    win_start = start_utc or inferred_start
    win_end = end_utc_exclusive or inferred_end

    expected_specs = expected_hourly_specs(win_start, win_end, base_url=base_url)
    expected_hours = [spec["event_time"] for spec in expected_specs]
    present_set = {item["event_time"] for item in files_entries}
    for item in files_entries:
        require(item["event_time"] in set(expected_hours),
                f"File {item['name']} ({item['event_time']}) outside manifest UTC window [{win_start}, {win_end})")

    missing_hours = [h for h in expected_hours if h not in present_set]
    expected_count = len(expected_hours)
    present_count = len(files_entries)
    coverage_ratio = round(present_count / expected_count, 6) if expected_count else 0.0
    status = "COMPLETE" if not missing_hours else "PARTIAL"

    return {
        "manifest_version": RAW_MANIFEST_VERSION,
        "snapshot_id": snapshot_id,
        "synthetic": bool(synthetic),
        "created_at_utc": utc_now(),
        "status": status,
        "utc_window": {
            "start_utc": win_start,
            "end_utc_exclusive": win_end,
            "expected_hours": expected_count,
            "present_hours": present_count,
            "missing_hours": missing_hours,
            "coverage_ratio": coverage_ratio,
        },
        "file_count": present_count,
        "total_bytes": sum(item["size_bytes"] for item in files_entries),
        "files": files_entries,
    }


def validate_raw_manifest(manifest):
    """Validate structure and semantic consistency of a raw snapshot manifest."""
    identifier(manifest["snapshot_id"])
    require(isinstance(manifest.get("files"), list) and len(manifest["files"]) > 0, "Manifest has no files")
    seen_names = set()
    seen_hours = set()
    for item in manifest["files"]:
        name = item["name"]
        require(Path(name).name == name and "\\" not in name and "/" not in name, f"Unsafe filename: {name}")
        require(name not in seen_names, f"Duplicate file in manifest: {name}")
        seen_names.add(name)
        start, end = interval(name)
        require(item["event_time"] == start and item["event_end_time"] == end, f"Interval mismatch for {name}")
        require(start not in seen_hours, f"Duplicate hour in manifest: {start}")
        seen_hours.add(start)
        require(isinstance(item["sha256"], str) and len(item["sha256"]) == 64, f"Invalid sha256 for {name}")
    if "utc_window" in manifest:
        win = manifest["utc_window"]
        s_dt, e_dt = utc(win["start_utc"]), utc(win["end_utc_exclusive"])
        require(s_dt < e_dt, "Invalid manifest utc_window")
        expected_hours = int((e_dt - s_dt).total_seconds() // 3600)
        require(win["expected_hours"] == expected_hours, "utc_window expected_hours mismatch")
        require(win["present_hours"] == len(manifest["files"]), "utc_window present_hours mismatch")
        require(len(win["missing_hours"]) + win["present_hours"] == expected_hours,
                "utc_window missing/present hours do not sum to expected_hours")
    return manifest


def publish_raw_local(manifest, source_dir, store_root, config_path=DEFAULT_LAYOUT,
                      run_id="publish-001", allow_resume=False):
    """Publish raw files create-only to PB-105 LocalStore, committing manifest.json LAST."""
    validate_raw_manifest(manifest)
    source_dir = Path(source_dir)
    config = read_json(config_path)
    store = LocalStore(store_root, config, manifest["snapshot_id"], run_id)

    # Pre-validate every source file before writing anything.
    for item in manifest["files"]:
        local_file = source_dir / item["name"]
        require(local_file.is_file(), f"Missing local source file: {item['name']}")
        if item["name"].endswith(".gz"):
            info = verify_gzip_and_sha256(local_file)
            actual_sha = info["sha256"]
        else:
            actual_sha = sha256(local_file)
        require(actual_sha == item["sha256"], f"Checksum mismatch before publish: {item['name']}")

    manifest_target = store.path("raw", "manifest.json")
    require(not manifest_target.exists(), "Raw snapshot already published and immutable")

    uploaded = []
    resumed_existing = []
    for item in manifest["files"]:
        target = store.path("raw", item["name"])
        if target.exists():
            if not allow_resume:
                raise FileExistsError(f"Raw object already exists (create-only): {item['name']}")
            existing_sha = sha256(target)
            require(existing_sha == item["sha256"],
                    f"Interrupted upload checksum mismatch for {item['name']}; refusing to overwrite")
            resumed_existing.append(item["name"])
            continue
        store.put("raw-publisher", "raw", item["name"], (source_dir / item["name"]).read_bytes())
        uploaded.append(item["name"])

    manifest_bytes = (json.dumps(manifest, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    manifest_path = store.put("raw-publisher", "raw", "manifest.json", manifest_bytes)

    return {
        "status": "PUBLISHED",
        "backend": "local-pb105-store",
        "snapshot_id": manifest["snapshot_id"],
        "manifest_uri": store.paths["uris"]["raw"] + "manifest.json",
        "local_manifest_path": str(manifest_path),
        "local_snapshot_dir": str(manifest_path.parent),
        "manifest_sha256": sha256(manifest_path),
        "uploaded_files": uploaded,
        "resumed_verified_files": resumed_existing,
        "file_count": len(manifest["files"]),
        "total_bytes": manifest.get("total_bytes", sum(item.get("size_bytes", 0) for item in manifest["files"])),
        "utc_window": manifest.get("utc_window"),
    }


def publish_raw_s3(manifest, source_dir, endpoint_url, config_path=DEFAULT_LAYOUT,
                   run_id="publish-001", allow_resume=False):
    """Publish raw snapshot to MinIO/S3 using conditional create-only PUT (IfNoneMatch='*')."""
    validate_raw_manifest(manifest)
    try:
        import boto3
        from botocore.exceptions import ClientError
    except ImportError as error:
        raise RuntimeError("boto3 is required for S3/MinIO publication (PB-202 runtime)") from error

    source_dir = Path(source_dir)
    config = read_json(config_path)
    store = LocalStore(ROOT / "data/_unused_s3_render", config, manifest["snapshot_id"], run_id)
    bucket = store.paths["bucket"]
    prefix = store.paths["prefixes"]["raw"]

    for item in manifest["files"]:
        local_file = source_dir / item["name"]
        require(local_file.is_file(), f"Missing local source file: {item['name']}")
        actual_sha = verify_gzip_and_sha256(local_file)["sha256"] if item["name"].endswith(".gz") else sha256(local_file)
        require(actual_sha == item["sha256"], f"Checksum mismatch before S3 publish: {item['name']}")

    client = boto3.client("s3", endpoint_url=endpoint_url)
    manifest_key = prefix + "manifest.json"
    try:
        client.head_object(Bucket=bucket, Key=manifest_key)
        raise FileExistsError(f"Snapshot manifest already published at s3://{bucket}/{manifest_key}")
    except ClientError as error:
        code = error.response.get("Error", {}).get("Code", "")
        if code not in ("404", "NoSuchKey", "NotFound"):
            raise

    uploaded, resumed_existing = [], []
    for item in manifest["files"]:
        key = prefix + item["name"]
        payload = (source_dir / item["name"]).read_bytes()
        try:
            client.put_object(Bucket=bucket, Key=key, Body=payload, IfNoneMatch="*")
            uploaded.append(item["name"])
        except ClientError as error:
            status_code = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if allow_resume and status_code in (409, 412):
                existing = client.get_object(Bucket=bucket, Key=key)["Body"].read()
                import hashlib
                existing_sha = hashlib.sha256(existing).hexdigest()
                require(existing_sha == item["sha256"],
                        f"Interrupted S3 upload checksum mismatch for {item['name']}")
                resumed_existing.append(item["name"])
            else:
                raise

    manifest_bytes = (json.dumps(manifest, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    client.put_object(Bucket=bucket, Key=manifest_key, Body=manifest_bytes,
                      ContentType="application/json", IfNoneMatch="*")
    return {
        "status": "PUBLISHED",
        "backend": "s3-minio-conditional-put",
        "endpoint_url": endpoint_url,
        "snapshot_id": manifest["snapshot_id"],
        "manifest_uri": f"s3://{bucket}/{manifest_key}",
        "uploaded_files": uploaded,
        "resumed_verified_files": resumed_existing,
        "file_count": len(manifest["files"]),
        "post_publish_action_required": "PLATFORM must revoke scoped raw-publisher credential for this snapshot",
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--source-dir", type=Path, required=True)
    parser.add_argument("--store-root", type=Path, default=None, help="LocalStore root directory for local backend")
    parser.add_argument("--backend", choices=("local", "s3"), default="local")
    parser.add_argument("--endpoint-url", default=None, help="S3/MinIO endpoint URL when --backend s3")
    parser.add_argument("--start-utc", default=None)
    parser.add_argument("--end-utc", default=None)
    parser.add_argument("--synthetic", action="store_true")
    parser.add_argument("--allow-resume", action="store_true")
    parser.add_argument("--out-report", type=Path, default=None)
    args = parser.parse_args(argv)
    try:
        manifest = build_raw_manifest(
            snapshot_id=args.snapshot_id,
            source_dir=args.source_dir,
            start_utc=args.start_utc,
            end_utc_exclusive=args.end_utc,
            synthetic=args.synthetic,
        )
        if args.backend == "local":
            require(args.store_root is not None, "--store-root is required when --backend local")
            result = publish_raw_local(manifest, args.source_dir, args.store_root, allow_resume=args.allow_resume)
        else:
            require(args.endpoint_url is not None, "--endpoint-url is required when --backend s3")
            result = publish_raw_s3(manifest, args.source_dir, args.endpoint_url, allow_resume=args.allow_resume)
        if args.out_report is not None:
            write_json(args.out_report, result)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, RuntimeError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
