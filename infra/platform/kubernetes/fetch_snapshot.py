"""Stage the exact object-store snapshot on the runner using read-only raw access."""

import argparse
import json
from pathlib import Path

from ingestion.manifest import validate_raw_manifest
from processing.replay_common import paths, read_object, require, s3_client, write_local
from storage.layout import sha256


def fetch_snapshot(snapshot, output, endpoint):
    bucket, layout = paths(snapshot, "snapshot-fetch")
    prefix = layout["raw"]
    client = s3_client(endpoint)
    raw = read_object(client, bucket, prefix + "manifest.json")
    manifest = json.loads(raw)
    validate_raw_manifest(manifest)
    require(manifest["snapshot_id"] == snapshot, "Unexpected snapshot identity")
    output.mkdir(parents=True, exist_ok=True)
    local_manifest = output / "manifest.json"
    require(not local_manifest.exists() or local_manifest.read_bytes() == raw, "Snapshot manifest changed")
    for item in manifest["files"]:
        target = output / item["name"]
        if not target.exists():
            temporary = target.with_suffix(target.suffix + ".download")
            client.download_file(bucket, prefix + item["name"], str(temporary))
            require(sha256(temporary) == item["sha256"], f"Incorrect checksum for {target.name}")
            temporary.replace(target)
        require(target.stat().st_size == item["size_bytes"] and sha256(target) == item["sha256"],
                f"Raw artifact differs from manifest: {target.name}")
    if not local_manifest.exists():
        write_local(local_manifest, raw)
    return local_manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--endpoint", default="http://minio:9000")
    args = parser.parse_args()
    print(fetch_snapshot(args.snapshot, args.out, args.endpoint))
