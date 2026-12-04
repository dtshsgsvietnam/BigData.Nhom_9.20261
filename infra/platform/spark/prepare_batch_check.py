"""Build the PLATFORM integration snapshot from the published PB-101 excerpt."""

import argparse
import json
from pathlib import Path

from ingestion.manifest import build_raw_manifest

ROOT = Path(__file__).resolve().parents[3]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    excerpt = (ROOT / "tests/fixtures/wikimedia-observed/excerpt.txt").read_text(encoding="utf-8")
    args.output.mkdir(parents=True)
    raw_name = "pageviews-20261001-000000"
    (args.output / raw_name).write_bytes(excerpt.encode("utf-8"))
    manifest = build_raw_manifest(args.snapshot, args.output, filenames=[raw_name])
    manifest["integration_sample"] = {
        "kind": "derived-wikimedia-excerpt",
        "complete_source_hour": False,
        "upstream_sha256": "9b1b44b97dc8891e0ad8dde5ff0eb37f470d7a155abfe22eaf3048d564ae063e",
        "source_line_numbers": [369052, 369053, 369054, 1279277, 1279278, 1279279,
                                4077932, 4077933, 4077934, 4082140, 4082141, 4082143],
    }
    print(args.output / "manifest.json")
    (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
