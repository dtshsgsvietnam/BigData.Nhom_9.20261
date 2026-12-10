"""PB-207: Materialize two comparable Parquet storage layouts (A vs B) and prove equivalence.

Layout A: date_project      (event_date=YYYY-MM-DD/project={en|vi}/part-00000.parquet)
Layout B: date_hour_project (event_date=YYYY-MM-DD/event_hour=HH/project={en|vi}/part-00000.parquet)

Both layouts share the exact same snapshot, logical rows, schema, and compression codec.
Logical equivalence is verified strictly before PB-702 benchmarking.
"""

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import statistics
import sys
from tempfile import TemporaryFile

import pyarrow as pa
import pyarrow.compute as pc

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from processing.batch_curated import (
    CURATED_SCHEMA,
    SUPPORTED_LAYOUTS,
    read_curated_parquet,
    write_partitioned_parquet_from_table,
)
from processing.contracts import identifier
from storage.layout import read_json, require, sha256, write_json

LAYOUT_COMPARE_VERSION = "storage-layouts-v1"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def _canonical_table_digest(table):
    """Compute a fast deterministic logical content digest independent of physical partitioning."""
    canonical = table.select(CURATED_SCHEMA.names).cast(CURATED_SCHEMA)
    if canonical.num_rows > 0:
        canonical = canonical.sort_by([
            ("event_id", "ascending"),
            ("event_time", "ascending"),
            ("raw_project", "ascending"),
            ("page_title", "ascending"),
        ]).combine_chunks()

    hasher = hashlib.sha256()
    # Spill the serialized table so verification only adds a small read buffer.
    with TemporaryFile() as sink:
        with pa.ipc.new_stream(sink, CURATED_SCHEMA) as writer:
            writer.write_table(canonical)
        sink.seek(0)
        while block := sink.read(1024 * 1024):
            hasher.update(block)

    total_views = int(pc.sum(canonical["views"]).as_py() or 0) if canonical.num_rows > 0 else 0
    by_hour_project = Counter()
    if canonical.num_rows > 0:
        grouped = canonical.group_by(["event_time", "project"]).aggregate([("views", "sum")])
        for t, p, v in zip(
            grouped["event_time"].to_pylist(),
            grouped["project"].to_pylist(),
            grouped["views_sum"].to_pylist(),
        ):
            by_hour_project[(t, p)] = int(v)

    return {
        "row_count": canonical.num_rows,
        "total_views": total_views,
        "logical_sha256": hasher.hexdigest(),
        "hourly_project_views": {f"{t}|{p}": v for (t, p), v in sorted(by_hour_project.items())},
    }


def _file_stats(written_files):
    sizes = [f["size_bytes"] for f in written_files]
    return {
        "file_count": len(written_files),
        "partition_count": len(written_files),
        "total_bytes": sum(sizes),
        "min_file_bytes": min(sizes) if sizes else 0,
        "median_file_bytes": statistics.median(sizes) if sizes else 0,
        "max_file_bytes": max(sizes) if sizes else 0,
        "mean_file_bytes": round(statistics.mean(sizes), 2) if sizes else 0,
    }


def build_ab_layouts(curated_dir, out_dir, compression="snappy",
                     layout_a="date_project", layout_b="date_hour_project"):
    """Materialize Layout A and Layout B from a completed PB-206 curated run and verify equivalence."""
    require(layout_a != layout_b, "Layout A and Layout B must differ")
    require(layout_a in SUPPORTED_LAYOUTS and layout_b in SUPPORTED_LAYOUTS, "Unsupported layout name")

    curated_dir = Path(curated_dir)
    require((curated_dir / "_SUCCESS").exists(), f"Missing _SUCCESS in {curated_dir}")
    src_manifest = read_json(curated_dir / "output_manifest.json")
    snapshot_id = identifier(src_manifest["snapshot_id"])
    run_id = identifier(src_manifest["run_id"])

    out_dir = Path(out_dir)
    require(not out_dir.exists(), f"Output layout comparison directory already exists: {out_dir}")
    out_dir.mkdir(parents=True, exist_ok=False)

    src_table = read_curated_parquet(curated_dir, layout_name=src_manifest["layout"])
    src_digest = _canonical_table_digest(src_table)

    layouts_meta = {}
    digests = {}
    for label, layout_name in (("layout_a", layout_a), ("layout_b", layout_b)):
        variant_dir = out_dir / f"{label}_{layout_name}"
        variant_dir.mkdir(parents=True, exist_ok=False)
        written = write_partitioned_parquet_from_table(
            src_table, variant_dir / "data", layout_name=layout_name, compression=compression
        )
        variant_manifest = {
            "snapshot_id": snapshot_id,
            "run_id": run_id,
            "layout_label": label,
            "layout": layout_name,
            "partition_columns": list(SUPPORTED_LAYOUTS[layout_name]),
            "compression": compression,
            "stats": _file_stats(written),
            "files": written,
        }
        write_json(variant_dir / "output_manifest.json", variant_manifest)

        rb_table = read_curated_parquet(variant_dir, layout_name=layout_name)
        require(rb_table.schema == CURATED_SCHEMA, f"{label} schema mismatch on readback")
        digests[label] = _canonical_table_digest(rb_table)
        layouts_meta[label] = {
            "layout": layout_name,
            "partition_columns": list(SUPPORTED_LAYOUTS[layout_name]),
            "compression": compression,
            "dir": str(variant_dir),
            "stats": variant_manifest["stats"],
            "digest": {
                "row_count": digests[label]["row_count"],
                "total_views": digests[label]["total_views"],
                "logical_sha256": digests[label]["logical_sha256"],
            },
        }

    equivalent = (
        src_digest["logical_sha256"] == digests["layout_a"]["logical_sha256"] == digests["layout_b"]["logical_sha256"]
        and src_digest["row_count"] == digests["layout_a"]["row_count"] == digests["layout_b"]["row_count"]
        and src_digest["total_views"] == digests["layout_a"]["total_views"] == digests["layout_b"]["total_views"]
    )
    require(equivalent, "Layout A and Layout B failed logical equivalence check")

    report = {
        "report_version": LAYOUT_COMPARE_VERSION,
        "generated_at_utc": utc_now(),
        "status": "PASS",
        "snapshot_id": snapshot_id,
        "run_id": run_id,
        "compression": compression,
        "source_curated_manifest": {
            "path": str(curated_dir / "output_manifest.json"),
            "sha256": sha256(curated_dir / "output_manifest.json"),
        },
        "equivalence_verification": {
            "status": "PASS",
            "source_logical_sha256": src_digest["logical_sha256"],
            "row_count": src_digest["row_count"],
            "total_views": src_digest["total_views"],
        },
        "layouts": layouts_meta,
    }
    write_json(out_dir / "layouts_manifest.json", report)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curated-dir", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--compression", choices=("snappy", "zstd", "gzip", "none"), default="snappy")
    parser.add_argument("--layout-a", choices=tuple(SUPPORTED_LAYOUTS), default="date_project")
    parser.add_argument("--layout-b", choices=tuple(SUPPORTED_LAYOUTS), default="date_hour_project")
    args = parser.parse_args(argv)
    try:
        result = build_ab_layouts(
            curated_dir=args.curated_dir,
            out_dir=args.out_dir,
            compression=args.compression,
            layout_a=args.layout_a,
            layout_b=args.layout_b,
        )
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
