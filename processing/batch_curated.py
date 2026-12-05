"""PB-206: Reproducible curated Parquet job (Spark + local PyArrow parity).

Reads ONLY via raw snapshot manifest (never bucket listing), enforces PB-007 / PB-103
parsing rules, writes Hive-partitioned Parquet under PB-105 curated_history namespace,
separates quarantine records, verifies count/SUM/schema, and commits output_manifest.json
plus _SUCCESS last.
"""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path
import sys
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from processing.contracts import EVENT_VERSION, MAX_INT, SCOPE, identifier, interval
from processing.parser import PARSER_VERSION, file_sha256, parse_snapshot
from storage.layout import DEFAULT_LAYOUT, read_json, render, require, sha256, write_json

CURATED_MANIFEST_VERSION = "curated-manifest-v1"
MAX_EXCLUDED_DETAIL_LINES = 50_000
SUPPORTED_LAYOUTS = {
    "date_project": ("event_date", "project"),
    "date_hour_project": ("event_date", "event_hour", "project"),
}

CURATED_COLUMNS = [
    ("schema_version", pa.string()),
    ("event_id", pa.string()),
    ("event_time", pa.string()),
    ("event_end_time", pa.string()),
    ("event_date", pa.string()),
    ("event_hour", pa.string()),
    ("project", pa.string()),
    ("raw_project", pa.string()),
    ("access", pa.string()),
    ("page_title", pa.string()),
    ("views", pa.int64()),
    ("content_size", pa.int64()),
    ("source_filename", pa.string()),
    ("source_sha256", pa.string()),
    ("source_line_number", pa.int64()),
    ("snapshot_id", pa.string()),
    ("run_id", pa.string()),
    ("branch", pa.string()),
]
CURATED_SCHEMA = pa.schema(CURATED_COLUMNS)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def flatten_record(record):
    """Convert nested PB-007 event record into flat curated Parquet row."""
    event_time = record["event_time"]
    source = record["source"]
    return {
        "schema_version": record["schema_version"],
        "event_id": record["event_id"],
        "event_time": event_time,
        "event_end_time": record["event_end_time"],
        "event_date": event_time[:10],
        "event_hour": event_time[11:13],
        "project": record["project"],
        "raw_project": record["raw_project"],
        "access": record["access"],
        "page_title": record["page_title"],
        "views": int(record["views"]),
        "content_size": int(record["content_size"]),
        "source_filename": source["filename"],
        "source_sha256": source["sha256"],
        "source_line_number": int(source["line_number"]),
        "snapshot_id": record["snapshot_id"],
        "run_id": record["run_id"],
        "branch": record["branch"],
    }


def curated_partition_schema(layout_name):
    require(layout_name in SUPPORTED_LAYOUTS, f"Unknown layout: {layout_name}")
    cols = SUPPORTED_LAYOUTS[layout_name]
    return pa.schema([(col, pa.string()) for col in cols])


def write_partitioned_parquet(flat_rows, data_dir, layout_name="date_hour_project", compression="snappy"):
    """Write Hive-partitioned Parquet deterministically using PyArrow; return file inventory."""
    require(layout_name in SUPPORTED_LAYOUTS, f"Unsupported layout: {layout_name}")
    part_cols = SUPPORTED_LAYOUTS[layout_name]
    value_fields = [(name, dtype) for name, dtype in CURATED_COLUMNS if name not in part_cols]
    value_schema = pa.schema(value_fields)
    data_dir = Path(data_dir)
    data_dir.mkdir(parents=True, exist_ok=False)

    grouped = defaultdict(list)
    for row in flat_rows:
        key = tuple(row[col] for col in part_cols)
        grouped[key].append(row)

    written_files = []
    for key in sorted(grouped):
        group_rows = sorted(
            grouped[key],
            key=lambda r: (r["event_time"], r["project"], r["raw_project"], r["page_title"], r["event_id"]),
        )
        part_dir = data_dir
        for col, val in zip(part_cols, key):
            part_dir = part_dir / f"{col}={val}"
        part_dir.mkdir(parents=True, exist_ok=True)
        out_file = part_dir / "part-00000.parquet"
        columns = {name: [r[name] for r in group_rows] for name, _ in value_fields}
        table = pa.table(columns, schema=value_schema)
        pq.write_table(table, out_file, compression=compression)
        rel_path = out_file.relative_to(data_dir).as_posix()
        written_files.append({
            "path": rel_path,
            "partition": dict(zip(part_cols, key)),
            "rows": len(group_rows),
            "size_bytes": out_file.stat().st_size,
            "sha256": sha256(out_file),
        })

    return written_files


def write_partitioned_parquet_from_table(table, data_dir, layout_name="date_hour_project", compression="snappy"):
    """Fast Arrow-native Hive-partitioned Parquet writer for large datasets (millions of rows)."""
    require(layout_name in SUPPORTED_LAYOUTS, f"Unsupported layout: {layout_name}")
    part_cols = list(SUPPORTED_LAYOUTS[layout_name])
    value_cols = [name for name, _ in CURATED_COLUMNS if name not in part_cols]
    value_schema = pa.schema([(name, dtype) for name, dtype in CURATED_COLUMNS if name not in part_cols])

    canonical = table.select(CURATED_SCHEMA.names).cast(CURATED_SCHEMA)
    data_dir = Path(data_dir)
    data_dir.mkdir(parents=True, exist_ok=False)
    if canonical.num_rows == 0:
        return []

    distinct_parts = canonical.group_by(part_cols).aggregate([])
    part_keys = sorted(zip(*(distinct_parts[c].to_pylist() for c in part_cols)))

    written_files = []
    for key in part_keys:
        mask = None
        for col, val in zip(part_cols, key):
            cond = pc.equal(canonical[col], val)
            mask = cond if mask is None else pc.and_(mask, cond)
        sub = canonical.filter(mask).sort_by([
            ("event_time", "ascending"),
            ("project", "ascending"),
            ("raw_project", "ascending"),
            ("page_title", "ascending"),
            ("event_id", "ascending"),
        ])
        part_dir = data_dir
        for col, val in zip(part_cols, key):
            part_dir = part_dir / f"{col}={val}"
        part_dir.mkdir(parents=True, exist_ok=True)
        out_file = part_dir / "part-00000.parquet"
        pq.write_table(sub.select(value_cols).cast(value_schema), out_file, compression=compression)
        rel_path = out_file.relative_to(data_dir).as_posix()
        written_files.append({
            "path": rel_path,
            "partition": dict(zip(part_cols, key)),
            "rows": sub.num_rows,
            "size_bytes": out_file.stat().st_size,
            "sha256": sha256(out_file),
        })
    return written_files


def read_curated_parquet(curated_dir, layout_name=None):
    """Read curated Parquet dataset back with exact string partition types."""
    curated_dir = Path(curated_dir)
    manifest_path = curated_dir / "output_manifest.json"
    if layout_name is None and manifest_path.exists():
        layout_name = read_json(manifest_path)["layout"]
    layout_name = layout_name or "date_hour_project"
    data_dir = curated_dir / "data"
    if not data_dir.exists() or not any(data_dir.rglob("*.parquet")):
        return pa.table({name: pa.array([], type=dtype) for name, dtype in CURATED_COLUMNS}, schema=CURATED_SCHEMA)
    part_schema = curated_partition_schema(layout_name)
    dataset = ds.dataset(data_dir, format="parquet", partitioning=ds.HivePartitioning(part_schema))
    table = dataset.to_table()
    # Reorder columns to canonical CURATED_SCHEMA order.
    return table.select([name for name, _ in CURATED_COLUMNS]).cast(CURATED_SCHEMA)


def _write_with_spark(flat_rows, data_dir, layout_name, compression, app_name, master=None,
                      staging=None):
    """Real PySpark writer path for PB-203 distributed Spark clusters (or spark-submit)."""
    from pyspark.sql import SparkSession
    from pyspark.sql import types as T

    part_cols = list(SUPPORTED_LAYOUTS[layout_name])
    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)
    if staging:
        endpoint, bucket, prefix = staging
        builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
        builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
        builder.config("spark.hadoop.fs.s3a.directory.marker.retention", "keep")
        builder.config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https://")).lower())
        builder.config("spark.hadoop.fs.s3a.aws.credentials.provider",
                       "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
    spark = builder.config("spark.sql.parquet.compression.codec", compression).getOrCreate()
    try:
        spark_schema = T.StructType([
            T.StructField("schema_version", T.StringType(), False),
            T.StructField("event_id", T.StringType(), False),
            T.StructField("event_time", T.StringType(), False),
            T.StructField("event_end_time", T.StringType(), False),
            T.StructField("event_date", T.StringType(), False),
            T.StructField("event_hour", T.StringType(), False),
            T.StructField("project", T.StringType(), False),
            T.StructField("raw_project", T.StringType(), False),
            T.StructField("access", T.StringType(), False),
            T.StructField("page_title", T.StringType(), False),
            T.StructField("views", T.LongType(), False),
            T.StructField("content_size", T.LongType(), False),
            T.StructField("source_filename", T.StringType(), False),
            T.StructField("source_sha256", T.StringType(), False),
            T.StructField("source_line_number", T.LongType(), False),
            T.StructField("snapshot_id", T.StringType(), False),
            T.StructField("run_id", T.StringType(), False),
            T.StructField("branch", T.StringType(), False),
        ])
        df = spark.createDataFrame(flat_rows, schema=spark_schema)
        destination = f"s3a://{bucket}/{prefix}" if staging else str(data_dir)
        df.write.mode("errorifexists").partitionBy(*part_cols).parquet(destination)
        if staging:
            from processing.replay_common import keys, s3_client
            client = s3_client(endpoint)
            for key in keys(client, bucket, prefix + "/"):
                if not key.endswith(".parquet"):
                    continue
                relative = Path(key[len(prefix) + 1:])
                require(not relative.is_absolute() and ".." not in relative.parts, "Invalid staged Parquet path")
                target = Path(data_dir) / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                client.download_file(bucket, key, str(target))
        app_id = spark.sparkContext.applicationId
        spark_version = spark.version
        spark_conf = dict(spark.sparkContext.getConf().getAll())
        written_files = []
        for p in sorted(Path(data_dir).rglob("*.parquet")):
            relative = p.relative_to(data_dir)
            partition = dict(part.split("=", 1) for part in relative.parts[:-1])
            require(set(partition) == set(part_cols), "Unexpected Spark Parquet partition layout")
            written_files.append({
                "path": relative.as_posix(),
                "partition": partition,
                "rows": pq.read_metadata(p).num_rows,
                "size_bytes": p.stat().st_size,
                "sha256": sha256(p),
            })
        return written_files, {"spark_app_id": app_id, "spark_version": spark_version, "spark_conf": spark_conf}
    finally:
        spark.stop()


def _stream_snapshot_to_arrow(manifest, input_dir, run_id, branch):
    """Memory-efficient streaming parser producing a canonical CURATED_SCHEMA Arrow Table.

    Implements exact PB-007 / processing.contracts.parse_line semantics while handling
    multi-million-line real Wikimedia hourly dumps without holding millions of Python dicts.
    """
    snapshot_id = manifest["snapshot_id"]
    require(manifest.get("files"), "Empty snapshot manifest")
    project_access = SCOPE["project_access"]

    batches = []
    rejected = []
    excluded_detail = []
    total_excluded = 0
    file_reports = []
    seen_files = set()
    by_raw_project_views = Counter()
    by_project_access_records = Counter()
    by_project_access_views = Counter()

    for item in manifest["files"]:
        name = item["name"]
        start, end = interval(name)
        require(name not in seen_files, f"Duplicate file in manifest: {name}")
        seen_files.add(name)
        require(item.get("event_time", start) == start and item.get("event_end_time", end) == end,
                f"Manifest interval disagrees with filename: {name}")

        file_path = Path(input_dir) / name
        checksum = file_sha256(file_path)
        require(checksum == item["sha256"], f"Raw checksum mismatch: {name}")

        event_date = start[:10]
        event_hour = start[11:13]
        id_prefix = f'["{name}","{checksum}",'
        seen_keys = set()

        col_event_id = []
        col_project = []
        col_raw_project = []
        col_access = []
        col_page_title = []
        col_views = []
        col_content_size = []
        col_line_number = []

        f_total_lines = 0
        f_accepted = 0
        f_rejected = 0
        f_excluded = 0
        f_rej_reasons = Counter()
        f_rec_by_rp = Counter()
        f_views_by_rp = Counter()

        opener = gzip.open if name.endswith(".gz") else open
        with opener(file_path, "rb") as stream:
            for number, raw in enumerate(stream, 1):
                f_total_lines += 1
                try:
                    text = raw.decode("utf-8")
                except UnicodeDecodeError:
                    f_rejected += 1
                    f_rej_reasons["invalid_utf8"] += 1
                    rejected.append({"filename": name, "line_number": number, "reason": "invalid_utf8"})
                    continue

                stripped = text.rstrip("\r\n")
                parts = stripped.split(" ")
                if len(parts) != 4 or not parts[0] or not parts[1] or not parts[2] or not parts[3]:
                    f_rejected += 1
                    f_rej_reasons["field_count_or_separator"] += 1
                    rejected.append({"filename": name, "line_number": number, "reason": "field_count_or_separator"})
                    continue

                raw_project, title, views_s, size_s = parts
                if title == "-" or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in title):
                    f_rejected += 1
                    f_rej_reasons["invalid_title"] += 1
                    rejected.append({"filename": name, "line_number": number, "reason": "invalid_title"})
                    continue

                if not (
                    len(views_s) <= 19 and views_s.isascii() and views_s.isdigit()
                    and len(size_s) <= 19 and size_s.isascii() and size_s.isdigit()
                ):
                    f_rejected += 1
                    f_rej_reasons["invalid_nonnegative_int64"] += 1
                    rejected.append({"filename": name, "line_number": number, "reason": "invalid_nonnegative_int64"})
                    continue

                views_i = int(views_s)
                size_i = int(size_s)
                if views_i > MAX_INT or size_i > MAX_INT:
                    f_rejected += 1
                    f_rej_reasons["invalid_nonnegative_int64"] += 1
                    rejected.append({"filename": name, "line_number": number, "reason": "invalid_nonnegative_int64"})
                    continue

                policy = project_access.get(raw_project)
                if policy is None:
                    f_excluded += 1
                    total_excluded += 1
                    if len(excluded_detail) < MAX_EXCLUDED_DETAIL_LINES:
                        excluded_detail.append({
                            "filename": name,
                            "line_number": number,
                            "reason": "out_of_scope_project_access",
                        })
                    continue

                bkey = (raw_project, title)
                if bkey in seen_keys:
                    f_rejected += 1
                    f_rej_reasons["duplicate_domain_title_hour"] += 1
                    rejected.append({"filename": name, "line_number": number, "reason": "duplicate_domain_title_hour"})
                    continue
                seen_keys.add(bkey)

                ev_id = hashlib.sha256(f"{id_prefix}{number}]".encode("utf-8")).hexdigest()
                proj = policy["project"]
                acc = policy["access"]

                col_event_id.append(ev_id)
                col_project.append(proj)
                col_raw_project.append(raw_project)
                col_access.append(acc)
                col_page_title.append(title)
                col_views.append(views_i)
                col_content_size.append(size_i)
                col_line_number.append(number)

                f_accepted += 1
                f_rec_by_rp[raw_project] += 1
                f_views_by_rp[raw_project] += views_i
                by_raw_project_views[raw_project] += views_i
                pa_key = f"{proj}:{acc}"
                by_project_access_records[pa_key] += 1
                by_project_access_views[pa_key] += views_i

        if f_accepted > 0:
            batches.append(pa.table({
                "schema_version": pa.array([EVENT_VERSION] * f_accepted, type=pa.string()),
                "event_id": pa.array(col_event_id, type=pa.string()),
                "event_time": pa.array([start] * f_accepted, type=pa.string()),
                "event_end_time": pa.array([end] * f_accepted, type=pa.string()),
                "event_date": pa.array([event_date] * f_accepted, type=pa.string()),
                "event_hour": pa.array([event_hour] * f_accepted, type=pa.string()),
                "project": pa.array(col_project, type=pa.string()),
                "raw_project": pa.array(col_raw_project, type=pa.string()),
                "access": pa.array(col_access, type=pa.string()),
                "page_title": pa.array(col_page_title, type=pa.string()),
                "views": pa.array(col_views, type=pa.int64()),
                "content_size": pa.array(col_content_size, type=pa.int64()),
                "source_filename": pa.array([name] * f_accepted, type=pa.string()),
                "source_sha256": pa.array([checksum] * f_accepted, type=pa.string()),
                "source_line_number": pa.array(col_line_number, type=pa.int64()),
                "snapshot_id": pa.array([snapshot_id] * f_accepted, type=pa.string()),
                "run_id": pa.array([run_id] * f_accepted, type=pa.string()),
                "branch": pa.array([branch] * f_accepted, type=pa.string()),
            }, schema=CURATED_SCHEMA))

        file_reports.append({
            "filename": name,
            "sha256": checksum,
            "size_bytes": file_path.stat().st_size,
            "event_time": start,
            "event_end_time": end,
            "total_lines": f_total_lines,
            "accepted": f_accepted,
            "rejected": f_rejected,
            "excluded": f_excluded,
            "rejected_by_reason": dict(sorted(f_rej_reasons.items())),
            "records_by_raw_project": {k: f_rec_by_rp[k] for k in project_access},
            "views_by_raw_project": {k: f_views_by_rp[k] for k in project_access},
            "total_views": sum(f_views_by_rp.values()),
        })

    if batches:
        full_table = pa.concat_tables(batches)
    else:
        full_table = pa.table({name: pa.array([], type=dtype) for name, dtype in CURATED_COLUMNS}, schema=CURATED_SCHEMA)

    return {
        "table": full_table,
        "rejected": rejected,
        "excluded_detail": excluded_detail,
        "excluded_total": total_excluded,
        "excluded_detail_truncated": total_excluded > len(excluded_detail),
        "file_reports": file_reports,
        "summary": {
            "files_parsed": len(file_reports),
            "total_raw_lines": sum(f["total_lines"] for f in file_reports),
            "accepted_records": full_table.num_rows,
            "rejected_records": len(rejected),
            "excluded_records": total_excluded,
            "total_views": sum(by_raw_project_views.values()),
            "by_raw_project": {k: by_raw_project_views[k] for k in project_access},
            "records_by_project_access": dict(sorted(by_project_access_records.items())),
            "views_by_project_access": dict(sorted(by_project_access_views.items())),
        },
    }


def build_curated(manifest_path, output_root, run_id, input_dir=None, branch="history",
                  layout_name="date_hour_project", compression="snappy", engine="pyarrow",
                  spark_master=None, layout_config_path=DEFAULT_LAYOUT, spark_staging_endpoint=None):
    """Execute PB-206 curated Parquet pipeline and verify output before committing _SUCCESS."""
    identifier(run_id)
    require(branch in ("history", "replay"), f"Invalid branch: {branch}")
    require(layout_name in SUPPORTED_LAYOUTS, f"Invalid layout: {layout_name}")
    require(engine in ("pyarrow", "spark"), f"Invalid engine: {engine}")

    manifest_path = Path(manifest_path)
    manifest = read_json(manifest_path)
    snapshot_id = identifier(manifest["snapshot_id"])
    input_dir = Path(input_dir) if input_dir is not None else manifest_path.parent

    layout_cfg = read_json(layout_config_path)
    rendered = render(layout_cfg, snapshot_id, run_id)
    require(not spark_staging_endpoint or engine == "spark", "S3 staging requires the Spark engine")
    staging = (spark_staging_endpoint, rendered["bucket"],
               rendered["prefixes"][f"checkpoint_{branch}"] + "batch-parquet") if spark_staging_endpoint else None
    ns_key = f"curated_{branch}"
    target_dir = Path(output_root) / rendered["bucket"] / rendered["prefixes"][ns_key]
    require(not target_dir.exists(), f"Curated run directory already exists (immutable run): {target_dir}")

    started_at = utc_now()
    t0 = time.perf_counter()

    target_dir.mkdir(parents=True, exist_ok=False)
    data_dir = target_dir / "data"
    quarantine_dir = target_dir / "quarantine"
    quarantine_dir.mkdir(parents=True, exist_ok=True)

    engine_meta = {"engine": engine, "runtime_scope": "local-pyarrow-offline" if engine == "pyarrow" else "spark-runtime"}
    if engine == "pyarrow":
        streamed = _stream_snapshot_to_arrow(manifest, input_dir, run_id=run_id, branch=branch)
        summary = streamed["summary"]
        written_files = write_partitioned_parquet_from_table(
            streamed["table"], data_dir, layout_name=layout_name, compression=compression
        )
        engine_meta["pyarrow_version"] = pa.__version__
        write_json(quarantine_dir / "rejected.json", streamed["rejected"])
        write_json(quarantine_dir / "excluded.json", streamed["excluded_detail"])
        write_json(quarantine_dir / "excluded_summary.json", {
            "total_excluded_records": streamed["excluded_total"],
            "detail_lines_stored": len(streamed["excluded_detail"]),
            "detail_truncated": streamed["excluded_detail_truncated"],
        })
        write_json(quarantine_dir / "file_reports.json", streamed["file_reports"])
    else:
        parsed = parse_snapshot(manifest, input_dir, run_id=run_id, branch=branch)
        flat_rows = [flatten_record(rec) for rec in parsed["records"]]
        written_files, spark_info = _write_with_spark(
            flat_rows,
            data_dir,
            layout_name=layout_name,
            compression=compression,
            app_name=f"wao-pb206-{snapshot_id}-{run_id}",
            master=spark_master,
            staging=staging,
        )
        engine_meta.update(spark_info)
        by_pa_rec = Counter(f"{r['project']}:{r['access']}" for r in flat_rows)
        by_pa_views = Counter()
        for r in flat_rows:
            by_pa_views[f"{r['project']}:{r['access']}"] += r["views"]
        summary = {
            **parsed["summary"],
            "records_by_project_access": dict(sorted(by_pa_rec.items())),
            "views_by_project_access": dict(sorted(by_pa_views.items())),
        }
        write_json(quarantine_dir / "rejected.json", parsed["rejected"])
        write_json(quarantine_dir / "excluded.json", parsed["excluded"])
        write_json(quarantine_dir / "file_reports.json", parsed["file_reports"])

    # Read back curated Parquet and verify schema, count, SUM(views), and unique event_ids.
    readback = read_curated_parquet(target_dir, layout_name=layout_name)
    require(readback.schema == CURATED_SCHEMA, "Readback Parquet schema mismatch")
    rb_rows = readback.num_rows
    rb_views = int(pc.sum(readback["views"]).as_py() or 0) if rb_rows else 0
    rb_unique_ids = int(pc.count_distinct(readback["event_id"]).as_py() or 0) if rb_rows else 0
    require(rb_rows == summary["accepted_records"], f"Curated row count mismatch: {rb_rows} != {summary['accepted_records']}")
    require(rb_views == summary["total_views"],
            f"Curated SUM(views) mismatch: {rb_views} != {summary['total_views']}")
    require(rb_unique_ids == rb_rows, "Duplicate event_id detected in curated Parquet")

    total_parquet_bytes = sum(f["size_bytes"] for f in written_files)
    elapsed = round(time.perf_counter() - t0, 6)

    output_manifest = {
        "manifest_version": CURATED_MANIFEST_VERSION,
        "status": "COMPLETE",
        "started_at_utc": started_at,
        "finished_at_utc": utc_now(),
        "duration_seconds": elapsed,
        "snapshot_id": snapshot_id,
        "run_id": run_id,
        "branch": branch,
        "schema_version": EVENT_VERSION,
        "parser_version": PARSER_VERSION,
        "layout": layout_name,
        "partition_columns": list(SUPPORTED_LAYOUTS[layout_name]),
        "compression": compression,
        "engine_meta": engine_meta,
        "input_manifest": {
            "path": str(manifest_path),
            "sha256": sha256(manifest_path),
            "synthetic": bool(manifest.get("synthetic", False)),
            "file_count": len(manifest["files"]),
        },
        "storage": {
            "logical_uri": rendered["uris"][ns_key],
            "local_dir": str(target_dir),
            "data_dir": str(data_dir),
            "quarantine_dir": str(quarantine_dir),
        },
        "verification": {
            "status": "PASS",
            "schema_verified": True,
            "unique_event_ids": rb_unique_ids,
            "accepted_records": rb_rows,
            "rejected_records": summary["rejected_records"],
            "excluded_records": summary["excluded_records"],
            "total_views": rb_views,
            "by_raw_project": summary["by_raw_project"],
            "records_by_project_access": summary["records_by_project_access"],
            "views_by_project_access": summary["views_by_project_access"],
        },
        "parquet_stats": {
            "file_count": len(written_files),
            "total_bytes": total_parquet_bytes,
            "files": written_files,
        },
        "schema_fields": [{"name": name, "type": str(dtype)} for name, dtype in CURATED_COLUMNS],
    }

    write_json(target_dir / "output_manifest.json", output_manifest)
    # Commit _SUCCESS completion marker LAST.
    (target_dir / "_SUCCESS").write_text(
        json.dumps({"snapshot_id": snapshot_id, "run_id": run_id, "completed_at_utc": utc_now()}, indent=2) + "\n",
        encoding="utf-8",
    )
    return output_manifest


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True, help="Raw snapshot manifest.json")
    parser.add_argument("--input-dir", type=Path, default=None, help="Raw files directory (defaults to manifest parent)")
    parser.add_argument("--output-root", type=Path, required=True, help="PB-105 storage root directory")
    parser.add_argument("--run-id", required=True, help="Unique run identifier")
    parser.add_argument("--branch", choices=("history", "replay"), default="history")
    parser.add_argument("--layout", choices=tuple(SUPPORTED_LAYOUTS), default="date_hour_project")
    parser.add_argument("--compression", choices=("snappy", "zstd", "gzip", "none"), default="snappy")
    parser.add_argument("--engine", choices=("pyarrow", "spark"), default="pyarrow")
    parser.add_argument("--spark-master", default=None)
    parser.add_argument("--spark-staging-endpoint", help="S3 endpoint for Spark workers without a shared filesystem")
    parser.add_argument("--report", type=Path, default=None)
    args = parser.parse_args(argv)
    try:
        result = build_curated(
            manifest_path=args.manifest,
            output_root=args.output_root,
            run_id=args.run_id,
            input_dir=args.input_dir,
            branch=args.branch,
            layout_name=args.layout,
            compression=args.compression,
            engine=args.engine,
            spark_master=args.spark_master,
            spark_staging_endpoint=args.spark_staging_endpoint,
        )
        if args.report is not None:
            write_json(args.report, result)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
