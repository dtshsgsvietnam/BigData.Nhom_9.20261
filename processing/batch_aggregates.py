"""PB-301: Batch aggregates (hourly/daily views, project traffic, deterministic top-N).

Produces finalized outputs under PB-105 outputs/history/{snapshot_id}/{run_id}/:
1. hourly_project_views   (schema_version = pageviews-hourly-v1, exact PB-007 contract)
2. daily_project_views    (schema_version = pageviews-daily-v1, with observed hour counts)
3. hourly_page_views      (schema_version = pageviews-hourly-page-v1, desktop + mobile-web)
4. daily_page_views       (schema_version = pageviews-daily-page-v1)
5. hourly_top_pages       (schema_version = pageviews-topn-v1, tie-break: views DESC, page_title ASC)
6. daily_top_pages        (schema_version = pageviews-topn-v1, tie-break: views DESC, page_title ASC)

Provides aggregate_manifest.json + _SUCCESS for PLATFORM (PB-603/PB-609) and STREAM (PB-506/PB-507).
"""

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from processing.batch_curated import read_curated_parquet
from processing.contracts import OUTPUT_VERSION, identifier, validate_hourly
from storage.layout import DEFAULT_LAYOUT, read_json, render, require, sha256, write_json

AGGREGATE_MANIFEST_VERSION = "aggregate-manifest-v1"
DAILY_PROJECT_VERSION = "pageviews-daily-v1"
HOURLY_PAGE_VERSION = "pageviews-hourly-page-v1"
DAILY_PAGE_VERSION = "pageviews-daily-page-v1"
TOPN_VERSION = "pageviews-topn-v1"
TIE_BREAK_RULE = "views DESC, page_title ASC (UTF-8 codepoint lexicographical)"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def _write_table_parquet(rows, schema, path, compression="snappy"):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if rows:
        cols = {field.name: [r[field.name] for r in rows] for field in schema}
        table = pa.table(cols, schema=schema)
    else:
        table = pa.table({field.name: pa.array([], type=field.type) for field in schema}, schema=schema)
    pq.write_table(table, path, compression=compression)
    return {"path": str(path), "rows": len(rows), "size_bytes": path.stat().st_size, "sha256": sha256(path)}


HOURLY_PROJECT_SCHEMA = pa.schema([
    ("schema_version", pa.string()),
    ("metric", pa.string()),
    ("snapshot_id", pa.string()),
    ("run_id", pa.string()),
    ("branch", pa.string()),
    ("event_time", pa.string()),
    ("event_end_time", pa.string()),
    ("project", pa.string()),
    ("access", pa.string()),
    ("views", pa.int64()),
    ("source_event_count", pa.int64()),
    ("status", pa.string()),
])

DAILY_PROJECT_SCHEMA = pa.schema([
    ("schema_version", pa.string()),
    ("metric", pa.string()),
    ("snapshot_id", pa.string()),
    ("run_id", pa.string()),
    ("branch", pa.string()),
    ("event_date", pa.string()),
    ("project", pa.string()),
    ("access", pa.string()),
    ("desktop_views", pa.int64()),
    ("mobile_views", pa.int64()),
    ("views", pa.int64()),
    ("source_event_count", pa.int64()),
    ("distinct_pages", pa.int64()),
    ("hours_observed", pa.int64()),
    ("is_complete_day", pa.bool_()),
    ("status", pa.string()),
])

HOURLY_PAGE_SCHEMA = pa.schema([
    ("schema_version", pa.string()),
    ("metric", pa.string()),
    ("snapshot_id", pa.string()),
    ("run_id", pa.string()),
    ("branch", pa.string()),
    ("event_time", pa.string()),
    ("event_end_time", pa.string()),
    ("event_date", pa.string()),
    ("project", pa.string()),
    ("page_title", pa.string()),
    ("access", pa.string()),
    ("desktop_views", pa.int64()),
    ("mobile_views", pa.int64()),
    ("views", pa.int64()),
    ("source_event_count", pa.int64()),
    ("status", pa.string()),
])

DAILY_PAGE_SCHEMA = pa.schema([
    ("schema_version", pa.string()),
    ("metric", pa.string()),
    ("snapshot_id", pa.string()),
    ("run_id", pa.string()),
    ("branch", pa.string()),
    ("event_date", pa.string()),
    ("project", pa.string()),
    ("page_title", pa.string()),
    ("access", pa.string()),
    ("desktop_views", pa.int64()),
    ("mobile_views", pa.int64()),
    ("views", pa.int64()),
    ("source_event_count", pa.int64()),
    ("hours_active", pa.int64()),
    ("status", pa.string()),
])

TOPN_SCHEMA = pa.schema([
    ("schema_version", pa.string()),
    ("metric", pa.string()),
    ("snapshot_id", pa.string()),
    ("run_id", pa.string()),
    ("branch", pa.string()),
    ("grain", pa.string()),
    ("period", pa.string()),
    ("project", pa.string()),
    ("access", pa.string()),
    ("rank", pa.int64()),
    ("page_title", pa.string()),
    ("views", pa.int64()),
    ("desktop_views", pa.int64()),
    ("mobile_views", pa.int64()),
    ("status", pa.string()),
])


def compute_aggregates_from_rows(rows, snapshot_id, run_id, branch="history", top_n=20):
    """Compute all PB-301 aggregate datasets deterministically from curated rows."""
    identifier(snapshot_id)
    identifier(run_id)
    require(branch in ("history", "replay"), f"Invalid branch: {branch}")
    require(type(top_n) is int and top_n >= 1, "top_n must be a positive integer")

    hourly_proj_groups = defaultdict(list)
    daily_proj_groups = defaultdict(list)
    hourly_page_groups = defaultdict(list)
    daily_page_groups = defaultdict(list)

    for row in rows:
        hourly_proj_groups[(row["event_time"], row["event_end_time"], row["project"])].append(row)
        daily_proj_groups[(row["event_date"], row["project"])].append(row)
        hourly_page_groups[(row["event_time"], row["event_end_time"], row["event_date"], row["project"], row["page_title"])].append(row)
        daily_page_groups[(row["event_date"], row["project"], row["page_title"])].append(row)

    hourly_project = []
    for (event_time, event_end_time, project), members in sorted(hourly_proj_groups.items()):
        require(len({r["event_id"] for r in members}) == len(members), "Duplicate event_id in hourly_project_views")
        item = {
            "schema_version": OUTPUT_VERSION,
            "metric": "hourly_project_views",
            "snapshot_id": snapshot_id,
            "run_id": run_id,
            "branch": branch,
            "event_time": event_time,
            "event_end_time": event_end_time,
            "project": project,
            "access": "all",
            "views": sum(int(r["views"]) for r in members),
            "source_event_count": len(members),
            "status": "finalized",
        }
        validate_hourly(item)
        hourly_project.append(item)

    daily_project = []
    for (event_date, project), members in sorted(daily_proj_groups.items()):
        hours_obs = len({r["event_time"] for r in members})
        desktop = sum(int(r["views"]) for r in members if r["access"] == "desktop")
        mobile = sum(int(r["views"]) for r in members if r["access"] == "mobile-web")
        daily_project.append({
            "schema_version": DAILY_PROJECT_VERSION,
            "metric": "daily_project_views",
            "snapshot_id": snapshot_id,
            "run_id": run_id,
            "branch": branch,
            "event_date": event_date,
            "project": project,
            "access": "all",
            "desktop_views": desktop,
            "mobile_views": mobile,
            "views": desktop + mobile,
            "source_event_count": len(members),
            "distinct_pages": len({r["page_title"] for r in members}),
            "hours_observed": hours_obs,
            "is_complete_day": hours_obs == 24,
            "status": "finalized",
        })

    hourly_page = []
    hourly_by_bucket = defaultdict(list)
    for (event_time, event_end_time, event_date, project, title), members in sorted(hourly_page_groups.items()):
        desktop = sum(int(r["views"]) for r in members if r["access"] == "desktop")
        mobile = sum(int(r["views"]) for r in members if r["access"] == "mobile-web")
        item = {
            "schema_version": HOURLY_PAGE_VERSION,
            "metric": "hourly_page_views",
            "snapshot_id": snapshot_id,
            "run_id": run_id,
            "branch": branch,
            "event_time": event_time,
            "event_end_time": event_end_time,
            "event_date": event_date,
            "project": project,
            "page_title": title,
            "access": "all",
            "desktop_views": desktop,
            "mobile_views": mobile,
            "views": desktop + mobile,
            "source_event_count": len(members),
            "status": "finalized",
        }
        hourly_page.append(item)
        hourly_by_bucket[(event_time, project)].append(item)

    daily_page = []
    daily_by_bucket = defaultdict(list)
    for (event_date, project, title), members in sorted(daily_page_groups.items()):
        desktop = sum(int(r["views"]) for r in members if r["access"] == "desktop")
        mobile = sum(int(r["views"]) for r in members if r["access"] == "mobile-web")
        item = {
            "schema_version": DAILY_PAGE_VERSION,
            "metric": "daily_page_views",
            "snapshot_id": snapshot_id,
            "run_id": run_id,
            "branch": branch,
            "event_date": event_date,
            "project": project,
            "page_title": title,
            "access": "all",
            "desktop_views": desktop,
            "mobile_views": mobile,
            "views": desktop + mobile,
            "source_event_count": len(members),
            "hours_active": len({r["event_time"] for r in members}),
            "status": "finalized",
        }
        daily_page.append(item)
        daily_by_bucket[(event_date, project)].append(item)

    hourly_top = []
    for (event_time, project), members in sorted(hourly_by_bucket.items()):
        ranked = sorted(members, key=lambda r: (-r["views"], r["page_title"]))[:top_n]
        for idx, rec in enumerate(ranked, 1):
            hourly_top.append({
                "schema_version": TOPN_VERSION,
                "metric": "hourly_top_pages",
                "snapshot_id": snapshot_id,
                "run_id": run_id,
                "branch": branch,
                "grain": "hourly",
                "period": event_time,
                "project": project,
                "access": "all",
                "rank": idx,
                "page_title": rec["page_title"],
                "views": rec["views"],
                "desktop_views": rec["desktop_views"],
                "mobile_views": rec["mobile_views"],
                "status": "finalized",
            })

    daily_top = []
    for (event_date, project), members in sorted(daily_by_bucket.items()):
        ranked = sorted(members, key=lambda r: (-r["views"], r["page_title"]))[:top_n]
        for idx, rec in enumerate(ranked, 1):
            daily_top.append({
                "schema_version": TOPN_VERSION,
                "metric": "daily_top_pages",
                "snapshot_id": snapshot_id,
                "run_id": run_id,
                "branch": branch,
                "grain": "daily",
                "period": event_date,
                "project": project,
                "access": "all",
                "rank": idx,
                "page_title": rec["page_title"],
                "views": rec["views"],
                "desktop_views": rec["desktop_views"],
                "mobile_views": rec["mobile_views"],
                "status": "finalized",
            })

    # Conservation invariant: SUM(views) must match identically across curated, hourly, daily, and page tables.
    total_in = sum(int(r["views"]) for r in rows)
    require(sum(r["views"] for r in hourly_project) == total_in, "hourly_project SUM(views) mismatch")
    require(sum(r["views"] for r in daily_project) == total_in, "daily_project SUM(views) mismatch")
    require(sum(r["views"] for r in hourly_page) == total_in, "hourly_page SUM(views) mismatch")
    require(sum(r["views"] for r in daily_page) == total_in, "daily_page SUM(views) mismatch")

    return {
        "hourly_project_views": hourly_project,
        "daily_project_views": daily_project,
        "hourly_page_views": hourly_page,
        "daily_page_views": daily_page,
        "hourly_top_pages": hourly_top,
        "daily_top_pages": daily_top,
    }


def _write_arrow_parquet(table, schema, path, compression="snappy"):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    out = table.select([f.name for f in schema]).cast(schema)
    pq.write_table(out, path, compression=compression)
    total_views = int(pc.sum(out["views"]).as_py() or 0) if out.num_rows > 0 else 0
    sample = out.slice(0, 3).to_pylist() if out.num_rows > 0 else []
    return {
        "path": str(path),
        "rows": out.num_rows,
        "size_bytes": path.stat().st_size,
        "sha256": sha256(path),
        "total_views": total_views,
        "sample_rows": sample,
    }


def _compute_aggregates_arrow(table, snapshot_id, run_id, branch="history", top_n=20):
    """Fast Arrow-native PB-301 aggregation producing exact schema parity on multi-million-row tables."""
    identifier(snapshot_id)
    identifier(run_id)
    require(branch in ("history", "replay"), f"Invalid branch: {branch}")
    require(type(top_n) is int and top_n >= 1, "top_n must be positive int")

    n = table.num_rows
    if n == 0:
        empty = {
            "hourly_project_views": pa.table({f.name: pa.array([], type=f.type) for f in HOURLY_PROJECT_SCHEMA}, schema=HOURLY_PROJECT_SCHEMA),
            "daily_project_views": pa.table({f.name: pa.array([], type=f.type) for f in DAILY_PROJECT_SCHEMA}, schema=DAILY_PROJECT_SCHEMA),
            "hourly_page_views": pa.table({f.name: pa.array([], type=f.type) for f in HOURLY_PAGE_SCHEMA}, schema=HOURLY_PAGE_SCHEMA),
            "daily_page_views": pa.table({f.name: pa.array([], type=f.type) for f in DAILY_PAGE_SCHEMA}, schema=DAILY_PAGE_SCHEMA),
            "hourly_top_pages": pa.table({f.name: pa.array([], type=f.type) for f in TOPN_SCHEMA}, schema=TOPN_SCHEMA),
            "daily_top_pages": pa.table({f.name: pa.array([], type=f.type) for f in TOPN_SCHEMA}, schema=TOPN_SCHEMA),
        }
        return empty, []

    total_in = int(pc.sum(table["views"]).as_py() or 0)
    is_desktop = pc.equal(table["access"], "desktop")
    is_mobile = pc.equal(table["access"], "mobile-web")
    zero_i64 = pa.scalar(0, type=pa.int64())
    enriched = table.append_column("desktop_views", pc.if_else(is_desktop, table["views"], zero_i64))
    enriched = enriched.append_column("mobile_views", pc.if_else(is_mobile, table["views"], zero_i64))

    # 1. hourly_project_views (exact PB-007 validation)
    hp_g = enriched.group_by(["event_time", "event_end_time", "project"]).aggregate([
        ("views", "sum"),
        ("event_id", "count"),
        ("event_id", "count_distinct"),
    ]).sort_by([("event_time", "ascending"), ("project", "ascending")])
    hourly_project_rows = []
    for t, te, proj, v_sum, ev_cnt, ev_dist in zip(
        hp_g["event_time"].to_pylist(), hp_g["event_end_time"].to_pylist(), hp_g["project"].to_pylist(),
        hp_g["views_sum"].to_pylist(), hp_g["event_id_count"].to_pylist(), hp_g["event_id_count_distinct"].to_pylist(),
    ):
        require(int(ev_cnt) == int(ev_dist), "Duplicate event_id in hourly_project_views")
        item = {
            "schema_version": OUTPUT_VERSION,
            "metric": "hourly_project_views",
            "snapshot_id": snapshot_id,
            "run_id": run_id,
            "branch": branch,
            "event_time": t,
            "event_end_time": te,
            "project": proj,
            "access": "all",
            "views": int(v_sum),
            "source_event_count": int(ev_cnt),
            "status": "finalized",
        }
        validate_hourly(item)
        hourly_project_rows.append(item)
    hp_tbl = pa.table({f.name: [r[f.name] for r in hourly_project_rows] for f in HOURLY_PROJECT_SCHEMA}, schema=HOURLY_PROJECT_SCHEMA)

    # 2. daily_project_views
    dp_g = enriched.group_by(["event_date", "project"]).aggregate([
        ("desktop_views", "sum"),
        ("mobile_views", "sum"),
        ("views", "sum"),
        ("event_id", "count"),
        ("page_title", "count_distinct"),
        ("event_time", "count_distinct"),
    ]).sort_by([("event_date", "ascending"), ("project", "ascending")])
    dp_n = dp_g.num_rows
    dp_tbl = pa.table({
        "schema_version": pa.array([DAILY_PROJECT_VERSION] * dp_n, type=pa.string()),
        "metric": pa.array(["daily_project_views"] * dp_n, type=pa.string()),
        "snapshot_id": pa.array([snapshot_id] * dp_n, type=pa.string()),
        "run_id": pa.array([run_id] * dp_n, type=pa.string()),
        "branch": pa.array([branch] * dp_n, type=pa.string()),
        "event_date": dp_g["event_date"],
        "project": dp_g["project"],
        "access": pa.array(["all"] * dp_n, type=pa.string()),
        "desktop_views": dp_g["desktop_views_sum"],
        "mobile_views": dp_g["mobile_views_sum"],
        "views": dp_g["views_sum"],
        "source_event_count": dp_g["event_id_count"],
        "distinct_pages": dp_g["page_title_count_distinct"],
        "hours_observed": dp_g["event_time_count_distinct"],
        "is_complete_day": pc.equal(dp_g["event_time_count_distinct"], 24),
        "status": pa.array(["finalized"] * dp_n, type=pa.string()),
    }, schema=DAILY_PROJECT_SCHEMA)

    # 3. hourly_page_views
    hpg_g = enriched.group_by(["event_time", "event_end_time", "event_date", "project", "page_title"]).aggregate([
        ("desktop_views", "sum"),
        ("mobile_views", "sum"),
        ("views", "sum"),
        ("event_id", "count"),
    ]).sort_by([("event_time", "ascending"), ("project", "ascending"), ("page_title", "ascending")])
    hpg_n = hpg_g.num_rows
    hpg_tbl = pa.table({
        "schema_version": pa.array([HOURLY_PAGE_VERSION] * hpg_n, type=pa.string()),
        "metric": pa.array(["hourly_page_views"] * hpg_n, type=pa.string()),
        "snapshot_id": pa.array([snapshot_id] * hpg_n, type=pa.string()),
        "run_id": pa.array([run_id] * hpg_n, type=pa.string()),
        "branch": pa.array([branch] * hpg_n, type=pa.string()),
        "event_time": hpg_g["event_time"],
        "event_end_time": hpg_g["event_end_time"],
        "event_date": hpg_g["event_date"],
        "project": hpg_g["project"],
        "page_title": hpg_g["page_title"],
        "access": pa.array(["all"] * hpg_n, type=pa.string()),
        "desktop_views": hpg_g["desktop_views_sum"],
        "mobile_views": hpg_g["mobile_views_sum"],
        "views": hpg_g["views_sum"],
        "source_event_count": hpg_g["event_id_count"],
        "status": pa.array(["finalized"] * hpg_n, type=pa.string()),
    }, schema=HOURLY_PAGE_SCHEMA)

    # 4. daily_page_views
    dpg_g = enriched.group_by(["event_date", "project", "page_title"]).aggregate([
        ("desktop_views", "sum"),
        ("mobile_views", "sum"),
        ("views", "sum"),
        ("event_id", "count"),
        ("event_time", "count_distinct"),
    ]).sort_by([("event_date", "ascending"), ("project", "ascending"), ("page_title", "ascending")])
    dpg_n = dpg_g.num_rows
    dpg_tbl = pa.table({
        "schema_version": pa.array([DAILY_PAGE_VERSION] * dpg_n, type=pa.string()),
        "metric": pa.array(["daily_page_views"] * dpg_n, type=pa.string()),
        "snapshot_id": pa.array([snapshot_id] * dpg_n, type=pa.string()),
        "run_id": pa.array([run_id] * dpg_n, type=pa.string()),
        "branch": pa.array([branch] * dpg_n, type=pa.string()),
        "event_date": dpg_g["event_date"],
        "project": dpg_g["project"],
        "page_title": dpg_g["page_title"],
        "access": pa.array(["all"] * dpg_n, type=pa.string()),
        "desktop_views": dpg_g["desktop_views_sum"],
        "mobile_views": dpg_g["mobile_views_sum"],
        "views": dpg_g["views_sum"],
        "source_event_count": dpg_g["event_id_count"],
        "hours_active": dpg_g["event_time_count_distinct"],
        "status": pa.array(["finalized"] * dpg_n, type=pa.string()),
    }, schema=DAILY_PAGE_SCHEMA)

    # 5 & 6. Top-N per (period, project) with exact deterministic tie-break: views DESC, page_title ASC
    def _topn_from_table(src_tbl, period_col, grain, metric_name):
        buckets = src_tbl.group_by([period_col, "project"]).aggregate([])
        keys = sorted(zip(buckets[period_col].to_pylist(), buckets["project"].to_pylist()))
        out_rows = []
        for period_val, proj_val in keys:
            mask = pc.and_(pc.equal(src_tbl[period_col], period_val), pc.equal(src_tbl["project"], proj_val))
            sub = src_tbl.filter(mask).sort_by([("views", "descending"), ("page_title", "ascending")]).slice(0, top_n)
            for idx, rec in enumerate(sub.to_pylist(), 1):
                out_rows.append({
                    "schema_version": TOPN_VERSION,
                    "metric": metric_name,
                    "snapshot_id": snapshot_id,
                    "run_id": run_id,
                    "branch": branch,
                    "grain": grain,
                    "period": period_val,
                    "project": proj_val,
                    "access": "all",
                    "rank": idx,
                    "page_title": rec["page_title"],
                    "views": int(rec["views"]),
                    "desktop_views": int(rec["desktop_views"]),
                    "mobile_views": int(rec["mobile_views"]),
                    "status": "finalized",
                })
        if out_rows:
            return pa.table({f.name: [r[f.name] for r in out_rows] for f in TOPN_SCHEMA}, schema=TOPN_SCHEMA)
        return pa.table({f.name: pa.array([], type=f.type) for f in TOPN_SCHEMA}, schema=TOPN_SCHEMA)

    htop_tbl = _topn_from_table(hpg_tbl, "event_time", "hourly", "hourly_top_pages")
    dtop_tbl = _topn_from_table(dpg_tbl, "event_date", "daily", "daily_top_pages")

    # Conservation invariant checks across every aggregate table.
    require(int(pc.sum(hp_tbl["views"]).as_py() or 0) == total_in, "hourly_project SUM(views) mismatch")
    require(int(pc.sum(dp_tbl["views"]).as_py() or 0) == total_in, "daily_project SUM(views) mismatch")
    require(int(pc.sum(hpg_tbl["views"]).as_py() or 0) == total_in, "hourly_page SUM(views) mismatch")
    require(int(pc.sum(dpg_tbl["views"]).as_py() or 0) == total_in, "daily_page SUM(views) mismatch")

    return {
        "hourly_project_views": hp_tbl,
        "daily_project_views": dp_tbl,
        "hourly_page_views": hpg_tbl,
        "daily_page_views": dpg_tbl,
        "hourly_top_pages": htop_tbl,
        "daily_top_pages": dtop_tbl,
    }, hourly_project_rows


def build_batch_aggregates(curated_dir, output_root, run_id=None, branch="history", top_n=20,
                           compression="snappy", layout_config_path=DEFAULT_LAYOUT):
    """Run PB-301 from a completed PB-206 curated directory and publish finalized aggregates."""
    curated_dir = Path(curated_dir)
    require((curated_dir / "_SUCCESS").exists(), f"Missing _SUCCESS marker in {curated_dir}")
    curated_manifest = read_json(curated_dir / "output_manifest.json")
    snapshot_id = curated_manifest["snapshot_id"]
    run_id = identifier(run_id or curated_manifest["run_id"])
    require(branch in ("history", "replay"), f"Invalid branch: {branch}")

    layout_cfg = read_json(layout_config_path)
    rendered = render(layout_cfg, snapshot_id, run_id)
    ns_key = f"aggregate_{branch}"
    target_dir = Path(output_root) / rendered["bucket"] / rendered["prefixes"][ns_key]
    require(not target_dir.exists(), f"Aggregate output directory already exists: {target_dir}")

    started_at = utc_now()
    t0 = time.perf_counter()
    table = read_curated_parquet(curated_dir, layout_name=curated_manifest["layout"])
    agg_tables, hourly_project_rows = _compute_aggregates_arrow(
        table, snapshot_id=snapshot_id, run_id=run_id, branch=branch, top_n=top_n
    )

    target_dir.mkdir(parents=True, exist_ok=False)
    specs = [
        ("hourly_project_views", HOURLY_PROJECT_SCHEMA, OUTPUT_VERSION,
         ["snapshot_id", "run_id", "branch", "event_time", "project", "metric", "access"]),
        ("daily_project_views", DAILY_PROJECT_SCHEMA, DAILY_PROJECT_VERSION,
         ["snapshot_id", "run_id", "branch", "event_date", "project", "metric", "access"]),
        ("hourly_page_views", HOURLY_PAGE_SCHEMA, HOURLY_PAGE_VERSION,
         ["snapshot_id", "run_id", "branch", "event_time", "project", "page_title", "metric", "access"]),
        ("daily_page_views", DAILY_PAGE_SCHEMA, DAILY_PAGE_VERSION,
         ["snapshot_id", "run_id", "branch", "event_date", "project", "page_title", "metric", "access"]),
        ("hourly_top_pages", TOPN_SCHEMA, TOPN_VERSION,
         ["snapshot_id", "run_id", "branch", "grain", "period", "project", "rank"]),
        ("daily_top_pages", TOPN_SCHEMA, TOPN_VERSION,
         ["snapshot_id", "run_id", "branch", "grain", "period", "project", "rank"]),
    ]

    datasets_meta = {}
    for name, schema, version, keys in specs:
        pq_path = target_dir / f"metric={name}" / "part-00000.parquet"
        info = _write_arrow_parquet(agg_tables[name], schema, pq_path, compression=compression)
        datasets_meta[name] = {
            "schema_version": version,
            "logical_keys": keys,
            "parquet_path": pq_path.relative_to(target_dir).as_posix(),
            "logical_uri": rendered["uris"][ns_key] + f"metric={name}/part-00000.parquet",
            "rows": info["rows"],
            "size_bytes": info["size_bytes"],
            "sha256": info["sha256"],
            "total_views": info["total_views"],
            "sample_rows": info["sample_rows"],
        }

    # Also write PB-007 canonical hourly JSON for direct STREAM PB-506/PB-507 comparison.
    write_json(target_dir / "hourly_project_views.json", hourly_project_rows)

    event_times = sorted(pc.unique(table["event_time"]).to_pylist()) if table.num_rows > 0 else []
    event_ends = sorted(pc.unique(table["event_end_time"]).to_pylist()) if table.num_rows > 0 else []
    elapsed = round(time.perf_counter() - t0, 6)

    manifest = {
        "manifest_version": AGGREGATE_MANIFEST_VERSION,
        "status": "FINALIZED",
        "started_at_utc": started_at,
        "finished_at_utc": utc_now(),
        "duration_seconds": elapsed,
        "snapshot_id": snapshot_id,
        "run_id": run_id,
        "branch": branch,
        "top_n": top_n,
        "tie_break_rule": TIE_BREAK_RULE,
        "compression": compression,
        "input_curated_manifest": {
            "path": str(curated_dir / "output_manifest.json"),
            "sha256": sha256(curated_dir / "output_manifest.json"),
        },
        "utc_window_observed": {
            "min_event_time": event_times[0] if event_times else None,
            "max_event_end_time": event_ends[-1] if event_ends else None,
            "observed_hours": len(event_times),
        },
        "storage": {
            "logical_uri": rendered["uris"][ns_key],
            "local_dir": str(target_dir),
            "completion_marker": "_SUCCESS",
        },
        "handoff_targets": {
            "PLATFORM": ["PB-603", "PB-609", "PB-605"],
            "STREAM": ["PB-506", "PB-507"],
        },
        "datasets": datasets_meta,
    }
    write_json(target_dir / "aggregate_manifest.json", manifest)
    (target_dir / "_SUCCESS").write_text(
        json.dumps({"snapshot_id": snapshot_id, "run_id": run_id, "completed_at_utc": utc_now()}, indent=2) + "\n",
        encoding="utf-8",
    )
    return manifest


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curated-dir", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--branch", choices=("history", "replay"), default="history")
    parser.add_argument("--top-n", type=int, default=20)
    parser.add_argument("--compression", choices=("snappy", "zstd", "gzip", "none"), default="snappy")
    parser.add_argument("--report", type=Path, default=None)
    args = parser.parse_args(argv)
    try:
        result = build_batch_aggregates(
            curated_dir=args.curated_dir,
            output_root=args.output_root,
            run_id=args.run_id,
            branch=args.branch,
            top_n=args.top_n,
            compression=args.compression,
        )
        if args.report is not None:
            write_json(args.report, result)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
