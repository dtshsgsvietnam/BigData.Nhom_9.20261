"""PB-304: Long-tail distribution, diurnal/weekday traffic profiles, and EN vs VI comparison.

Reads PB-301 aggregate outputs and PB-209 coverage markers:
- Always reports explicit denominators (distinct pages, total views, observed UTC hours).
- Distinguishes observed multi-day/full-week coverage from partial-window samples.
- Enforces strict cross-language page linking policy: pages across EN and VI are NEVER
  linked by string matching alone; cross-language page linking requires an explicit
  verified mapping table (e.g. Wikidata QID interwiki map).
"""

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sys

import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from processing.contracts import utc
from storage.layout import read_json, require, write_json

ANALYTICS_REPORT_VERSION = "batch-analytics-v1"
WEEKDAY_NAMES = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def _gini(sorted_desc_values):
    """Exact discrete Gini coefficient over non-negative values (0 = uniform, ->1 = concentrated)."""
    n = len(sorted_desc_values)
    total = sum(sorted_desc_values)
    if n == 0 or total == 0:
        return 0.0
    asc = sorted(sorted_desc_values)
    weighted = sum((i + 1) * val for i, val in enumerate(asc))
    return round((2.0 * weighted) / (n * total) - (n + 1) / n, 6)


def _long_tail_summary(page_totals_by_title):
    """Compute head/torso/tail concentration shares with explicit denominators."""
    items = sorted(page_totals_by_title.items(), key=lambda kv: (-kv[1], kv[0]))
    n_pages = len(items)
    total_views = sum(v for _, v in items)
    if n_pages == 0 or total_views == 0:
        return {
            "distinct_pages": 0,
            "total_views": 0,
            "gini": 0.0,
            "top_shares": {},
            "view_buckets": {},
            "top_pages_preview": [],
        }

    values = [v for _, v in items]

    def share_of_top_pct(pct):
        k = max(1, math.ceil(n_pages * pct))
        views_k = sum(values[:k])
        return {
            "page_count": k,
            "views": views_k,
            "share_of_total_views": round(views_k / total_views, 6),
        }

    buckets = {
        "views_eq_1": sum(1 for v in values if v == 1),
        "views_2_to_9": sum(1 for v in values if 2 <= v <= 9),
        "views_10_to_99": sum(1 for v in values if 10 <= v <= 99),
        "views_100_to_999": sum(1 for v in values if 100 <= v <= 999),
        "views_ge_1000": sum(1 for v in values if v >= 1000),
    }

    return {
        "distinct_pages": n_pages,
        "total_views": total_views,
        "mean_views_per_page": round(total_views / n_pages, 4),
        "median_views_per_page": values[n_pages // 2] if n_pages % 2 == 1 else (values[n_pages // 2 - 1] + values[n_pages // 2]) / 2,
        "gini": _gini(values),
        "top_shares": {
            "top_1_pct": share_of_top_pct(0.01),
            "top_5_pct": share_of_top_pct(0.05),
            "top_10_pct": share_of_top_pct(0.10),
            "top_20_pct": share_of_top_pct(0.20),
        },
        "view_buckets": buckets,
        "top_pages_preview": [{"page_title": t, "views": v} for t, v in items[:10]],
    }


def compute_analytics(hourly_page_rows, quality_report=None, interwiki_map=None):
    """Compute PB-304 long-tail, diurnal/weekday profiles, and EN/VI comparison."""
    page_totals = defaultdict(lambda: defaultdict(int))
    project_access = defaultdict(lambda: {"desktop_views": 0, "mobile_views": 0, "total_views": 0, "events": 0})
    hour_of_day = defaultdict(lambda: defaultdict(lambda: {"total_views": 0, "hours_observed": set()}))
    day_of_week = defaultdict(lambda: defaultdict(lambda: {"total_views": 0, "hours_observed": set()}))
    observed_hours_all = set()

    for row in hourly_page_rows:
        project = row["project"]
        title = row["page_title"]
        views = int(row["views"])
        d_views = int(row["desktop_views"])
        m_views = int(row["mobile_views"])
        ev_time = row["event_time"]
        dt = utc(ev_time)
        observed_hours_all.add(ev_time)

        page_totals[project][title] += views
        pa = project_access[project]
        pa["desktop_views"] += d_views
        pa["mobile_views"] += m_views
        pa["total_views"] += views
        pa["events"] += int(row["source_event_count"])

        hod = hour_of_day[project][dt.hour]
        hod["total_views"] += views
        hod["hours_observed"].add(ev_time)

        dow = day_of_week[project][dt.weekday()]
        dow["total_views"] += views
        dow["hours_observed"].add(ev_time)

    # Coverage context from PB-209 when available.
    if quality_report is not None:
        cov = quality_report["coverage"]
        coverage_summary = {
            "window_start_utc": cov["window_start_utc"],
            "window_end_utc_exclusive": cov["window_end_utc_exclusive"],
            "expected_hours": cov["expected_hours"],
            "complete_hours_count": cov["complete_hours_count"],
            "missing_hours_count": cov["missing_hours_count"],
            "coverage_ratio": cov["coverage_ratio"],
            "has_full_24h_diurnal_cycle": cov["complete_hours_count"] >= 24,
            "has_full_7d_weekly_cycle": cov["complete_hours_count"] >= 168,
        }
    else:
        n_obs = len(observed_hours_all)
        coverage_summary = {
            "window_start_utc": min(observed_hours_all) if observed_hours_all else None,
            "window_end_utc_exclusive": None,
            "expected_hours": n_obs,
            "complete_hours_count": n_obs,
            "missing_hours_count": 0,
            "coverage_ratio": 1.0 if n_obs else 0.0,
            "has_full_24h_diurnal_cycle": n_obs >= 24,
            "has_full_7d_weekly_cycle": n_obs >= 168,
        }

    long_tail = {project: _long_tail_summary(page_totals[project]) for project in ("en", "vi")}

    diurnal_profile = {}
    weekday_profile = {}
    for project in ("en", "vi"):
        diurnal_profile[project] = []
        for h in range(24):
            cell = hour_of_day[project].get(h)
            obs = len(cell["hours_observed"]) if cell else 0
            tot = cell["total_views"] if cell else 0
            diurnal_profile[project].append({
                "utc_hour": h,
                "hours_observed": obs,
                "total_views": tot,
                "mean_views_per_observed_hour": round(tot / obs, 4) if obs else None,
            })

        weekday_profile[project] = []
        for w in range(7):
            cell = day_of_week[project].get(w)
            obs = len(cell["hours_observed"]) if cell else 0
            tot = cell["total_views"] if cell else 0
            weekday_profile[project].append({
                "weekday_index": w,
                "weekday_name": WEEKDAY_NAMES[w],
                "hours_observed": obs,
                "total_views": tot,
                "mean_views_per_observed_hour": round(tot / obs, 4) if obs else None,
            })

    # EN vs VI comparison with explicit denominators.
    en_pa = project_access["en"]
    vi_pa = project_access["vi"]
    combined_views = en_pa["total_views"] + vi_pa["total_views"]

    def _lang_metrics(project, pa_stats):
        tot = pa_stats["total_views"]
        n_pages = len(page_totals[project])
        return {
            "total_views": tot,
            "distinct_pages": n_pages,
            "desktop_views": pa_stats["desktop_views"],
            "mobile_views": pa_stats["mobile_views"],
            "desktop_share": round(pa_stats["desktop_views"] / tot, 6) if tot else None,
            "mobile_share": round(pa_stats["mobile_views"] / tot, 6) if tot else None,
            "views_per_distinct_page": round(tot / n_pages, 4) if n_pages else None,
            "share_of_en_vi_views": round(tot / combined_views, 6) if combined_views else None,
        }

    linked_topics = []
    if interwiki_map:
        for entry in interwiki_map:
            qid = entry["qid"]
            en_title = entry.get("en")
            vi_title = entry.get("vi")
            if en_title in page_totals["en"] or vi_title in page_totals["vi"]:
                linked_topics.append({
                    "qid": qid,
                    "en_title": en_title,
                    "vi_title": vi_title,
                    "en_views": page_totals["en"].get(en_title, 0),
                    "vi_views": page_totals["vi"].get(vi_title, 0),
                })

    en_vi_comparison = {
        "combined_views_denominator": combined_views,
        "en": _lang_metrics("en", en_pa),
        "vi": _lang_metrics("vi", vi_pa),
        "en_to_vi_views_ratio": round(en_pa["total_views"] / vi_pa["total_views"], 4) if vi_pa["total_views"] else None,
        "cross_language_linking_policy": (
            "Strict: EN and VI pages are never linked by naive title string equality. "
            "Only verified external entity/interwiki mappings (e.g., Wikidata QIDs) are accepted."
        ),
        "verified_interwiki_links_provided": bool(interwiki_map),
        "linked_topics": linked_topics,
    }

    caveats = []
    if not coverage_summary["has_full_24h_diurnal_cycle"]:
        caveats.append("Fewer than 24 complete UTC hours observed; diurnal profile is incomplete.")
    if not coverage_summary["has_full_7d_weekly_cycle"]:
        caveats.append("Fewer than 168 complete UTC hours observed; weekday seasonality cannot be generalized.")
    if coverage_summary["missing_hours_count"] > 0:
        caveats.append(f"{coverage_summary['missing_hours_count']} missing UTC hours excluded (unknown, not zero-filled).")

    return {
        "report_version": ANALYTICS_REPORT_VERSION,
        "generated_at_utc": utc_now(),
        "status": "PASS",
        "coverage_context": coverage_summary,
        "caveats": caveats,
        "long_tail": long_tail,
        "diurnal_profile_utc": diurnal_profile,
        "weekday_profile_utc": weekday_profile,
        "en_vs_vi_comparison": en_vi_comparison,
    }


def _long_tail_summary_from_arrow(proj_page_table):
    """Fast Arrow-native long-tail stats for millions of distinct pages."""
    n_pages = proj_page_table.num_rows
    if n_pages == 0:
        return _long_tail_summary({})
    total_views = int(pc.sum(proj_page_table["views_sum"]).as_py() or 0)
    if total_views == 0:
        return _long_tail_summary({})

    sorted_desc = proj_page_table.sort_by([("views_sum", "descending"), ("page_title", "ascending")])
    values = sorted_desc["views_sum"].to_pylist()
    top10_titles = sorted_desc.slice(0, 10)["page_title"].to_pylist()
    top10_views = sorted_desc.slice(0, 10)["views_sum"].to_pylist()

    def share_of_top_pct(pct):
        k = max(1, math.ceil(n_pages * pct))
        views_k = sum(values[:k])
        return {
            "page_count": k,
            "views": views_k,
            "share_of_total_views": round(views_k / total_views, 6),
        }

    buckets = {
        "views_eq_1": int(pc.sum(pc.equal(sorted_desc["views_sum"], 1)).as_py() or 0),
        "views_2_to_9": int(pc.sum(pc.and_(pc.greater_equal(sorted_desc["views_sum"], 2), pc.less_equal(sorted_desc["views_sum"], 9))).as_py() or 0),
        "views_10_to_99": int(pc.sum(pc.and_(pc.greater_equal(sorted_desc["views_sum"], 10), pc.less_equal(sorted_desc["views_sum"], 99))).as_py() or 0),
        "views_100_to_999": int(pc.sum(pc.and_(pc.greater_equal(sorted_desc["views_sum"], 100), pc.less_equal(sorted_desc["views_sum"], 999))).as_py() or 0),
        "views_ge_1000": int(pc.sum(pc.greater_equal(sorted_desc["views_sum"], 1000)).as_py() or 0),
    }

    return {
        "distinct_pages": n_pages,
        "total_views": total_views,
        "mean_views_per_page": round(total_views / n_pages, 4),
        "median_views_per_page": values[n_pages // 2] if n_pages % 2 == 1 else (values[n_pages // 2 - 1] + values[n_pages // 2]) / 2,
        "gini": _gini(values),
        "top_shares": {
            "top_1_pct": share_of_top_pct(0.01),
            "top_5_pct": share_of_top_pct(0.05),
            "top_10_pct": share_of_top_pct(0.10),
            "top_20_pct": share_of_top_pct(0.20),
        },
        "view_buckets": buckets,
        "top_pages_preview": [{"page_title": t, "views": int(v)} for t, v in zip(top10_titles, top10_views)],
    }


def compute_analytics_from_table(hp_table, quality_report=None, interwiki_map=None):
    """Arrow-accelerated PB-304 analytics over hourly_page_views Parquet table."""
    if hp_table.num_rows <= 50_000:
        return compute_analytics(hp_table.to_pylist(), quality_report=quality_report, interwiki_map=interwiki_map)

    by_page = hp_table.group_by(["project", "page_title"]).aggregate([("views", "sum")])
    by_hp = hp_table.group_by(["event_time", "project"]).aggregate([
        ("desktop_views", "sum"),
        ("mobile_views", "sum"),
        ("views", "sum"),
        ("source_event_count", "sum"),
    ])

    project_access = defaultdict(lambda: {"desktop_views": 0, "mobile_views": 0, "total_views": 0, "events": 0})
    hour_of_day = defaultdict(lambda: defaultdict(lambda: {"total_views": 0, "hours_observed": set()}))
    day_of_week = defaultdict(lambda: defaultdict(lambda: {"total_views": 0, "hours_observed": set()}))
    observed_hours_all = set()

    for ev_time, project, d_v, m_v, tot_v, ev_cnt in zip(
        by_hp["event_time"].to_pylist(), by_hp["project"].to_pylist(),
        by_hp["desktop_views_sum"].to_pylist(), by_hp["mobile_views_sum"].to_pylist(),
        by_hp["views_sum"].to_pylist(), by_hp["source_event_count_sum"].to_pylist(),
    ):
        dt = utc(ev_time)
        observed_hours_all.add(ev_time)
        pa_s = project_access[project]
        pa_s["desktop_views"] += int(d_v)
        pa_s["mobile_views"] += int(m_v)
        pa_s["total_views"] += int(tot_v)
        pa_s["events"] += int(ev_cnt)

        hod = hour_of_day[project][dt.hour]
        hod["total_views"] += int(tot_v)
        hod["hours_observed"].add(ev_time)

        dow = day_of_week[project][dt.weekday()]
        dow["total_views"] += int(tot_v)
        dow["hours_observed"].add(ev_time)

    if quality_report is not None:
        cov = quality_report["coverage"]
        coverage_summary = {
            "window_start_utc": cov["window_start_utc"],
            "window_end_utc_exclusive": cov["window_end_utc_exclusive"],
            "expected_hours": cov["expected_hours"],
            "complete_hours_count": cov["complete_hours_count"],
            "missing_hours_count": cov["missing_hours_count"],
            "coverage_ratio": cov["coverage_ratio"],
            "has_full_24h_diurnal_cycle": cov["complete_hours_count"] >= 24,
            "has_full_7d_weekly_cycle": cov["complete_hours_count"] >= 168,
        }
    else:
        n_obs = len(observed_hours_all)
        coverage_summary = {
            "window_start_utc": min(observed_hours_all) if observed_hours_all else None,
            "window_end_utc_exclusive": None,
            "expected_hours": n_obs,
            "complete_hours_count": n_obs,
            "missing_hours_count": 0,
            "coverage_ratio": 1.0 if n_obs else 0.0,
            "has_full_24h_diurnal_cycle": n_obs >= 24,
            "has_full_7d_weekly_cycle": n_obs >= 168,
        }

    long_tail = {}
    distinct_counts = {}
    for proj in ("en", "vi"):
        sub = by_page.filter(pc.equal(by_page["project"], proj))
        distinct_counts[proj] = sub.num_rows
        long_tail[proj] = _long_tail_summary_from_arrow(sub)

    diurnal_profile, weekday_profile = {}, {}
    for project in ("en", "vi"):
        diurnal_profile[project] = [
            {
                "utc_hour": h,
                "hours_observed": len(hour_of_day[project][h]["hours_observed"]) if h in hour_of_day[project] else 0,
                "total_views": hour_of_day[project][h]["total_views"] if h in hour_of_day[project] else 0,
                "mean_views_per_observed_hour": (
                    round(hour_of_day[project][h]["total_views"] / len(hour_of_day[project][h]["hours_observed"]), 4)
                    if h in hour_of_day[project] and hour_of_day[project][h]["hours_observed"] else None
                ),
            }
            for h in range(24)
        ]
        weekday_profile[project] = [
            {
                "weekday_index": w,
                "weekday_name": WEEKDAY_NAMES[w],
                "hours_observed": len(day_of_week[project][w]["hours_observed"]) if w in day_of_week[project] else 0,
                "total_views": day_of_week[project][w]["total_views"] if w in day_of_week[project] else 0,
                "mean_views_per_observed_hour": (
                    round(day_of_week[project][w]["total_views"] / len(day_of_week[project][w]["hours_observed"]), 4)
                    if w in day_of_week[project] and day_of_week[project][w]["hours_observed"] else None
                ),
            }
            for w in range(7)
        ]

    en_pa, vi_pa = project_access["en"], project_access["vi"]
    combined_views = en_pa["total_views"] + vi_pa["total_views"]

    def _lang_metrics(proj, pa_stats):
        tot = pa_stats["total_views"]
        n_pages = distinct_counts[proj]
        return {
            "total_views": tot,
            "distinct_pages": n_pages,
            "desktop_views": pa_stats["desktop_views"],
            "mobile_views": pa_stats["mobile_views"],
            "desktop_share": round(pa_stats["desktop_views"] / tot, 6) if tot else None,
            "mobile_share": round(pa_stats["mobile_views"] / tot, 6) if tot else None,
            "views_per_distinct_page": round(tot / n_pages, 4) if n_pages else None,
            "share_of_en_vi_views": round(tot / combined_views, 6) if combined_views else None,
        }

    caveats = []
    if not coverage_summary["has_full_24h_diurnal_cycle"]:
        caveats.append("Fewer than 24 complete UTC hours observed; diurnal profile is incomplete.")
    if not coverage_summary["has_full_7d_weekly_cycle"]:
        caveats.append("Fewer than 168 complete UTC hours observed; weekday seasonality cannot be generalized.")
    if coverage_summary["missing_hours_count"] > 0:
        caveats.append(f"{coverage_summary['missing_hours_count']} missing UTC hours excluded (unknown, not zero-filled).")

    return {
        "report_version": ANALYTICS_REPORT_VERSION,
        "generated_at_utc": utc_now(),
        "status": "PASS",
        "coverage_context": coverage_summary,
        "caveats": caveats,
        "long_tail": long_tail,
        "diurnal_profile_utc": diurnal_profile,
        "weekday_profile_utc": weekday_profile,
        "en_vs_vi_comparison": {
            "combined_views_denominator": combined_views,
            "en": _lang_metrics("en", en_pa),
            "vi": _lang_metrics("vi", vi_pa),
            "en_to_vi_views_ratio": round(en_pa["total_views"] / vi_pa["total_views"], 4) if vi_pa["total_views"] else None,
            "cross_language_linking_policy": (
                "Strict: EN and VI pages are never linked by naive title string equality. "
                "Only verified external entity/interwiki mappings (e.g., Wikidata QIDs) are accepted."
            ),
            "verified_interwiki_links_provided": bool(interwiki_map),
            "linked_topics": [],
        },
    }


def run_analytics(aggregate_dir, out_path, quality_report_path=None, interwiki_map_path=None):
    aggregate_dir = Path(aggregate_dir)
    require((aggregate_dir / "_SUCCESS").exists(), f"Missing _SUCCESS in {aggregate_dir}")
    agg_manifest = read_json(aggregate_dir / "aggregate_manifest.json")
    hp_rel = agg_manifest["datasets"]["hourly_page_views"]["parquet_path"]
    hp_table = pq.read_table(aggregate_dir / hp_rel)
    q_report = read_json(quality_report_path) if quality_report_path else None
    iw_map = read_json(interwiki_map_path) if interwiki_map_path else None
    result = compute_analytics_from_table(hp_table, quality_report=q_report, interwiki_map=iw_map)
    result["snapshot_id"] = agg_manifest["snapshot_id"]
    result["run_id"] = agg_manifest["run_id"]
    write_json(out_path, result)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--aggregate-dir", type=Path, required=True)
    parser.add_argument("--quality-report", type=Path, default=None)
    parser.add_argument("--interwiki-map", type=Path, default=None)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        result = run_analytics(
            aggregate_dir=args.aggregate_dir,
            out_path=args.out,
            quality_report_path=args.quality_report,
            interwiki_map_path=args.interwiki_map,
        )
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
