"""PB-401, PB-402, PB-405: Leakage-free rolling baseline, attention scoring, and burst classification.

Design guarantees:
- PB-401 (Rolling baseline):
  * For target UTC hour t, baseline reads ONLY strictly historical window [t - history_hours, t).
  * Hour t and any future hour > t are NEVER included in baseline statistics (zero future leakage).
  * Missing hours (coverage_markers[h] == 'missing') are UNKNOWN, NEVER zero-filled.
  * Complete hours where a page has no record count as 0 views ONLY when coverage_markers[h] in
    ('complete', 'complete_zero_views').
  * If observed complete hours in [t - history_hours, t) < min_history_hours, status = 'cold_start'
    and baseline/score remain null.
  * Zero variance (std == 0) is flagged explicitly (zero_variance=True).

- PB-402 (Attention score & rapid growth):
  * metric_version = 'attention-zscore-v1'
  * effective_std = max(baseline_std, epsilon)  (default epsilon = 1.0)
  * z_score = (views - baseline_mean) / effective_std
  * growth_ratio = (views + epsilon) / (baseline_mean + epsilon)
  * is_burst = (baseline_status == 'ready') and (views >= min_views) and (z_score >= z_threshold)
  * Rapid growth ranking tie-break: z_score DESC, views DESC, page_title ASC.

- PB-405 (Burst duration, classification & historical cases):
  * Groups burst hours per (project, page_title) into episodes with gap tolerance <= max_gap_hours
    (missing hours break continuity unless explicitly absent; default max_gap_hours = 1).
  * Boundary flags: left_censored (starts at first analysis hour), right_censored (active at last analysis hour).
  * Labels:
    - 'recurring': >= 2 distinct episodes within analysis window
    - 'sustained': 1 episode with duration_hours >= sustained_min_hours (default 4)
    - 'short_lived': 1 episode with duration_hours < sustained_min_hours (default 1..3)
"""

import argparse
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import statistics
import sys

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from processing.contracts import SCOPE, format_utc, utc
from storage.layout import read_json, require, sha256, write_json

ATTENTION_METRIC_VERSION = "attention-zscore-v1"
ATTENTION_SCHEMA_VERSION = "pageviews-attention-v1"
BURST_REPORT_VERSION = "burst-classification-v1"

DEFAULT_ATTENTION_CONFIG = {
    "metric_version": ATTENTION_METRIC_VERSION,
    "schema_version": ATTENTION_SCHEMA_VERSION,
    "history_hours": SCOPE["attention_history_hours"],  # 168
    "min_history_hours": SCOPE["attention_history_hours"],  # 168 strict by default
    "epsilon": 1.0,
    "min_views": 50,
    "z_threshold": 3.0,
    "max_gap_hours": 1,
    "sustained_min_hours": 4,
    "tie_break_rule": "z_score DESC, views DESC, page_title ASC",
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def _hour_seq(start_utc, end_utc_exclusive):
    cur = utc(start_utc)
    end = utc(end_utc_exclusive)
    require(cur < end, "Invalid UTC range")
    out = []
    while cur < end:
        out.append(format_utc(cur))
        cur += timedelta(hours=1)
    return out


def compute_attention_scores(hourly_page_rows, coverage_markers, analysis_start_utc,
                             analysis_end_utc_exclusive, config=None, snapshot_id="unknown", run_id="unknown"):
    """Compute PB-401 baselines and PB-402 attention scores over [analysis_start_utc, analysis_end_utc_exclusive)."""
    cfg = {**DEFAULT_ATTENTION_CONFIG, **(config or {})}
    history_hours = int(cfg["history_hours"])
    min_history_hours = int(cfg["min_history_hours"])
    epsilon = float(cfg["epsilon"])
    min_views = int(cfg["min_views"])
    z_threshold = float(cfg["z_threshold"])

    require(history_hours >= 1 and 1 <= min_history_hours <= history_hours, "Invalid history window config")
    require(epsilon > 0, "epsilon must be > 0")
    require(min_views >= 0 and z_threshold > 0, "Invalid min_views or z_threshold")

    # Index observed views by (project, page_title) -> {event_time: views}.
    views_map = defaultdict(dict)
    pages_in_analysis = set()
    analysis_hours = _hour_seq(analysis_start_utc, analysis_end_utc_exclusive)
    analysis_set = set(analysis_hours)

    for row in hourly_page_rows:
        key = (row["project"], row["page_title"])
        t = row["event_time"]
        v = int(row["views"])
        views_map[key][t] = views_map[key].get(t, 0) + v
        if t in analysis_set:
            pages_in_analysis.add(key)

    records = []
    for t in analysis_hours:
        t_marker = coverage_markers.get(t, "missing")
        if t_marker == "missing":
            # Target hour itself is missing -> unknown, never fabricate zero-filled rows.
            continue

        t_dt = utc(t)
        hist_window = [format_utc(t_dt - timedelta(hours=h)) for h in range(history_hours, 0, -1)]
        complete_hist_hours = [
            h for h in hist_window
            if coverage_markers.get(h) in ("complete", "complete_zero_views")
        ]
        missing_hist_hours = len(hist_window) - len(complete_hist_hours)
        history_ready = len(complete_hist_hours) >= min_history_hours

        # Evaluate every page that appears in analysis window (or has views at hour t).
        active_pages = sorted(pages_in_analysis)
        for project, title in active_pages:
            page_series = views_map[(project, title)]
            if t not in page_series:
                # Only materialize active rows at hour t (or zero if page existed in analysis and we keep sparse?
                # Keeping only pages with views > 0 at hour t prevents O(pages * hours) explosion while
                # preserving full history zeros for every page being evaluated).
                continue
            current_views = page_series[t]

            if not history_ready:
                records.append({
                    "schema_version": cfg["schema_version"],
                    "metric_version": cfg["metric_version"],
                    "snapshot_id": snapshot_id,
                    "run_id": run_id,
                    "event_time": t,
                    "project": project,
                    "page_title": title,
                    "views": current_views,
                    "history_hours_required": history_hours,
                    "history_hours_observed": len(complete_hist_hours),
                    "history_hours_missing": missing_hist_hours,
                    "history_coverage_ratio": round(len(complete_hist_hours) / history_hours, 6),
                    "baseline_status": "cold_start",
                    "baseline_mean": None,
                    "baseline_std": None,
                    "baseline_median": None,
                    "zero_variance": None,
                    "effective_std": None,
                    "z_score": None,
                    "growth_ratio": None,
                    "is_burst": False,
                })
                continue

            # Strictly historical values: absent page in a COMPLETE hour == 0 views.
            hist_vals = [page_series.get(h, 0) for h in complete_hist_hours]
            mean_v = statistics.mean(hist_vals)
            # Population std over complete historical hours (deterministic for n >= 1).
            variance_v = sum((x - mean_v) ** 2 for x in hist_vals) / len(hist_vals)
            std_v = math.sqrt(variance_v)
            med_v = statistics.median(hist_vals)
            zero_var = std_v == 0.0
            eff_std = max(std_v, epsilon)
            z_score = (current_views - mean_v) / eff_std
            growth_ratio = (current_views + epsilon) / (mean_v + epsilon)
            is_burst = (current_views >= min_views) and (z_score >= z_threshold)

            records.append({
                "schema_version": cfg["schema_version"],
                "metric_version": cfg["metric_version"],
                "snapshot_id": snapshot_id,
                "run_id": run_id,
                "event_time": t,
                "project": project,
                "page_title": title,
                "views": current_views,
                "history_hours_required": history_hours,
                "history_hours_observed": len(complete_hist_hours),
                "history_hours_missing": missing_hist_hours,
                "history_coverage_ratio": round(len(complete_hist_hours) / history_hours, 6),
                "baseline_status": "ready",
                "baseline_mean": round(mean_v, 6),
                "baseline_std": round(std_v, 6),
                "baseline_median": round(float(med_v), 6),
                "zero_variance": zero_var,
                "effective_std": round(eff_std, 6),
                "z_score": round(z_score, 6),
                "growth_ratio": round(growth_ratio, 6),
                "is_burst": is_burst,
            })

    return records, cfg


def rapid_growth_query(attention_records, top_n=20, project=None, event_time=None):
    """PB-402 rapid-growth query with deterministic tie-break: z_score DESC, views DESC, page_title ASC."""
    filtered = [
        r for r in attention_records
        if r["baseline_status"] == "ready"
        and r["is_burst"] is True
        and (project is None or r["project"] == project)
        and (event_time is None or r["event_time"] == event_time)
    ]
    filtered.sort(key=lambda r: (-r["z_score"], -r["views"], r["page_title"], r["event_time"]))
    return filtered[:top_n]


def classify_bursts(attention_records, analysis_start_utc, analysis_end_utc_exclusive,
                    coverage_markers=None, config=None, snapshot_id="unknown", run_id="unknown"):
    """PB-405: Group burst hours into episodes, classify short_lived / sustained / recurring, and export cases."""
    cfg = {**DEFAULT_ATTENTION_CONFIG, **(config or {})}
    max_gap = int(cfg["max_gap_hours"])
    sustained_min = int(cfg["sustained_min_hours"])
    coverage_markers = coverage_markers or {}

    analysis_hours = _hour_seq(analysis_start_utc, analysis_end_utc_exclusive)
    first_hour = analysis_hours[0]
    last_hour = analysis_hours[-1]

    by_page_all = defaultdict(list)
    by_page_burst = defaultdict(list)
    for rec in attention_records:
        key = (rec["project"], rec["page_title"])
        by_page_all[key].append(rec)
        if rec["is_burst"]:
            by_page_burst[key].append(rec)

    cases = []
    label_counts = {"short_lived": 0, "sustained": 0, "recurring": 0}

    for (project, title), burst_recs in sorted(by_page_burst.items()):
        burst_recs.sort(key=lambda r: r["event_time"])
        episodes = []
        current_ep = [burst_recs[0]]

        for rec in burst_recs[1:]:
            prev_dt = utc(current_ep[-1]["event_time"])
            cur_dt = utc(rec["event_time"])
            gap_hours = int((cur_dt - prev_dt).total_seconds() // 3600) - 1
            # Check if any missing hour lies in the gap (missing hour breaks continuity).
            gap_has_missing = False
            for step in range(1, gap_hours + 1):
                mid_h = format_utc(prev_dt + timedelta(hours=step))
                if coverage_markers.get(mid_h) == "missing":
                    gap_has_missing = True
                    break
            if gap_hours <= max_gap and not gap_has_missing:
                current_ep.append(rec)
            else:
                episodes.append(current_ep)
                current_ep = [rec]
        episodes.append(current_ep)

        ep_summaries = []
        for idx, ep in enumerate(episodes, 1):
            start_h = ep[0]["event_time"]
            end_h = ep[-1]["event_time"]
            span_hours = int((utc(end_h) - utc(start_h)).total_seconds() // 3600) + 1
            peak_rec = max(ep, key=lambda r: (r["z_score"], r["views"]))
            ep_summaries.append({
                "episode_index": idx,
                "start_utc": start_h,
                "end_utc_inclusive": end_h,
                "burst_hour_count": len(ep),
                "span_hours": span_hours,
                "peak_event_time": peak_rec["event_time"],
                "peak_views": peak_rec["views"],
                "peak_z_score": peak_rec["z_score"],
                "peak_baseline_mean": peak_rec["baseline_mean"],
                "left_censored": start_h == first_hour,
                "right_censored": end_h == last_hour,
            })

        max_span = max(e["span_hours"] for e in ep_summaries)
        if len(ep_summaries) >= 2:
            label = "recurring"
            explanation = (
                f"Detected {len(ep_summaries)} distinct burst episodes separated by > {max_gap}h "
                f"(or missing hour boundary)."
            )
        elif max_span >= sustained_min:
            label = "sustained"
            explanation = (
                f"Single continuous burst episode spanning {max_span}h (>= sustained_min_hours={sustained_min}h)."
            )
        else:
            label = "short_lived"
            explanation = (
                f"Single burst episode spanning {max_span}h (< sustained_min_hours={sustained_min}h)."
            )

        label_counts[label] += 1
        page_series = sorted(by_page_all[(project, title)], key=lambda r: r["event_time"])
        peak_overall = max(burst_recs, key=lambda r: (r["z_score"], r["views"]))

        cases.append({
            "project": project,
            "page_title": title,
            "label": label,
            "rule_explanation": explanation,
            "episode_count": len(ep_summaries),
            "total_burst_hours": len(burst_recs),
            "max_episode_span_hours": max_span,
            "peak_event_time": peak_overall["event_time"],
            "peak_views": peak_overall["views"],
            "peak_baseline_mean": peak_overall["baseline_mean"],
            "peak_z_score": peak_overall["z_score"],
            "left_censored": any(e["left_censored"] for e in ep_summaries),
            "right_censored": any(e["right_censored"] for e in ep_summaries),
            "episodes": ep_summaries,
            "provenance": {
                "snapshot_id": snapshot_id,
                "run_id": run_id,
                "metric_version": cfg["metric_version"],
            },
            "time_series": [
                {
                    "event_time": r["event_time"],
                    "views": r["views"],
                    "baseline_mean": r["baseline_mean"],
                    "baseline_std": r["baseline_std"],
                    "z_score": r["z_score"],
                    "is_burst": r["is_burst"],
                }
                for r in page_series
            ],
        })

    cases.sort(key=lambda c: (-c["peak_z_score"], -c["peak_views"], c["page_title"]))
    return {
        "report_version": BURST_REPORT_VERSION,
        "generated_at_utc": utc_now(),
        "status": "PASS",
        "snapshot_id": snapshot_id,
        "run_id": run_id,
        "analysis_window": {
            "start_utc": analysis_start_utc,
            "end_utc_exclusive": analysis_end_utc_exclusive,
            "hours": len(analysis_hours),
        },
        "config": cfg,
        "summary": {
            "total_burst_pages": len(cases),
            "label_counts": label_counts,
        },
        "cases": cases,
    }


ATTENTION_PARQUET_SCHEMA = pa.schema([
    ("schema_version", pa.string()),
    ("metric_version", pa.string()),
    ("snapshot_id", pa.string()),
    ("run_id", pa.string()),
    ("event_time", pa.string()),
    ("project", pa.string()),
    ("page_title", pa.string()),
    ("views", pa.int64()),
    ("history_hours_required", pa.int64()),
    ("history_hours_observed", pa.int64()),
    ("history_hours_missing", pa.int64()),
    ("history_coverage_ratio", pa.float64()),
    ("baseline_status", pa.string()),
    ("baseline_mean", pa.float64()),
    ("baseline_std", pa.float64()),
    ("baseline_median", pa.float64()),
    ("zero_variance", pa.bool_()),
    ("effective_std", pa.float64()),
    ("z_score", pa.float64()),
    ("growth_ratio", pa.float64()),
    ("is_burst", pa.bool_()),
])


def run_attention_pipeline(aggregate_dir, quality_report_path, out_dir, analysis_start_utc,
                           analysis_end_utc_exclusive, config=None, top_n=20):
    """Run PB-401 + PB-402 + PB-405 end-to-end and write Parquet + JSON artifacts."""
    aggregate_dir = Path(aggregate_dir)
    require((aggregate_dir / "_SUCCESS").exists(), f"Missing _SUCCESS in {aggregate_dir}")
    agg_manifest = read_json(aggregate_dir / "aggregate_manifest.json")
    q_report = read_json(quality_report_path)
    hp_rel = agg_manifest["datasets"]["hourly_page_views"]["parquet_path"]
    # DATA stores metric in the file as well as the directory name.
    rows = pq.ParquetFile(aggregate_dir / hp_rel).read().to_pylist()
    coverage_markers = q_report["coverage"]["coverage_markers"]

    snapshot_id = agg_manifest["snapshot_id"]
    run_id = agg_manifest["run_id"]
    records, cfg = compute_attention_scores(
        rows,
        coverage_markers=coverage_markers,
        analysis_start_utc=analysis_start_utc,
        analysis_end_utc_exclusive=analysis_end_utc_exclusive,
        config=config,
        snapshot_id=snapshot_id,
        run_id=run_id,
    )
    rapid = rapid_growth_query(records, top_n=top_n)
    bursts = classify_bursts(
        records,
        analysis_start_utc=analysis_start_utc,
        analysis_end_utc_exclusive=analysis_end_utc_exclusive,
        coverage_markers=coverage_markers,
        config=cfg,
        snapshot_id=snapshot_id,
        run_id=run_id,
    )

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    pq_path = out_dir / "attention_scores.parquet"
    if records:
        cols = {f.name: [r[f.name] for r in records] for f in ATTENTION_PARQUET_SCHEMA}
        table = pa.table(cols, schema=ATTENTION_PARQUET_SCHEMA)
    else:
        table = pa.table({f.name: pa.array([], type=f.type) for f in ATTENTION_PARQUET_SCHEMA}, schema=ATTENTION_PARQUET_SCHEMA)
    pq.write_table(table, pq_path, compression="snappy")

    summary = {
        "status": "PASS",
        "snapshot_id": snapshot_id,
        "run_id": run_id,
        "metric_version": cfg["metric_version"],
        "schema_version": cfg["schema_version"],
        "config": cfg,
        "counts": {
            "total_evaluated_rows": len(records),
            "ready_rows": sum(1 for r in records if r["baseline_status"] == "ready"),
            "cold_start_rows": sum(1 for r in records if r["baseline_status"] == "cold_start"),
            "zero_variance_rows": sum(1 for r in records if r["zero_variance"] is True),
            "burst_rows": sum(1 for r in records if r["is_burst"] is True),
        },
        "attention_parquet": {
            "path": str(pq_path),
            "size_bytes": pq_path.stat().st_size,
            "sha256": sha256(pq_path),
        },
        "rapid_growth_top_n": rapid,
        "burst_summary": bursts["summary"],
    }
    write_json(out_dir / "attention_summary.json", summary)
    write_json(out_dir / "rapid_growth.json", rapid)
    write_json(out_dir / "burst_cases.json", bursts)
    return {"summary": summary, "rapid_growth": rapid, "bursts": bursts}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--aggregate-dir", type=Path, required=True)
    parser.add_argument("--quality-report", type=Path, required=True)
    parser.add_argument("--analysis-start-utc", required=True)
    parser.add_argument("--analysis-end-utc", required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--history-hours", type=int, default=DEFAULT_ATTENTION_CONFIG["history_hours"])
    parser.add_argument("--min-history-hours", type=int, default=DEFAULT_ATTENTION_CONFIG["min_history_hours"])
    parser.add_argument("--epsilon", type=float, default=DEFAULT_ATTENTION_CONFIG["epsilon"])
    parser.add_argument("--min-views", type=int, default=DEFAULT_ATTENTION_CONFIG["min_views"])
    parser.add_argument("--z-threshold", type=float, default=DEFAULT_ATTENTION_CONFIG["z_threshold"])
    parser.add_argument("--max-gap-hours", type=int, default=DEFAULT_ATTENTION_CONFIG["max_gap_hours"])
    parser.add_argument("--sustained-min-hours", type=int, default=DEFAULT_ATTENTION_CONFIG["sustained_min_hours"])
    parser.add_argument("--top-n", type=int, default=20)
    args = parser.parse_args(argv)
    try:
        cfg = {
            "history_hours": args.history_hours,
            "min_history_hours": args.min_history_hours,
            "epsilon": args.epsilon,
            "min_views": args.min_views,
            "z_threshold": args.z_threshold,
            "max_gap_hours": args.max_gap_hours,
            "sustained_min_hours": args.sustained_min_hours,
        }
        result = run_attention_pipeline(
            aggregate_dir=args.aggregate_dir,
            quality_report_path=args.quality_report,
            out_dir=args.out_dir,
            analysis_start_utc=args.analysis_start_utc,
            analysis_end_utc_exclusive=args.analysis_end_utc,
            config=cfg,
            top_n=args.top_n,
        )
        print(json.dumps(result["summary"], ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
