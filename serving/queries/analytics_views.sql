-- PB-301 / PB-304 / PB-402 / PB-405 -> PLATFORM PB-603 / PB-605 Serving Query Templates (ClickHouse SQL)
-- Query templates for the ClickHouse tables populated by the serving loaders.
-- Logical keys and tie-break rules match processing/batch_aggregates.py and processing/attention.py.
-- Note: PLATFORM PB-602/PB-603 owns final ClickHouse MergeTree DDL, partitioning, and table naming.

-- 1. Hourly project traffic (PB-301 hourly_project_views, schema_version = pageviews-hourly-v1)
-- Expected keys: (snapshot_id, run_id, branch, event_time, project, metric, access)
SELECT
    snapshot_id,
    run_id,
    branch,
    event_time,
    event_end_time,
    project,
    access,
    views,
    source_event_count,
    status
FROM wao.history_hourly
WHERE snapshot_id = {snapshot_id:String}
  AND run_id = {run_id:String}
  AND branch = 'history' AND metric = 'hourly_project_views' AND access = 'all' AND status = 'finalized'
ORDER BY event_time ASC, project ASC;

-- 2. Daily project traffic & desktop/mobile split (PB-301 daily_project_views, PB-304 EN/VI comparison)
SELECT
    toDate(event_time, 'UTC') AS event_date,
    project,
    sum(desktop_views) AS desktop_total,
    sum(mobile_views) AS mobile_total,
    sum(views) AS total_views,
    round(desktop_total / nullIf(total_views, 0), 6) AS desktop_share,
    round(mobile_total / nullIf(total_views, 0), 6) AS mobile_share,
    uniqExact(page_title) AS distinct_pages,
    uniqExact(event_time) AS hours_with_rows
FROM wao.history_page_metrics
WHERE snapshot_id = {snapshot_id:String}
  AND run_id = {run_id:String}
  AND branch = 'history' AND metric = 'hourly_page_views' AND access = 'all' AND status = 'finalized'
GROUP BY event_date, project
ORDER BY event_date ASC, project ASC;

-- 3. Deterministic Top-N pages per hour/day (PB-301 hourly_top_pages / daily_top_pages)
-- Tie-break rule: views DESC, page_title ASC (UTF-8 codepoint lexicographical)
SELECT
    event_time AS period_utc,
    project,
    rank,
    page_title,
    views,
    desktop_views,
    mobile_views
FROM wao.history_page_metrics
WHERE snapshot_id = {snapshot_id:String}
  AND run_id = {run_id:String}
  AND branch = 'history' AND metric = {top_metric:String} AND status = 'finalized'
  AND metric IN ('hourly_top_pages', 'daily_top_pages')
  AND project = {project:String}
ORDER BY period_utc ASC, rank ASC;

-- 4. Diurnal (hour-of-day UTC) traffic profile with observed-hour denominator (PB-304)
SELECT
    project,
    toHour(event_time, 'UTC') AS utc_hour,
    countDistinct(event_time) AS hours_observed,
    sum(views) AS total_views,
    round(sum(views) / nullIf(countDistinct(event_time), 0), 4) AS mean_views_per_observed_hour
FROM wao.history_hourly
WHERE snapshot_id = {snapshot_id:String}
  AND run_id = {run_id:String}
GROUP BY project, utc_hour
ORDER BY project ASC, utc_hour ASC;

-- 5. Long-tail concentration buckets per project (PB-304)
WITH page_totals AS (
    SELECT
        project,
        page_title,
        sum(views) AS page_views
    FROM wao.history_page_metrics
    WHERE snapshot_id = {snapshot_id:String}
      AND run_id = {run_id:String}
      AND branch = 'history' AND metric = 'hourly_page_views' AND access = 'all' AND status = 'finalized'
    GROUP BY project, page_title
)
SELECT
    project,
    count() AS distinct_pages,
    sum(page_views) AS total_views,
    countIf(page_views = 1) AS views_eq_1,
    countIf(page_views BETWEEN 2 AND 9) AS views_2_to_9,
    countIf(page_views BETWEEN 10 AND 99) AS views_10_to_99,
    countIf(page_views BETWEEN 100 AND 999) AS views_100_to_999,
    countIf(page_views >= 1000) AS views_ge_1000
FROM page_totals
GROUP BY project
ORDER BY project ASC;

-- 6. Rapid-growth attention ranking (PB-402, metric_version = attention-zscore-v1)
-- Tie-break rule: z_score DESC, views DESC, page_title ASC
SELECT
    event_time,
    project,
    page_title,
    views,
    baseline_mean,
    baseline_std,
    score AS z_score,
    metric_version
FROM wao.attention_scores
WHERE snapshot_id = {snapshot_id:String}
  AND run_id = {run_id:String}
  AND metric_version = 'attention-zscore-v1'
  AND baseline_status = 'ready'
  AND is_burst = 1
ORDER BY z_score DESC, views DESC, page_title ASC
LIMIT 20;

-- 7. Weekly UTC sums and the number of hourly rows contributing to each project.
SELECT toMonday(toDate(event_time, 'UTC')) AS week_utc, project, sum(views) AS total_views,
       count() AS hours_with_rows
FROM wao.history_hourly
WHERE snapshot_id = {snapshot_id:String} AND run_id = {run_id:String}
  AND branch = 'history' AND metric = 'hourly_project_views' AND access = 'all' AND status = 'finalized'
GROUP BY week_utc, project
ORDER BY week_utc, project;
