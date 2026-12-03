-- Bind snapshot, history_run and replay_run. Return only discrepancies.
SELECT
    event_time, project, metric, access,
    countIf(branch = 'history') AS history_rows,
    countIf(branch = 'replay') AS replay_rows,
    sumIf(toUInt128(views), branch = 'history') AS history_views,
    sumIf(toUInt128(views), branch = 'replay') AS replay_views,
    sumIf(toUInt128(source_event_count), branch = 'history') AS history_events,
    sumIf(toUInt128(source_event_count), branch = 'replay') AS replay_events
FROM
(
    SELECT event_time, project, metric, access, branch, views, source_event_count
    FROM wao.history_hourly
    WHERE snapshot_id = {snapshot:String} AND run_id = {history_run:String}
        AND branch = 'history' AND status = 'finalized' AND schema_version = 'pageviews-hourly-v1'
    UNION ALL
    SELECT event_time, project, metric, access, branch, views, source_event_count
    FROM wao.replay_hourly
    WHERE snapshot_id = {snapshot:String} AND run_id = {replay_run:String}
        AND branch = 'replay' AND status = 'finalized' AND schema_version = 'pageviews-hourly-v1'
)
GROUP BY event_time, project, metric, access
HAVING history_rows != 1 OR replay_rows != 1
    OR history_views != replay_views OR history_events != replay_events
ORDER BY event_time, project, metric, access;
