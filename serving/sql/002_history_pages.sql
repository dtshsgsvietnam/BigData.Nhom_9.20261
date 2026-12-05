CREATE TABLE IF NOT EXISTS wao.history_page_metrics
(
  snapshot_id String,
  run_id String,
  branch LowCardinality(String),
  metric LowCardinality(String),
  schema_version LowCardinality(String),
  event_time DateTime('UTC'),
  event_end_time DateTime('UTC'),
  project LowCardinality(String),
  page_title String,
  access LowCardinality(String),
  views UInt64,
  desktop_views UInt64,
  mobile_views UInt64,
  source_event_count Nullable(UInt64),
  rank Nullable(UInt32),
  status LowCardinality(String),
  artifact_sha256 String
)
ENGINE = MergeTree
PARTITION BY (snapshot_id, run_id, metric)
ORDER BY (snapshot_id, run_id, metric, event_time, project, page_title);
