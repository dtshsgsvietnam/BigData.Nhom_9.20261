CREATE DATABASE IF NOT EXISTS wao;

CREATE TABLE IF NOT EXISTS wao.history_hourly
(
  schema_version LowCardinality(String),
  metric LowCardinality(String),
  snapshot_id String,
  run_id String,
  branch LowCardinality(String),
  event_time DateTime('UTC'),
  event_end_time DateTime('UTC'),
  project LowCardinality(String),
  access LowCardinality(String),
  views UInt64,
  source_event_count UInt64,
  status LowCardinality(String),
  artifact_sha256 String
)
ENGINE = MergeTree
PARTITION BY (snapshot_id, run_id)
ORDER BY (snapshot_id, run_id, event_time, project, metric, access);

CREATE TABLE IF NOT EXISTS wao.replay_hourly AS wao.history_hourly;

CREATE TABLE IF NOT EXISTS wao.pageview_detail
(
  snapshot_id String, run_id String, branch LowCardinality(String),
  schema_version LowCardinality(String), event_id String,
  event_time DateTime('UTC'), event_end_time DateTime('UTC'),
  project LowCardinality(String), raw_project LowCardinality(String),
  access LowCardinality(String), page_title String, views UInt64, content_size UInt64,
  source_filename String, source_sha256 String, source_line_number UInt64
)
ENGINE = MergeTree
PARTITION BY (snapshot_id, run_id, branch)
ORDER BY (snapshot_id, run_id, branch, event_time, project, event_id);

CREATE TABLE IF NOT EXISTS wao.attention_scores
(
  snapshot_id String, run_id String, branch LowCardinality(String),
  schema_version LowCardinality(String), metric_version LowCardinality(String),
  event_time DateTime('UTC'), project LowCardinality(String), page_title String,
  views UInt64, baseline_mean Nullable(Float64), baseline_std Nullable(Float64),
  score Nullable(Float64)
)
ENGINE = MergeTree
PARTITION BY (snapshot_id, run_id, branch)
ORDER BY (snapshot_id, run_id, branch, metric_version, event_time, project, page_title);
