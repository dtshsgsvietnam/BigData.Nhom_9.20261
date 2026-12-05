ALTER TABLE wao.attention_scores
ADD COLUMN IF NOT EXISTS baseline_status LowCardinality(String),
ADD COLUMN IF NOT EXISTS is_burst Bool,
ADD COLUMN IF NOT EXISTS artifact_sha256 String;
