ALTER TABLE wao.pageview_detail
ADD COLUMN IF NOT EXISTS artifact_sha256 String;
