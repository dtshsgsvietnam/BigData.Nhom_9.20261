# DATA Handoff Contract — Cho PLATFORM và STREAM

Tài liệu bàn giao chính thức từ role **DATA** trên nhánh `codex/data-batch-analytics` (nền từ commit `545f7bf` / `origin/feature/dev`). Mọi đường dẫn lệnh chạy từ thư mục gốc repo.

---

## 1. Bàn giao cho STREAM (PB-103, PB-106, PB-301, PB-109)

### a) Shared Parser, Envelope & Kafka Key (PB-103)
- **Module Python:** `processing/parser.py` (bọc trực tiếp `processing/contracts.py`, giữ nguyên schema `pageviews-event-v1`, `pageviews-envelope-v1`, `pageviews-hourly-v1`).
- **Hàm nhập dùng ngay cho Producer & Structured Streaming Consumer:**
  - `parse_raw_line(raw, filename, checksum, line_number)` → trả `("accepted", event)` | `("excluded", detail)` | `("rejected", detail)`.
  - `parse_partition_lines(numbered_lines, filename, checksum, snapshot_id=..., run_id=..., branch="replay")` → iterator dành cho Spark `mapPartitions` hoặc Kafka batch replay, bảo toàn số dòng vật lý 1-based trước và sau filter.
  - `iter_parsed_file(path, expected_sha256=...)` → stream-parse file `.gz` 4M+ dòng theo chuẩn O(1) line I/O.
  - `envelope(event, snapshot_id, run_id, branch="replay", producer_sent_at_utc_ns=...)` & `kafka_key(event)` → khóa phân vùng chuẩn `[project, page_title]`.
- **JSON Schema:** `config/schemas/pageviews-v1.schema.json`.
- **Fixtures & Oracles kiểm thử:**
  - Synthetic contract fixture: `tests/fixtures/pageviews-v1/manifest.json` (`14 valid / 9 rejected / 4 excluded`, `SUM(views)=73`, hourly expected: `expected-hourly.json`).
  - Observed Wikimedia excerpt: `tests/fixtures/wikimedia-observed/provenance.json` (`12 lines`, `SUM(views)=13`).
- **Lệnh kiểm tra độc lập:**
  ```powershell
  python -X utf8 -m processing.parser --validate-fixtures
  ```

### b) Raw Snapshot Manifest URI & Checksum (PB-106)
- **Module & CLI:** `ingestion/manifest.py`.
- **Prefix chuẩn PB-105:** `s3://wao/raw/snapshots/{snapshot_id}/manifest.json` (ghi `manifest.json` sau cùng bằng create-only `If-None-Match: *`).
- **Producer PB-502** chỉ đọc danh sách file và SHA-256 từ `manifest.json`, tuyệt đối không tự liệt kê bucket.
- **Lệnh publish khi PLATFORM hoàn tất PB-202 (MinIO):**
  ```powershell
  python -X utf8 -m ingestion.manifest --snapshot-id <snapshot_id> --source-dir data/<raw_dir> --backend s3 --endpoint-url http://<minio-host>:9000
  ```
  *(Sau khi publish, PLATFORM thu hồi credential `raw-publisher` của snapshot này theo PB-105.)*

### c) Batch Output Chuẩn cho Đối chiếu PB-506 / PB-507 (PB-301)
- **Namespace PB-105:** `s3://wao/outputs/history/{snapshot_id}/{run_id}/`.
- **Completion marker:** `_SUCCESS` (chỉ được ghi sau khi vượt qua kiểm tra bảo toàn `SUM(views)` và schema) kèm `aggregate_manifest.json`.
- **Dataset chuẩn đối chiếu với PB-506 / PB-507:**
  1. `metric=hourly_project_views/part-00000.parquet` và `hourly_project_views.json`:
     - `schema_version = "pageviews-hourly-v1"`, `metric = "hourly_project_views"`, `access = "all"`, `status = "finalized"`.
     - Logical key: `(snapshot_id, run_id, branch, event_time, project, metric, access)`.
  2. `metric=hourly_page_views/part-00000.parquet` (`schema_version = "pageviews-hourly-page-v1"`):
     - Logical key: `(snapshot_id, run_id, branch, event_time, project, page_title, metric, access)`.
  3. `metric=hourly_top_pages/part-00000.parquet` & `metric=daily_top_pages/part-00000.parquet` (`schema_version = "pageviews-topn-v1"`):
     - **Quy tắc tie-break bắt buộc:** `views DESC, page_title ASC` (thứ tự mã điểm UTF-8).

---

## 2. Bàn giao cho PLATFORM (PB-106, PB-108, PB-206, PB-301, PB-304, PB-402, PB-405, PB-109, PB-702)

### a) Yêu cầu Hạ tầng & Lệnh Tích hợp Chờ PB-202 / PB-203
- **PB-202 (MinIO/S3):** Cần bucket `wao` với 7 scoped policies từ PB-105, hỗ trợ conditional PUT `If-None-Match: *` cho `raw-publisher` và quy trình thu hồi quyền sau publish.
- **PB-203 (Spark Cluster):** Job curated PB-206 đã có sẵn nhánh `--engine spark` dùng `SparkSession`:
  ```powershell
  python -X utf8 -m processing.batch_curated --manifest <manifest.json> --output-root <root> --run-id <run_id> --engine spark --spark-master <spark-master-url>
  ```
- **PB-108 (Capacity Sizing):** Báo cáo `reports/pb108/result.json` tách rõ số đo thật PB-101 (`35.08 MiB/giờ`, `4.24M dòng/giờ`, selectivity `45.94%`) và dự phóng theo từng mốc (2h → 24h → 168h → 336h = ~11.51 GiB raw / ~29.36 GiB tổng kèm 2 layout A/B). Cần cùng PLATFORM chốt dung lượng ổ đĩa/RAM trước khi đóng băng snapshot thật ở PB-109.

### b) Bàn giao Serving & Dashboard (PB-603, PB-609, PB-605)
- **Batch Outputs (PB-301):** 6 bảng Parquet dưới `outputs/history/{snapshot_id}/{run_id}/metric=<name>/part-00000.parquet` kèm `aggregate_manifest.json` và `_SUCCESS`.
- **SQL Query Templates (PB-304 / PB-402):** `serving/queries/analytics_views.sql` (6 truy vấn ClickHouse mẫu cho hourly/daily traffic, desktop/mobile share, Top-N, diurnal profile, long-tail buckets, rapid-growth attention).
- **Attention & Burst Outputs (PB-401 / PB-402 / PB-405):**
  - Schema: `pageviews-attention-v1`, `metric_version = "attention-zscore-v1"`.
  - Output Parquet: `attention_scores.parquet` + JSON `rapid_growth.json`, `burst_cases.json` (kèm time series và provenance cho dashboard PB-605 và demo PB-905).
- **Benchmark Layout Evidence (PB-702 → PB-903):**
  - Evidence local PyArrow A/B đã kiểm chứng: `reports/pb702/local-pyarrow-ab/` (validate độc lập bằng `python -X utf8 -m experiments.layout_benchmark --validate reports/pb702/local-pyarrow-ab`).
  - Cần chạy lại trên cụm Spark + MinIO với snapshot đóng băng thật (PB-109 production) để nộp bảng cluster cho PB-903.
