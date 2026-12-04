# PB-904 — Final Technical Report (DATA Editorial Draft)

**Dự án:** Wikipedia Attention Observatory (Big Data — Nhóm 9, học kỳ 20261)  
**Trạng thái bản thảo:** `DRAFT-DATA-COMPLETE-PENDING-STREAM-PLATFORM` (biên tập lần 1 ngày 02/12/2026 bởi role **DATA**)  
**Lưu ý thẩm định:** Mọi số liệu trong bản thảo này phân biệt rõ **fixture/local PyArrow** với **cụm phân tán thật (Spark / MinIO / Kafka / ClickHouse)**. Các mục gắn nhãn `[PENDING: ...]` sẽ được điền số đo thật khi STREAM (PB-507, PB-707, PB-806) và PLATFORM (PB-605, PB-701, PB-703, PB-903) bàn giao bằng chứng.

---

## 1. Phạm vi bài toán và Hợp đồng dữ liệu (PB-004, PB-101, PB-007)

- **Nguồn dữ liệu:** Wikimedia hourly pageviews dumps (`https://dumps.wikimedia.org/other/pageviews/{YYYY}/{YYYY}-{MM}/pageviews-{YYYYMMDD}-{HH}0000.gz`). Tên file đánh dấu **cuối khoảng giờ UTC** (`interval-end-exclusive`).
- **Phạm vi v1 (half-open UTC):**
  - Rolling history phục vụ baseline attention: `[2026-09-24T00:00:00Z, 2026-10-01T00:00:00Z)` (168 giờ).
  - Analysis/demo: `[2026-10-01T00:00:00Z, 2026-10-08T00:00:00Z)` (168 giờ).
  - Tổng mục tiêu v1: **336 file giờ** (`pageviews-20260924-010000.gz` → `pageviews-20261008-000000.gz`).
- **Chính sách lọc & chuẩn hóa (`config/data-scope.json`, `processing/contracts.py`):**
  - Chỉ giữ 4 mã domain whitelist: `en` (`desktop`), `en.m` (`mobile-web`), `vi` (`desktop`), `vi.m` (`mobile-web`).
  - Bảo toàn `raw_project`, `page_title` gốc (không URL-decode lần hai, không casefold, không Unicode normalize).
  - Event identity bất biến: `SHA-256([source.filename, source.sha256, source.line_number])` — độc lập hoàn toàn với `snapshot_id`, `run_id`, `branch`.
  - Tách riêng dòng sai cấu trúc (`rejected` vào quarantine) với dòng ngoài phạm vi ngôn ngữ (`excluded`).
  - Chính sách giờ thiếu: **`unknown-not-zero`** — không tự điền 0 cho giờ thiếu file.

---

## 2. Kiến trúc hệ thống và Ranh giới triển khai (PB-005, PB-105, PB-901)

- Kiến trúc hai nhánh tách biệt hoàn toàn trên cùng raw snapshot bất biến (`s3://wao/raw/snapshots/{snapshot_id}/`):
  - **History (Batch):** `curated/history/{snapshot_id}/{run_id}/` → `outputs/history/{snapshot_id}/{run_id}/` → ClickHouse history tables.
  - **Replay (Streaming):** Raw snapshot → Kafka replay producer (`pageviews-envelope-v1`, partition key `[project, page_title]`) → Spark Structured Streaming → `outputs/replay/{snapshot_id}/{run_id}/` → ClickHouse replay tables.
- `[PENDING: PLATFORM PB-901 / PB-201 / PB-202 / PB-203 / PB-601]` — Bổ sung sơ đồ triển khai hạ tầng thực tế (Kubernetes/Docker Compose, phiên bản Spark/MinIO/Kafka/ClickHouse/Superset và phân bổ CPU/RAM mỗi node).

---

## 3. Ingestion, Dung lượng và Đóng băng Snapshot (PB-102, PB-103, PB-106, PB-108, PB-109)

### 3.1. Downloader & Publisher bất biến (PB-102, PB-106)
- `ingestion/downloader.py`: tải theo dải UTC half-open, ánh xạ đúng ranh giới nửa đêm/tháng/năm/năm nhuận, retry có giới hạn trên lỗi tạm thời (`429`/`5xx`/network), chỉ resume file `.part` khi URL/ETag khớp và server xác nhận `HTTP 206 Content-Range`, kiểm tra đủ gzip CRC32/EOF và SHA-256 trước khi publish nguyên tử (`os.replace`). Đã kiểm chứng offline (0 byte tải lại khi rerun, phân tách `404 missing` vs `503 retry` vs corrupt gzip).
- `ingestion/manifest.py`: tạo `raw-manifest-v1` kèm `utc_window`, `missing_hours`, `coverage_ratio`, SHA-256 từng file; ghi create-only (`If-None-Match: *` trên S3/MinIO, `xb` trên LocalStore) và commit `manifest.json` **cuối cùng**.

### 3.2. Khảo sát dung lượng & Dự phóng mở rộng (PB-108)
- **Số đo thực tế (PB-101 & PB-206 trên dump Wikimedia thật `wao-wikimedia-2h-sample-v1`):**
  - 1 giờ PB-101 (`pageviews-20261001-000000.gz`): **36,784,758 bytes (~35.08 MiB)** nén, **4,237,408 dòng**, trong đó `en/en.m/vi/vi.m` chiếm **1,946,547 dòng** (**selectivity = 45.94%**), tổng **7,824,390 views**.
  - 2 giờ thật qua PB-206 (`3,912,129` dòng hợp lệ, `16,023,077` views): raw nén **73,072,629 bytes** → curated Snappy Parquet **326,479,694 bytes** (`124.62s` trên PyArrow local).
  - **Tỷ lệ thực đo `curated / raw = 4.4679×`** (do bảng curated lưu đầy đủ `event_id` SHA-256 64 ký tự, `source_sha256`, `snapshot_id`, `run_id`, `branch` theo PB-007).
- **Dự phóng tuyến tính theo mốc tăng dần** *(tách biệt với số đo, dùng tỷ lệ thực đo `curated/raw = 4.4679` và giả định `aggregate/curated = 0.35`)*:

| Mốc dữ liệu | Số giờ | Dự phóng dòng lọc (en/vi) | Dự phóng Raw | Dự phóng Curated (1 layout) | Tổng lưu trữ (Raw + A/B + Agg) |
|---|---:|---:|---:|---:|---:|
| `tier_1_smoke` | 2h | 3.89M | 0.07 GiB | 0.31 GiB | 0.79 GiB |
| `tier_2_one_day` | 24h | 46.72M | 0.82 GiB | 3.67 GiB | 9.45 GiB |
| `tier_3_one_week` | 168h | 327.02M | 5.76 GiB | 25.71 GiB | 66.18 GiB |
| `tier_4_mvp_v1` | 336h | 654.04M | 11.51 GiB | 51.43 GiB | 132.37 GiB |
| `tier_5_monthly_ref` | 720h | 1,401.51M | 24.67 GiB | 110.21 GiB | 283.65 GiB |

- **Khuyến nghị điều chỉnh với PLATFORM:** Với tỷ lệ thực đo `4.47×`, full `336h` kèm đủ cột identity và 2 layout A/B cần **~132.37 GiB** lưu trữ; cần rà soát dung lượng cụm trước khi đóng băng PB-109 production (khởi đầu tích hợp ở mốc `24h` ~`9.45 GiB`, rồi mở rộng `168h`–`336h` nếu cụm đủ headroom).
- `[PENDING: PLATFORM PB-202 / PB-203 + DATA PB-109 production]` — Đo thực tế trên MinIO/Spark và chốt mốc đóng băng `FROZEN_PRODUCTION` cho toàn nhóm trước khi chạy các thí nghiệm PB-701/702/703/707/802.

---

## 4. Pipeline Batch, Chất lượng Dữ liệu và Phân tích Attention (PB-206, PB-209, PB-301, PB-304, PB-401, PB-402, PB-405)

### 4.1. Curated Parquet & Chất lượng dữ liệu (PB-206, PB-209)
- `processing/batch_curated.py` hỗ trợ cả `--engine spark` (PySpark cluster) và `--engine pyarrow` (local parity), ghi Parquet phân vùng Hive, tách quarantine riêng, đọc ngược lại kiểm schema + row count + `SUM(views)` + `event_id` duy nhất rồi mới ghi `output_manifest.json` và `_SUCCESS`.
- `processing/quality.py` gắn nhãn 3 trạng thái tường minh cho từng giờ UTC: `complete`, `complete_zero_views` (file hợp lệ nhưng 0 view trong scope), và `missing` (thiếu file → `unknown`). Trên snapshot kiểm chứng 192h (`wao-synth-192h-validation-v1`), coverage đạt `191/192` (`99.48%`), phát hiện chính xác 1 giờ `complete_zero_views` và 1 giờ `missing`.

### 4.2. Batch Aggregates & Analytics (PB-301, PB-304)
- `processing/batch_aggregates.py` xuất 6 tập kết quả finalized kèm `_SUCCESS`, đảm bảo `hourly_project_views` khớp 100% contract `pageviews-hourly-v1` (đã đối chiếu khớp tuyệt đối `expected-hourly.json`: `22, 10, 23, 18`; tổng `73` views) và chạy thực tế trên 2 giờ Wikimedia thật (`3,912,129` curated rows → `16,023,077` views trong `56.35s`) với tie-break Top-N nhất quán (`views DESC, page_title ASC`).
- `processing/analytics.py` tính phân phối long-tail, hồ sơ theo giờ/thứ UTC và so sánh EN vs VI (tách desktop/mobile-web, **tuyệt đối không nối trang khác ngôn ngữ bằng khớp chuỗi tên** nếu thiếu bảng mapping tin cậy như Wikidata QID). Kết quả sơ bộ trên 2 giờ Wikimedia thật (`reports/pb304/real-2h-result.json`):
  - **EN (`2,222,580` trang, `15,963,434` views):** `Gini = 0.7668`, Top 1% trang chiếm `39.38%`, Top 20% chiếm `81.84%`, `1,114,590` trang có đúng 1 view; `70.57%` mobile-web / `29.43%` desktop.
  - **VI (`26,540` trang, `59,643` views):** `Gini = 0.4813`, Top 1% chiếm `20.35%`, Top 20% chiếm `58.55%`, `17,739` trang có đúng 1 view; `69.85%` mobile-web / `30.15%` desktop. Tỷ lệ views EN/VI = `267.65×` (kèm cảnh báo mới quan sát `2/24` giờ diurnal).

### 4.3. Attention Baseline, Score và Phân loại Burst (PB-401, PB-402, PB-405)
- **Baseline chống rò rỉ tương lai (`processing/attention.py`):** tại giờ `t`, chỉ đọc `[t-168h, t)`. Khi có giờ `missing` trong cửa sổ lịch sử làm số giờ hoàn chỉnh `< min_history_hours`, trạng thái là `cold_start` (`baseline_mean = null`, `z_score = null`, `is_burst = false`).
- **Công thức `attention-zscore-v1`:**
  - `effective_std = max(baseline_std, epsilon)` với `epsilon = 1.0` (an toàn khi `std == 0`, có cờ `zero_variance = true`).
  - `z_score = (views - baseline_mean) / effective_std`, `growth_ratio = (views + epsilon) / (baseline_mean + epsilon)`.
  - `is_burst = (baseline_status == 'ready') AND (views >= 50) AND (z_score >= 3.0)`.
- **Phân loại burst (PB-405):** `short_lived` (`1 episode`, span `< 4h`), `sustained` (`1 episode`, span `>= 4h`), `recurring` (`>= 2 episodes` cách nhau `> 1h` hoặc ngắt bởi giờ missing), kèm cờ kiểm duyệt biên `left_censored` / `right_censored`.
- **Kết quả kiểm chứng trên snapshot 192h (`reports/pb405/result.json`):** phát hiện chính xác 4 trang burst (`sustained`: `Major_Sustained_Topic` 6h; `short_lived`: `Breaking_Short_Event` 2h và `Flat_Zero_Variance_Page` 1h xử lý `std=0`; `recurring`: `Recurring_Match_Live` 2 đợt 2h + 3h), đồng thời tại giờ `2026-10-01T23:00:00Z` ngay sau giờ `22:00:00Z` bị missing, toàn bộ baseline tự động chuyển về `cold_start` (null).
- `[PENDING: DATA PB-405 production]` — Thay thế/bổ sung các historical case study thật từ snapshot Wikimedia 336h sau khi đóng băng PB-109 production.

---

## 5. Kết quả Thí nghiệm Hệ thống và Đối chiếu Batch–Stream

### 5.1. Benchmark Hai Storage Layout A/B (PB-207, PB-702)
- **Điều kiện đo local (PyArrow Parquet, `snappy`, `wao-synth-192h-validation-v1`, 2 warm-up + 5 measured alternating pairs, PB-006 validated PASS, `reports/pb702/local-pyarrow-ab/`):**
  - **Layout A (`date_project`):** 16 file, 267,631 bytes (trung vị 16.0 KiB/file).
  - **Layout B (`date_hour_project`):** 380 file, 2,193,797 bytes (trung vị 5.6 KiB/file — dung lượng tăng 8.2× do footer Parquet khi mỗi file quá nhỏ).

| Query | Layout A files scanned | Layout B files scanned | Median A (ms) | Median B (ms) | Tỷ số B / A | Correctness |
|---|---:|---:|---:|---:|---:|---|
| `Q1_single_hour_project` | 1 / 16 (93.8% pruned) | 1 / 380 (99.7% pruned) | 4.12 | 5.08 | 1.23× | PASS |
| `Q2_full_day_project_sum` | 1 / 16 (93.8% pruned) | 24 / 380 (93.7% pruned) | 3.00 | 29.97 | 9.98× | PASS |
| `Q3_multi_day_topn` | 8 / 16 (50.0% pruned) | 190 / 380 (50.0% pruned) | 11.25 | 203.45 | 18.08× | PASS |

- **Diễn giải kỹ thuật:** Phân vùng theo giờ (`Layout B`) tối đa hóa partition pruning cho truy vấn điểm 1 giờ (`Q1`, chỉ đọc 1/380 file thay vì cả ngày), nhưng trên truy vấn toàn ngày (`Q2`) và nhiều ngày (`Q3`) gây hiệu ứng **over-partitioning** (mở nhiều gấp 24× số file nhỏ), làm chậm gấp 10×–18× ở quy mô file nhỏ.
- **Đối chiếu trên 2 giờ Wikimedia thật (`reports/pb702/real-2h-ab/`, 3,912,129 dòng):** Hai giờ rơi vào 2 ngày UTC riêng (`2026-09-30` và `2026-10-01`) nên cả Layout A và B đều có 4 file (file `en` ~`162 MB`), cho median gần nhau (`Q1: 91.6ms vs 80.9ms`, `Q2: 91.0ms vs 84.0ms`, `Q3 Top-20: 3.60s vs 3.57s`, correctness `PASS`). Cần đo lại trên snapshot nhiều giờ/ngày trên Spark + MinIO (sau PB-109 production) để chốt khuyến nghị cho PB-903.
- `[PENDING: DATA PB-702 cluster + PLATFORM PB-903]` — Bổ sung kết quả đo Spark + MinIO trên snapshot production PB-109.

### 5.2. Đối chiếu Batch–Stream (PB-507)
- `[PENDING: STREAM PB-506 / PB-507]` — Bảng so khớp `hourly_project_views` (và `hourly_page_views` / `topN` nếu có) giữa output batch `outputs/history/...` và output finalized streaming `outputs/replay/...` (keys, count, `SUM(views)`, missing/duplicate windows).

### 5.3. Serving, Scale-out, Replay-rate và Fault Recovery (PB-605, PB-701, PB-703, PB-707, PB-806, PB-903)
- `[PENDING: PLATFORM PB-701]` — Chi tiết vs pre-aggregated query latency & bytes scanned trên ClickHouse.
- `[PENDING: PLATFORM PB-703]` — Ma trận scale-out 1/2/4 Spark workers và speedup `T1/Tn`.
- `[PENDING: STREAM PB-707]` — Replay-rate sweep (1×/5×/10×/20×), điểm xuất hiện backlog, offered/acked/processed rates.
- `[PENDING: STREAM PB-801 / PB-802 / PB-804 / PB-806]` — Kịch bản fault injection, time-to-progress, catch-up time, và phân tích recovery semantics (at-least-once / idempotent sink / duplicate & missing check).
- `[PENDING: PLATFORM PB-605 / PB-903]` — Ảnh chụp/mô tả dashboard Superset (history/replay/attention) và bảng tổng hợp chỉ mục thí nghiệm PB-903.

---

## 6. Giới hạn hiện tại và Checklist Nghiệm thu Nhóm

1. **Giới hạn môi trường hiện tại của phần DATA:** Các bằng chứng chạy đợt 1 & đợt 2 hiện dựa trên fixture hợp đồng `pageviews-contract-fixture-v1`, khảo sát thật 1 giờ `PB-101`, và snapshot tổng hợp 192h `wao-synth-192h-validation-v1` chạy cục bộ trên PyArrow Parquet. Bằng chứng phân tán Spark + MinIO đang chờ PLATFORM bàn giao PB-202 và PB-203.
2. **Checklist review 3 vai trò trước khi chốt PB-904:**
   - [ ] **DATA:** Hoàn thiện case study thật trên snapshot Wikimedia đóng băng PB-109 và cập nhật số đo Spark PB-702.
   - [ ] **STREAM:** Bổ sung mục 5.2 (PB-507) và 5.3 (PB-707, PB-806); ký nhận contract parser/output PB-103/PB-301.
   - [ ] **PLATFORM:** Bổ sung mục 2 (PB-901) và 5.3 (PB-605, PB-701, PB-703, PB-903); xác nhận tương thích loader ClickHouse PB-603.
