# PB-206 — Spark tạo curated Parquet tái lập (Evidence)

- **Trạng thái:** Đã triển khai pipeline curated Parquet hỗ trợ `--engine spark` (PySpark cho cụm PB-203) và `--engine pyarrow` (streaming local parity). Đã kiểm chứng thành công trên **cả fixture synthetic lẫn 2 giờ dump Wikimedia thật (`3,912,129` dòng hợp lệ)**. Chạy trên cụm Spark + MinIO thật chờ PLATFORM **PB-202 / PB-203**.
- **Code:** `processing/batch_curated.py`.
- **Artifacts:** `reports/pb206/result.json` (synthetic + rerun), `reports/pb206/real-2h-result.json` (real Wikimedia 2h).

## Lệnh chạy từ repo root

```powershell
# Chạy PyArrow local trên snapshot 2 giờ Wikimedia thật
python -X utf8 -m processing.batch_curated --manifest data/real-2h-store/wao/raw/snapshots/wao-wikimedia-2h-sample-v1/manifest.json --output-root data/real-2h-store --run-id curated-real-2h-001 --layout date_hour_project --compression snappy --report data/pb206-real-2h.json

# Lệnh tích hợp trên cụm Spark thật (PLATFORM PB-203)
python -X utf8 -m processing.batch_curated --manifest <manifest.json> --output-root <root> --run-id <run_id> --engine spark --spark-master <spark-master-url>
```

## Kết quả kiểm chứng trên Wikimedia thật (`reports/pb206/real-2h-result.json`)
- **Snapshot / Run:** `wao-wikimedia-2h-sample-v1` / `curated-real-2h-001` (`124.62s`, `pyarrow 26.0.1`).
- **Counts:** `3,912,129` accepted (`3,912,129` unique `event_id`), `872` rejected (`invalid_title`), `4,506,759` excluded, `SUM(views) = 16,023,077`.
- **Breakdown:** `en:desktop = 4,698,345`, `en:mobile-web = 11,265,089`, `vi:desktop = 17,981`, `vi:mobile-web = 41,662`.
- **Parquet output:** 4 file (`326,479,694` bytes), đọc ngược khớp tuyệt đối `CURATED_SCHEMA`, đã ghi `output_manifest.json` và `_SUCCESS`.
- **Giới hạn:** Bằng chứng hiện ghi `runtime_scope="local-pyarrow-offline"`, chờ chạy xác nhận `spark_app_id` khi có PB-203.
