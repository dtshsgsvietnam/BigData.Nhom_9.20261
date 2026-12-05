# PB-109 — Đóng băng snapshot benchmark cuối (Evidence)

- **Trạng thái.** MinIO và Spark đã chạy trên lab một host. Công cụ đóng băng đã chạy lại với fixture 192 giờ (`FROZEN_SYNTHETIC_VALIDATION`). Cần snapshot Wikimedia đủ phạm vi PB-004 và kết quả quality tương ứng để có `FROZEN_PRODUCTION`.
- **Code:** `scripts/freeze_benchmark_snapshot.py`.
- **Artifact:** `reports/pb109/result.json`.

## Lệnh chạy từ repo root

```powershell
# Đóng băng snapshot thật (mặc định từ chối synthetic hoặc thiếu coverage/PB-209 gate)
python -X utf8 scripts/freeze_benchmark_snapshot.py freeze --raw-manifest <raw_manifest.json> --curated-manifest <curated_manifest.json> --quality-report <pb209_quality.json> --capacity-report reports/pb108/result.json --out reports/pb109/frozen-production.json
```

## Kết quả kiểm chứng
- Cổng bảo vệ hoạt động đúng: từ chối đóng băng snapshot synthetic thành `FROZEN_PRODUCTION` khi không có cờ tường minh `--allow-synthetic-validation`.
- `reports/pb109/result.json` đóng gói đầy đủ SHA-256 của raw manifest, curated manifest, quality report, UTC coverage và lý do chọn cho snapshot validation `wao-synth-192h-validation-v1`.
- Mốc 24h dùng để thử dung lượng và pipeline. Để dùng phạm vi PB-004 hiện hành, tải và publish snapshot thật từ `2026-09-24T00:00Z` tới `2026-10-08T00:00Z`. Chạy PB-206/PB-209, rồi freeze và bàn giao cùng manifest/hash cho PLATFORM và STREAM. Tool kiểm provenance và yêu cầu giờ phân tích có đủ baseline 168 giờ.
