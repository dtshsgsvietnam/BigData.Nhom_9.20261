# PB-109 — Đóng băng snapshot benchmark cuối (Evidence)

- **Trạng thái:** Đã hoàn thiện công cụ đóng băng snapshot (`scripts/freeze_benchmark_snapshot.py`) và kiểm chứng đóng băng validation cục bộ (`FROZEN_SYNTHETIC_VALIDATION`). Bản đóng băng **production Wikimedia thật (`FROZEN_PRODUCTION`)** đang chờ hạ tầng MinIO **PB-202**, Spark **PB-203** và chốt dung lượng cùng PLATFORM theo **PB-108**.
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
- Điều kiện hoàn tất nghiệm thu: tải + publish snapshot Wikimedia thật (24h/168h/336h theo PB-108), chạy PB-206/PB-209 trên Spark/MinIO thật rồi phát hành `FROZEN_PRODUCTION` cho PLATFORM và STREAM trước các đợt đo chính thức.
