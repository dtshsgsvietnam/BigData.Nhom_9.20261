# PB-106 — Ingestion manifest và lưu raw lên MinIO (Evidence)

- **Trạng thái:** Đã triển khai `raw-manifest-v1`, create-only publisher trên `LocalStore` (PB-105) và adapter S3/MinIO (`IfNoneMatch='*'`). Đã kiểm chứng trên cả `pageviews-contract-fixture-v1` lẫn **2 giờ dump Wikimedia thật (`wao-wikimedia-2h-sample-v1`)**. Phần upload thật lên MinIO chờ PLATFORM **PB-202**.
- **Code:** `ingestion/manifest.py`.
- **Artifacts:** `reports/pb106/result.json` (synthetic), `reports/pb106/real-2h-result.json` (real Wikimedia 2h).

## Lệnh chạy từ repo root

```powershell
# Publish snapshot thật lên LocalStore PB-105
python -X utf8 -m ingestion.manifest --snapshot-id wao-wikimedia-2h-sample-v1 --source-dir data/pb102-live-2h --store-root data/real-2h-store --start-utc 2026-09-30T23:00:00Z --end-utc 2026-10-01T01:00:00Z --out-report data/pb106-real-2h.json

# Lệnh tích hợp khi PLATFORM mở MinIO (PB-202)
python -X utf8 -m ingestion.manifest --snapshot-id <snapshot_id> --source-dir data/<raw_dir> --backend s3 --endpoint-url http://<minio-host>:9000
```

## Kết quả kiểm chứng (`reports/pb106/real-2h-result.json`)
- Snapshot `wao-wikimedia-2h-sample-v1`: `status=PUBLISHED`, URI `s3://wao/raw/snapshots/wao-wikimedia-2h-sample-v1/manifest.json`, `2` file (`73,072,629` bytes), `coverage_ratio=1.0`, `manifest_sha256=c06ffab761465def66f7ab7719db8867f40f2a03101531b1d4f42a5661929c7e`.
- Resume trước khi commit `manifest.json` kiểm tra khớp SHA-256; sau khi `manifest.json` đã ghi, mọi thao tác ghi đè/publish lại bị từ chối.

## Điều kiện chờ
- Chờ PLATFORM PB-202 cung cấp MinIO endpoint + scoped credential `raw-publisher` và thu hồi quyền write sau khi publish xong.
