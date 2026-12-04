# PB-102 — Downloader theo giờ với resume/retry (Evidence)

- **Trạng thái:** Đã triển khai CLI và kiểm chứng **cả trên Wikimedia thật (2 giờ, 73.07 MB nén)** lẫn bộ kiểm thử HTTP offline (resume `HTTP 206`, retry `503`, missing `404`, gzip cắt cụt).
- **Code:** `ingestion/downloader.py`, test `tests/test_ingestion_pb102_pb106.py`.
- **Artifacts:**
  - Chạy thật Wikimedia 2h: `reports/pb102/real-2h-result.json`
  - Kiểm chứng transport offline (206/503/404): `reports/pb102/result.json`

## Lệnh chạy từ repo root

```powershell
# Tải mẫu 2 giờ Wikimedia thật theo dải UTC half-open [2026-09-30T23:00Z, 2026-10-01T01:00Z)
python -X utf8 -m ingestion.downloader --start-utc 2026-09-30T23:00:00Z --end-utc 2026-10-01T01:00:00Z --out-dir data/pb102-live-2h --max-retries 2 --timeout 120 --report data/pb102-live-run1.json

# Chạy lại đúng range đó để chứng minh không tải trùng / không nhân đôi
python -X utf8 -m ingestion.downloader --start-utc 2026-09-30T23:00:00Z --end-utc 2026-10-01T01:00:00Z --out-dir data/pb102-live-2h --max-retries 2 --timeout 120 --report data/pb102-live-run2-rerun.json
```

## Kết quả chạy Wikimedia thật (`reports/pb102/real-2h-result.json`)

| Lần chạy | Expected | Downloaded | Already present | Bytes transferred | SHA-256 & Gzip CRC |
|---|---|---|---|---:|---|
| Run 1 (`12:01:27Z → 12:03:50Z`) | 2 (`000000.gz`, `010000.gz`) | 2 | 0 | `73,072,629` B (`142.48s`) | `gzip_crc_verified=true` (giải nén `258,359,820` B) |
| Run 2 rerun (`12:05:38Z → 12:05:39Z`) | 2 | 0 | 2 | `0` B (`1.10s`) | `gzip_crc_verified=true` |

- `pageviews-20261001-000000.gz`: `36,784,758` bytes, SHA-256 `9b1b44b97dc8891e0ad8dde5ff0eb37f470d7a155abfe22eaf3048d564ae063e` (khớp tuyệt đối với khảo sát PB-101!).
- `pageviews-20261001-010000.gz`: `36,287,871` bytes, SHA-256 `25290f53228a6b8dcc8fb6a1814b1537b72e40b8c5760822a3a1433a3f16ac10`.

## Kết quả kiểm chứng edge-case transport (`reports/pb102/result.json` & unit test)
- Resume file `.part` với `HTTP 206 Content-Range` & `ETag`: PASS (`resumed=true`).
- Retry có giới hạn trên `HTTP 503`: PASS (`attempts=2`).
- Giờ thiếu nguồn (`HTTP 404`): ghi nhận vào `missing_hours`, không retry vô hạn.
- Gzip lỗi/cắt cụt: bị từ chối trước `os.replace`, không bao giờ xuất hiện thành file hợp lệ.

## Review còn chờ
- Thành viên khác review code, kết quả chạy thật & rerun theo acceptance criteria trước khi đóng issue.
