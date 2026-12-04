# PB-207 — Hai storage layout và workload so sánh (Evidence)

- **Trạng thái:** Đã triển khai và kiểm chứng tương đương logic trên **cả 2 giờ Wikimedia thật (`3,912,129` dòng)** lẫn snapshot 192h.
- **Code:** `processing/storage_layouts.py`.
- **Artifacts:** `reports/pb207/result.json` (192h), `reports/pb207/real-2h-result.json` (real Wikimedia 2h).

## Lệnh chạy từ repo root

```powershell
python -X utf8 -m processing.storage_layouts --curated-dir data/real-2h-store/wao/curated/history/wao-wikimedia-2h-sample-v1/curated-real-2h-001 --out-dir data/pb207-real-2h-layouts --compression snappy
```

## Kết quả kiểm chứng trên Wikimedia thật (`reports/pb207/real-2h-result.json`)
- **Equivalence verification:** `PASS` (`row_count = 3,912,129`, `total_views = 16,023,077`, `logical_sha256` trùng khớp tuyệt đối giữa source, Layout A và Layout B).
- **Layout A (`date_project`):** 4 file, `326,490,288` bytes (`mean = 81.62 MB/file`, vì 2 giờ thật rơi vào 2 ngày UTC `2026-09-30` và `2026-10-01`).
- **Layout B (`date_hour_project`):** 4 file, `326,479,694` bytes (`mean = 81.62 MB/file`).
- Trên snapshot 192h (8 ngày × 24h), sự phân mảnh khác biệt rõ: Layout A `16` file vs Layout B `380` file.
