# PB-301 — Batch aggregates và top pages giờ/ngày (Evidence)

- **Trạng thái:** Hoàn thiện triển khai, kiểm chứng khớp tuyệt đối PB-007 `expected-hourly.json` và chạy thành công trên **2 giờ Wikimedia thật (`3,912,129` curated rows → `16,023,077` views)**.
- **Code:** `processing/batch_aggregates.py`, tài liệu bàn giao `docs/data-handoff.md`.
- **Artifacts:** `reports/pb301/result.json` (fixture + 192h), `reports/pb301/real-2h-result.json` (real Wikimedia 2h).

## Lệnh chạy từ repo root

```powershell
python -X utf8 -m processing.batch_aggregates --curated-dir data/real-2h-store/wao/curated/history/wao-wikimedia-2h-sample-v1/curated-real-2h-001 --output-root data/real-2h-store --run-id agg-real-2h-001 --top-n 20 --report data/pb301-real-2h.json
```

## Kết quả trên Wikimedia thật (`reports/pb301/real-2h-result.json`, `56.35s`)
- `hourly_project_views`: 4 dòng finalized (`en` 23:00Z = `7,795,664`, `vi` 23:00Z = `22,452`, `en` 00:00Z = `8,167,770`, `vi` 00:00Z = `37,191`; tổng `16,023,077`).
- `daily_project_views`: 4 dòng; `hourly_page_views`: `2,670,719` dòng; `daily_page_views`: `2,670,719` dòng; `hourly_top_pages`: `80` dòng; `daily_top_pages`: `80` dòng.
- Bảo toàn `SUM(views) = 16,023,077` xuyên suốt tất cả các bảng và đã ghi `_SUCCESS`.
- Review còn chờ: STREAM PB-506/PB-507 và PLATFORM PB-603 xác nhận grain, keys và `_SUCCESS`.
