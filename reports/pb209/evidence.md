# PB-209 — Data quality và coverage report (Evidence)

- **Trạng thái:** Hoàn thiện triển khai và kiểm chứng trên **2 giờ Wikimedia thật (`8,419,760` dòng raw)**, snapshot 192h (`complete` / `complete_zero_views` / `missing`), và fixture hợp đồng PB-007.
- **Code:** `processing/quality.py`.
- **Artifacts:** `reports/pb209/result.json` (fixture + 192h), `reports/pb209/real-2h-result.json` (real Wikimedia 2h).

## Lệnh chạy từ repo root

```powershell
python -X utf8 -m processing.quality --curated-dir data/real-2h-store/wao/curated/history/wao-wikimedia-2h-sample-v1/curated-real-2h-001 --out data/pb209-real-2h.json
```

## Kết quả kiểm chứng trên Wikimedia thật (`reports/pb209/real-2h-result.json`)
- `total_raw_lines = 8,419,760`, `selected_accepted_records = 3,912,129`, `rejected_records = 872` (`invalid_title`), `excluded_records = 4,506,759`, `total_views = 16,023,077`.
- `duplicate_event_ids = 0`, `duplicate_business_keys = 0`.
- `coverage_ratio = 1.0` (`2/2` giờ `complete`); `benchmark_snapshot_gate`: `eligible_for_local_pipeline_validation = true`, `eligible_for_production_benchmark_freeze = false` (vì chưa đủ 168h history cho attention).
- Snapshot 192h (`reports/pb209/result.json`) kiểm chứng đủ các case edge: `1` giờ `complete_zero_views` + `1` giờ `missing`.
