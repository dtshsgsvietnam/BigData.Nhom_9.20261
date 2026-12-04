# PB-401 — Historical baseline không rò rỉ tương lai (Evidence)

- **Trạng thái:** Đã triển khai rolling baseline `[t-168h, t)` chống rò rỉ tương lai và kiểm chứng bằng cả fixture tính tay lẫn snapshot 192h.
- **Code:** `processing/attention.py`, test `tests/test_analytics_attention_benchmark_pb207_pb304_pb401_pb402_pb405_pb109_pb702.py`.
- **Artifact:** `reports/pb401/result.json`.

## Lệnh chạy từ repo root

```powershell
python -X utf8 -m processing.attention --aggregate-dir <agg_run_dir> --quality-report <pb209_quality.json> --analysis-start-utc 2026-10-01T00:00:00Z --analysis-end-utc 2026-10-02T00:00:00Z --out-dir data/pb40x-out
```

## Kết quả kiểm chứng
- **Zero future leakage:** Đổi mạnh giá trị tương lai (giờ `t+1` từ `9999` → `1`) không làm thay đổi bất kỳ chữ số nào của baseline tại giờ `t`.
- **Missing vs zero:** Giờ `missing` không bị điền 0 và kích hoạt `baseline_status="cold_start"` (`baseline_mean=null`, `z_score=null`); giờ `complete` mà trang không xuất hiện được tính là `0` views hợp lệ.
- **Zero variance:** Trang có `baseline_std == 0.0` được gắn cờ tường minh `zero_variance=true`.
