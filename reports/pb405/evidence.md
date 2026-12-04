# PB-405 — Burst duration, phân loại và historical case (Evidence)

- **Trạng thái:** Đã triển khai quy tắc gom episode, cờ kiểm duyệt biên và phân loại 3 nhãn (`short_lived`, `sustained`, `recurring`); đã xuất bộ case kiểm chứng đầy đủ kèm time series và provenance. Chờ bổ sung case thật trên snapshot Wikimedia production PB-109.
- **Code:** `processing/attention.py`.
- **Artifact:** `reports/pb405/result.json`.

## Quy tắc phân loại công bố
- `max_gap_hours = 1` (giờ `missing` luôn ngắt mạch episode).
- `recurring`: `>= 2` episodes tách biệt.
- `sustained`: `1` episode có `span_hours >= 4`.
- `short_lived`: `1` episode có `span_hours < 4`.
- Đánh dấu `left_censored` / `right_censored` khi burst chạm biên đầu/cuối cửa sổ phân tích.

## Kết quả kiểm chứng (`reports/pb405/result.json`)
- Phát hiện 4 trang burst: `sustained=1` (`Major_Sustained_Topic`, 6h), `short_lived=2` (`Breaking_Short_Event` 2h + `Flat_Zero_Variance_Page` 1h), `recurring=1` (`Recurring_Match_Live`, 2 episodes 2h + 3h).
- Unit test xác minh thêm `left_censored=true` và `right_censored=true` ở biên cửa sổ.
- Điều kiện chốt production: chạy lại trên snapshot Wikimedia 336h thật để chọn historical cases cho PB-605 và demo PB-905.
