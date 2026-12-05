# PB-108 — Capacity estimate và chọn dữ liệu tăng dần (Evidence)

- **Trạng thái.** Ước lượng từ hai giờ dump Wikimedia thật (`wao-wikimedia-2h-sample-v1`). Đã đối chiếu thêm bản chạy trên một giờ thật của lab với manifest tải từ MinIO. [Bằng chứng lab](../platform-lab/demo-integration.md)
- **Code:** `processing/capacity.py`.
- **Artifact:** `reports/pb108/result.json`.

## Lệnh chạy từ repo root

```powershell
python -X utf8 -m processing.capacity --survey reports/pb101/survey.json --curated-manifest data/real-2h-store/wao/curated/history/wao-wikimedia-2h-sample-v1/curated-real-2h-001/output_manifest.json --out reports/pb108/result.json
```

## Số đo thực tế vs Dự phóng

- **Số đo thật PB-101 (1h `pageviews-20261001-000000.gz`):** `36,784,758` B raw nén (`35.08 MiB`), `4,237,408` dòng, `1,946,547` dòng `en/en.m/vi/vi.m` (selectivity `45.94%`), `7,824,390` views.
- **Số đo thật PB-206 (2h `wao-wikimedia-2h-sample-v1`, Snappy Parquet):**
  - Raw nén: `73,072,629` bytes (`69.69 MiB`).
  - Curated Parquet (`3,912,129` dòng): `326,479,694` bytes (`311.36 MiB`), thời gian chạy PyArrow local `124.62s`.
  - **Tỷ lệ thực đo `curated_bytes / raw_compressed_bytes = 4.4679×`** (do mỗi dòng curated mang đầy đủ `event_id` SHA-256 64 ký tự, `source_sha256` 64 ký tự, `snapshot_id`, `run_id`, `branch` theo PB-007).

| Mốc dữ liệu | Số giờ | Dự phóng Raw (.gz) | Dự phóng Curated (1 layout) | Tổng lưu trữ (Raw + A/B + Agg) | Ghi chú |
|---|---:|---:|---:|---:|---|
| `tier_1_smoke` | 2h | 0.0685 GiB | 0.3061 GiB | 0.7879 GiB | Đã chạy kiểm chứng thật |
| `tier_2_one_day` | 24h | 0.8222 GiB | 3.6735 GiB | 9.4549 GiB | Khuyến nghị tích hợp đầu tiên với PLATFORM |
| `tier_3_one_week` | 168h | 5.7554 GiB | 25.7145 GiB | 66.1846 GiB | Nửa cửa sổ (7 ngày) |
| `tier_4_mvp_v1` | 336h | 11.5108 GiB | 51.4291 GiB | 132.3692 GiB | Đầy đủ 168h history + 168h analysis |
| `tier_5_monthly_ref` | 720h | 24.6661 GiB | 110.2052 GiB | 283.6483 GiB | Mốc tham chiếu trần |

## Quyết định phối hợp với PLATFORM
- Chọn **24h** cho lần pilot sau smoke để đo thực tế trên cụm. Mốc **336h** là workload PB-004 và dự phóng **~132.37 GiB** gồm raw, hai layout A/B và aggregate. Cần tính riêng scratch, volume Docker và ClickHouse khi bố trí ổ đĩa.
- Với curated manifest khai báo đường dẫn bên trong container, truyền `--raw-manifest <bản-manifest-tải-về>` để dùng bản sao được kiểm SHA-256. Lượt lab một giờ quan sát **36.784.758 B raw**, **162.376.723 B Parquet** và **51,18 giây** tạo curated. Dự phóng từ mẫu này là **9,35 GiB** cho 24h và **130,92 GiB** cho 336h.
- Dự phóng thời gian tạo curated bằng PyArrow từ mẫu một giờ là **20,47 phút** cho 24h và **286,58 phút** cho 336h. Chưa đo runtime ở hai mốc này, RAM đỉnh, dung lượng ClickHouse hay chi phí cloud. Lượt kiểm dùng lab cục bộ.
