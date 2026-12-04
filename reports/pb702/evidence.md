# PB-702 — Benchmark hai storage layouts A/B (Evidence)

- **Trạng thái:** Đã triển khai runner + independent validator tuân thủ protocol **PB-006**, và chạy kiểm chứng trên **hai bộ dữ liệu**:
  1. Snapshot kiểm chứng 192h (`wao-synth-192h-validation-v1`, 8 ngày × 24h) — đo trực tiếp hiệu ứng pruning vs over-partitioning (`16` vs `380` file): `reports/pb702/local-pyarrow-ab/`.
  2. Snapshot **2 giờ Wikimedia thật (`wao-wikimedia-2h-sample-v1`, 3,912,129 dòng)** — đo trên dữ liệu thật ~162 MB/file: `reports/pb702/real-2h-ab/`.
- **Code:** `experiments/layout_benchmark.py`.

## Lệnh chạy & kiểm chứng độc lập từ repo root

```powershell
python -X utf8 -m experiments.layout_benchmark --validate reports/pb702/local-pyarrow-ab
python -X utf8 -m experiments.layout_benchmark --validate reports/pb702/real-2h-ab
```

## Kết quả đo (PB-006 validated PASS, 2 warm-up + 5 measured alternating pairs)

### 1) Snapshot 192h (8 ngày × 24h, kiểm chứng hiệu ứng số lượng file `16` vs `380`)
- **Q1 (single-hour point filter):** Layout B prune `379/380` file (`99.74%`, `5,876 B`) vs Layout A prune `15/16` (`93.75%`, `18,722 B`); median `4.12 ms` (A) vs `5.08 ms` (B).
- **Q2 (full-day rollup):** Layout A mở `1` file (`3.00 ms`) vs Layout B mở `24` file (`29.97 ms`, **9.98× chậm hơn**).
- **Q3 (multi-day Top-N):** Layout A mở `8` file (`11.25 ms`) vs Layout B mở `190` file (`203.45 ms`, **18.08× chậm hơn**).

### 2) Snapshot 2 giờ Wikimedia thật (`wao-wikimedia-2h-sample-v1`, 3,912,129 dòng)
- Vì 2 giờ thật rơi vào 2 ngày UTC riêng (`2026-09-30` 23:00Z và `2026-10-01` 00:00Z), cả hai layout đều có đúng 4 file (file `en` ~`162 MB`), cho tốc độ tương đương (`Q1: 91.6 ms vs 80.9 ms`, `Q2: 91.0 ms vs 84.0 ms`, `Q3 Top-20 trên 3.88M dòng en: 3.60 s vs 3.57 s`, parity `PASS`).
- **Kết luận kỹ thuật:** Để tách hẳn hiệu ứng A/B trên dữ liệu thật cho **PB-903**, bắt buộc phải chạy trên cụm Spark + MinIO với snapshot nhiều giờ/ngày (ít nhất 24h–168h sau khi đóng băng **PB-109** production).
