# History serving và phép đo Spark ngày 04/12/2026

Lượt triển khai nền trên `feature/dev` tại `6d87f02`. Lab dùng một Docker
host Linux/amd64 với 22 CPU logic, 16.561.889.280 byte RAM, ClickHouse
25.8.1.5101, Superset 6.0.0 và Spark 3.5.7.

## Kết quả theo issue

| Issue | Đã kiểm chứng | Phần còn lại |
|---|---|---|
| PB-602 | Năm bảng serving hiện hữu với schema, grain, khóa và mẫu nạp đã kiểm. Detail, page-hour, TopN và attention đều không tăng khóa khi nạp lại cùng artifact. Query history/replay vẫn khớp fixture. | Handoff output replay PB-506 đi tiếp qua PB-604. |
| PB-901 | Đồng bộ sơ đồ và data model với các bảng, partition key và đường chạy trong lab. Ghi rõ nguồn fixture của replay và attention. | Cập nhật diagram khi topology replay thật thay đổi. |
| PB-605 | Dựng dashboard history với biểu đồ theo giờ, TopN, page detail và tỷ trọng en/vi từ Wikimedia thật. Dựng dashboard riêng có attention từ fixture DATA. | Burst và dashboard trên một replay run thật cần PB-505/PB-506 và case PB-405. |
| PB-703 | Đã đo 1/2/4 worker trên cùng curated Parquet, 2 warm-up và 5 lần đo mỗi mức. Tất cả executor có task, kết quả giống nhau. | Chạy lại phép đo trên snapshot benchmark cuối PB-109. |
| PB-902 | Dùng `batch-check.ps1 -Run <id>` để lấy module DATA đã commit từ `HEAD`, dựng lại batch sample và publish chart. | Ghép lệnh replay thật khi STREAM bàn giao job. |

## Serving và dashboard

- Detail `curated-platform-001` có **1.946.543 khóa**. Page-hour
  `agg-platform-001` có **1.516.080 khóa**. Hai grain có cùng tổng
  **7.818.116 views**. TopN giữ 40 dòng cho hai project. `en/Main_Page` đứng
  đầu en với **149.269 views** gồm 61.862 desktop và 87.407 mobile.
- Dashboard history dùng range `[2026-09-30T23:00:00Z, 2026-10-01T00:00:00Z)`,
  chart API về cùng kết quả ClickHouse. [Dashboard history](http://127.0.0.1:18088/superset/dashboard/3/).
- Dashboard attention dùng snapshot **synthetic 192 giờ** của DATA. Loader giữ
  176 dòng, trong đó 168 ready, 8 cold-start và 14 dòng được đánh dấu burst.
  Với PyArrow 21, Parquet page-hour được sao sang đường dẫn phẳng trong
  workspace kiểm thử để tránh xung đột cột Hive `metric`. Phần tính điểm giữ
  nguyên entry point DATA. [Dashboard attention](http://127.0.0.1:18088/superset/dashboard/4/).
- [Bằng chứng JSON](history-serving.json) giữ cấu hình bảng, checksum, đối
  chiếu dashboard, nạp lại và hồi quy replay. **71 unit test** đạt.

## Chỉ mục thí nghiệm PB-903

| Issue | Scope | Bằng chứng |
|---|---|---|
| PB-701 | ClickHouse, một giờ Wikimedia, cùng snapshot cho detail và aggregate | [Run manifest và phép đo](pb701-hour.json) |
| PB-702 | Hai layout Parquet, PyArrow local, fixture 192h và Wikimedia 2h | [Bằng chứng DATA](../pb702/evidence.md) |
| PB-703 | Spark Standalone, 1/2/4 worker container, cùng một Docker host | [Cấu hình, app ID, số đo và executor placement](pb703-scale-hour.json) |
| PB-707 | Sweep tốc độ replay | Chờ STREAM bàn giao run và số đo |
| PB-806 | Fault/recovery của replay | Chờ STREAM bàn giao run và số đo |

| Worker | Median | T1/Tn | Correctness |
|---:|---:|---:|---|
| 1 | 2,619 s | 1,00× | 1.946.543 dòng, 7.818.116 views |
| 2 | 1,271 s | 2,06× | 1.946.543 dòng, 7.818.116 views |
| 4 | 1,251 s | 2,09× | 1.946.543 dòng, 7.818.116 views |

Thời gian đo là đọc Parquet và tính count/SUM theo project sau warm-up.
Log gốc ở `data/platform-lab/scale-hour-001/`; JSON bằng chứng giữ SHA-256
log và các dòng cấp executor.

Lệnh nạp, mở dashboard, benchmark và chạy lại nằm trong
[hướng dẫn PLATFORM](../../infra/platform/README.md).
