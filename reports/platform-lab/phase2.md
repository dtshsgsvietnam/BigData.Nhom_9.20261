# Kiểm chứng PLATFORM sau khi DATA merge

Ngày 04/12/2026, lab một Docker host dùng ClickHouse 25.8.1.5101 và Superset
6.0.0. Code DATA đến từ PR #146 đã merge vào `feature/dev` tại `2fa9283`.
Xem [lệnh dựng lại](../../infra/platform/README.md).

Lượt sau mở rộng history serving, thêm dashboard TopN/attention và phép đo
Spark 1/2/4 worker. Xem [kết quả history serving](history-serving.md).

| Issue | Đã kiểm chứng | Điều kiện nghiệm thu tiếp theo |
|---|---|---|
| PB-202 | Publish manifest DATA với một giờ Wikimedia đầy đủ. Hai role tải cùng manifest, cùng SHA-256 và đọc lại sau thu hồi quyền ký. Chạy lại đối chiếu object đã tồn tại. | Review quy trình cấp quyền và bàn giao giữa DATA/PLATFORM/STREAM. |
| PB-602, PB-604 | Nạp fixture vào bảng riêng, thử lỗi giữa staging và publish, retry khỏi 0 dòng, thử run thứ hai và nạp lại sau restart ClickHouse. | Chốt mapping với output finalized và kiểm cùng evidence checkpoint/restart của PB-505/PB-506. |
| PB-605 | Dashboard có hai time series tách history/replay theo snapshot và từng run. Cả hai chart được Superset truy vấn và đối chiếu theo project. | Bổ sung overview, TopN, page detail, attention và burst replay từ artifact thật. |
| PB-701 | Hai truy vấn trả cùng hourly project rows trên một giờ Wikimedia. Có nhiều phép đo, median, số dòng/byte đọc và thời gian precompute riêng. | Chạy lại trên snapshot benchmark cuối PB-109 và review kết quả. |
| PB-901, PB-902 | Cập nhật sơ đồ, contract và lệnh publish/load/compare/dashboard/benchmark theo những gì chạy được. | Có run STREAM thật và nhờ thành viên khác dựng lại. |

## Chỉ mục bằng chứng

| Bằng chứng | Scope và định danh |
|---|---|
| [MinIO, loader và dashboard](phase2.json) | Raw `platform-data-sample-v1`; serving fixture `pageviews-contract-fixture-v1`, history `platform-replay-check-001`, replay `platform-replay-check-001-second`. |
| [PB-701](pb701-hour.json) | ClickHouse detail `curated-platform-001` và aggregate `agg-platform-001` từ cùng snapshot. UTC `[2026-09-30 23:00, 2026-10-01 00:00)`. |
| [DATA PB-702](../pb702/evidence.md) | Hai phép so layout chạy bằng PyArrow. DATA giữ nguồn đo và checksum. |
| [Lab PLATFORM đợt 1](integration.json) | Kết nối Kafka, Spark, raw scope, ClickHouse history, Superset batch. |

PB-701 cho median **91,12 ms** trên detail và **14,59 ms** trên aggregate
với 2 vòng warm-up và 5 cặp đo luân phiên. ClickHouse báo đọc
**1.946.543 dòng** so với **2 dòng**. Hai truy vấn khớp **7.818.116 views**.
Run DATA tạo aggregate mất **13,99 giây** trước khi serving. Đây là phép đo
tại thời điểm chạy trên một giờ dữ liệu, còn ma trận PB-703, kết quả STREAM
PB-707/PB-806 và bảng tập hợp cuối PB-903 cần các artifact tương ứng.
