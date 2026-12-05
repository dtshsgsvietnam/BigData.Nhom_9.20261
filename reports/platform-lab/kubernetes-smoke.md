# Smoke Kubernetes và hướng dẫn chạy

Ngày 05/12/2026. Checkout `feature/platform-and-data`, gốc `a22bd67` với
thay đổi smoke trong working tree. Namespace `wao-code-smoke` trên kind
v1.34.0 dùng Docker Desktop Linux/amd64. Hai Spark worker pod cùng chạy trên
Kubernetes node `wao-platform-worker`, thuộc một máy vật lý. Spark 3.5.7.

## Kết quả

| Kiểm tra | Bằng chứng |
|---|---|
| Deploy | PVC và các dịch vụ lên trong kind. Cấu hình yêu cầu tách Spark worker theo hostname qua server dry-run. |
| DATA batch | `wao-code-smoke-001` là excerpt Wikimedia 12 dòng. SHA-256 raw manifest `950ffbfe2ad57df6855c592fdea48266db1926ee21d3260f3a2c4c07a6dabffc`. Spark ứng dụng `app-20261205142251-0000` dùng hai executor, ghi MinIO rồi xác minh 12 dòng, 13 views. |
| Serving | History `hist-smoke-001` có `en=7`, `vi=6`. Detail, page-hour, Top N giờ và ngày nạp đúng. Bảy truy vấn SQL chạy trên ClickHouse. Tám chart history, gồm daily/weekly và Daily Top N, kiểm dữ liệu qua Superset API đạt. |
| PB-507, PB-604 | Hai lượt replay có `MATCH` với history ở mức hourly và trên cả 12 hàng Top N. Replay load lại trả `ALREADY_PUBLISHED`. Hai chart của dashboard history/replay khớp. |
| PB-802, PB-804, PB-806 | Fault run `replay-k8s-fault-001` dừng ở batch 1 sau khi đã commit batch 0. Cùng query ID khi đọc lại checkpoint. Quan sát commit batch 1 sau **12,75 s** và finalize sau **15,34 s** tính từ lúc tiêm lỗi. Baseline `replay-k8s-baseline-001` và fault cùng 2 dòng, 13 views, 0 cửa sổ thiếu, 0 khóa trùng. Kiểm lại sau drain thấy Kafka và checkpoint cùng `{0:4, 1:2, 2:2, 3:4}`, lag 0. |
| PB-701 | Bài so detail/aggregate chạy trên ClickHouse với 2 warm-up, 5 cặp đo, kết quả khớp. |
| PB-702 | Layout A/B trên PyArrow, 3 query và 42 mẫu gồm warm-up. Validator `PASS`. |
| PB-703 | Wrapper Kubernetes chạy với 1 và 2 worker, một lần đo mỗi cấu hình để kiểm đường chạy. Executor có task. Cả hai cấu hình khớp 12 dòng và 13 views. |
| PB-707 | Monitor và summarizer chạy, ghi được ACK rate và lag. Smoke dùng một factor và phase producer quá ngắn để kết luận ngưỡng backlog. |
| Hồi quy | 73 bài trong `tests` và 11 bài trong `tests/stream` đạt. |

Phép đo phục hồi trên excerpt minh họa cách lấy endpoint, chưa dùng để so
throughput hay kết luận năng lực ở quy mô Wikimedia. Metrics API của kind
lab chưa có, collector đã xác nhận có ghi lỗi lấy mẫu. Cụm nộp bài cần chạy
pilot, thu tài nguyên, chạy sweep nhiều rate và chứng minh placement nếu có
yêu cầu nhiều máy. Historical burst thật và phép đo production dùng snapshot
sau khi chốt phạm vi và capacity.

## Tái lập

Xem [guide Kubernetes](../../docs/run-project.md). Dashboard đang lưu trong
namespace smoke, history ID `1` và history/replay ID `2`. Để mở cục bộ, chạy
`kubectl -n wao-code-smoke port-forward svc/superset 18088:8088` với kubeconfig
của lab.

Log gốc của lượt kiểm ở `data/platform-lab/`. Các file chính gồm
`k8s-code-smoke-batch.log`, `k8s-code-smoke-scale-001/result.json`,
`k8s-benchmark-layout-validation.json`, `k8s-benchmark-raw-agg.json`,
`k8s-replay-k8s-{baseline,fault}-001-summary.json`,
`k8s-replay-k8s-{baseline,fault}-001-topn.json` và `k8s-recovery-parity.json`.
