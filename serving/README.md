# Giao diện serving batch và replay

Platform dùng đầu ra [DATA PB-301](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/pull/146).
Loader batch đã nối với `aggregate-manifest-v1`, trạng thái `FINALIZED`, marker
`_SUCCESS` và dataset `hourly_project_views` phiên bản `pageviews-hourly-v1`.
ClickHouse, DDL và dashboard là phần PLATFORM. DATA quyết định metric và output
batch, STREAM quyết định khi nào window replay finalized.

| Bảng | Grain / khóa logic | Trạng thái |
|---|---|---|
| `wao.history_hourly` | Snapshot/run/branch/hour/project/metric/access | Loader đã triển khai, all-access, finalized |
| `wao.replay_hourly` | Cùng shape với history, bảng riêng | DDL đã có, tích hợp PB-604 sau PB-505/PB-506 |
| `wao.pageview_detail` | Snapshot/run/branch/event_id, giữ source provenance | DDL dự thảo để review, chưa có loader detail |
| `wao.attention_scores` | Snapshot/run/branch/metric_version/hour/project/page | Projection dự thảo, mapping từ DATA PB-402/PB-405 cần review |

Các bảng dùng UTC cho window. DDL trong [001_schema.sql](sql/001_schema.sql).
Scope loader hiện là hourly project. Daily/page/topN và các biến thể attention
được bàn giao bởi DATA, cần chốt mapping trước khi nạp cho dashboard PB-605.

## Tái lập một lần nạp

Loader kiểm marker/schema/branch, path, size/SHA-256 và expected count/SUM từ
manifest. Dữ liệu vào bảng staging riêng. Trước khi public, kiểm số khóa distinct,
snapshot/run, version, UTC hour và trạng thái finalized. `REPLACE PARTITION`
công bố nguyên partition (snapshot_id, run_id). Nạp lại cùng artifact trả
`ALREADY_PUBLISHED`. Artifact khác dùng run mới. Khi thử lỗi sau staging trước
publish, bảng đích giữ nguyên. ClickHouse hỗ trợ thay partition atomically khi
hai bảng có cấu trúc tương thích. [Tài liệu ClickHouse](https://clickhouse.com/docs/reference/statements/alter/partition#replace-partition)

Điều phối một writer trên mỗi snapshot/run. Nếu mất kết nối lúc publish, chạy
lại bằng manifest cũ để đối chiếu trạng thái. Nếu tiến trình bị kill trước khi
dọn staging, bảng staging có thể còn lại và cần người vận hành kiểm tra.
ClickHouse user quản trị của lab thực hiện load. Superset dùng user chỉ có SELECT
trên history. Khi đưa vào môi trường dùng chung, cấp user loader riêng với các
quyền staging và publish cần thiết.

Các truy vấn đặt rõ snapshot, run, branch, access và metric. History/replay là
hai nguồn đối chiếu riêng. Biểu đồ smoke chỉ đọc một history run, sau khi
kiểm đối chiếu được count và SUM qua Superset API.
