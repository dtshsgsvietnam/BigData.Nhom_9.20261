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
| `wao.pageview_detail` | Snapshot/run/branch/event_id, giữ source provenance | DDL cho `pageviews-event-v1`. Loader detail thuộc các bước serving tiếp theo |
| `wao.attention_scores` | Snapshot/run/branch/metric_version/hour/project/page | Projection cho `pageviews-attention-v1` và `attention-zscore-v1`, chờ DATA xác nhận |

Các bảng dùng UTC cho window. DDL trong [001_schema.sql](sql/001_schema.sql).
Scope loader hiện là hourly project. Daily/page/topN và các biến thể attention
được bàn giao bởi DATA, cần chốt mapping trước khi nạp cho dashboard PB-605.

## Mapping và khóa phục vụ

- Detail giữ các cột nguồn `source_filename`, `source_sha256`, `source_line_number`
  và identity `event_id`. Loader theo nhánh kiểm version/key trước khi công bố.
  Giữ nguyên raw title, project chuẩn hóa và `access` theo PB-007.
- History/replay hourly cùng nhận `pageviews-hourly-v1`, metric
  `hourly_project_views` và `access=all`. Một row là một UTC hour và project
  trong đúng một snapshot/run. Metadata dự kiến cho replay phải được STREAM
  xác nhận tại PB-506 trước khi tích hợp PB-604.
- Attention nhận `z_score` từ DATA vào cột `score`, giữ giá trị NULL khi
  DATA chưa đủ baseline. `baseline_mean` và `baseline_std` đến từ cùng output
  attention. Bảng này chỉ phục vụ điểm theo page/hour. Dữ liệu episode và
  trường tính điểm đầy đủ nằm ở artifact DATA.
- `ORDER BY` định nghĩa cách lưu trữ. Loader kiểm khóa logic và count/SUM,
  cùng version và branch trước khi công bố dữ liệu.
- [Query đối chiếu](sql/compare_hourly.sql) nhận một snapshot và hai run ID cụ thể,
  trả về cả key thiếu ở một nhánh, key trùng và khác biệt views/record count.
  Xác nhận trước rằng hai run đã được công bố và có dữ liệu. Hai run đều trống
  cũng sẽ tạo kết quả truy vấn rỗng.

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
