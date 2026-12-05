# Giao diện serving batch và replay

Platform dùng đầu ra [DATA PB-301](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/pull/146).
Loader batch đã nối với `aggregate-manifest-v1`, trạng thái `FINALIZED`, marker
`_SUCCESS` và dataset `hourly_project_views` phiên bản `pageviews-hourly-v1`.
ClickHouse, DDL và dashboard là phần PLATFORM. DATA quyết định metric và output
batch, STREAM quyết định khi nào window replay finalized.

| Bảng | Grain / khóa logic | Trạng thái |
|---|---|---|
| `wao.history_hourly` | Snapshot/run/branch/hour/project/metric/access | Loader đã triển khai, all-access, finalized |
| `wao.replay_hourly` | Cùng grain với history, bảng riêng | Loader nhận output finalized từ Kafka/Spark replay |
| `wao.history_page_metrics` | Page-hour và Top N giờ/ngày theo snapshot/run/metric/project | Loader PB-301 kiểm version, khóa, tổng và thứ tự Top N, tách partition theo metric |
| `wao.pageview_detail` | Snapshot/run/branch/event_id, giữ source provenance | Loader history từ curated manifest PB-206, schema `pageviews-event-v1` |
| `wao.attention_scores` | Snapshot/run/branch/metric_version/hour/project/page | Loader history từ DATA `attention_summary.json`, `pageviews-attention-v1` và `attention-zscore-v1` |

Các bảng dùng UTC cho window. [DDL ban đầu](sql/001_schema.sql) và các
migration đi kèm được áp dụng theo lệnh loader. Các migration history chỉ
thêm bảng hoặc cột, dùng được với volume ClickHouse hiện có.

## Mapping và khóa phục vụ

- Detail giữ các cột nguồn `source_filename`, `source_sha256`, `source_line_number`
  và identity `event_id`. Loader theo nhánh kiểm version/key trước khi công bố.
  Giữ nguyên raw title, project chuẩn hóa và `access` theo PB-007.
- History/replay hourly cùng nhận `pageviews-hourly-v1`, metric
  `hourly_project_views` và `access=all`. Một row là một UTC hour và project
  trong đúng một snapshot/run. Loader replay hiện nhận
  `aggregate-manifest-v1`, `branch=replay`, `status=FINALIZED` và marker
  `_SUCCESS` với dataset `metric=hourly_project_views/part-00000.parquet`.
  Mọi row mang đúng branch, run và snapshot trong manifest. STREAM cần xác
  nhận mapping này hoặc cung cấp artifact tương thích khi output PB-506 sẵn sàng.
- Attention nhận `z_score` từ DATA vào cột `score`, giữ giá trị NULL khi
  DATA chưa đủ baseline. `baseline_mean` và `baseline_std` đến từ cùng output
  attention. Giữ `baseline_status` và `is_burst` theo DATA. Version metric mới
  cần run ID mới. Dữ liệu episode và trường tính điểm đầy đủ nằm ở artifact DATA.
- Page metrics chuẩn hóa `period` UTC của TopN thành `event_time`. Page-hour
  giữ `pageviews-hourly-page-v1`, TopN giữ `pageviews-topn-v1`, rank được kiểm
  theo `views DESC, page_title ASC`. Dùng page-hour để xem lịch sử một trang,
  dùng hourly project cho tổng en/vi.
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
trên các bảng hourly được dùng. Khi đưa vào môi trường dùng chung, cấp user loader riêng với các
quyền staging và publish cần thiết.

Các truy vấn đặt rõ snapshot, run, branch, access và metric. Dashboard tạo hai
chart riêng cho hai run đã chọn và kiểm count, SUM và views theo project qua
Superset API.

```powershell
python -m serving.load_replay --manifest <replay-dir>/aggregate_manifest.json --env-file data/platform-lab/.env
python -m serving.compare_hourly --snapshot <snapshot> --history-run <history> --replay-run <replay>
python -m dashboard.create_run_dashboard --snapshot <snapshot> --history-run <history> --replay-run <replay>
```

`compare_hourly` yêu cầu cả hai run đã có dữ liệu và trả exit code 1 khi có
khác biệt. Dashboard giữ riêng dữ liệu của mỗi nhánh để so sánh.

## Nạp thêm dữ liệu history

```powershell
python -m serving.load_pageview_detail --manifest <curated-run>/output_manifest.json
python -m serving.load_history_pages --manifest <aggregate-run>/aggregate_manifest.json
python -m serving.load_attention --summary <attention-run>/attention_summary.json
python -m dashboard.create_history_dashboard --snapshot <snapshot> --run-id <aggregate-run-id> --start <UTC-start> --end <UTC-end> --project en --page Main_Page
```

`create_history_dashboard` dùng partition hourly đã nạp bằng `load_history`
và các metric từ `load_history_pages`, gồm Top N ngày khi manifest có dataset
tương ứng. Mỗi dashboard gắn rõ snapshot/run và
khoảng UTC nửa mở. Thêm `--include-attention` khi bảng attention có điểm ready
cho cùng snapshot, run và khoảng giờ. Biểu đồ page detail đọc page-hour nên
có thể tái lập riêng với aggregate manifest.
