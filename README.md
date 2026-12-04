# Wikipedia Attention Observatory

Học phần **Big Data Storage and Processing — Project 5**, Hanoi University of
Science and Technology. Mục tiêu là phân tích sự thay đổi mức chú ý trên
Wikipedia bằng dữ liệu pageview theo giờ, với batch và streaming replay.

## Trạng thái đã kiểm chứng

Kiểm chứng local gần nhất **04/12/2026**. Trạng thái triển khai được xác định
bằng code và bằng chứng chạy; trạng thái Closed trên GitHub được ghi riêng.

| Nội dung | Hiện trạng | Bằng chứng |
|---|---|---|
| Hai nhánh đọc cùng raw snapshot | Đã chạy local với shared contract v1 | [Proof hiện tại](reports/pb007/proof.json) |
| Output/checkpoint riêng, replay tiếp tục, loader nạp lại | Đã kiểm chứng JSON/SQLite | [PB-005 proof](scripts/verify_pb005.py) |
| Layout và service permissions | MinIO lab đã kiểm quyền theo prefix, persistence và publish create-only qua URL ký. Tích hợp publisher PB-106 cần DATA/PLATFORM review | [PB-105](reports/pb105/evidence.md), [lab PLATFORM](reports/platform-lab/evidence.md) |
| Protocol/evidence benchmark và no-fault baseline | Đã chạy workload SQLite nhỏ; không đại diện hiệu năng cluster | [PB-006](reports/pb006/evidence.md) |
| Schema/identity chung | Candidate v1 đã có parser/schema/envelope/output; chờ ký nhận STREAM/PLATFORM | [Contract](docs/data-contract.md) |
| Scope và khảo sát dump | Range UTC v1; đã khảo sát một gzip thật, có excerpt và checksum | [PB-004](reports/pb004/evidence.md), [PB-101](reports/pb101/evidence.md) |
| Spark, Kafka, MinIO, ClickHouse, Superset | Lab Docker Compose đã chạy. Hai Spark worker cùng host đã đọc/ghi MinIO qua S3A. Kafka lab đã kiểm cả host listener và Spark consumer | [Hướng dẫn dựng lab](infra/platform/README.md) |
| Serving history | MinIO → Spark → ClickHouse → Superset khớp 13 views trên mẫu 12 dòng Wikimedia. Run PyArrow riêng đã kiểm 7.818.116 views của một giờ đầy đủ | [Bằng chứng PLATFORM](reports/platform-lab/evidence.md) |
| Serving replay và dashboard hai nhánh | Loader/retry và hai chart tách riêng đã kiểm với fixture PB-007. Run STREAM thật chờ PB-505/PB-506 | [Bằng chứng serving](reports/platform-lab/phase2.md) |
| Benchmark detail/aggregate | PB-701 đã đo lặp trên cùng một giờ Wikimedia tại ClickHouse lab. Lần đo cuối chờ snapshot benchmark PB-109 | [Kết quả đo](reports/platform-lab/pb701-hour.json) |
| Dashboard tổng hợp, replay pipeline và các phép đo còn lại | Dự kiến | [Backlog](PRODUCT_BACKLOG.md) |
| PB-001 / PB-005 | GitHub Closed; không đồng nghĩa toàn bộ pipeline đã chạy | [Issue snapshot](reports/pb003/issues-before.json) |

Proof PB-005 dùng JSON/SQLite. Lab PLATFORM có bằng chứng Spark hai worker và
Kafka broker trên cùng một host. Kafka replay, Spark Structured Streaming và
benchmark cluster nằm trong các issue triển khai tiếp theo.

## Chạy phần đã có

Yêu cầu: Python **3.10 trở lên** và thư viện chuẩn. Môi trường đã chạy là
Python 3.12.11 trên Windows; chưa kiểm chứng các phiên bản/nền tảng khác.
Chạy từ thư mục root của repo, không cần tải package hoặc dump Wikimedia:

```powershell
python -X utf8 scripts/verify_pb005.py --workspace data/pageviews-v1-demo-001
python -X utf8 -m unittest discover -s tests -p "test_*.py" -v
```

`--workspace` phải là đường dẫn **chưa tồn tại**. Đổi hậu tố cho lần chạy mới;
script từ chối ghi đè bằng chứng. Output dữ liệu trong `data/` được Git bỏ qua.

Kết quả mong đợi: `status: PASS`; `pageviews_history` và `pageviews_replay` đều
có **14 bản ghi, tổng 73 views**. Mỗi loader nạp hai lần vẫn giữ nguyên kết quả.
Replay mô phỏng dừng sau hai events rồi tiếp tục từ checkpoint của nhánh mình.

Output nằm trong workspace:

```text
outputs/history/*.json       outputs/replay/*.json
checkpoints/history/        checkpoints/replay/
serving.sqlite              result.json
```

Chi tiết lệnh, giới hạn, kết quả mới và checklist review:
[PB-002 evidence](reports/pb002/evidence.md). Bằng chứng PB-005 ngày 11/11/2026
được giữ tại [reports/pb005/](reports/pb005/evidence.md).
Các bằng chứng cũ dùng contract draft được giữ để truy vết; kết quả v1 nằm trong
[PB-007](reports/pb007/evidence.md), không diễn giải lại fixture cũ bằng quy tắc mới.

Kiểm chứng scope/fixture/contract và excerpt thật, không cần mạng:

```powershell
python -X utf8 scripts/verify_data_contract.py --workspace data/contract-v1-demo-001
python -X utf8 scripts/survey_pageviews.py --validate-excerpt tests/fixtures/wikimedia-observed
```

Kiểm chứng PB-006/PB-105 (mỗi workspace phải mới):

```powershell
python -X utf8 scripts/verify_storage.py --workspace data/layout-v1-demo-001
python -X utf8 scripts/benchmark.py --workspace data/benchmark-v1-demo-001
python -X utf8 scripts/benchmark.py --validate data/benchmark-v1-demo-001
```

[Protocol](docs/benchmark-protocol.md) quy định workload, warm-up/lặp, endpoints,
machine/run manifest và baseline không lỗi. [Layout](docs/storage-layout.md)
quy định bucket/prefix, raw bất biến và quyền riêng từng service. Output local
không xác nhận quyền IAM hay throughput của cluster.

## Dữ liệu và schema hiện dùng

Nguồn là Wikimedia hourly pageview dumps. [Scope v1](docs/data-scope.md) chọn
history `[2026-09-24T00:00:00Z,2026-10-01T00:00:00Z)` và analysis
`[2026-10-01T00:00:00Z,2026-10-08T00:00:00Z)`: 336 giờ mục tiêu, chưa tải đủ.
Chỉ nhận `en`, `en.m`, `vi`, `vi.m`, tách raw project và access. Attention cần
168 giờ history đã xác nhận hoàn chỉnh; thiếu giờ là unknown, chưa đủ thì score null.

Fixture biên hiện tại gồm hai file raw **tổng hợp** cho hai giờ UTC, 27 dòng,
định dạng `project page_title views content_size`. Manifest chứa `snapshot_id`,
tên file, interval và SHA-256: [fixture](tests/fixtures/pageviews-v1/manifest.json).
Có 14 records hợp lệ, 9 rejected, 4 excluded; SUM(views)=73. Bản riêng
[excerpt dump thật](tests/fixtures/wikimedia-observed/provenance.json) có 12 dòng,
SUM(views)=13, giữ line number và source checksum gốc. File gzip đầy đủ 35 MB
được khảo sát và giữ trong `data/`, không commit.

Nguồn mô tả schema đang dùng là [shared contract v1](docs/data-contract.md),
khớp [config](config/architecture.json) và [proof](scripts/verify_pb005.py):

| Trường | Ý nghĩa trong proof |
|---|---|
| `schema_version` | `pageviews-event-v1`; candidate chờ STREAM/PLATFORM ký nhận |
| `snapshot_id`, `run_id` | Bộ raw cố định và lần chạy hiện tại |
| `event_id` | Hash của source filename/checksum/physical line; không phụ thuộc snapshot/run/branch |
| `event_time`, `event_end_time` | UTC `[filename_time-1h,filename_time)`; qua nửa đêm có thể thuộc ngày trước |
| `project`, `raw_project`, `access` | Project `en`/`vi`, giữ raw code và phân biệt desktop/mobile-web |
| `page_title` | Giữ nguyên token raw UTF-8 |
| `views`, `content_size` | Số nguyên từ fixture |
| `branch` | `history` hoặc `replay` |
| `source` | Filename, SHA-256 byte nguồn, physical line number |

Proof không có trường `timestamp` riêng. Các cột partition như `year/month/day/hour`
thuộc thiết kế storage tiếp theo, chưa phải output hiện tại. Quy tắc parser
production bổ sung ở PB-103 dùng chung parser. Envelope là `pageviews-envelope-v1`,
hourly project aggregate là `pageviews-hourly-v1`; xem [JSON Schema](config/schemas/pageviews-v1.schema.json).

## Kiến trúc đã thiết kế, triển khai phân tán dự kiến

```text
Wikimedia → Downloader → MinIO raw snapshot + manifest + checksums
                                  │
                  ┌───────────────┴─────────────────┐
                  ↓                                 ↓
             Spark Batch                    Replay producer → Kafka
                  │                                 ↓
                  │                      Spark Structured Streaming
                  ↓                                 ↓
          History output                      Replay output
          Batch progress                  Streaming checkpoint
                  ↓                                 ↓
          History loader                      Replay loader
                  ↓                                 ↓
    ClickHouse pageviews_history       ClickHouse pageviews_replay
                  └───────────────┬─────────────────┘
                                  ↓
                     Compare selected runs / Superset
```

Một snapshot dùng chung, output/checkpoint và bảng serving tách riêng.
Parquet là baseline lưu trữ dự kiến; Iceberg là mở rộng sau. Bản local mô phỏng
các ranh giới bằng file JSON/SQLite. Namespace S3 trong config là địa chỉ logic,
không xác nhận bucket hay cluster đã tồn tại.

Quyết định, ownership và điều kiện tích hợp nằm trong
[docs/architecture.md](docs/architecture.md). Chọn rõ nhánh/run khi truy vấn;
không cộng kết quả history và replay của cùng dữ liệu.

## Ba role và cách quản lý công việc

| Role | Trách nhiệm theo backlog mới |
|---|---|
| PLATFORM | Hạ tầng, storage layout, serving/loader, Superset, benchmark nền tảng, tài liệu và board |
| DATA | Khảo sát dữ liệu, downloader, parser/schema, curated/batch, attention và chất lượng dữ liệu |
| STREAM | Replay producer, Kafka envelope, streaming/window/checkpoint, so khớp và fault recovery |

Role không thay thế assignee. [config/owners.json](config/owners.json) ghi owner
mặc định: PLATFORM là `dtshsgsvietnam`; DATA/STREAM còn chờ xác nhận username.
Assignee đã có được giữ nguyên khi đồng bộ. Tất cả thành viên cùng review,
tích hợp, thí nghiệm và trình bày.

- [Backlog hiện tại theo GitHub](PRODUCT_BACKLOG.md).
- [Workflow, owner và cách đồng bộ PB-003](docs/workflow.md).
- [Snapshot và phần còn thiếu của PB-003](reports/pb003/evidence.md).

Kiểm tra offline và tạo báo cáo xem trước, không thay đổi GitHub:

```powershell
python -X utf8 scripts/sync_backlog.py --snapshot reports/pb003/issues-before.json --out data/pb003-preview-001
```

Đọc live cần GitHub CLI đã đăng nhập, quyền repo và quyền đọc Projects.
Đồng bộ chỉ điền giá trị thiếu; giữ nguyên trạng thái và assignee hiện có.
Không chạy lại script import cũ để tạo thêm issue từ backlog A/B/C.

## Cấu trúc repository hiện tại

```text
config/          architecture.json, owners.json, benchmark.json, storage-layout.json
docs/            architecture, workflow, benchmark protocol, evidence format, storage layout
scripts/         verify_pb005.py, sync_backlog.py, verify_storage.py, benchmark.py
tests/           fixture và kiểm thử
reports/         bằng chứng PB-002/PB-003/PB-005
data/            output local, không commit
infra/           lab PLATFORM Docker Compose và lệnh kiểm chứng
ingestion/       khung downloader/replay producer
processing/      contracts.py: parser, event/envelope/output validation; jobs chưa triển khai
storage/         layout.py: render path/policy và local access model; Parquet chưa triển khai
serving/         DDL ClickHouse, loader history và thử retry
dashboard/       chart Superset cho một history run
experiments/     protocol.py: manifest/statistics validator; cluster experiments chưa chạy
```

Reference loader SQLite PB-005 nằm trong `scripts/verify_pb005.py`. Loader
ClickHouse nhận PB-301 hourly Parquet theo [giao diện serving](serving/README.md).

## Phân tích và roadmap dự kiến

Câu hỏi nghiên cứu: xử lý pageview quy mô lớn để phát hiện thay đổi nhanh,
burst ngắn hạn, chú ý kéo dài và mẫu lặp lại theo thời gian như thế nào?
Phân tích dự kiến gồm top pages, traffic giờ/ngày/tuần, long-tail, so ngôn ngữ,
historical baseline và burst duration. Attention score sẽ được DATA kiểm chứng;
chưa có metric production hoặc kết quả phân tích trong repo.

| Giai đoạn dự kiến | Mục tiêu |
|---|---|
| W1–W2 | Scope, fixture thực tế, contract, architecture, board và protocol benchmark |
| W3–W5 | Runtime phân tán, raw ingestion, curated Parquet và storage layouts |
| W6–W7 | Batch analytics và attention metrics |
| W8–W9 | Replay/streaming, checkpoint, serving, dashboard history/replay |
| W10–W11 | Raw vs aggregate, partitioning, 1/2/4 workers, replay-rate và fault recovery |
| W12 | Tái lập, report, demo và presentation 15–20 phút |

MVP dự kiến: raw snapshot → batch → Parquet → ClickHouse → Superset, sau đó
tích hợp replay trên cùng snapshot. Mỗi thí nghiệm cần dataset/run/config/machine,
lệnh, log và bảng kết quả. Các timing SQLite trong PB-006 chỉ kiểm chứng protocol;
chưa có số liệu benchmark phân tán để báo cáo.
Stretch goals gồm Recent Changes, multilingual correlation, ClickHouse vs Druid,
late-data/watermark mở rộng, monitoring đầy đủ và burst alerts.

## Điều kiện hoàn tất và review

Một issue chỉ được nghiệm thu khi có kết quả đúng phạm vi, bằng chứng chạy lại
và review của thành viên khác. Với PB-002, DATA kiểm tra schema/fixture và STREAM
kiểm tra event time/replay/checkpoint; xem [checklist](reports/pb002/evidence.md).
Không tự ký nhận review hoặc đánh dấu hoàn thành dịch vụ chỉ vì đã có thư mục.
Trạng thái Open/Closed trên GitHub và Project Status được quản lý riêng.
