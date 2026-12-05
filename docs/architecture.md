# Kiến trúc và mô hình dữ liệu Wikimedia Attention Observatory

PB-005 định nghĩa ranh giới history/replay. PB-901 đối chiếu ranh giới đó với
các bảng, job và dashboard đã chạy trong lab.

Lab PLATFORM hiện chạy một host Docker Linux. Compose chạy Spark Standalone
với một master và hai worker, MinIO, Kafka KRaft một broker, ClickHouse và
Superset. kind chạy riêng để kiểm scheduling và PVC. Nhánh history đã chạy
từ raw manifest trên MinIO tới Superset, có bảng theo giờ, TopN, page detail
và ngôn ngữ. Replay loader đã chạy với fixture PB-007. Bảng và dashboard
attention đã chạy với fixture DATA 192 giờ. Lần kiểm Kafka replay thật chờ
producer/consumer và output finalized PB-506.
Xem [topology và lệnh](../infra/platform/README.md) và
[bằng chứng](../reports/platform-lab/evidence.md).

## 1. Quyết định kiến trúc

Một downloader lưu nguyên byte các dump vào một raw snapshot bất biến. Batch
và replay cùng đọc danh sách file trong manifest của snapshot đó. Replay không
tải lại dữ liệu từ Wikimedia. Output hai nhánh không ghi chung đường dẫn/bảng.

```mermaid
flowchart TD
    W[Wikimedia dumps] --> D[Downloader]
    D --> R[Raw snapshot + manifest + SHA-256 / MinIO]
    R --> B[Spark Batch / history]
    R --> P[Replay producer]
    P --> K[Kafka / topic theo replay run]
    K --> S[Spark Structured Streaming / replay]
    B --> H[Parquet output / history]
    B --> BC[Batch progress / history]
    S --> O[Parquet output / replay]
    S --> SC[Streaming checkpoint / replay]
    H --> LH[Loader history]
    O --> LR[Loader replay]
    LH --> TH[ClickHouse / wao.history_hourly]
    LR --> TR[ClickHouse / wao.replay_hourly]
    TH --> Q[Đối chiếu theo snapshot, run và event time]
    TR --> Q
    Q --> V[Superset]
```

Parquet là baseline v1; Iceberg là mở rộng sau. Bản local dùng JSON/SQLite để
kiểm chứng ranh giới, không thay thế triển khai Spark/Kafka/MinIO/ClickHouse.

### Đường chạy đã kiểm chứng trên Compose

```mermaid
flowchart LR
    R[MinIO raw manifest + SHA-256] --> F[History fetch + kiểm checksum]
    F --> SD[Spark driver / DATA PB-301]
    SD --> W[Hai Spark worker]
    W --> A[Curated Parquet trên scratch của run]
    A --> D[wao.pageview_detail]
    A --> AG[DATA aggregate manifest + _SUCCESS]
    AG --> L[History loaders / staging và publish]
    L --> CH[wao.history_hourly và wao.history_page_metrics]
    CH --> S[Superset / history run và UTC range]
    AT[DATA attention fixture + summary] --> CTS[wao.attention_scores]
    CTS --> ATS[Superset / attention fixture]
    BF[PB-007 finalized replay fixture] --> RR[wao.replay_hourly]
    RR --> RS[Superset / hai biểu đồ history-replay riêng]
    R --> RP[Tài khoản replay đọc cùng manifest]
    KP[Kafka producer probe] --> K[Kafka topic lab]
    K --> KS[Spark Structured Streaming probe]
    K --> KH[Consumer trên host Windows]
```

DATA checkout được mount chỉ đọc. Spark đọc input từ bản tải đã xác thực của
cùng raw manifest. Probe S3A chạy riêng để kiểm Spark truy cập MinIO và ghi
Parquet dưới prefix được cấp. Probe Kafka kiểm kết nối và offset. Pipeline
STREAM và lần nạp artifact replay thật vào serving chờ PB-503/PB-506.

## 2. Định danh và vị trí lưu

Nguồn cấu hình: [`config/architecture.json`](../config/architecture.json).
PB-105 bổ sung curated/evidence và service permissions trong
[`storage-layout.json`](../config/storage-layout.json), được validator đối chiếu
với các URI bên dưới; xem [storage-layout.md](storage-layout.md).

| Thành phần | Địa chỉ logic |
|---|---|
| Raw, dùng chung | `s3://wao/raw/snapshots/{snapshot_id}/` |
| Manifest | `<raw>/manifest.json` |
| History output | `s3://wao/outputs/history/{snapshot_id}/{run_id}/` |
| Replay output | `s3://wao/outputs/replay/{snapshot_id}/{run_id}/` |
| Batch progress | `s3://wao/checkpoints/history/{snapshot_id}/{run_id}/` |
| Streaming checkpoint | `s3://wao/checkpoints/replay/{snapshot_id}/{run_id}/` |
| Kafka topic dự kiến | `pageviews.replay.{run_id}` |
| Serving ClickHouse | `wao.history_hourly`, `wao.replay_hourly`, `wao.history_page_metrics`, `wao.pageview_detail`, `wao.attention_scores` |

- Manifest phải liệt kê tên file, checksum SHA-256 và giờ dữ liệu UTC; chỉ công bố
  snapshot sau khi đủ file và kiểm tra checksum. Không sửa file của snapshot đã
  công bố. Sửa dataset tạo snapshot mới; từ chối xử lý nếu checksum sai.
- `snapshot_id` nhận diện bộ raw cố định. `run_id` nhận diện một lần chạy của một
  nhánh; lần chạy độc lập dùng ID mới. Resume dùng lại ID cũ và đúng cấu hình.
- So sánh hai nhánh bằng cặp history run/replay run được chọn rõ ràng và cùng
  snapshot/contract; không yêu cầu hai nhánh có cùng `run_id`.
- Streaming checkpoint thuộc đúng query/run/schema/config; không tái sử dụng
  khi đổi query, schema, topic hoặc snapshot. Không xóa checkpoint để mô phỏng
  resume. Batch progress là sổ tiến độ riêng, không phải Spark streaming state.
- Giữ `event_time` gốc khi replay. Thời gian phát/nhận chỉ phục vụ latency;
  không thay thế giờ dữ liệu trong cửa sổ phân tích.

## 3. Ranh giới thư mục và trách nhiệm

| Thư mục | Trách nhiệm | Vai trò |
|---|---|---|
| `infra/` | Triển khai, bucket, Kafka, Spark, ClickHouse, quyền truy cập | PLATFORM |
| `config/` | Namespace và cấu hình chạy; không chứa secret | PLATFORM, DATA, STREAM |
| `ingestion/` | Downloader, publish manifest, replay producer đọc snapshot | DATA, STREAM |
| `processing/` | Batch và streaming; dùng parser/schema chung do PB-007 cung cấp | DATA, STREAM |
| `storage/` | Quy ước layout, partition và metadata lưu trữ | DATA, PLATFORM |
| `serving/` | Loader history/replay, DDL và truy vấn đối chiếu | PLATFORM, DATA/STREAM review contract |
| `dashboard/` | Dashboard chọn rõ history/replay và run | PLATFORM |
| `tests/fixtures/` | Fixture nhỏ, tổng hợp, được commit để tái lập | DATA |
| `scripts/` | Lệnh kiểm chứng và vận hành | PLATFORM |
| `reports/` | Bằng chứng chạy, kết quả và review | Nhóm |
| `docs/` | Kiến trúc, contract và hướng dẫn | Nhóm |

`storage/layout.py` và `experiments/protocol.py` hiện có reference/validator
local. Protocol và evidence format được mô tả trong
[benchmark-protocol.md](benchmark-protocol.md) và [evidence-format.md](evidence-format.md).
Job batch do DATA quản lý và được tích hợp theo giao diện PB-301. Loader nhận
đầu ra đã hoàn tất và giữ riêng history, replay, page metrics, event detail
và attention. Các probe Kafka CLI và Spark consumer xác minh listener.
Kafka replay của dự án đi qua interface PB-503/PB-506 khi có artifact STREAM.

## 4. Contract và phụ thuộc PB-007

PB-007 do DATA sở hữu và STREAM/PLATFORM ký nhận: schema/envelope version,
`event_id`, `run_id`, quy tắc time/project/title, output contract và fixture.
PB-005 tham chiếu và bố trí contract vào pipeline, không tự ký nhận PB-007.

Active config đã chuyển sang candidate **`pageviews-event-v1`**, chưa có review
STREAM/PLATFORM. Shared parser và contract: [data-contract.md](data-contract.md).

| Trường | Quy ước v1 hiện dùng |
|---|---|
| `schema_version` | `pageviews-event-v1` |
| `event_id` | SHA-256 compact JSON `[source filename, source SHA-256, physical line number]` |
| `snapshot_id`, `run_id` | Snapshot nguồn và lần chạy hiện tại |
| `event_time`, `event_end_time` | UTC `[filename end-1h,filename end)`; manifest phải khớp |
| `project`, `raw_project`, `access` | Canonical `en`/`vi`, giữ raw code, desktop/mobile-web |
| `page_title` | Giữ nguyên token raw UTF-8, không URL-decode hoặc đổi dấu gạch dưới |
| `views`, `content_size` | Số nguyên từ fixture |
| `branch` | `history` hoặc `replay` |

Identity v1 ổn định giữa các snapshot/run/nhánh khi giữ exact source file.
Repack/sửa source tạo ID mới. Envelope `pageviews-envelope-v1` giữ run/snapshot/
branch và producer-send time riêng; output aggregate `pageviews-hourly-v1`
chốt grain hourly project all-access. Bằng chứng draft cũ giữ nguyên, không
tái sử dụng checkpoint/SQLite workspace cũ khi chuyển version.

## 5. Loader và bảng history/replay

Mỗi loader kiểm snapshot/run, schema, SHA-256 và khóa logic trước khi công bố
một partition qua `REPLACE PARTITION`. History và replay ở hai bảng vật lý
riêng. History page-hour và TopN ở hai partition metric. Event detail khóa
theo snapshot/run/branch/event_id. Attention giữ khóa theo snapshot/run/branch,
metric version, giờ, project và title. Xem [mapping và lệnh nạp](../serving/README.md).

Dashboard history chọn rõ một run và UTC range, đọc TopN hoặc page-hour đúng
grain. Biểu đồ tổng hợp en/vi đọc hourly project all-access. Hai run replay và
history được đặt cạnh nhau để đối chiếu cửa sổ, tổng views và số bản ghi.

Đối chiếu history/replay phải kiểm tra tập khóa, số record, tổng views và giá trị
theo event/window trên cùng snapshot và contract. Dashboard chọn một nhánh/run,
không UNION rồi SUM hai bản sao của cùng dữ liệu.

## 6. Bằng chứng và điều kiện hoàn tất

Lệnh chạy, kết quả và checklist review nằm trong
[`reports/pb005/evidence.md`](../reports/pb005/evidence.md).
Kết quả shared contract v1 mới: [PB-007 proof](../reports/pb007/proof.json).
Proof local kiểm tra: raw checksum, namespace tách biệt, output bằng nhau,
replay dừng/tiếp tục không mất hoặc trùng bản ghi, checkpoint history không bị
đổi, identity ổn định qua run và nạp lại hai bảng không tăng số dòng/tổng views.

Acceptance criteria cần PB-007 đã được DATA/STREAM/PLATFORM thống nhất và một
thành viên khác review PR. GitHub issue đã Closed, nhưng bằng chứng ký nhận/review
chưa được đính kèm trong repo; log local không thay thế chữ ký hoặc review đó.
