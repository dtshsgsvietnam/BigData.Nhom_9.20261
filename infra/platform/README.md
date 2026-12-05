# Lab PLATFORM chạy trên Docker Compose

Lab `wao-platform` chạy một máy Linux container, dùng hai Spark Standalone
worker riêng, MinIO, ClickHouse, Superset và Kafka KRaft một broker. Đây là
môi trường tích hợp cho PB-201/202/203/501/601. Cụm Kubernetes kind cùng host
dùng để kiểm node scheduling và volume. Các dịch vụ tích hợp chạy trong Compose.

Nếu cần hai Docker host, xem [demo Spark và Kafka trên hai máy](../../docs/demo-multi-host.md).

## Tài nguyên và endpoint

Docker Linux/amd64, Docker Compose v2 trở lên, Python 3.10+ và PowerShell.
Compose giới hạn RAM từng service. Máy lab đã thử cấp 22 CPU logic và khoảng
15,4 GiB RAM cho Docker. Nếu cả Kafka cùng chạy, tổng giới hạn các container
chính khoảng 10,4 GiB, chưa gồm driver và phần còn lại của hệ thống. Dành thêm
dung lượng cho image và volume. Batch trên sample nhỏ trước khi chốt dung lượng
cùng DATA theo PB-108.

| Dịch vụ | Trong mạng lab | Từ host |
|---|---|---|
| MinIO API / console | `http://minio:9000` | `127.0.0.1:19000` / `127.0.0.1:19001` |
| Spark Standalone | `spark://spark-master:7077` | Master UI `127.0.0.1:18080` |
| Kafka | `kafka:29092` | `127.0.0.1:19092` |
| ClickHouse HTTP | `http://clickhouse:8123` | `127.0.0.1:18123` |
| Superset | `http://superset:8088` | `http://127.0.0.1:18088` |

MinIO, Kafka, ClickHouse và metadata Superset dùng named volumes. Superset
dùng SQLite metadata cho lab một máy. Endpoint host chỉ bind loopback. Đồng đội
chạy bản lab riêng hoặc tích hợp qua mạng lab được cấp quyền.

## Dựng lab từ repo root

```powershell
python -X utf8 infra/platform/setup.py scope-001 --snapshot platform-smoke-001 --run-id run-001
./infra/platform/lab.ps1 -Action up -Scope scope-001
./infra/platform/lab.ps1 -Action status -Scope scope-001
python -m pip install --target data/platform-lab/python -r infra/platform/requirements.txt
```

Setup sinh secret ngẫu nhiên trong `data/platform-lab/.env` và thông tin từng
scope dưới `data/platform-lab/<scope>/`. Lần sau dùng lại root env để truy cập
volume đã tạo. Dùng scope và run mới khi cần namespace kiểm thử mới. Mỗi Spark
worker chỉ nhận credential của history-processor trong scope đang thử. MinIO
và client mc được build từ bản phát hành chính thức đã ghim SHA-256.

## Quyền truy cập và smoke MinIO/Spark

```powershell
$env:WAO_SPARK_ENV_FILE = '../../data/platform-lab/scope-001/.env.spark'
$lab = @('compose', '--env-file', 'data/platform-lab/.env', '-f', 'infra/platform/compose.yaml')
docker @lab run --rm -T minio-admin grant scope-001 history-processor
docker @lab run --rm -T minio-admin grant scope-001 replay-producer
$env:PYTHONPATH = 'data/platform-lab/python'
python -X utf8 infra/platform/minio/smoke.py data/platform-lab/scope-001 --phase initial --lab-admin-seed data/platform-lab/.env
docker @lab restart minio
curl.exe -fsS http://127.0.0.1:19000/minio/health/ready
python -X utf8 infra/platform/minio/smoke.py data/platform-lab/scope-001 --phase after-restart --lab-admin-seed data/platform-lab/.env
./infra/platform/lab.ps1 -Action spark-smoke -Scope scope-001 -Probe 001
```

Chờ health ready sau restart trước khi kiểm lại. Probe ghi một object raw
synthetic và một object checkpoint. Spark submit từ container client, đo tên
worker và app ID, đọc qua S3A rồi ghi/đọc Parquet scratch dưới checkpoint scope.
Dùng probe suffix mới khi chạy lại Spark. Scratch này phục vụ kiểm thử quyền
và Hadoop commit. Output định danh theo DATA/STREAM vẫn theo [PB-105](../../docs/storage-layout.md).

**Giới hạn của MinIO đã thử.** Bản community 2025-09-07 hỗ trợ header
`If-None-Match: *` và trả 412 khi ghi trùng, nhưng từ chối condition key
`s3:if-none-match` khi cài policy raw-publisher. Lệnh grant giữ nguyên policy
PB-105 và dừng khi server từ chối. Chế độ probe dùng admin local chỉ để seed dữ
liệu kiểm tra. Grant theo scope áp dụng được cho processor, replay producer
và các loader theo bundle, với quyền cụ thể ghi trong policy.

Trong lab, PLATFORM dùng `raw-url-issuer` giới hạn theo snapshot để ký PUT
từng object với `If-None-Match: *`, SHA-256 và TTL 120 giây. Script kiểm từng
file, tải raw trước, công bố manifest cuối rồi thu hồi issuer. Tài khoản
issuer có thể gọi PUT trực tiếp trong scope và chỉ dành cho người vận hành
lab. Chia sẻ credential của issuer hoặc URL trong log sẽ mở rộng quyền ngoài
giao diện upload dự kiến. Luồng PB-106 dùng chung cần DATA/PLATFORM duyệt cách
bàn giao hoặc chọn backend hỗ trợ enforcement ở policy.

Để người vận hành publish **manifest do DATA PB-106 tạo**, dùng lệnh dưới đây.
Thư mục chứa manifest cần có các file raw đúng tên và checksum. Dùng lại cùng
scope/snapshot/run khi retry. Bắt đầu từ lab MinIO đã dựng và đã cài
`infra/platform/requirements.txt`.

```powershell
./infra/platform/publish-data-snapshot.ps1 -Manifest <raw-dir>/manifest.json -Scope scope-data-001 -RunId data-run-001
$env:PYTHONPATH = 'data/platform-lab/python'
python -X utf8 infra/platform/minio/raw_handoff.py data/platform-lab/scope-data-001 fetch data/platform-lab/data-reader-check
python -X utf8 infra/platform/minio/raw_handoff.py data/platform-lab/scope-data-001 fetch data/platform-lab/replay-reader-check --role REPLAY
```

Scope tạo riêng quyền history-processor, replay-producer và replay-processor.
Chia quyền theo từng role. Giữ file thông tin tài khoản tổng hợp trong máy lab
của người vận hành. Script thu hồi issuer khi publish kết thúc. Dùng path tải
về mới cho từng lượt kiểm checksum.

## Kafka lab

```powershell
./infra/platform/lab.ps1 -Action kafka-up
./infra/platform/lab.ps1 -Action kafka-smoke -Probe 001
$env:PYTHONPATH = 'data/platform-lab/python'
python -X utf8 infra/platform/kafka_external_smoke.py wao-platform-smoke-001
./infra/platform/lab.ps1 -Action kafka-spark-smoke -Probe 001
```

Smoke tạo topic `wao-platform-smoke-<Probe>` với một partition và retention
một giờ. Dùng probe suffix mới khi chạy lại hoặc thêm `-ResetTopic` vào lệnh
`kafka-smoke` để xóa và tạo lại đúng topic kiểm thử đó. Spark probe cần Maven
Central để tải connector Kafka cùng phiên bản với Spark. Topic, partitions,
retention và producer/consumer ứng dụng do STREAM chốt theo PB-503.

## Kubernetes lab

```powershell
./infra/platform/kind/start.ps1
```

Script dùng Windows x64, Docker và `kubectl`. kind v0.30.0, Kubernetes v1.34.0,
gồm một control-plane và một worker. Kubeconfig riêng trong
`data/platform-lab/kind/`. Job chạy trên worker, ghi và đọc lại file trên
PVC 128 MiB. Hai node chia sẻ CPU/RAM/storage của cùng Docker host. Output
in chi tiết allocatable từng node và trạng thái PVC.

## Serving và chart

```powershell
python -X utf8 -m serving.verify_history_loader --workspace data/platform-lab/serving-smoke-demo --run-id serving-smoke-demo
python -X utf8 -m dashboard.create_batch_chart --snapshot pageviews-contract-fixture-v1 --run-id serving-smoke-demo
```

Superset cần hoàn tất init và trả OK tại `/health`. Dùng account `admin` và
mật khẩu Superset trong env local để mở chart trả về. Script tạo datasource
ClickHouse chỉ đọc phục vụ Superset và đối chiếu kết quả API chart với bảng
serving. Mỗi chart khóa đúng snapshot/run history.

Chạy lại luồng MinIO → Spark → ClickHouse → Superset với mẫu 12 dòng PB-101.
Chọn `-Run` mới trên nhánh đã merge DATA. Script mặc định lấy các module DATA
đã commit trong `HEAD` vào archive chỉ đọc. Có thể truyền `-DataCheckout` để
chạy với một checkout DATA đã được tách riêng.
Các tham số run tách riêng snapshot, output Spark, khóa bảng và chart. Script
thử lỗi trước publish ClickHouse rồi chạy lại. Output có hai dòng aggregate
en/vi với tổng 13 views. Mẫu trích từ dump thật và chỉ phục vụ tích hợp.

```powershell
python -m pip install --target data/platform-lab/python -r infra/platform/requirements.txt
./infra/platform/batch-check.ps1 -Run history-005
```

Checkout DATA phải chứa `ingestion.manifest`, `processing.batch_curated`
và `processing.batch_aggregates`. Spark driver dùng bản checkout này ở chế độ
chỉ đọc. Hai worker chia sẻ scratch của run. Dữ liệu đầu vào được tải từ MinIO
bằng credential history, kiểm checksum rồi truyền nguyên manifest cho Spark.

Để tái lập TopN và page detail từ kết quả batch, nạp thêm các metric page
trong chính manifest aggregate. Dashboard khóa một history run và khoảng UTC
nửa mở. Với fixture trên, tổng đúng là 13 views.

```powershell
$output = 'data/platform-lab/e2e-work-history-005/output/wao/outputs/history/platform-wikimedia-excerpt-history-005/agg-e2e-history-005'
python -X utf8 -m serving.load_history_pages --manifest "$output/aggregate_manifest.json"
python -X utf8 -m dashboard.create_history_dashboard --snapshot platform-wikimedia-excerpt-history-005 --run-id agg-e2e-history-005 --start 2026-09-30T23:00:00Z --end 2026-10-01T00:00:00Z
```

Với Parquet do DATA cung cấp, đưa nguyên thư mục output đã finalized, gồm
`aggregate_manifest.json`, `_SUCCESS` và file dưới `metric=hourly_project_views`
vào máy loader. Loader lấy path tương đối từ thư mục đó, nên dùng được với
artifact đã tải về từ object storage mà không sửa manifest.

```powershell
python -X utf8 -m serving.load_history --manifest <output-dir>/aggregate_manifest.json --env-file data/platform-lab/.env
python -X utf8 -m dashboard.create_batch_chart --snapshot <snapshot-id> --run-id <run-id>
```

## Replay serving, so sánh và benchmark

Trên lab đang chạy, dùng một workspace và run ID mới. Lệnh dưới sinh hai artifact
replay và một artifact history từ PB-007, tiêm lỗi trước publish, tiếp tục nạp
và kiểm cô lập bảng/run. Đây là fixture serving của PLATFORM. Khi STREAM bàn
giao PB-506, dùng đúng manifest của run để nạp và đối chiếu.

```powershell
python -X utf8 -m serving.verify_replay_loader --workspace data/platform-lab/replay-check-002 --run-id replay-check-002
python -X utf8 -m dashboard.create_run_dashboard --snapshot pageviews-contract-fixture-v1 --history-run replay-check-002 --replay-run replay-check-002-second
```

PB-701 so truy vấn hourly project trên ClickHouse detail và aggregate. Hai
manifest phải đến từ cùng một snapshot và aggregate phải tham chiếu checksum
của curated manifest. Lệnh ghi bằng chứng gồm 2 vòng warm-up, 5 cặp đo theo
thứ tự luân phiên, median, scan metrics và thời gian precompute riêng.

```powershell
python -X utf8 -m experiments.serving_benchmark --curated-manifest <curated>/output_manifest.json --aggregate-manifest <history>/aggregate_manifest.json --start 2026-09-30T23:00:00Z --end 2026-10-01T00:00:00Z --report data/platform-lab/pb701-check.json
```

PB-703 dùng Compose project riêng để đo cùng một curated Parquet trên 1, 2
và 4 worker, mỗi worker một executor và một core. Dùng `--workers 1 2` nếu
lab thiếu tài nguyên. Script kiểm checksum file trước khi chạy và kiểm các
executor đã làm việc ở mỗi mức. Mỗi mức dùng 2 warm-up, 5 lượt đo, ghi log
riêng và median. Kết thúc, script dừng project benchmark đã tạo.

```powershell
python -X utf8 -m experiments.spark_worker_benchmark --manifest <curated>/output_manifest.json --workspace data/platform-lab/scale-hour-002 --workers 1 2 4
```

Run hiện tại đã đo trên một giờ Wikimedia cùng một Docker host. Chạy lại
với curated manifest của snapshot PB-109 để đưa vào số liệu cuối.

Chi tiết khóa, công bố và phạm vi loader ở [serving contract](../../serving/README.md).
Dừng lab bằng `./infra/platform/lab.ps1 -Action stop`. Volume và dữ liệu được
giữ lại. Điều kiện nghiệm thu và kết quả nằm trong [bằng chứng PLATFORM](../../reports/platform-lab/evidence.md).
