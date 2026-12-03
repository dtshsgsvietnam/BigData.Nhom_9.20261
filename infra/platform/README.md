# Lab PLATFORM chạy trên Docker Compose

Lab `wao-platform` chạy một máy Linux container, dùng hai Spark Standalone
worker riêng, MinIO, ClickHouse, Superset và Kafka KRaft một broker. Đây là
môi trường tích hợp cho PB-201/202/203/501/601. Khi chuyển lên Kubernetes/cloud,
cần ghim context, node/volume và thử lại quyền truy cập và phục hồi.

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
liệu kiểm tra. PB-106 cần backend hỗ trợ enforcement ở policy hoặc cơ chế publish
create-only được nhóm review. Chuyển nhánh DATA sang quyền ghi raw không điều
kiện sẽ vi phạm PB-105. Grant theo scope áp dụng được cho processor, replay
producer và các loader theo bundle, với quyền cụ thể ghi trong policy.

## Kafka lab

```powershell
./infra/platform/lab.ps1 -Action kafka-up
./infra/platform/lab.ps1 -Action kafka-smoke -Probe 001
$env:PYTHONPATH = 'data/platform-lab/python'
python -X utf8 infra/platform/kafka_external_smoke.py wao-platform-smoke-001
```

Smoke tạo topic tên riêng và retention một giờ. Dùng probe suffix mới khi
chạy lại. Topic, partitions, retention và smoke từ ứng dụng STREAM theo PB-503
sẽ được xác nhận trước nghiệm thu PB-501.

## Serving và chart

```powershell
python -X utf8 -m serving.verify_history_loader --workspace data/platform-lab/serving-smoke-demo --run-id serving-smoke-demo
python -X utf8 -m dashboard.create_batch_chart --snapshot pageviews-contract-fixture-v1 --run-id serving-smoke-demo
```

Superset cần hoàn tất init và trả OK tại `/health`. Dùng account `admin` và
mật khẩu Superset trong env local để mở chart trả về. Script tạo datasource
ClickHouse chỉ đọc phục vụ Superset và đối chiếu kết quả API chart với bảng
serving. Mỗi chart khóa đúng snapshot/run history.

Với Parquet do DATA cung cấp, đưa nguyên thư mục output đã finalized, gồm
`aggregate_manifest.json`, `_SUCCESS` và file dưới `metric=hourly_project_views`
vào máy loader. Loader lấy path tương đối từ thư mục đó, nên dùng được với
artifact đã tải về từ object storage mà không sửa manifest.

```powershell
python -X utf8 -m serving.load_history --manifest <output-dir>/aggregate_manifest.json --env-file data/platform-lab/.env
python -X utf8 -m dashboard.create_batch_chart --snapshot <snapshot-id> --run-id <run-id>
```

Chi tiết khóa, công bố và phạm vi loader ở [serving contract](../../serving/README.md).
Dừng lab bằng `./infra/platform/lab.ps1 -Action stop`. Volume và dữ liệu được
giữ lại. Điều kiện nghiệm thu và kết quả nằm trong [bằng chứng PLATFORM](../../reports/platform-lab/evidence.md).
