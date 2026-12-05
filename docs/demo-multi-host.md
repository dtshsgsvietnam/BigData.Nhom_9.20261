# Demo Spark và Kafka trên hai máy Docker

Mục tiêu là chạy **một cụm Spark**, với ít nhất một worker trên máy A và một
worker trên máy B. Một người có thể chạy các lệnh demo từ máy A. Các thành viên
có thể chia nhau cung cấp máy. Nếu đề bài yêu cầu hai máy vật lý, dùng hai máy
vật lý. Nếu giáo viên chấp nhận VM, dùng hai VM kết nối mạng với hai Docker
Engine riêng. [Docker overlay](https://docs.docker.com/engine/network/drivers/overlay/)

| Máy | Dịch vụ |
|---|---|
| A | MinIO, Kafka, ClickHouse, Superset, Spark master, Spark driver và worker A |
| B | Worker B chạy cùng phiên bản Spark và dùng quyền processor của đúng run |

## 1. Nối hai Docker Engine

Dùng hai Linux Docker Engine trên mạng riêng có kết nối hai chiều. Với Docker
Desktop, có thể dùng hai VM Linux có IP riêng nếu giáo viên chấp nhận. Cho phép
TCP 2377 tới manager, TCP/UDP 7946 giữa các node và UDP 4789 giữa hai máy.
Giữ các cổng Swarm trong mạng riêng của nhóm. [Cổng Swarm](https://docs.docker.com/engine/swarm/swarm-tutorial/)

Trên máy A, chưa tham gia Swarm khác:

```bash
docker swarm init --advertise-addr <IP-LAN-máy-A>
docker network create --driver overlay --attachable wao-demo-overlay
```

Trên máy B, chạy lệnh `docker swarm join` do máy A cung cấp. Giữ token trong
nhóm. Quay lại máy A và chạy `docker node ls` để thấy hai node `Ready`.
Hai máy dùng cùng tên mạng `wao-demo-overlay`.

## 2. Chạy dịch vụ trên máy A

Dựng lab single-host theo [README_STREAM](../README_STREAM.md), publish một
raw snapshot đã kiểm checksum và chuẩn bị scoped user cùng thư mục receipt.
Dùng cùng project Compose và volume của lab để tái sử dụng snapshot, topic
và bảng có sẵn. Dừng consumer và worker B nội bộ trước khi đổi mạng. Giữ
`WAO_SPARK_ENV_FILE`, `WAO_STREAM_PROCESSOR_ENV_FILE` và
`WAO_STREAM_RECEIPT_DIR` đã chuẩn bị trong terminal.

```bash
BASE=(docker compose --env-file data/platform-lab/.env -f infra/platform/compose.yaml -f infra/platform/compose.stream.yaml --profile kafka)
"${BASE[@]}" stop spark-worker-b
STREAM=("${BASE[@]}" -f infra/platform/compose.demo-overlay.yaml)
"${STREAM[@]}" config --quiet
"${STREAM[@]}" build spark-client
"${STREAM[@]}" up -d minio kafka clickhouse superset spark-master spark-worker-a
docker image save --output wao-spark-stream.tar wao-spark:3.5.7-stream
```

Chuyển image tar sang máy B, tách riêng với file credential. Kafka producer
chạy ở máy A qua listener `127.0.0.1:19092`. Spark đọc Kafka qua
`kafka:29092` và checkpoint MinIO qua `minio:9000` trên mạng overlay.

## 3. Chạy worker trên máy B

Trên máy B, nạp image và chạy worker. Đặt file env của processor ở máy B
theo đúng snapshot/run đang demo. File chỉ chứa credential processor được cấp
cho run đó, cùng `AWS_DEFAULT_REGION`.

```bash
docker image load --input wao-spark-stream.tar
export WAO_DEMO_WORKER_ENV_FILE=/duong-dan-rieng/processor.env
docker compose -f infra/platform/compose.demo-worker.yaml config --quiet
docker compose -f infra/platform/compose.demo-worker.yaml up -d
docker compose -f infra/platform/compose.demo-worker.yaml ps
```

## 4. Chạy và chứng minh placement

Từ máy A, dùng mảng lệnh `STREAM` có overlay và tham số submit trong
[README_STREAM](../README_STREAM.md). Giữ `--executor-cores 1` và
`--total-executor-cores 2` để hai worker có thể cùng chạy task. Chọn topic/run
mới khi cần phát lại, giữ đúng run và checkpoint khi chỉ restart consumer.
Sau drain, export và so với history cùng snapshot qua ClickHouse.

Khi demo, mở Spark Master UI tại `http://127.0.0.1:18080` trên máy A. Lưu
`docker node ls`, danh sách container từ từng host, application ID, log cấp
executor của worker A/B và kết quả compare. Hai worker trong cùng Docker
Desktop chỉ chứng minh nhiều worker trên một host. [Spark Standalone](https://spark.apache.org/docs/3.5.7/spark-standalone.html)

Luồng replay đọc Kafka và ghi checkpoint qua mạng. Script batch
`batch-check.ps1` dùng bind mount scratch chung trên một host, nên chạy để
tạo history baseline ở máy A trước khi chuyển sang demo replay nhiều host.
