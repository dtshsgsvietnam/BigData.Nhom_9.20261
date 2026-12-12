# Chạy Wikipedia Attention Observatory

Chạy các lệnh Bash từ repo root. Cần Docker Linux/amd64, Python và `kubectl`.
Trên Windows, xem [guide demo Windows](huong-dan-demo-windows.txt) để chọn
giờ dữ liệu, xem đầu ra từng chặng và chạy lại đúng phạm vi. Để dựng một
cụm trên hai máy vật lý, dùng [guide Docker và K3s hai máy](huong-dan-demo-hai-may.txt).
Môi trường cuối dùng Kubernetes hoặc cloud. Các bước dưới đây dùng Kubernetes
với Spark Standalone chạy trong pod. MinIO, Kafka, ClickHouse và Superset có
volume riêng. Spark batch ghi Parquet tạm qua MinIO, driver tải về workspace
để kiểm chứng và nạp. Replay giữ checkpoint trên MinIO, tách theo snapshot/run.

## 1. Chuẩn bị cụm và image

Kiểm context trước khi triển khai. Demo nhiều máy cần các worker node trên
những host khác nhau. Dùng `--require-distinct-nodes` và chọn số worker không
vượt số node đủ tài nguyên. Kind trên một máy dùng để kiểm bài nhỏ.
Các PVC cần StorageClass hỗ trợ `ReadWriteOnce`. Chọn dung lượng dựa trên pilot.
Spark runner dùng một workspace bền vững. Thực thi từng job Spark tuần tự để
dùng chung cổng driver và chuyển thông tin truy cập theo run.

```bash
kubectl config current-context
kubectl get nodes -o wide
kubectl get storageclass
python -m venv data/platform-lab/demo-host-venv
if [[ -f data/platform-lab/demo-host-venv/Scripts/activate ]]; then
  source data/platform-lab/demo-host-venv/Scripts/activate
else
  source data/platform-lab/demo-host-venv/bin/activate
fi
python -m pip install --only-binary=:all: boto3==1.40.45
export NS=wao
export TAG=$(git rev-parse --short HEAD)
export REGISTRY=registry.example/team9  # thay bằng registry cụm đọc được
export MC="$REGISTRY/wao-minio-mc:$TAG"

docker build --provenance=false -t wao-spark:3.5.7-s3a infra/platform/spark
docker build --provenance=false -f infra/platform/Dockerfile.stream -t wao-spark:3.5.7-stream .
docker build --provenance=false -f infra/platform/kubernetes/Dockerfile -t "$REGISTRY/wao-jobs:$TAG" .
docker build --provenance=false --target server -t "$REGISTRY/wao-minio:$TAG" infra/platform/minio
docker build --provenance=false --target client -t "$MC" infra/platform/minio
docker build --provenance=false -t "$REGISTRY/wao-superset:$TAG" infra/platform/superset
for image in wao-jobs wao-minio wao-minio-mc wao-superset; do docker push "$REGISTRY/$image:$TAG"; done
```

Host dùng `boto3` để publish raw. PyArrow, `confluent-kafka` và các dependency
STREAM được cài trong image Linux từ `requirements.stream.txt` khi build.

Với kind cục bộ, build bốn image ứng dụng dưới tên `wao-jobs:$TAG`,
`wao-minio:$TAG`, `wao-minio-mc:$TAG`, `wao-superset:$TAG` và nạp vào kind,
chọn `REGISTRY=''`, `MC="wao-minio-mc:$TAG"`. Nếu import index đa nền tảng báo
thiếu digest, dùng `docker image save --platform linux/amd64 -o image.tar <image>`
và `kind load image-archive image.tar --name <cluster>`. Cụm ngoài kind cần
quyền pull image từ registry. Lưu tag theo bản code đã chốt.

## 2. Dựng dịch vụ và publish snapshot

Lần chạy mẫu dùng excerpt Wikimedia 12 sự kiện với tổng 13 views. Chọn ID
mới khi chạy một snapshot khác. Các file bí mật sinh dưới `data/platform-lab/`.

```bash
export SNAP=wao-smoke-001 CUR=curated-smoke-001 HIST=history-smoke-001
export HISTORY_SCOPE=kube-history-smoke-001
cfg() { python infra/platform/kubernetes/configure.py "$@" --namespace "$NS" --snapshot "$SNAP" --mc-image "$MC"; }
k() { kubectl -n "$NS" "$@"; }
runner() { k exec deployment/wao-runner -- "$@"; }

cfg init --scope "$HISTORY_SCOPE" --run "$CUR"
python infra/platform/kubernetes/render.py --namespace "$NS" --image-prefix "$REGISTRY" \
  --tag "$TAG" --workers 2 | kubectl apply -f -
for name in minio kafka clickhouse superset spark-master spark-worker wao-runner; do
  k rollout status "deployment/$name" --timeout=180s
done
cfg grant --scope "$HISTORY_SCOPE" --run "$CUR" --publisher
```

Ở cụm có hai worker node riêng, thêm `--require-distinct-nodes` khi render.
Có thể dùng `--storage-class`, `--workspace-size`, `--minio-size`, `--kafka-size`
`--clickhouse-size` và `--runner-memory`. Ở terminal riêng mở `kubectl -n "$NS" port-forward
svc/minio 19000:9000`. Cổng 19000 cần được dành cho MinIO của cụm đang chạy.

```bash
SRC="data/platform-lab/source-$SNAP"
python -m infra.platform.spark.prepare_batch_check --snapshot "$SNAP" --output "$SRC"
python infra/platform/minio/raw_handoff.py "data/platform-lab/$HISTORY_SCOPE" publish "$SRC/manifest.json"
cfg revoke-publisher --scope "$HISTORY_SCOPE" --run "$CUR"
python infra/platform/minio/raw_handoff.py "data/platform-lab/$HISTORY_SCOPE" verify-revocation
```

Để thử với dump thật, thay bước tạo excerpt bằng downloader và manifest dưới
đây. Chọn range UTC mới và đổi `SNAP`, `CUR`, `HIST`, `HISTORY_SCOPE` trước khi
cấp quyền. Ví dụ tải một ngày pilot.

```bash
FROM=2026-10-01T00:00:00Z
TO=2026-10-02T00:00:00Z
python -m ingestion.downloader --start-utc "$FROM" --end-utc "$TO" --out-dir "$SRC"
python -m ingestion.manifest --snapshot-id "$SNAP" --source-dir "$SRC" \
  --start-utc "$FROM" --end-utc "$TO" --store-root "data/platform-lab/download-store-$SNAP"
# Publish manifest mà CLI vừa tạo tại raw/snapshots/<snapshot>/manifest.json trong bucket local wao.
RAW="data/platform-lab/download-store-$SNAP/wao/raw/snapshots/$SNAP/manifest.json"
python infra/platform/minio/raw_handoff.py "data/platform-lab/$HISTORY_SCOPE" publish "$RAW"
cfg revoke-publisher --scope "$HISTORY_SCOPE" --run "$CUR"
```

## 3. Batch, analytics và serving

```bash
CURATED=/workspace/store/wao/curated/history/$SNAP/$CUR
AGG=/workspace/store/wao/outputs/history/$SNAP/$HIST
HMAN="$AGG/aggregate_manifest.json"
SE=/secrets/serving/connection.env
FROM=2026-09-30T23:00:00Z  # đổi sang khoảng của snapshot nếu dùng dump thật
TO=2026-10-01T00:00:00Z
runner env WAO_LOAD_DETAIL=1 bash infra/platform/kubernetes/batch.sh "$SNAP" "$CUR" "$HIST"
runner python3 -m dashboard.create_history_dashboard --snapshot "$SNAP" --run-id "$HIST" \
  --start 2026-09-30T00:00:00Z --end 2026-10-01T00:00:00Z --env-file "$SE" \
  --clickhouse http://clickhouse:8123 --superset http://superset:8088
```

Đổi range dashboard theo snapshot. Daily Top N dùng ngày UTC nằm trọn trong
range hiển thị. Dùng `analytics.json` và `quality.json` trong `/workspace/history/$HIST`
để diễn giải số giờ đủ, thiếu, hoặc có 0 views. Với snapshot đủ history, truyền
thêm `analysis-start-utc analysis-end-utc` vào cuối `batch.sh` để tạo attention,
`burst_cases.json` và nạp điểm. Thêm `--include-attention` khi tạo dashboard có
dữ liệu ready cho cùng run. Batch hiện tạo dữ liệu parser và tính aggregate/
attention ở runner, nên RAM runner có thể giới hạn workload trước số worker.
Đo RAM và disk ở pilot trước khi tăng số giờ. Khi chỉnh `WAO_BATCH_DRIVER_MEMORY`,
chừa RAM cho Python và Arrow trong giới hạn pod.

Mở dashboard bằng `kubectl -n "$NS" port-forward svc/superset 18088:8088`, rồi
vào [Superset](http://127.0.0.1:18088). Tài khoản `admin` dùng mật khẩu
`WAO_SUPERSET_ADMIN_PASSWORD` sinh trong `data/platform-lab/.env` của người dựng cụm.

## 4. Replay và phục hồi

Chạy mỗi lượt với topic/run mới và giữ checkpoint khi restart trong lượt đó.
Chỉ chuyển scope Spark khi các job Spark đã kết thúc. Ví dụ smoke:

```bash
replay() {
  local run=$1 factor=$2 fault=${3:-}
  cfg grant --scope "kube-$run" --run "$run" --spark-role replay
  k rollout restart deployment/wao-runner deployment/spark-worker
  k rollout status deployment/spark-worker --timeout=180s
  k rollout status deployment/wao-runner --timeout=180s
  k exec deployment/kafka -- /bin/sh /platform/kafka_replay_topic.sh "wao-replay-$run"
  runner env WAO_MAX_OFFSETS="${WAO_MAX_OFFSETS:-50000}" WAO_SPARK_KAFKA_JARS="${WAO_SPARK_KAFKA_JARS:-}" \
    bash infra/platform/kubernetes/replay.sh "$SNAP" "$run" "$factor" "$HMAN" "$fault"
}
WAO_MAX_OFFSETS=5 replay replay-smoke-baseline 3600
WAO_MAX_OFFSETS=5 replay replay-smoke-fault 3600 1
runner python3 infra/platform/compare_replay_runs.py \
  /workspace/replay/replay-smoke-baseline/artifact/metric=hourly_project_views/part-00000.parquet \
  /workspace/replay/replay-smoke-fault/artifact/metric=hourly_project_views/part-00000.parquet
runner python3 -m dashboard.create_run_dashboard --snapshot "$SNAP" --history-run "$HIST" \
  --replay-run replay-smoke-fault --env-file "$SE" --clickhouse http://clickhouse:8123 --superset http://superset:8088
```

Runner dùng Kafka connector Spark 3.5.7 từ Maven. Cụm hạn chế mạng có thể đặt
các JAR đã duyệt trong workspace và chuyển danh sách phân cách dấu phẩy qua
`WAO_SPARK_KAFKA_JARS` ở lệnh `runner env` bên trên. Các file `hourly-compare.json`,
`topn.json`, `rate.json` và `summary.json` nằm dưới `/workspace/replay/<run>`.
Smoke dùng `maxOffsetsPerTrigger=5` để thấy nhiều micro-batch. Benchmark dùng
giới hạn phù hợp workload và lưu tham số cùng log. Nếu producer đã có receipt
nhưng driver gián đoạn, tiếp tục drain với cùng run/topic và checkpoint theo
[cách submit thủ công](../README_STREAM.md#5-drain-và-finalize).

Nếu dùng cụm kind đã có mẫu benchmark, xem [demo replay 2 → 1 → 2 Spark
worker](demo-worker-replay.md) để quan sát Kafka lag ngay trong một lượt.

## 5. Năm bài benchmark và bàn giao

Chạy raw/aggregate, layout và scale-out lúc quyền Spark còn ở scope history.
Batch cần `WAO_LOAD_DETAIL=1` cho bài raw/aggregate. Mỗi lệnh ghi vào thư mục
run mới. Bài layout dùng PyArrow trên cùng runner để so file pruning và thời
gian truy vấn. Bài scale-out dùng Spark trên các worker Kubernetes.

Khi đã xử lý snapshot thật đủ phạm vi PB-004, xuất manifest benchmark để cả
nhóm dùng cùng ID/hash. Mốc pilot dùng để đo tài nguyên. Các bài replay có
thể dùng một snapshot con đủ dài để đo backlog, với batch baseline và raw
manifest riêng, rồi ghi rõ phạm vi đó trong bảng kết quả.

Với smoke hoặc pilot nhỏ, bỏ qua khối freeze bên dưới và đi thẳng đến các
lệnh benchmark. Gate production yêu cầu đủ lịch sử và khoảng phân tích PB-004.

```bash
Q=/workspace/history/$HIST/quality.json
R=/workspace/raw/$SNAP/manifest.json
runner python3 -m processing.capacity --curated-manifest "$CURATED/output_manifest.json" \
  --raw-manifest "$R" --out "/workspace/history/$HIST/capacity.json"
runner python3 scripts/freeze_benchmark_snapshot.py freeze --raw-manifest "$R" \
  --curated-manifest "$CURATED/output_manifest.json" --quality-report "$Q" \
  --capacity-report "/workspace/history/$HIST/capacity.json" \
  --out "/workspace/history/$HIST/frozen-production.json"
```

```bash
E=/workspace/bench
runner mkdir -p "$E"
# Chọn hai mốc UTC thuộc snapshot đang đo.
runner python3 -m experiments.serving_benchmark --curated-manifest "$CURATED/output_manifest.json" \
  --aggregate-manifest "$HMAN" --start "$FROM" --end "$TO" --endpoint http://clickhouse:8123 \
  --env-file "$SE" --source-revision "$TAG" --report "$E/raw-agg.json"
runner python3 -m processing.storage_layouts --curated-dir "$CURATED" --out-dir "$E/layouts"
runner python3 -m experiments.layout_benchmark --layouts-manifest "$E/layouts/layouts_manifest.json" \
  --workspace "$E/layout-ab" --source-revision "$TAG"
python infra/platform/kubernetes/scale.py --namespace "$NS" --manifest "$CURATED/output_manifest.json" \
  --input "s3a://wao/checkpoints/history/$SNAP/$CUR/batch-parquet" --commit "$TAG" --workers 1 2 \
  --out "data/platform-lab/scale-$SNAP"

# Bắt đầu với ba tốc độ có thời lượng khả thi cho cùng snapshot replay.
# Giữ nguyên topic partitions, max-offsets, workers và cấu hình giữa các lượt.
for factor in 60 300 600; do replay "sweep-${SNAP}-${factor}" "$factor"; done
# Thử phục hồi với factor đã đo và max-offsets giữ nguyên giữa hai lượt.
replay "recovery-${SNAP}-baseline" 300
replay "recovery-${SNAP}-fault" 300 1
```

Chọn factor phục hồi từ số đo sweep. Nếu chưa quan sát backlog tăng bền, ghi
rõ giới hạn workload và bổ sung một factor khác. Dùng `rate.json` và `lag.jsonl`
để phân biệt rate producer, rate xử lý và thời gian drain. Report recovery
ghi lúc tiêm lỗi, query tái lập, lần đầu quan sát commit và lúc finalize.
Đối chiếu hai artifact recovery bằng `compare_replay_runs.py` như ở mục 4.
Chạy `python infra/platform/kubernetes/watch_resources.py --namespace "$NS" > metrics.jsonl`
trong terminal riêng khi đo và dừng sau khi drain. Nếu cụm thiếu Metrics API,
file ghi lỗi lấy mẫu. Dùng thêm `WAO_PROGRESS` cho Spark state và Kafka offsets.

Lưu tag/commit, snapshot, checksum, app ID, config, nút chạy và log từ mỗi run.
Để xác nhận chạy qua nhiều máy, lưu `kubectl get nodes -o wide`,
`kubectl -n "$NS" get pods -o wide` và đối chiếu IP executor trong log Spark.
Dùng `kubectl cp` lấy `/workspace/history/<run>`, `/workspace/bench` và
`/workspace/replay/<run>` về thư mục bằng chứng, bỏ qua dữ liệu lớn và bí mật.
Khi chạy lại, tạo ID mới và giữ nguyên các volume đang chứa dữ liệu cần nộp.

Smoke xác minh đường chạy và kết quả trên mẫu nhỏ. Benchmark cuối và historical
burst cần snapshot thật cùng cấu hình cụm nộp bài đã chốt.
[Bằng chứng smoke](../reports/platform-lab/kubernetes-smoke.md)
