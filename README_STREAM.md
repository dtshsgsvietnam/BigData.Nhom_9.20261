# WAO – Replay Producer & Spark Structured Streaming

## 0. Trạng thái và giới hạn (đọc trước)

Bộ bổ sung này sử dụng Data Contract v1, shared parser, immutable raw snapshot và IAM policy mà DATA/PLATFORM cung cấp. **Không thay đổi file gốc của nhóm.** Contract hiện vẫn `proposed-pending-stream-platform-review`; đây là implementation đề xuất để STREAM/PLATFORM review, không tự đổi trạng thái thành approved.

Đã kiểm tra syntax và 7 unit tests bằng chính schema/contract đính kèm. Chưa chạy Docker, MinIO, Kafka, Spark, ClickHouse thực vì môi trường kiểm tra không có các service này. Thiếu các file repo sau để xác nhận tích hợp đầy đủ:

- `processing/contracts.py`, `config/data-scope.json`, `storage/layout.py`, `ingestion/downloader.py`, `scripts/survey_pageviews.py` (dependency trực tiếp của parser/manifest); code gọi API hiện có, không viết lại.
- `serving/load_history.py`, `serving/verify_history_loader.py`, `serving/compare_hourly.py`, `serving/sql/001_schema.sql` và fixture `reports/pb007/hourly.json` (loader, test, physical artifact ABI).
- `infra/platform/spark/Dockerfile`, `infra/platform/minio/provision.sh`, các manifest Kubernetes và env files thực tế.

**Vì `load_replay.py` chỉ gọi `load_history.main(branch="replay")`, không thể kết luận loader đọc `hourly.parquet` với tên file/physical type/metadata đã chọn.** `stream_receipt.json` là receipt riêng của STREAM, không phải `output_manifest.json` của DATA/SERVING. Không tạo giả manifest để làm loader báo PASS. Phải đối chiếu bước 7 khi có loader thật.

## 1. Thêm vào repo

Giải nén ZIP và copy các thư mục bên trong vào repo root (merge, không xóa file cũ). `README_STREAM.md` đặt tại root, hoặc chuyển sang `docs/stream.md`. Chỉ copy các file mới; không copy đè `compose.yaml`, `parser.py`, `manifest.py`, `load_replay.py`.

```
ingestion/replay_producer.py
processing/replay_common.py
processing/replay_stream.py
infra/platform/compose.stream.yaml
infra/platform/Dockerfile.stream
infra/platform/requirements.stream.txt
infra/platform/render_stream_policies.py
infra/platform/stream-policy-templates/replay-{producer,processor,loader}.json
infra/platform/monitor_replay.py
infra/platform/summarize_stream.py
infra/platform/export_replay.py
infra/platform/compare_replay_runs.py
infra/platform/k8s-replay-producer.example.yaml
tests/stream/test_stream.py
README_STREAM.md
```

Assumptions về path: `config/data-contract.json`, `config/storage-layout.json`, `config/schemas/pageviews-v1.schema.json`, `ingestion/manifest.py`, shared `processing/parser.py` (nếu file thực ở `ingestion/parser.py` code tự dùng path đó). Nếu storage layout nằm chỗ khác, set `WAO_STORAGE_LAYOUT` (đường dẫn tuyệt đối; cả driver và host phải đọc đúng file). Các thư mục `ingestion`, `processing`, `storage`, `scripts`, `config` phải có trong repo. Dùng Python >=3.10 ở host; Spark image phải có Python tương thích PySpark, pyarrow và các dependency của shared code. Không commit env/password/evidence chứa secrets.

```bash
# Tại root repo; Bash (Linux/macOS/WSL/Git Bash có Docker Linux)
python3 -m venv .venv-stream
source .venv-stream/bin/activate
pip install -r infra/platform/requirements.stream.txt
python -m unittest discover -s tests/stream -v
python -m ingestion.replay_producer --help
python -m serving.load_replay --help  # chỉ chạy được trong repo đầy đủ
```

## 2. Semantics, pacing, và chống mất/trùng

- Producer đọc `raw/snapshots/<snapshot>/manifest.json` trước; gọi `validate_raw_manifest`; xử lý file theo `event_time`, kiểm tra byte size, SHA-256, gzip CRC (parse đến cuối file). Giữ line number vật lý và dùng `iter_parsed_file(..., deduplicate=True)`; chỉ gửi `accepted`. Một manifest không cho phép hai file cùng UTC hour nên dedup business key trong file đủ cho phạm vi snapshot. Parser giữ nguyên title/project/access, không URL decode hoặc tự map lại. Mỗi file được preparse vào spool disk rồi gửi; RAM chứa set business keys trong parser; cần disk đủ cho một file nén + NDJSON của một giờ.
- Envelope và Kafka key do `processing.contracts.envelope`, `validate_envelope`, `kafka_key` quyết định. JSON schema event/envelope được kiểm tra; producer ghi thời điểm gửi UTC nanoseconds. Kafka `enable.idempotence=true`, `acks=all`, delivery callback + flush. Producer yêu cầu topic riêng, mới tạo và trống; một producer duy nhất. Nếu producer crash, không tái chạy cùng run/topic: tạo run/topic mới. Consumer recovery thì giữ run/topic/checkpoint cũ.
- Pacing: file giờ h, record i trong n accepted records: `due = anchor + ((event_time_h - event_time_first).seconds_total + 3600*i/n)/speed_factor`. `3600` nghĩa là 1 giờ lịch sử trong 1 giây lý tưởng; `60` = 1 phút; `0` = unlimited. Timestamp event vẫn là UTC của file, không đổi theo wall clock. Đây là replay **giả lập uniform within-hour**, không khẳng định có timestamp từng click. Download/preparse, validate, Kafka backpressure làm tốc độ thực thấp hơn tốc độ mục tiêu; nếu chậm, record đến hạn gửi ngay, không bỏ record. Receipt chứa số ACK thực, offsets cuối mỗi partition, parser statistics và oracle theo giờ/project.
- Spark đọc Kafka theo `earliest` chỉ khi chưa có checkpoint; recovery dùng checkpoint. `failOnDataLoss=true`, `maxOffsetsPerTrigger` giới hạn micro-batch. Schema + semantic validation + key/namespace check. Kafka topic riêng nên envelope sai, ngoài scope hoặc sai namespace gây FAIL (fail closed), không silently drop; raw excluded/rejected đã được xử lý ở producer.
- `dropDuplicates(["event_id"])` không watermark để dedup chính xác trong replay hữu hạn. State size tăng theo unique event ID; đây là trade-off rõ ràng (test memory/state size); không hứa scale đến mọi snapshot. Giữ Spark shuffle partition count, version, topic, schema, run ID và checkpoint khi recover. Không chạy nhiều driver trên cùng checkpoint. Dedup state không tự bounded theo time.
- Mỗi micro-batch Spark tính sum(views) bằng Decimal(38,0), count(*) theo `(event_time,event_end_time,project)`. `foreachBatch` ghi một JSON aggregate partial bất biến, theo batch ID, tại `checkpoints/replay/<snapshot>/<run>/partials/`. Không collect raw events về driver; chỉ collect group totals. `IfNoneMatch='*'` và so sánh nội dung nếu retry; không append mù. Spark checkpoint lưu offsets/commits/state tại `.../spark/`. External sink `foreachBatch` mặc định at-least-once; ledger idempotent làm một batch retry không được cộng hai lần. Không tuyên bố exactly-once toàn hệ thống; recovery của S3A checkpoint cần kiểm nghiệm trên MinIO thật (single writer, không có checkpoint replication ngoài MinIO).
- Khi producer xong, stop stream rồi chạy `--mode drain` (AvailableNow) với cùng checkpoint. Chỉ finalize nếu query hoàn tất, latest committed offsets bằng receipt, batch ledger đủ 0..last commit, oracle từng group khớp toàn bộ count/views. Không dùng watermark đơn thuần hoặc event sentinel giả vì hour cuối có thể không được đóng hoặc sentinel vi phạm schema. Partial output không gắn status `finalized`. `WAO_BATCH` log cho phép quan sát tiến độ live; ClickHouse nhận aggregate cuối snapshot, chưa có live serving của partials.
- Final output: một file Parquet nhỏ vì tối đa 2 dòng/giờ có accepted events, `outputs/replay/<snapshot>/<run>/hourly.parquet`. Ghi từ driver bằng PyArrow vì IAM không cho delete aggregate (Spark file committer có thể rename/delete temp); aggregation thật sự chạy trên Spark workers. Ghi `stream_receipt.json` sau cùng, chứa checksum, row totals và offsets. Retry finalization kiểm tra byte content, không ghi đè. Không sinh dữ liệu giả cho giờ missing hoặc project không có accepted record. `views=0` hợp lệ nếu count>=1. Coverage từ manifest được giữ riêng.
- Không ghi curated Parquet vì task yêu cầu trực tiếp replay aggregate; policy cho phép curated nhưng không bắt buộc. Nếu DATA/PLATFORM yêu cầu curated replay như một deliverable khác, cần bổ sung một sink được thiết kế idempotent và review policy.

### Logical output ABI

```
schema_version      STRING = pageviews-hourly-v1
metric              STRING = hourly_project_views
snapshot_id         STRING
run_id              STRING
branch              STRING = replay
event_time          STRING UTC YYYY-MM-DDTHH:00:00Z
event_end_time      STRING UTC YYYY-MM-DDTHH:00:00Z
project             STRING en|vi
access              STRING = all
views               INT64 (0..2^63-1)
source_event_count  INT64 (>0)
status              STRING = finalized
```

Logical keys: `(snapshot_id,run_id,branch,event_time,project,access,metric)`; one row per key. Timestamp physical type **là lựa chọn tạm thời** từ JSON Schema, cần confirm loader. Không phân partition file theo date/project vì output chỉ có 2 rows/hour; loader có thể có yêu cầu khác. Parquet Snappy, non-nullable.

## 3. Chuẩn bị MinIO / Kafka / Compose

Tất cả lệnh bên dưới chạy ở root repo trong Bash. Chọn snapshot đã publish `manifest.json`. Không ghi raw từ STREAM. Nếu fixture đã có run `pb105-local-004`, dùng **run mới** để không đè output.

```bash
export SNAP=pb005-fixture-v1
export RUN=stream-smoke-001
export TOPIC=wao-replay-$RUN
export EVID="$PWD/data/stream/$SNAP/$RUN"
mkdir -p "$EVID"
python infra/platform/render_stream_policies.py --snapshot-id "$SNAP" --run-id "$RUN" --out "$EVID/policies"
```

PLATFORM phải apply ba policy đã render bằng admin workflow sẵn có (ví dụ `mc admin policy create <alias> <policy-name> <path>` rồi `mc admin policy attach <alias> <policy-name> --user <scoped-user>`). Tạo user/service-account scoped; không dùng chung root credential cho ba role. Renderer thay snapshot/run và bổ sung quyền GetObject metadata exact key + ListBucket exact run prefix cho S3A. Không cấp delete output hoặc raw. Nếu S3A trả 403 trên parent directory marker, gửi log cho PLATFORM để review narrow metadata permissions; không bypass bằng root/admin. `provision.sh` thật chưa được cung cấp nên không tự sửa script đó.

Tạo 3 env files **riêng** trong `$EVID`: `producer.env`, `processor.env`, `loader.env`, mỗi file do PLATFORM điền `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION=us-east-1`. Chỉ dùng credentials role tương ứng; processor env file chứa cùng credentials cho Spark driver/worker. Nếu cần session token, Hadoop S3A credentials provider phải được điều chỉnh/kiểm thử; bản này giả định static MinIO access key/secret key. Set `chmod 600 "$EVID"/*.env` nếu shell hỗ trợ.

Compose base `infra/platform/compose.yaml` đã cung cấp: MinIO host `127.0.0.1:19000`, Kafka host `127.0.0.1:19092` / container `kafka:29092`, Spark master `spark://spark-master:7077`, ClickHouse host `127.0.0.1:18123`. Overlay giữ nguyên những service đó, thêm dependencies vào Spark image, mount repo vào workers và driver. Cần Docker Compose >=2.24.4 (`!override`). `WAO_SPARK_ENV_FILE` và các env variables yêu cầu của base vẫn phải có; dùng `.env` do PLATFORM cung cấp (mặc định `data/platform-lab/.env`).

```bash
export WAO_STREAM_PROCESSOR_ENV_FILE="$EVID/processor.env"
BASE=(docker compose --env-file data/platform-lab/.env -f infra/platform/compose.yaml --profile kafka)
STREAM=(docker compose --env-file data/platform-lab/.env -f infra/platform/compose.yaml -f infra/platform/compose.stream.yaml --profile kafka)
# Nếu platform stack chưa chạy; các script provision schema/bucket vẫn dùng của nhóm.
"${BASE[@]}" build spark-client
export WAO_STREAM_RUNTIME_USER="$(docker image inspect wao-spark:3.5.7-s3a --format '{{.Config.User}}')"
export WAO_STREAM_RUNTIME_USER="${WAO_STREAM_RUNTIME_USER:-0}"
"${STREAM[@]}" config --quiet
"${STREAM[@]}" build spark-client
"${STREAM[@]}" up -d minio kafka clickhouse spark-master spark-worker-a spark-worker-b
"${STREAM[@]}" ps
# Chỉ chạy sau khi Kafka sẵn sàng (retry describe nếu broker mới khởi động).
"${STREAM[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic "$TOPIC" --partitions 4 --replication-factor 1 --config cleanup.policy=delete --config retention.ms=-1 --config retention.bytes=-1
"${STREAM[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic "$TOPIC"
```

Kiểm tra Spark image đã có Kafka connector (kafka_probe.py của nhóm) và S3A jars, version Spark 3.5.7/Scala 2.12 theo actual base image. Nếu thiếu connector thì PLATFORM bổ sung `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7` và transitive dependencies, không trộn Spark/Scala version. Không tự nâng cấp Hadoop. Kiểm tra `spark-submit --version`, `python3 --version`, imports `boto3, jsonschema, pyarrow` trong image. Nếu base image sử dụng Python khác, chỉnh `PYSPARK_PYTHON` cho cả driver/executors. Base image Dockerfile chưa có nên đây là overlay cần smoke test.

## 4. Chạy streaming + producer + monitor đồng thời

Khai báo helper (cùng terminal đã khai báo SNAP/RUN/TOPIC/EVID/STREAM):

```bash
export CONTAINER="wao-stream-$RUN"
export RECEIPT_IN_CONTAINER="/repo/data/stream/$SNAP/$RUN/producer.json"
# 2 workers x 1 core; 4 shuffle partitions và 50k Kafka offsets/batch.
SUBMIT=(--master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 768m --executor-cores 1 --total-executor-cores 2 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.executorEnv.PYTHONPATH=/repo:/opt/wao-stream-deps)
ARGS=(/repo/processing/replay_stream.py --snapshot-id "$SNAP" --run-id "$RUN" --topic "$TOPIC" --max-offsets 50000 --shuffle-partitions 4 --trigger '5 seconds')
"${STREAM[@]}" run -d --name "$CONTAINER" --use-aliases spark-client "${SUBMIT[@]}" "${ARGS[@]}" --mode stream
docker logs -f "$CONTAINER"
```

Đợi `WAO_QUERY_START` và không có exception; `Ctrl+C` chỉ thoát `docker logs -f`, không kill container. Nếu dùng Windows không hỗ trợ Bash native, dùng WSL. Mở hai terminal khác, set lại `SNAP`, `RUN`, `TOPIC`, `EVID` như trên, activate venv.

Terminal monitor (processor scoped credentials):

```bash
( set -a; source "$EVID/processor.env"; set +a
  python infra/platform/monitor_replay.py --snapshot-id "$SNAP" --run-id "$RUN" --topic "$TOPIC" --out "$EVID/lag.jsonl" --interval 5
)
```

Terminal producer (read-only producer credentials):

```bash
( set -a; source "$EVID/producer.env"; set +a
  python -m ingestion.replay_producer --snapshot-id "$SNAP" --run-id "$RUN" --topic "$TOPIC" --speed-factor 3600 --receipt "$EVID/producer.json"
) 2>&1 | tee "$EVID/producer.log"
```

Dùng `set -o pipefail` trước pipeline `tee` nếu chạy shell automation; receipt và `WAO_PRODUCER_DONE` phải tồn tại, không dựa riêng exit code của `tee`. Nếu producer fail, không finalize, sửa nguyên nhân và dùng run/topic mới.

## 5. Drain và finalize

Khi producer báo done và receipt có mặt, có thể đợi lag=0 (benchmark cần giữ monitor đến khi quan sát được lag=0), sau đó stop container. Nếu chưa drain hết, `AvailableNow` sẽ tiêu thụ backlog còn lại. Stop/kill consumer không xóa checkpoint.

```bash
docker logs "$CONTAINER" > "$EVID/stream.log" 2>&1
docker stop -t 30 "$CONTAINER"
docker logs "$CONTAINER" > "$EVID/stream.log" 2>&1
docker rm "$CONTAINER"
# Dùng đúng args/topic/checkpoint, không thay đổi shuffle count.
"${STREAM[@]}" run --rm --use-aliases spark-client "${SUBMIT[@]}" "${ARGS[@]}" --mode drain --producer-receipt "$RECEIPT_IN_CONTAINER" 2>&1 | tee "$EVID/drain.log"
```

Kỳ vọng `WAO_FINALIZED` với `missing_expected_windows=0`, `duplicate_output_keys=0`, `source_event_count` bằng ACK count. Nếu lỗi, không xóa checkpoint bừa; đọc log, xác nhận credentials/offsets. `--mode drain` có thể retry cùng run (không đổi input receipt, image/version). S3A checkpoint log parser kiểm tra format Spark 3.5 (`v1`, metadata, single Kafka source JSON); nếu platform version khác format, fail rõ ràng thay vì đoán offsets.

Monitor: chờ thấy `lag=0` và `consumed=producer.acked`, sau đó `Ctrl+C`. Nếu không có sample sau producer finished thì summary `drained_observed=false` (không tự suy diễn).

## 6. Export artifact bằng loader policy

```bash
( set -a; source "$EVID/loader.env"; set +a
  python infra/platform/export_replay.py --snapshot-id "$SNAP" --run-id "$RUN" --out "$EVID/artifact"
)
```

Script download receipt + parquet từ đúng namespace, checksum, logical schema, unique output keys và totals; chỉ ghi local. Kỳ vọng `PASS: verified STREAM export`. Dùng folder mới nếu muốn export lại.

## 7. ClickHouse handoff và verify (cần file loader thật)

Đầu tiên check CLI và ABI từ repo (không giả định `--artifact`, `--manifest`, `--input` là flag thật):

```bash
python -m serving.load_replay --help
# Kiểm tra code và fixture artifact builder:
python - <<'PY'
import inspect
from serving import load_history, verify_history_loader
print(inspect.getsource(load_history.main))
print(inspect.getsource(load_history.load))
print(inspect.getsource(verify_history_loader.fixture_artifact))
PY
```

Phải xác nhận: loader nhận local path hay S3 URI; tên artifact directory/file; manifest/version/checksum/marker; physical schema Arrow/Parquet; CLI credentials; table/partition key; loader có nhận nhiều file hay không. Sau đó dùng đúng `load_replay` CLI trỏ tới output từ bước 6 hoặc artifact adapter theo ABI thật. Không thêm `_SUCCESS`/`output_manifest.json` giả. Nếu loader yêu cầu timestamp type thay string hoặc metadata khác, điều chỉnh riêng finalization/adapter, không đổi shared contract.

Verifier fixture đã có CLI rõ ràng. Đây là lệnh thật theo file `verify_replay_loader.py` (workspace chưa tồn tại và run ID mới):

```bash
python -m serving.verify_replay_loader --workspace "$EVID/loader-fixture-check" --run-id "verify-$RUN" --endpoint http://127.0.0.1:18123 --env-file data/platform-lab/.env
```

Kỳ vọng verifier fixture trả `status: PASS`, comparison `MATCH`. **Verifier tự tạo fixture lịch sử và replay từ `reports/pb007/hourly.json`; nó KHÔNG đọc Parquet thực của Spark.** Do đó phải có thêm actual loader load thành công với output thật ở trên, và compare ClickHouse history vs replay trên cùng snapshot bằng `serving.compare_hourly` (xem `--help` thật). Không dùng fixture PASS như bằng chứng actual E2E PASS. `verify_replay_loader.py` không tự xác nhận E2E code mới.

## 8. Thực nghiệm bắt buộc A – Streaming rate

Mục tiêu: tìm ngưỡng input rate tại đó backlog tăng liên tục. Dùng real snapshot đủ dài; fixture chỉ smoke test. Theo `quality.py`, production benchmark gate cần real Wikimedia, no duplicate IDs/business keys, >=95% coverage (mặc định), accepted records và >=168 complete hours cho attention history. Freeze snapshot và hash manifest; không đổi snapshot giữa runs. Tối thiểu 3 lần lặp mỗi factor nếu thời gian/hạ tầng cho phép.

Các factor gợi ý: 60, 300, 900, 1800, 3600, 7200, 0 (unlimited ceiling riêng). Không bắt buộc tất cả; chọn sau pilot để mỗi run có đủ samples (ít nhất 2–5 phút active hoặc nhiều micro-batches). Giữ cố định partitions, workers, maxOffsets, trigger, image, CPU/memory, disk, dataset, codec. `3600/f` giây mỗi giờ dữ liệu (lý tưởng). Actual input rate phụ thuộc số accepted records và producer bottleneck, phải đo.

Với mỗi factor:
1. Dùng RUN mới, TOPIC mới, receipt/output/checkpoint mới; render/apply scoped policies; không dùng checkpoint của factor trước. Recreate workers khi processor credentials đổi, xác nhận cả hai workers active.
2. Bắt đầu monitor và stream, giữ interval 5s. Khởi chạy producer như bước 4 với factor tương ứng; lưu `WAO_PRODUCER_RATE`, `WAO_PROGRESS`, `WAO_BATCH`. Dùng `docker stats` để ghi CPU/memory/network/disk cho Kafka, workers, driver, MinIO (và process host producer); có thể chạy lệnh loop bên dưới từ terminal khác.
3. Khi producer xong, quan sát lag drain, stop stream, finalize và export. Lưu output, receipt, progress log, Spark UI/executor metrics nếu có.
4. Tổng hợp evidence:

```bash
python infra/platform/summarize_stream.py --receipt "$EVID/producer.json" --lag "$EVID/lag.jsonl" | tee "$EVID/rate-summary.json"
# Terminal resource sampler, stop bằng Ctrl+C sau khi drain:
while true; do date -u +'%Y-%m-%dT%H:%M:%SZ'; docker stats --no-stream --format '{{json .}}'; sleep 5; done >> "$EVID/resources.log"
```

Định nghĩa tại t:

- P(t) = sum broker end offsets; C(t) = sum Spark offsets của latest **committed** batch; L(t)=P(t)-C(t). Kafka group lag CLI không đúng cho Structured Streaming vì Spark quản lý offsets trong checkpoint, không rely vào consumer group commit.
- Input rate = delta P / delta wall seconds; processing rate committed = delta C / delta wall seconds. Spark `inputRowsPerSecond`, `processedRowsPerSecond`, `durationMs`, `stateOperators[].numRowsTotal`, `memoryUsedBytes` là bổ sung. ACK/s từ receipt không đồng nghĩa với speed-factor.
- `active_lag_slope_records_per_s` hồi quy tuyến tính trên các samples trong active phase (diagnostic). Loại warm-up/cooldown nếu phân tích ổn định, ghi rõ quy tắc; backlog nhất thời chưa đủ để kết luận overload. Điểm rơi là factor nhỏ nhất có lag tăng bền vững và input > committed rate. Nếu unlimited vẫn không overload thì báo producer-limited/không đạt ngưỡng, không bịa kết quả.
- `WAO_BATCH.max_group_p95_queue_age_ms` là max của p95 theo group của `batch callback start – producer send timestamp` (không phải global p95, cũng không phải end-to-end ClickHouse latency). Đồng bộ clocks/NTP host và cluster, ghi sample sai clock. `sink_seconds` đo thời gian aggregate + ledger write. `observed_drain_seconds_after_producer` từ first sample đủ offsets và lag=0 sau producer done; độ chính xác giới hạn bởi interval sampling. Finalized publication latency đo thêm bằng timestamp log kết thúc drain (không gộp vào queue age).

Bảng kết quả (điền **số đo**, không dự đoán):

| Factor | Rep | ACK/s | Committed rec/s | Peak lag | Lag slope rec/s | Drain s | State bytes | CPU/RAM peak | Verdict |
|---|---|---|---|---|---|---|---|---|---|
|60|1|||||||||
|300|1|||||||||
|900|1|||||||||
|1800|1|||||||||
|3600|1|||||||||
|7200|1|||||||||
|0|1|||||||||

Vẽ đồ thị lag vs wall time (mỗi factor một curve), achieved input/processing rate vs factor, throughput/CPU/state size. Thảo luận bottleneck producer preparse/validation/Kafka partition skew/Spark state I/O/shuffle, single broker và memory limits; không tự kết luận nguyên nhân nếu thiếu metrics.

## 9. Thực nghiệm bắt buộc B – Failure recovery

Baseline: dùng factor ở gần nhưng dưới ngưỡng overload, full run không fault. Lưu export Parquet thực `baseline/hourly.parquet`. Cùng snapshot và parameters cho fault run, RUN/TOPIC khác baseline.

### B1 – Kill worker khi stream đang chạy

Khởi chạy stream, producer, monitor như bước 4. Chờ có `WAO_PROGRESS` với records >0 và backlog/producer còn đang chạy. Xác nhận Spark UI worker có executor của app; ghi UTC timestamp. Kill một worker thật, không chỉ stop dashboard.

```bash
{ date -u +'%Y-%m-%dT%H:%M:%SZ'; "${STREAM[@]}" kill -s SIGKILL spark-worker-b; } | tee "$EVID/worker-fault.log"
# Giữ producer và monitor chạy; quan sát lag, executor lost, retries.
sleep 30 # chọn outage duration cố định và ghi vào experiment plan
{ date -u +'%Y-%m-%dT%H:%M:%SZ'; "${STREAM[@]}" up -d --no-deps spark-worker-b; } | tee "$EVID/worker-restart.log"
```

Nếu Spark job tự phục hồi, ghi first committed batch sau fault, rate khi chỉ còn 1 worker, first lag=0, executor replacement. Nếu driver/app chết, lưu logs và restart bằng đúng args/checkpoint. Không reset offsets. Điều kiện B1 phải có active executor và đang xử lý; nếu kill lúc idle, run không có giá trị fault test, làm lại.

### B2 – Kill consumer/driver giữa batch sink và Spark commit (stronger test)

Tạo fault run khác. Khi start stream thêm `--fail-after-batch 2` vào `ARGS` ở lệnh `run` (không thay đổi persisted plan). Điều này cố tình `os._exit(97)` ngay sau immutable partial batch 2 đã ghi, nhưng trước khi callback trả về để Spark commit. Không dùng fault flag trong production.

Sau `WAO_INJECT_FAILURE`, lưu log và xác nhận container đã exit; producer vẫn chạy. Restart consumer cùng run/topic/checkpoint, bỏ flag:

```bash
docker logs "$CONTAINER" > "$EVID/driver-fault.log" 2>&1
docker inspect "$CONTAINER" --format '{{.State.Status}} {{.State.ExitCode}}'
docker rm "$CONTAINER"  # chỉ sau khi container stopped
{ date -u +'%Y-%m-%dT%H:%M:%SZ'; } | tee "$EVID/driver-restart.log"
"${STREAM[@]}" run -d --name "$CONTAINER" --use-aliases spark-client "${SUBMIT[@]}" "${ARGS[@]}" --mode stream
```

`ARGS` trong lệnh restart là bản gốc **không chứa `--fail-after-batch`**. Sau restart, Spark phải replay uncommitted batch ID 2 (nếu fault xảy ra đúng điểm); ledger nhận 412 khi PUT tồn tại và chấp nhận chỉ khi content giống. `WAO_QUERY_START.id` ổn định, `run_id` của Spark query đổi sau restart (khác application-level `--run-id`). Monitor phải thấy checkpoint offsets không nhảy hoặc lùi bất hợp lý; backlog có thể tăng rồi giảm. Nếu chỉ có ít batch, chọn batch fault nhỏ hơn để bảo đảm xảy ra thật. Nếu Spark checkpoint hoặc MinIO semantics không recover, ghi FAIL, không che bằng checkpoint reset.

### So sánh dữ liệu sau phục hồi

Sau producer xong: drain, finalize, export như bước 5–6. So sánh fault với baseline, bỏ **chỉ** run_id:

```bash
python infra/platform/compare_replay_runs.py /path/to/baseline/artifact/hourly.parquet "$EVID/artifact/hourly.parquet" | tee "$EVID/recovery-comparison.json"
```

Script đối chiếu keys, per-hour/project counts/views, missing windows, duplicates; expectation `MATCH`, không giả định các giờ vốn missing trong manifest là lỗi recovery. Nếu worker fault và consumer fault cả hai được test, mỗi fault run compare cùng baseline. Đo:

| Case | Fault UTC | Restart UTC | First commit after fault UTC | Recovery s | Peak lag | Missing windows | Duplicate output keys | Oracle match |
|---|---|---|---|---|---|---|---|---|
| No fault | — | — | — | — | | | | |
| Worker kill | | | | | | | | |
| Driver kill | | | | | | | | |

Recovery-to-progress = first successful committed batch after fault minus fault timestamp (bao gồm outage); restart-to-progress = first commit minus restart timestamp (tách riêng). Checkpoint sampling uncertainty <= sample interval trong điều kiện monitor ổn định. Recovery-to-catchup = khi lag về baseline/0 trừ fault time; ghi rõ threshold. Báo missing/duplicate keys, tổng views, source_event_count, producer ACKs, offsets, `WAO_PROGRESS` state/numRowsDroppedByWatermark nếu có. Save checkpoint file listing/offset excerpts (không lưu credentials), logs và Spark UI screenshots. Không claim exactly-once ngoài observed scope.

## 10. Kubernetes/cloud triển khai cuối kỳ

Đề bài trang 2 yêu cầu K8s/cloud. Compose chỉ là local integration. Dùng Kafka/MinIO/ClickHouse của PLATFORM trên K8s; không triển khai thêm bản song song nếu nhóm đã có. Đưa `wao-spark:3.5.7-stream` vào registry, kiểm tra base image có Spark Kubernetes entrypoint (không có Dockerfile gốc để xác nhận). Dùng scoped Secrets `wao-replay-producer`, `wao-replay-processor`, `wao-replay-loader` trong namespace nhóm. Dùng PVC cho producer receipt và driver đọc; hoặc PLATFORM review một evidence store riêng. Raw producer policy không cho ghi evidence/outputs, nên không đẩy receipt vào đó với producer credentials.

`infra/platform/k8s-replay-producer.example.yaml` là template Job, phải sửa namespace/registry/snapshot/run/topic/service DNS/PVC. Tạo topic mới trên Kafka thật, bảo đảm network/retention, sau đó apply job. Để thực nghiệm stream online, submit Spark driver trước, rồi producer Job; để drain, submit lại với cùng checkpoint sau khi driver cũ stopped và receipt sẵn trên PVC. Ví dụ submit (Spark 3.5.7 `spark-submit` local; điều chỉnh URI và RBAC):

```bash
# Variables: K8S_MASTER=k8s://https://<api-server>, NAMESPACE, IMAGE, SNAP, RUN, TOPIC
spark-submit --master "$K8S_MASTER" --deploy-mode cluster \
  --name "wao-replay-$RUN" \
  --conf "spark.kubernetes.namespace=$NAMESPACE" \
  --conf "spark.kubernetes.container.image=$IMAGE" \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=wao-spark \
  --conf spark.executor.instances=2 --conf spark.executor.cores=1 --executor-memory 768m --driver-memory 1g \
  --conf spark.kubernetes.driver.secretKeyRef.AWS_ACCESS_KEY_ID=wao-replay-processor:AWS_ACCESS_KEY_ID \
  --conf spark.kubernetes.driver.secretKeyRef.AWS_SECRET_ACCESS_KEY=wao-replay-processor:AWS_SECRET_ACCESS_KEY \
  --conf spark.kubernetes.executor.secretKeyRef.AWS_ACCESS_KEY_ID=wao-replay-processor:AWS_ACCESS_KEY_ID \
  --conf spark.kubernetes.executor.secretKeyRef.AWS_SECRET_ACCESS_KEY=wao-replay-processor:AWS_SECRET_ACCESS_KEY \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.receipt.options.claimName=wao-replay-receipts \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.receipt.mount.path=/receipts \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.receipt.mount.readOnly=true \
  --conf spark.executorEnv.PYTHONPATH=/repo:/opt/wao-stream-deps \
  local:///repo/processing/replay_stream.py --snapshot-id "$SNAP" --run-id "$RUN" --topic "$TOPIC" \
  --bootstrap kafka:29092 --endpoint http://minio:9000 --max-offsets 50000 --shuffle-partitions 4 --mode stream
```

Drain: same submit, change `--mode stream` to `--mode drain --producer-receipt /receipts/$RUN/producer.json` after stream driver stopped. Kafka/MinIO service names example only. PVC provision, ServiceAccount/RBAC and Secrets are PLATFORM prerequisites. Use `kubectl logs -f <driver-pod>`; `kubectl delete pod <executor-pod> --grace-period=0 --force` for worker/executor fault experiment only on isolated project namespace. Driver fault injection available as above. Keep Spark/Kafka/MinIO persistent storage alive. K8s template not deployed/tested in current environment.

## 11. Tiêu chí nghiệm thu trước khi merge

- [ ] Unit tests PASS; parser fixture validation PASS bằng shared repo (`python -m processing.parser --validate-fixtures` hoặc path module thật).
- [ ] Base Kafka/S3A probe PASS trên platform thật.
- [ ] Producer receipt ACKs = accepted records; raw immutable, SHA/CRC checks PASS.
- [ ] Stream query running; multiple executors registered; checkpoint offsets/commits/state on MinIO.
- [ ] Final receipt offsets = producer end offsets; per-key oracle exact; no duplicate output; zero hour and missing hour behavior reviewed.
- [ ] Physical loader ABI validated; real Parquet loaded; fixture verifier separately PASS; actual serving history/replay compare MATCH.
- [ ] Rate tests with measured results, actual bottleneck analysis; failure logs/checkpoint/recovery and actual output compare MATCH.
- [ ] K8s/cloud demo/reproducibility; STREAM/PLATFORM sign off on contract/policy.

References: provided BDSP_6_Project_Topics_2026.pdf pp. 2, 11–12; provided data contract/schema, policies, manifest/parser/quality and compose/loader wrappers. Spark 3.5.7 docs: https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html and https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html .
