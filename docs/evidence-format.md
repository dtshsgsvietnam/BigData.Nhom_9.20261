# PB-006 — Evidence format v1

Mỗi run dùng thư mục mới. Địa chỉ S3 dự kiến:
`s3://wao/evidence/{experiment_id}/{snapshot_id}/{run_id}/` theo
[storage-layout.json](../config/storage-layout.json). Không chứa secret/token.

## Bộ file local bắt buộc

| File | Nội dung |
|---|---|
| `run.json` | Version, status, scope, workload/run/snapshot/schema, baseline ID, fault flag, UTC start/end, command, commit/dirty flag, config hash, queries, artifact hashes |
| `protocol.json` | Config thực sự dùng: warm-up/repeat, thứ tự, cache, fault flag và latency endpoints |
| `dataset.json` | Snapshot, synthetic flag, số records hợp lệ/bytes raw, file checksums, manifest checksum, fixture expected/hash |
| `machine.json` | Machine ID, OS/CPU, logical CPUs, RAM bytes, runtime versions, engine/worker count và clock resolution |
| `sources.json` | SHA-256 các source thực thi và architecture config khi working tree chưa commit |
| `measurements.csv` | Run, phase, pair, variant, monotonic start/end, duration ns, result rows/views và correctness cho từng query |
| `correctness.json` | Kết quả tính tay và kết quả hai biến thể; PASS/FAIL |
| `summary.json` | Thống kê chỉ trên measured samples, tách theo biến thể |
| `validation.json` | Kết quả validator độc lập; có thể tạo lại, không tự chứa hash của chính nó |

`run.json` chỉ ghi COMPLETE sau khi đã lưu đủ bảy artifact được hash:
protocol, dataset, machine, sources, measurements, correctness và summary.
Run chưa hoàn tất hoặc query sai giữ RUNNING/FAIL và lỗi; validator từ chối.
Hash bảo vệ việc phát hiện evidence đổi sau run, không phải chữ ký chống giả mạo.
`run.json` và `validation.json` không tự hash chính chúng để tránh vòng lặp.

`sources.json` lưu hash source đã chạy; commit cha có thể chưa chứa thay đổi
working tree. Trước nghiệm thu cần đính kèm commit/PR chứa source tương ứng.
Không coi `working_tree_dirty=true` là đã có commit đầy đủ.

## Phần mở rộng bắt buộc cho cluster benchmark

Trước khi chạy workload production, mở rộng format cùng version có review:

- Machine manifest: từng node, CPU/RAM limits/requests và actual allocation,
  driver/executor counts/cores/memory, disk type/capacity, network, container image
  digest và version Spark/Kafka/ClickHouse/MinIO; ghi cả máy phát replay/client.
- Config: snapshot URI, schema/code/config hashes, query text, partition layout,
  compression, concurrency, Kafka topic/partitions, producer rate/retry/acks,
  watermark/window, checkpoint/output URI và timeout/drain conditions.
- `metrics.csv`/engine log: timestamp, node/process, metric name/unit/value,
  sampling interval và unavailable reason. Ghi query ID, application ID và
  query progress/checkpoint commit IDs để liên kết log.
- `latency.csv`: event/window key, producer-send, consumer-receive,
  output-finalized/serving-visible timestamps; clock/offset/uncertainty metadata.
- `fault.json`: baseline run, target và injection plan/observed timestamps,
  progress/catch-up endpoints. Baseline run giữ `fault_injection=false`.
- `correctness.json`: canonical keys, count/sum, missing/duplicate windows,
  tolerance và kết quả đối chiếu. Run timeout/fail được ghi cùng failed trials.

Runner local **không** sinh giả các metric cluster hoặc log fault. Validator
hiện chỉ chấp nhận `scope=local-protocol-smoke`, không chứng nhận cluster format.
Review scope/clock/correctness trước khi thêm runner cho từng experiment.

## Quy tắc báo cáo

Nêu dataset/run/config/machine và scope cùng bảng kết quả. Giữ toàn bộ samples,
kể cả warm-up và failed trials; không chỉ ảnh chụp dashboard. Median/p95 phải
có n và phương pháp tính. Không báo cold cache, exactly-once hay speedup nếu
phép đo không kiểm chứng các tuyên bố đó. Cần một thành viên khác review bằng
lệnh validate và đối chiếu source/fixture trước khi đánh dấu PB-006 Done.
