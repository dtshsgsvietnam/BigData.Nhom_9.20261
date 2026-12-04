# PB-006 — Protocol benchmark v1

Trạng thái: protocol và format evidence đã có runner local; các workload Spark,
Kafka, ClickHouse và fault injection bên dưới là thiết kế cho các issue triển
khai tiếp theo. Benchmark phân tán chưa chạy. PB-005 là nền tảng kiến trúc;
schema đang dùng là candidate `pageviews-event-v1`, chờ review STREAM/PLATFORM.

## 1. Dataset, workload và điều kiện so sánh

Mỗi điều kiện thí nghiệm phải ghim: `snapshot_id`, manifest raw và SHA-256 từng
file; contract version; code revision cùng working-tree status và source hashes;
query/job config; machine/cluster manifest; `run_id` mới. Hai nhánh đọc đúng cùng
snapshot. Mỗi run có output/checkpoint riêng theo [PB-105](storage-layout.md).

| Workload | Giữ cố định | Biến thay đổi | Phép đo chính / điều kiện đúng |
|---|---|---|---|
| WQ — chi tiết vs aggregate (PB-701) | Dataset, predicate thời gian/project, kết quả logic, serving engine, concurrency | Bảng chi tiết / pre-aggregate | Query latency, rows/bytes scanned, CPU/RAM; cùng tập khóa và tổng views |
| WL — storage layouts (PB-702) | Cùng dữ liệu logic, compression, job, worker/resource và queries | Partition layout A/B | Runtime, bytes/files scanned, file count/size; cùng output logic |
| WS — scale-out (PB-703) | Snapshot, job, partition strategy, cores/RAM mỗi worker, driver và queries | 1/2/4 workers | Job runtime, records/s, speedup T1/Tn; cùng kết quả; ghi cả tổng tài nguyên tăng |
| WR — replay-rate (PB-707) | Snapshot, event order, topic partitions, consumer/resource, window/watermark | Rate 1x/5x/10x/20x | Offered/acked/processed records/s, lag, backlog slope, latency, drain time và correctness |
| WF — recovery (PB-801/PB-802) | Cùng snapshot, job/config/resource và vị trí lỗi định trước | No-fault baseline / fault enabled | Time to progress, time to catch up, missing/duplicate/finalized windows và kết quả sau retry |

Không so sánh truy vấn khác predicate hoặc một bên thiếu window. Nếu limit/top-K,
tie-break phải giống nhau. Integer counts/views so khớp chính xác. Metric float
phải ghi tolerance trước khi chạy; không tự chọn tolerance sau khi thấy kết quả.
Các thành phần warm-up, build aggregate và load data cần báo chi phí riêng nếu
câu hỏi nghiên cứu có xét tổng chi phí, không giấu vào phần không đo.

## 2. Warm-up, lặp và cache

- Mặc định hai warm-up và năm lần đo **mỗi điều kiện**. Ghi tất cả samples và
  phase; summary bỏ warm-up. Điều chỉnh số lần phải chốt trong config trước run.
- Raw/aggregate chạy xen kẽ theo cặp: raw→aggregate, aggregate→raw, lặp lại.
  Layout/worker/rate conditions cần counterbalance hoặc randomize và ghi seed/
  thứ tự thực tế; không luôn để cấu hình cuối hưởng cache nóng.
- Cold và warm cache là các thí nghiệm khác nhau. Ghi cách làm lạnh/cách làm nóng
  thực tế ở từng layer (OS, Spark, ClickHouse, object storage); nếu không kiểm
  soát được thì ghi `uncontrolled`, không gọi đó là cold benchmark.
- Job batch lặp từ output/run mới; fault-recovery resume dùng đúng run/checkpoint
  cũ. Không tái dùng checkpoint của lần đo trước để rút ngắn run mới.
- Streaming là replay hữu hạn: ghi thời điểm bắt đầu, kết thúc phát, drain
  timeout và điều kiện hoàn tất. Cấu hình window finalization do PB-506 cung cấp;
  chưa finalized/không drain trước timeout thì run thất bại, không báo thành công.

Không loại outlier hoặc run timeout khỏi báo cáo mà không ghi lý do. Năm mẫu chỉ
đủ kiểm tra format và mô tả sơ bộ, không chứng minh độ ổn định hoặc tail latency.
Ghi n/min/median/p95/max/mean/sample standard deviation và toàn bộ sample gốc.
P95 local dùng nearest rank `sorted[ceil(0.95*n)-1]`; với n=5 chính là max.
Streaming báo phân vị từng run và số events; không gộp các run để che biến thiên.

## 3. Latency endpoints và đồng hồ

| Metric | Start | End | Đồng hồ / lưu ý |
|---|---|---|---|
| Query latency | Ngay trước client execute | Sau khi fetch toàn bộ kết quả | Monotonic trên cùng client; không chỉ thời gian gửi request |
| Batch runtime | Submit job được chấp nhận | Output commit thành công + correctness check riêng | Driver monotonic; ghi thêm queue/startup nếu nằm ngoài khoảng đo |
| Producer ack latency | Ngay trước send event | Callback broker ack | Monotonic cùng producer; ghi retry count |
| Processing-to-output latency | Event nhận tại consumer | Output đã commit/finalized | Cần instrument rõ nếu chạy qua process/host |
| Event end-to-end serving latency | `producer_sent_at_utc_ns` | `serving_visible_at_utc_ns`, query xác nhận row đúng run/key | UTC giữa host chỉ hợp lệ khi có đo clock offset/uncertainty |
| Window finalization latency | Max producer-send time của các event thuộc window trong snapshot | Finalized output của window đã visible | Membership/watermark/end-of-input phải xác định, không lấy giờ lịch sử làm start |
| Recovery progress | Fault thực sự được xác nhận | Query/job có progress thành công đầu tiên | Monotonic từ observer, lưu timestamp fault/last progress |
| Catch-up time | Fault đã xác nhận | Lag về mức baseline đã định trong ít nhất 3 kỳ lấy mẫu | Ghi chu kỳ và threshold trước run |

`event_time` lịch sử giữ nguyên để phân nhóm; **không** lấy thời gian hiện tại
trừ `event_time` cũ để báo replay latency. Không trừ hai monotonic timestamps
của hai máy. Run manifest phân tán phải ghi cơ chế đồng bộ UTC, offset trước/sau
và uncertainty; thiếu thông tin hoặc uncertainty lớn hơn độ chính xác công bố
thì cross-host latency là `unavailable`, không phải số 0.

Lag Kafka dùng end offset **exclusive** trừ offset **exclusive** đã commit của
query, cộng theo partition; ghi query progress và partition offsets. Không giả
định Spark cập nhật Kafka consumer-group offsets. Offered rate khác acked rate
và processing rate. Định nghĩa cửa sổ lấy mẫu 1 giây, giữ time series; backlog
tăng khi offered/acked vượt khả năng xử lý phải phân tích cùng lỗi/retry.

CPU/RAM/network/disk theo node và process lấy mẫu mỗi giây; bytes/rows scanned
lấy từ engine stats, không suy ra từ số dòng trả về. Không đo được thì để null
kèm lý do, không điền 0. Benchmark cần chỉ rõ client concurrency và query count.

## 4. Baseline không lỗi

Trước fault test, chạy no-fault baseline cùng workload/config/machine/snapshot.
`fault_injection=false`, `baseline_run_id` trỏ đúng run đó; lưu kết quả canonical,
counts, sums, windows, latency và throughput. Baseline phải correctness PASS.
Fault run có run ID riêng, trỏ baseline và lưu phần cấu hình khác duy nhất là
fault plan (target, thời điểm/offset, cách xác nhận). Restart trong fault run
dùng checkpoint của chính run đó. Không xóa checkpoint rồi gọi đó là recovery.

Mỗi condition có năm repeat; fault repeat ghép với baseline tương ứng. Cả hai
không được chung output. Sau recovery phải so tập khóa, values và duplicate/
missing windows; time-to-progress một mình không đủ kết luận chịu lỗi đúng.

## 5. Runner local đã triển khai

Config: [benchmark.json](../config/benchmark.json). Workload duy nhất runner
hiện hỗ trợ: **`local-sql-raw-vs-aggregate-v1`**, SQLite in-memory. Nó parse 14
events tổng hợp, tạo bảng chi tiết và bảng tổng theo giờ/project; query hai bảng
với cùng snapshot/run, trả bốn dòng giống [fixture tính tay](../tests/fixtures/pageviews-v1/expected-hourly.json).
Hai warm-up pairs và năm measured pairs tạo 14 samples; summary chỉ dùng 10.

Start timer ngay trước `connection.execute`, end sau `fetchall`; parse fixture,
tạo bảng, build aggregate, process startup/network/dashboard nằm ngoài timer.
SQLite connection và dataset ở RAM được giữ trong run: `warm-in-memory-sqlite`.
Runner không đo bytes scanned, resource time series hoặc distributed latency;
không suy ra speedup hệ thống từ fixture nhỏ này.

```powershell
python -X utf8 scripts/benchmark.py --workspace data/pb006-baseline-001
python -X utf8 scripts/benchmark.py --validate data/pb006-baseline-001
```

Workspace phải mới; đổi hậu tố khi chạy lại. `--validate` chỉ kiểm tra evidence
đã có. Baseline local đặt `baseline_run_id` bằng run hiện tại vì chính nó là
run no-fault; không có fault runner trong lần bàn giao này. Runner ghi FAIL và
giữ log nếu query khác expected. Validator từ chối thiếu samples, lệch endpoint,
sai hash, thiếu CPU/RAM, summary sai hoặc baseline bật fault.

Format file, manifest và quy tắc share: [evidence-format.md](evidence-format.md).
Bằng chứng đã chạy và checklist review: [PB-006](../reports/pb006/evidence.md).
