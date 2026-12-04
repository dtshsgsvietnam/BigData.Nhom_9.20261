# PB-006 — Protocol benchmark và evidence format

Baseline `baseline/` bên dưới là lịch sử trước PB-007. Baseline active mới dùng
shared contract v1 và 14 records/73 views, xem
[contract-v1-baseline/validation.json](contract-v1-baseline/validation.json).
Các artifact cũ giữ nguyên byte/hash; không diễn giải lại theo schema mới.

Ngày kiểm chứng: **30/11/2026**. Phạm vi: protocol, manifest và một baseline
SQLite local không lỗi. Không phải kết quả benchmark Spark/Kafka/ClickHouse.

## Bàn giao

- [Protocol](../../docs/benchmark-protocol.md): năm workload, điều kiện giữ cố
  định, warm-up/lặp, cache, metrics, latency endpoints và no-fault baseline.
- [Evidence format](../../docs/evidence-format.md): dataset/run/config/machine,
  sample CSV, correctness và artifact checksums; phần mở rộng cho cluster.
- [Config local](../../config/benchmark.json),
  [runner](../../scripts/benchmark.py) và
  [validator](../../experiments/protocol.py).
- [Kết quả tính tay](../../tests/fixtures/pb005/expected-hourly.json): bốn nhóm
  giờ/project có views 13, 7, 16, 9; tổng 45 từ sáu dòng raw tổng hợp.

## Lệnh đã chạy và output

```powershell
python -X utf8 scripts/benchmark.py --workspace data/pb006-baseline-003
python -X utf8 scripts/benchmark.py --validate data/pb006-baseline-003
python -X utf8 -m unittest discover -s tests -p "test_*.py" -v
```

Baseline và validate đều PASS: hai warm-up pairs (4 samples), năm measured pairs
(10 samples), bảy artifact hashes được kiểm tra. Hai queries trả đúng fixture.
Summary loại warm-up. Fault injection tắt; baseline run ID chính là run hiện tại.
CPU/RAM/clock/runtime đã ghi vào machine manifest. Tại lần kiểm tra mở rộng,
**36 tests đạt**: 20 cũ, 7 benchmark và 9 storage. Xem [checks.txt](checks.txt)
và [log kiểm thử đầy đủ](unit-tests.txt).

Bản evidence đầy đủ, giữ nguyên byte và hash:

- [Run manifest](baseline/run.json), [protocol](baseline/protocol.json).
- [Dataset](baseline/dataset.json), [machine](baseline/machine.json), [sources](baseline/sources.json).
- [Samples](baseline/measurements.csv), [summary](baseline/summary.json).
- [Correctness](baseline/correctness.json), [validation](baseline/validation.json).

Có thể kiểm tra trực tiếp bản đính kèm:

```powershell
python -X utf8 scripts/benchmark.py --validate reports/pb006/baseline
```

Các timing trong summary chỉ xác nhận instrumentation và format. Không công bố
speedup/throughput phân tán từ fixture sáu dòng. Checksum xác nhận nội dung file,
không thay chữ ký reviewer. Git commit cha và `working_tree_dirty=true` được giữ
trong manifest; chưa tạo commit/PR mới thay người dùng.

## Nghiệm thu

- [x] Định nghĩa workloads, phép đo và điều kiện so sánh.
- [x] Warm-up/lặp, query order và cache scope rõ ràng.
- [x] Latency endpoints, clock và uncertainty cho cross-host được mô tả.
- [x] Có machine/run/dataset/config manifest và raw samples.
- [x] Baseline không lỗi có correctness PASS và lệnh validate chạy lại.
- [ ] Một thành viên khác review protocol, fixture và evidence; thêm PR/commit.

PB-006 sẵn sàng review phần protocol. Chưa tự đánh dấu Done hoặc xác nhận review
thay thành viên khác. Triển khai các benchmark phân tán thuộc các issue WQ/WL/WS/
WR/WF tương ứng, không phải điều kiện để giả lập kết quả ở PB-006.
