# PB-007 — Shared contract v1 và tích hợp

Ngày thực hiện: **30/11/2026**. Candidate v1 đã có code/schema/fixtures, chờ
review STREAM/PLATFORM; không tự ký nhận thay nhóm.

- [Contract](../../docs/data-contract.md), [config](../../config/data-contract.json),
  [JSON Schema](../../config/schemas/pageviews-v1.schema.json).
- [Shared parser/validator](../../processing/contracts.py),
  [kết quả](result.json), [quarantine](quarantine.json).
- [Canonical events](events.json), [envelopes](envelopes.json), [hourly output](hourly.json).
- [Proof history/replay + idempotent loader](proof.json).

Lệnh kiểm chứng:

```powershell
python -X utf8 scripts/verify_data_contract.py --workspace data/pb007-contract-002
python -X utf8 scripts/verify_pb005.py --workspace data/pb007-proof-003
python -X utf8 scripts/benchmark.py --workspace data/pb006-contract-v1-002
python -X utf8 scripts/verify_storage.py --workspace data/pb105-contract-v1-001
python -X utf8 -m unittest discover -s tests -p "test_*.py" -v
```

SUM views = 73 trên 14 valid records; 9 rejected và 4 excluded khớp manual line
oracle. Observed excerpt 12 dòng = 13 views. Event identity không phụ thuộc
run/snapshot/branch, envelope round-trip không đổi event time, hourly tổng hợp
đúng bốn nhóm 22/10/23/18. Proof hai nhánh vẫn bằng nhau và loader nạp hai lần
không tăng count/sum, giữ cả access/raw project/source provenance.

Đã cập nhật active architecture/storage/benchmark configs sang contract v1;
không sửa raw snapshot hay historical evidence draft. Kết quả benchmark mới:
[PB-006 contract baseline](../pb006/contract-v1-baseline/validation.json),
layout mới: [PB-105 contract result](../pb105/contract-v1-result.json).
Log kiểm thử: [checks.txt](checks.txt).
Kết quả cuối: **53 tests đạt** (36 kiểm thử trước, 16 scope/contract/survey,
và một kiểm thử loader chặn đổi snapshot/schema trong cùng run).

- [x] Schema/event/envelope/output version và validation cụ thể.
- [x] event_id/run_id, source provenance và raw project/access policy.
- [x] UTC end-of-hour, không sửa title và không dùng processing clock làm event time.
- [x] Synthetic + observed fixtures, expected tính tay và bằng chứng chạy lại.
- [x] Các module hiện có cùng dùng shared contract, không định nghĩa parser riêng.
- [ ] STREAM ký nhận envelope/key/time/restart và output finalized semantics.
- [ ] PLATFORM ký nhận identity/layout/loader và version migration.
- [ ] DATA xác nhận scope/fixture; review thật của thành viên khác, PR/commit.

Run/checkpoint mới khi đổi từ draft sang v1. SQLite workspace cũ không tự migrate.
No production Spark/Kafka job hoặc MinIO deployment được tuyên bố hoàn tất ở đây.
