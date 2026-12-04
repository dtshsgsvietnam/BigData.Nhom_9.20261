# PB-103 — Parser và normalization dùng chung (Evidence)

- **Trạng thái:** Đã triển khai module dùng chung cho Batch/STREAM dựa trên `processing/contracts.py` và kiểm chứng 100% trên cả hai fixture.
- **Code:** `processing/parser.py`, test `tests/test_batch_pipeline_pb103_pb206_pb209_pb301_pb108.py`.
- **Artifact:** `reports/pb103/result.json`, bàn giao `docs/data-handoff.md`.

## Lệnh chạy từ repo root

```powershell
python -X utf8 -m processing.parser --validate-fixtures
python -X utf8 -m unittest tests.test_batch_pipeline_pb103_pb206_pb209_pb301_pb108 -v
```

## Kết quả kiểm chứng (Expected vs Actual)

| Fixture | Expected | Actual (`reports/pb103/result.json`) |
|---|---|---|
| Synthetic `pageviews-contract-fixture-v1` | `14 valid / 9 rejected / 4 excluded`, `SUM(views)=73`, `en=34, en.m=11, vi=21, vi.m=7` | Khớp tuyệt đối (PASS) |
| Observed `wikimedia-observed` | `12 lines`, `SUM(views)=13`, giữ nguyên provenance file gốc | Khớp tuyệt đối (PASS) |
| Partition streaming (`parse_partition_lines`) | Giữ số dòng vật lý 1-based qua lỗi UTF-8/off-scope/duplicate | PASS |
| STREAM envelope & Kafka key | `validate_envelope` PASS, key `[project,page_title]` | PASS |

## Review còn chờ
- STREAM (PB-502/PB-504) xác nhận import API `parse_raw_line` / `parse_partition_lines` và `kafka_key`.
