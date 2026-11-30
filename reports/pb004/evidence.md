# PB-004 — Scope UTC và câu hỏi phân tích

Ngày thực hiện: **30/11/2026**. [Quyết định](../../docs/data-scope.md),
[config](../../config/data-scope.json), [kết quả kiểm chứng](scope.json).

- [x] Range history 168 giờ + analysis 168 giờ, UTC half-open; 336 file mục tiêu.
- [x] Filename-end convention, policy en/vi desktop/mobile, title policy cụ thể.
- [x] Có sample thật, checksum và fixture lỗi/biên ngày qua PB-101.
- [x] Attention chỉ dùng 168 giờ trước t; thiếu giờ unknown, score cold-start.
- [x] Câu hỏi top pages, burst và batch/replay/recovery có phạm vi rõ ràng.
- [ ] DATA review scope/history/sample.
- [ ] STREAM review replay range/clock/access/window boundary.
- [ ] PLATFORM review capacity/layout và sample/checksum.
- [ ] Đính kèm PR/commit và review thật của thành viên khác.

Lệnh: `python -X utf8 scripts/verify_data_contract.py --workspace data/pb007-contract-002`.
Đã validate first file `pageviews-20260924-010000.gz`, last file
`pageviews-20261008-000000.gz`. Chỉ một file thực tế đã được khảo sát, không
khẳng định tải đủ 336 giờ hoặc đã đủ data tính attention production.
Config reviews để null; trạng thái proposed chờ cả ba role ký nhận.
