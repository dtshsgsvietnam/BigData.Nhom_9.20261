# PB-002 — README theo quyết định đã kiểm chứng

Đây là bằng chứng lịch sử trước khi triển khai PB-007. Active contract/fixture
đã chuyển sang v1, xem [PB-007](../pb007/evidence.md); các kết quả draft dưới đây
không được dùng để mô tả schema hoặc số dòng của lần chạy hiện tại.

Ngày kiểm chứng: **30/11/2026**. Snapshot issue nguồn đọc trực tiếp từ GitHub;
PB-005 #86 Closed, PB-007 #85 Open. Repo chưa có ký nhận contract PB-007.

## Thay đổi

- README đưa trạng thái triển khai thực tế lên đầu: local proof đã chạy,
  architecture đã thiết kế, dịch vụ phân tán chưa triển khai, benchmark dự kiến.
- Schema README dùng `event_time`, `project=en/vi` và `pb007-draft-v1` khớp code,
  config và fixture. `timestamp` cũ không được mô tả như một trường đã triển khai.
- Phân công dùng PLATFORM/DATA/STREAM. Bảng serving/dashboard trong architecture
  đã chuyển trách nhiệm chính sang PLATFORM theo issue mới.
- Backlog MD/CSV được sinh lại từ 59 issue hiện có, thay A/B/C và tên task cũ.
- Ghi rõ raw fixture tổng hợp, giới hạn resume mô phỏng và JSON/SQLite.

## Lệnh đã chạy

Từ root repo, bằng Python 3.12.11 trên Windows:

```powershell
python -X utf8 scripts/verify_pb005.py --workspace data/pb002-local-001
python -X utf8 -m unittest discover -s tests -p "test_*.py" -v
python -X utf8 scripts/sync_backlog.py --snapshot reports/pb003/issues-before.json --out data/pb003-render-20261130-002 --render-backlog
```

Proof: **PASS**, history/replay đều 6 bản ghi và tổng 45 views; loader nạp hai
lần không tăng count/sum. [Result](result.json) giữ snapshot/config checksum,
run ID, Python version và nền tảng. Bộ kiểm thử hiện có **20 tests đạt**: 6 cho
proof và 14 cho đồng bộ backlog/giữ trạng thái. [Log kiểm thử](checks.txt).

Output runtime ở `data/pb002-local-001/`; thư mục này không commit. Dùng workspace
mới khi chạy lại. Không có benchmark hay kết quả cluster trong lần kiểm chứng này.
Kiểm tra tài liệu: [30 liên kết local và 9 trường schema đều hợp lệ](document-checks.json).
`.gitattributes` giữ nguyên byte fixture khi checkout để checksum không bị đổi
bởi việc chuyển line ending của Git trên Windows.

## Review và nghiệm thu

- [x] README phân biệt rõ dự kiến / đã thiết kế / đã chạy.
- [x] Schema và lệnh local khớp config, fixture và proof hiện có.
- [x] Có kết quả chạy và nguồn snapshot issue.
- [ ] DATA review quy tắc time/project/title, schema và fixture.
- [ ] STREAM review replay, event time, run isolation và checkpoint.
- [ ] Ghi link PR/commit và nhận xét review thật từ thành viên khác.

DATA/STREAM cần xác nhận contract nháp được mô tả đúng với hiện trạng, không
hiểu việc review README là tự động phê duyệt PB-007. Chưa đánh dấu PB-002 Done
hoặc gửi yêu cầu review/comment thay thành viên.
