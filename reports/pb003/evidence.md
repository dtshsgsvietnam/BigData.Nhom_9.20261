# PB-003 — Board, workflow và owner cụ thể

Snapshot ngày **30/11/2026**, đọc từ
[GitHub Issues](https://github.com/dtshsgsvietnam/BigData.Nhom_9.20261/issues).

## Hiện trạng đã đọc được

| Chỉ số | Kết quả |
|---|---|
| Issues có PB-ID | 59 |
| Open / Closed | 57 / 2 |
| PLATFORM / DATA / STREAM | 24 / 20 / 15 |
| Có đúng một assignee | 2: PB-001 #82 và PB-005 #86, đều `dtshsgsvietnam` |
| Chưa có assignee | 57 |
| Body và role label | Khớp; đủ Epic/Week/mục dependency |
| Project fields/Status | Chưa đọc được: token thiếu `read:project` |
| Native Blocked by | Chưa audit; chỉ xác nhận dependency links trong body |

Snapshot trước thay đổi: [issues-before.json](issues-before.json).
Kế hoạch xem trước và blocker: [plan.json](plan.json).
Không diễn giải lỗi quyền Project là một board trống.

## Phần đã triển khai

- [Workflow và quy tắc owner](../../docs/workflow.md).
- [Config owner](../../config/owners.json), DATA/STREAM để null chờ xác nhận.
- [Công cụ preview/sync](../../scripts/sync_backlog.py) đọc live hoặc snapshot.
- Snapshot → backlog MD/CSV cùng ba role, issue state và dependency links.
- Wrapper PowerShell thay importer cũ; không tạo thêm issue từ CSV.
- 14 kiểm thử mới kiểm tra metadata, giữ owner/status/field cũ, chặn ghi khi
  thiếu quyền/owner, từ chối snapshot đổi và preview lặp lại không tạo action.
  Cùng 6 tests PB-005, tổng **20 tests đạt**; xem [log](../pb002/checks.txt).

## Cách chạy lại

Preview offline, không thay đổi GitHub:

```powershell
python -X utf8 scripts/sync_backlog.py --snapshot reports/pb003/issues-before.json --out data/pb003-preview-001
```

Preview live đã chạy để lấy kế hoạch đính kèm:

```powershell
python -X utf8 scripts/sync_backlog.py --live --out data/pb003-live-preview-001
```

Mỗi đường dẫn output phải mới. Các lệnh preview thành công vẫn có thể báo
blocker; `--apply` sẽ từ chối ghi khi còn blocker. Không có thao tác GitHub write
trong lần bàn giao này vì owner DATA/STREAM và quyền Project còn thiếu.

## Phần còn chờ để nghiệm thu

- [ ] Xác nhận username DATA/STREAM trong ba cộng tác viên hiện có.
- [ ] Chủ tài khoản cấp quyền Projects, xác định đúng Project và audit fields,
  Status hiện tại, các automation liên quan.
- [ ] Chạy preview live không còn blocker; apply metadata còn thiếu.
- [ ] Đối chiếu before/after: mỗi issue đúng một người chính, đủ Epic/Week/Status,
  dependency links; giữ trạng thái và phân công đã có.
- [ ] Một thành viên khác review, đính kèm PR/commit và bằng chứng thực tế.

PB-003 **chưa Done**. Công cụ và tài liệu đã có, nhưng không thể xác nhận các
acceptance criteria của board bằng log offline hoặc tự tạo review thay người khác.
