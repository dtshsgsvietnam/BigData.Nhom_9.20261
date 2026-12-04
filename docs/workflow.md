# PB-003 — Board, workflow và owner

## Nguồn thông tin

Issue GitHub hiện có là nguồn PB-ID, role, Epic, Week và dependency links.
Assignee GitHub là người chính, Project là nơi theo dõi Status. Bản local
`PRODUCT_BACKLOG.md` và CSV là snapshot được sinh từ issue, không phải danh sách
để tạo lại issue. Giữ PB-ID để không nhân đôi backlog khi chạy lại.

Role hợp lệ: **PLATFORM / DATA / STREAM**. `config/owners.json` chứa username
mặc định theo role. PLATFORM lấy từ owner hai issue đã có; DATA/STREAM chưa
được xác nhận. Danh sách cộng tác viên đọc ngày 30/11/2026 có
`dtshsgsvietnam`, `dungngungoc`, `t345087-rgb`; chưa suy ra role từ thứ tự tên.

## Quy tắc board

| Trường | Quy tắc |
|---|---|
| Assignees | Đúng một người chính; người review không cần là assignee |
| Role | PLATFORM, DATA hoặc STREAM; khớp body và label `role:*` |
| Epic / Week | Lấy từ nội dung issue đã thống nhất |
| Status | Giữ nguyên giá trị cũ; chỉ khởi tạo nếu đang trống |
| Dependencies | Link trong mục Phụ thuộc; native Blocked by cần kiểm tra riêng |

Workflow đề xuất: `Todo → In Progress → In Review → Done`. Nếu Project đang dùng
workflow tương đương, giữ lại workflow đó và thống nhất ánh xạ trước khi áp dụng.
Script không sửa định nghĩa Status hoặc xóa option. Với item chưa có Status,
issue Closed được điền Done, issue Open được điền trạng thái đầu trong config.
Không biến mọi issue Open thành Todo nếu đã có Status.

Done yêu cầu acceptance criteria, bằng chứng và review thật. GitHub Closed
không tự chứng minh đã có review; script không đóng/mở lại issue. Các thay đổi
workflow bằng automation của Project cũng cần được kiểm tra trước khi apply.

## Kiểm tra offline

Chạy từ root repo; đường dẫn `--out` phải mới:

```powershell
python -X utf8 scripts/sync_backlog.py --snapshot reports/pb003/issues-before.json --out data/pb003-preview-001
```

Không cần GitHub token cho chế độ offline. `plan.json` liệt kê summary, blocker,
warning và actions dự kiến. `project-before.json` là null nếu chưa kiểm tra board;
không diễn giải null thành board rỗng. Blocker không làm preview thất bại, nhưng
ngăn apply. Không dùng offline snapshot để ghi lên GitHub.

## Đọc live và đồng bộ

Điền owner DATA/STREAM sau khi được nhóm xác nhận. Project được tìm theo title
chính xác; nếu có nhiều Project trùng tên, phải điền number cụ thể trong config.
Script không tự tạo Project mới khi không đọc được Project cũ.

```powershell
gh auth status
gh project list --owner dtshsgsvietnam --format json
python -X utf8 scripts/sync_backlog.py --live --out data/pb003-live-preview-001
```

Token hiện tại đọc repo được nhưng thiếu `read:project`. Chủ tài khoản cần cấp
quyền Projects phù hợp. Ví dụ GitHub CLI có thể yêu cầu cấp quyền bằng
`gh auth refresh -s project`; đây là bước xác thực tương tác do chủ tài khoản
thực hiện. Không ghi token trong repo hay log.

Sau khi xem preview, hết blocker và xác nhận đúng Project:

```powershell
python -X utf8 scripts/sync_backlog.py --live --out data/pb003-apply-001 --apply
```

`--apply` chỉ hoạt động cùng `--live`. Công cụ đọc lại issue/Project trước khi
ghi để từ chối snapshot đã thay đổi; kiểm tra từng field/assignee trước khi
điền. Không có khóa phân tán với GitHub: tránh nhiều người chạy đồng bộ đồng thời.

Thao tác được phép: gán owner cho issue chưa có ai, add issue hiện có vào đúng
Project, tạo field Role/Epic/Week kiểu TEXT nếu thiếu, điền field đang trống.
Field single-select có sẵn được dùng nếu chứa option phù hợp; thiếu option
được báo blocker để nhóm cấu hình. Không ghi đè field đã có, không thay owner,
không reset Status, không tạo issue hoặc comment.
Epic/Week/Role đã có nhưng khác issue được báo blocker để xử lý thủ công;
không tự sửa giá trị cũ để ép khớp snapshot.

Link dependency trong body được giữ nguyên. Native Blocked by chưa được công cụ
đồng bộ/kiểm chứng; báo cáo ghi rõ phạm vi này. Nếu nhóm yêu cầu native links,
audit và bổ sung bằng API dependencies riêng, giữ mọi quan hệ đã có.

Snapshot before/after và danh sách thao tác được lưu trong thư mục evidence.
Sau apply, công cụ kiểm tra issue state/assignee cũ và các field Project đã có
vẫn giữ nguyên; `result.json` báo các action/blocker còn lại. Nếu automation
hoặc người khác đổi trạng thái trong lúc chạy, báo lỗi và giữ snapshot để audit.
Nếu apply bị ngắt giữa chừng, kiểm tra log, tạo preview live mới và chạy lại;
không xóa metadata đã đồng bộ. Khi đủ điều kiện, DATA hoặc STREAM review kết quả
PB-003 trên GitHub; không tự tạo bằng chứng review.

## Sinh lại backlog local

```powershell
python -X utf8 scripts/sync_backlog.py --snapshot reports/pb003/issues-before.json --out data/pb003-render-001 --render-backlog
```

Lệnh này chỉ ghi `PRODUCT_BACKLOG.md`, `BACKLOG_ISSUES_NO_PRIORITY.csv` và evidence
local. CSV giữ tên cũ để truy vết, nhưng đã dùng role mới và thêm issue number,
issue state, assignee, dependencies. Script PowerShell ở root nay là wrapper
preview cho `sync_backlog.py`, không import tạo issue từ CSV nữa.
