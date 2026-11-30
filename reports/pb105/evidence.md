# PB-105 — Layout và quyền truy cập

Result/policies bên dưới là lịch sử trước PB-007. Active config và shared parser
đã chuyển sang v1; [contract-v1-result.json](contract-v1-result.json) và
[contract-v1-policies/](contract-v1-policies/) là lần kiểm chứng mới.

Ngày kiểm chứng: **30/11/2026**. Phạm vi: layout config, policy generator và
local reference access model. Chưa deploy/test S3/MinIO IAM.

## Bàn giao

- [Quyết định bucket/key/path và service permissions](../../docs/storage-layout.md).
- [Config](../../config/storage-layout.json), [thư viện](../../storage/layout.py)
  và [lệnh kiểm chứng](../../scripts/verify_storage.py).
- [Result](result.json), chứa rendered paths, config/source/policy hashes,
  raw checksum status và tám thao tác bị từ chối.
- [Bảy identity policies](policies/): scope cố định theo snapshot/run trong result.
  Sinh policy mới theo run mới; không dùng credential rộng để bỏ qua scope.

## Lệnh kiểm chứng

```powershell
python -X utf8 scripts/verify_storage.py --workspace data/pb105-local-004
python -X utf8 -m unittest discover -s tests -p "test_*.py" -v
```

Kết quả PASS. Raw reader history/replay nhận cùng bytes theo manifest. Chặn tám
thao tác sai: hai write chéo nhánh, hai loader sửa output, raw overwrite, raw
append sau publish, raw delete và replay producer ghi raw. Bảy policy JSON đã
được sinh và hash. Các path raw/output/checkpoint khớp PB-005.

Chín storage tests kiểm tra thêm run isolation, traversal/wildcard injection,
namespace trùng/thiếu run ID, raw create-only và checksum sai trước publish.
Cùng bảy benchmark và 20 tests cũ, tổng **36 tests đạt**.
Log chung: [PB-006 checks](../pb006/checks.txt).

## Giới hạn và nghiệm thu

- [x] Bucket `wao`, namespaces và service permissions được định nghĩa cụ thể.
- [x] Raw create-only, publish manifest cuối và freeze trong reference local.
- [x] History/replay/curated/output/checkpoint tách path, scope theo snapshot/run.
- [x] Có policy JSON, fixture proof, kiểm thử và lệnh chạy lại.
- [ ] DATA/STREAM ký nhận path cùng contract PB-007.
- [ ] Khi có server: test đúng policy/version, allowed/denied requests,
  conditional PUT, revoke publisher, snapshot freeze và checkpoint permissions.
- [ ] Một thành viên khác review và đính kèm PR/commit.

Conditional PUT chỉ ngăn ghi trùng key. Production phải thu hồi publisher sau
khi manifest đã commit để đóng namespace; IAM không tự kiểm tra manifest tồn tại.
Local access model không chứng minh IAM condition key đã hoạt động trên MinIO.
Các policy sinh ra giới hạn single-part raw PUT; multipart chưa được kiểm chứng.
Trạng thái PB-105: phần thiết kế/code sẵn sàng review; chưa tự đánh dấu Done.
