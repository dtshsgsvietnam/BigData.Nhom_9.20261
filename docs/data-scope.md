# PB-004 — Phạm vi dữ liệu và câu hỏi phân tích v1

Quyết định triển khai đề xuất ngày **30/11/2026**, chờ cả DATA/STREAM/PLATFORM
review. Cấu hình thực thi: [data-scope.json](../config/data-scope.json).

## Phạm vi thời gian UTC, half-open

| Vai trò dữ liệu | Khoảng giờ bắt đầu |
|---|---|
| History phục vụ baseline | `[2026-09-24T00:00:00Z, 2026-10-01T00:00:00Z)` — 168 giờ |
| Analysis/demo | `[2026-10-01T00:00:00Z, 2026-10-08T00:00:00Z)` — 168 giờ |
| Snapshot mục tiêu ban đầu | Tổng 336 giờ; chưa tải đủ toàn bộ range |

Filename dump đánh dấu **cuối khoảng**, không phải đầu khoảng: file đầu cần
`pageviews-20260924-010000.gz`, file cuối `pageviews-20261008-000000.gz`.
File mẫu đã tải `pageviews-20261001-000000.gz` thuộc giờ bắt đầu 30/09 23:00,
nằm trong history. Các range trên là lựa chọn của nhóm cho MVP, không phải
khẳng định đã có 336 file hay đã chốt dataset benchmark lớn. PB-108 sẽ ước lượng
capacity và PB-109 đóng băng snapshot benchmark sau. Mục tiêu 1–3 năm trong
README cũ được thay bằng range v1 cụ thể này.

Nguồn quy ước giờ và mã domain:
[Wikimedia Pageviews](https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Traffic/Pageviews).

## Project/access/title policy

Chỉ nhận bốn mã `en`, `en.m`, `vi`, `vi.m`. Hai mã desktop chuẩn hóa thành
project `en`/`vi`, access `desktop`; hai mã mobile thành cùng project nhưng
access `mobile-web`. Giữ `raw_project` để kiểm tra. `en.mw`, `commons.m`,
Wiktionary, `.zero`, các ngôn ngữ khác và biến thể chữ hoa nằm ngoài scope;
không dùng substring `.m` để nhận mobile. Không suy ra thiết bị/người dùng từ
domain access; không báo unique users hoặc traffic app tách riêng.

Giữ mọi title token trừ placeholder `-` và token sai cấu trúc. Không chỉ lọc
article namespace vì dump không có namespace ID chuẩn hóa trong các trường
đang dùng. Không URL-decode lần hai, casefold, đổi underscore thành space hoặc
normalize Unicode. Các quy tắc này tránh gộp nhầm title khi batch/replay đọc
cùng raw; xem [contract](data-contract.md).

## Sample và mức bằng chứng

- Đã khảo sát **một gzip đầy đủ** có 4.237.408 dòng, 36.784.758 byte nén; giữ
  file lớn trong `data/`, excerpt nhỏ và checksum trong
  [PB-101](../reports/pb101/evidence.md). Không suy rộng coverage/capacity từ một giờ.
- Fixture biên có chủ đích: hai giờ qua nửa đêm, desktop/mobile, Unicode/title
  percent literal, malformed/off-scope/duplicate. Đây là dữ liệu tổng hợp,
  phân biệt với excerpt lấy nguyên dòng từ dump thật.
- Giữ nguồn và checksum của bản đã tải; source sửa/repack tạo provenance/identity
  mới. Không gắn synthetic sample thành snapshot production hoàn chỉnh.

## Câu hỏi phân tích và yêu cầu history

1. Top pages/traffic theo giờ/ngày thay đổi ra sao ở en/vi, với cùng policy access?
2. Trang nào tăng views so với baseline 168 giờ trước, và burst kéo dài bao lâu?
3. Dạng ngắn hạn/kéo dài/lặp lại khác nhau thế nào trong khoảng analysis đã chọn?
4. Batch và replay có cùng kết quả finalized; hệ thống theo kịp và phục hồi thế nào?

Attention baseline tại giờ `t` chỉ đọc `[t-168h,t)`, tuyệt đối không đọc `t` hoặc
tương lai. `attention_history_status` kiểm tra đủ 168 giờ đã có coverage marker;
chưa đủ thì cold-start/score null. Thiếu file/giờ là **unknown**, không tự điền 0.
Chỉ có thể xem một title vắng mặt là 0 khi hour input đã được xác nhận hoàn chỉnh
theo manifest. Marker giả từ fixture không đủ chứng minh history production.

Range này cung cấp một tuần history cho rolling baseline, chưa đủ khẳng định
seasonality nhiều tuần/năm. Nếu cần same-weekday nhiều tuần, đổi scope version
và tăng history trước khi chạy metric; PB-401/PB-402 quyết định công thức.

## Nghiệm thu

[Bằng chứng PB-004](../reports/pb004/evidence.md) có range validation và checklist
review ba role. Scope hiện **proposed**, không tự ký thay người khác hoặc đóng issue.
